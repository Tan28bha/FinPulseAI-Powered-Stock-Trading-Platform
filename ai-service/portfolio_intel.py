from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
import requests

from config import Settings
from storage import RiskStorage


# Explicit sector metadata only for known seeded tickers; unknown symbols are never guessed.
KNOWN_SECTORS: Dict[str, str] = {
    "AAPL": "Technology",
    "MSFT": "Technology",
    "GOOGL": "Communication Services",
    "AMZN": "Consumer Discretionary",
    "TSLA": "Consumer Discretionary",
}

MIN_HISTORY_TICKS = 10


class PortfolioIntelligenceAnalyzer:
    """Module B2: Analyses portfolio data from Portfolio Service + historical market ticks
    without inventing missing financial inputs.
    """

    def __init__(self, settings: Settings, storage: RiskStorage):
        self.settings = settings
        self.storage = storage

    def fetch_from_services(self, user_id: str) -> Dict[str, Any]:
        """Fetch live portfolio from portfolio-service and optional cash balance from user-service."""
        p_resp = requests.get(
            f"{self.settings.portfolio_service_url}/api/v1/portfolio/{user_id}",
            timeout=5.0,
        )
        p_resp.raise_for_status()
        portfolio_data = p_resp.json()

        cash_balance: Optional[float] = None
        try:
            u_resp = requests.get(
                f"{self.settings.user_service_url}/api/v1/users/{user_id}",
                timeout=3.0,
            )
            if u_resp.ok:
                user_json = u_resp.json()
                if user_json.get("walletBalance") is not None:
                    cash_balance = float(user_json["walletBalance"])
        except Exception:
            cash_balance = None

        return {
            "userId": user_id,
            "cashBalance": cash_balance,
            "totalInvested": float(portfolio_data.get("totalInvested", 0.0)),
            "currentValue": float(portfolio_data.get("currentValue", 0.0)),
            "totalPnl": float(portfolio_data.get("totalPnl", 0.0)),
            "totalPnlPercent": float(portfolio_data.get("totalPnlPercent", 0.0)),
            "holdings": portfolio_data.get("holdings", []),
        }

    def analyze(
        self,
        *,
        holdings: List[Dict[str, Any]],
        cash_balance: Optional[float] = None,
        total_invested: Optional[float] = None,
        current_value: Optional[float] = None,
        user_id: Optional[str] = None,
        data_source: str = "INLINE",
    ) -> Dict[str, Any]:
        unavailable_inputs: List[str] = []
        assumptions: List[str] = []

        if cash_balance is None:
            unavailable_inputs.append(
                "cashBalance (not provided by Portfolio Service; equity-only totals reported)"
            )

        clean_holdings: List[Dict[str, Any]] = []
        for h in holdings:
            sym = str(h.get("symbol", "")).strip().upper()
            qty = int(h.get("quantity", 0))
            val = float(h.get("currentValue", 0.0))
            inv = float(h.get("invested", 0.0))
            if not sym or qty <= 0:
                continue
            pnl = float(h.get("pnl")) if h.get("pnl") is not None else (val - inv)
            pnl_pct = (
                float(h.get("pnlPercent"))
                if h.get("pnlPercent") is not None
                else ((pnl / inv) * 100.0 if inv > 0 else 0.0)
            )
            clean_holdings.append(
                {
                    "symbol": sym,
                    "quantity": qty,
                    "currentValue": val,
                    "invested": inv,
                    "pnl": pnl,
                    "pnlPercent": pnl_pct,
                }
            )

        holdings_value = sum(h["currentValue"] for h in clean_holdings)
        if holdings_value == 0.0 and current_value is not None and len(clean_holdings) == 0:
            holdings_value = float(current_value)

        invested_total = (
            sum(h["invested"] for h in clean_holdings)
            if clean_holdings
            else float(total_invested or 0.0)
        )
        unrealized_pnl = holdings_value - invested_total
        unrealized_pnl_pct = (unrealized_pnl / invested_total) * 100.0 if invested_total > 0 else 0.0

        total_portfolio_value = (
            round(holdings_value + cash_balance, 2)
            if cash_balance is not None
            else round(holdings_value, 2)
        )

        # Empty portfolio handling without inventing metrics
        if not clean_holdings or holdings_value <= 0:
            unavailable_inputs.append("historicalVolatilityPct (no active holdings)")
            unavailable_inputs.append("maxDrawdownPct (no active holdings)")
            asset_allocation = (
                {"cashPct": 100.0, "equitiesPct": 0.0}
                if cash_balance is not None and cash_balance > 0
                else {"cashPct": None, "equitiesPct": 0.0}
            )
            return {
                "userId": user_id,
                "dataSource": data_source,
                "totalPortfolioValue": total_portfolio_value,
                "holdingsValue": round(holdings_value, 2),
                "cashBalance": round(cash_balance, 2) if cash_balance is not None else None,
                "totalInvested": round(invested_total, 2),
                "unrealizedPnl": round(unrealized_pnl, 2),
                "unrealizedPnlPercent": round(unrealized_pnl_pct, 2),
                "assetAllocation": asset_allocation,
                "sectorConcentration": [],
                "diversificationScore": 0,
                "effectivePositions": 0.0,
                "concentrationRisk": "NONE",
                "topHoldingSymbol": None,
                "topHoldingWeightPct": 0.0,
                "stockExposure": [],
                "historicalVolatilityPct": None,
                "recentVolatilityPct": None,
                "volatilityTrend": None,
                "maxDrawdownPct": None,
                "riskIndicators": [],
                "insights": ["No active equity positions yet."],
                "recommendations": ["Allocate across multiple symbols and sectors when entering positions."],
                "unavailableInputs": unavailable_inputs,
                "assumptions": assumptions,
            }

        # Asset allocation
        if cash_balance is not None and (holdings_value + cash_balance) > 0:
            denom = holdings_value + cash_balance
            asset_allocation = {
                "equitiesPct": round((holdings_value / denom) * 100.0, 2),
                "cashPct": round((cash_balance / denom) * 100.0, 2),
            }
        else:
            asset_allocation = {
                "equitiesPct": 100.0,
                "cashPct": None,
            }
            assumptions.append("Asset allocation percentages reflect equities-only breakdown because cashBalance is unavailable.")

        # Sector mapping (honest UNKNOWN for unmapped tickers)
        sector_totals: Dict[str, float] = {}
        unknown_sector_symbols: List[str] = []
        for h in clean_holdings:
            sector = KNOWN_SECTORS.get(h["symbol"])
            if sector is None:
                sector = "UNKNOWN"
                unknown_sector_symbols.append(h["symbol"])
            h["sector"] = sector
            sector_totals[sector] = sector_totals.get(sector, 0.0) + h["currentValue"]

        if unknown_sector_symbols:
            unavailable_inputs.append(
                f"sector metadata for {', '.join(sorted(set(unknown_sector_symbols)))} (labeled UNKNOWN)"
            )
        assumptions.append("Sector classifications use static FinPulse reference mappings for supported NASDAQ symbols.")

        sector_concentration = [
            {
                "sector": sec,
                "value": round(val, 2),
                "weightPct": round((val / holdings_value) * 100.0, 2),
            }
            for sec, val in sorted(sector_totals.items(), key=lambda x: x[1], reverse=True)
        ]

        # Stock exposure & diversification (HHI)
        weights = [h["currentValue"] / holdings_value for h in clean_holdings]
        hhi = sum(w ** 2 for w in weights)
        effective_positions = round(1.0 / hhi, 2) if hhi > 0 else 0.0
        diversification_score = int(round((1.0 - hhi) * 100)) if len(clean_holdings) > 1 else 15

        # Historical market series analysis (Pandas + NumPy)
        symbol_vols: Dict[str, Optional[float]] = {}
        symbol_series: Dict[str, pd.Series] = {}
        insufficient_symbols: List[str] = []

        for h in clean_holdings:
            sym = h["symbol"]
            hist = self.storage.get_market_price_history(sym, limit=250)
            if len(hist) < MIN_HISTORY_TICKS:
                insufficient_symbols.append(f"{sym} ({len(hist)}/{MIN_HISTORY_TICKS} ticks)")
                symbol_vols[sym] = None
                continue
            df_sym = pd.DataFrame(hist)
            prices = df_sym["price"].astype(float)
            rets = prices.pct_change().dropna()
            symbol_vols[sym] = float(rets.std(ddof=1) * 100.0) if len(rets) >= 2 else None
            # Align by relative tick index from end so concurrent simulated feeds align cleanly
            s = pd.Series(prices.to_numpy(dtype=float), index=range(-len(prices), 0), name=sym)
            symbol_series[sym] = s

        historical_volatility_pct: Optional[float] = None
        recent_volatility_pct: Optional[float] = None
        volatility_trend: Optional[str] = None
        max_drawdown_pct: Optional[float] = None

        if insufficient_symbols:
            unavailable_inputs.append(
                f"historicalVolatilityPct & maxDrawdownPct (insufficient market ticks for: {', '.join(insufficient_symbols)})"
            )
        else:
            aligned = pd.concat(symbol_series.values(), axis=1).dropna()
            if len(aligned) >= MIN_HISTORY_TICKS:
                qty_map = {h["symbol"]: h["quantity"] for h in clean_holdings}
                port_val_series = sum(aligned[sym] * qty_map[sym] for sym in aligned.columns)
                port_returns = port_val_series.pct_change().dropna()

                if len(port_returns) >= 4:
                    historical_volatility_pct = round(float(port_returns.std(ddof=1) * 100.0), 3)
                    half = max(3, len(port_returns) // 2)
                    early_vol = float(port_returns.iloc[:-half].std(ddof=1) * 100.0) if len(port_returns) > half + 1 else historical_volatility_pct
                    recent_vol = float(port_returns.tail(5).std(ddof=1) * 100.0)
                    recent_volatility_pct = round(recent_vol, 3)

                    if early_vol > 0 and recent_vol > early_vol * 1.5 and recent_vol >= 0.3:
                        volatility_trend = "INCREASING"
                    elif early_vol > 0 and recent_vol < early_vol * 0.7:
                        volatility_trend = "DECREASING"
                    else:
                        volatility_trend = "STABLE"

                    rolling_peak = port_val_series.cummax()
                    drawdowns = (port_val_series - rolling_peak) / rolling_peak.replace(0, np.nan)
                    max_drawdown_pct = round(float(drawdowns.min() * 100.0), 3)

                    assumptions.append(
                        f"Volatility and max drawdown are computed over {len(aligned)} aligned market ticks without annualization."
                    )
                else:
                    unavailable_inputs.append("historicalVolatilityPct & maxDrawdownPct (fewer than 4 aligned return intervals)")
            else:
                unavailable_inputs.append("historicalVolatilityPct & maxDrawdownPct (insufficient overlapping symbol history)")

        # Individual stock risk contribution (volatility-weighted when available, else exposure-weighted)
        raw_risk_weights: Dict[str, float] = {}
        all_vols_available = all(symbol_vols.get(h["symbol"]) is not None for h in clean_holdings)
        for h in clean_holdings:
            w = h["currentValue"] / holdings_value
            if all_vols_available:
                raw_risk_weights[h["symbol"]] = w * max(float(symbol_vols[h["symbol"]] or 0.0), 0.001)
            else:
                raw_risk_weights[h["symbol"]] = w
        if not all_vols_available:
            assumptions.append("Individual risk contribution falls back to capital-weight exposure where symbol return volatility is unavailable.")

        total_risk_weight = sum(raw_risk_weights.values()) or 1.0

        stock_exposure: List[Dict[str, Any]] = []
        for h in sorted(clean_holdings, key=lambda x: x["currentValue"], reverse=True):
            weight_pct = (h["currentValue"] / holdings_value) * 100.0
            acct_weight_pct = (
                (h["currentValue"] / (holdings_value + cash_balance)) * 100.0
                if cash_balance is not None and (holdings_value + cash_balance) > 0
                else None
            )
            risk_contrib_pct = (raw_risk_weights[h["symbol"]] / total_risk_weight) * 100.0
            stock_exposure.append(
                {
                    "symbol": h["symbol"],
                    "sector": h["sector"],
                    "quantity": h["quantity"],
                    "invested": round(h["invested"], 2),
                    "currentValue": round(h["currentValue"], 2),
                    "weightPct": round(weight_pct, 2),
                    "accountWeightPct": round(acct_weight_pct, 2) if acct_weight_pct is not None else None,
                    "unrealizedPnl": round(h["pnl"], 2),
                    "unrealizedPnlPercent": round(h["pnlPercent"], 2),
                    "volatilityPct": round(float(symbol_vols[h["symbol"]]), 3) if symbol_vols.get(h["symbol"]) is not None else None,
                    "riskContributionPct": round(risk_contrib_pct, 2),
                }
            )

        top_stock = stock_exposure[0]
        top_sector = sector_concentration[0]

        if top_stock["weightPct"] >= 60.0:
            concentration_risk = "HIGH"
        elif top_stock["weightPct"] >= 35.0:
            concentration_risk = "MEDIUM"
        else:
            concentration_risk = "LOW"

        # Risk indicators & actionable, risk-aware insights
        risk_indicators: List[Dict[str, str]] = []
        insights: List[str] = []
        recommendations: List[str] = []

        if top_stock["weightPct"] >= 50.0:
            risk_indicators.append(
                {
                    "code": "SINGLE_STOCK_CONCENTRATION",
                    "severity": "HIGH" if top_stock["weightPct"] >= 65.0 else "MEDIUM",
                    "message": f"{top_stock['symbol']} represents {top_stock['weightPct']:.1f}% of invested equity.",
                }
            )
            insights.append(
                f"Portfolio is heavily concentrated in one stock ({top_stock['symbol']} at {top_stock['weightPct']:.1f}%)."
            )
            recommendations.append(
                f"Consider trimming {top_stock['symbol']} below 40% or adding uncorrelated positions."
            )

        if top_sector["sector"] != "UNKNOWN" and top_sector["weightPct"] >= 60.0:
            risk_indicators.append(
                {
                    "code": "SECTOR_DOMINANCE",
                    "severity": "HIGH" if top_sector["weightPct"] >= 75.0 else "MEDIUM",
                    "message": f"{top_sector['sector']} accounts for {top_sector['weightPct']:.1f}% of holdings.",
                }
            )
            insights.append(
                f"A particular sector dominates the holdings ({top_sector['sector']} at {top_sector['weightPct']:.1f}%)."
            )
            recommendations.append(
                f"Diversify beyond {top_sector['sector']} to reduce sector-specific drawdown."
            )

        if volatility_trend == "INCREASING" and recent_volatility_pct is not None:
            risk_indicators.append(
                {
                    "code": "ELEVATED_VOLATILITY",
                    "severity": "MEDIUM",
                    "message": f"Recent volatility ({recent_volatility_pct:.2f}%) increased relative to baseline ({historical_volatility_pct:.2f}%).",
                }
            )
            insights.append(
                f"Portfolio volatility has increased (recent {recent_volatility_pct:.2f}% vs {historical_volatility_pct:.2f}% baseline)."
            )
            recommendations.append("Review position sizing and maintain an adequate cash buffer during elevated volatility.")

        top_risk_holder = max(stock_exposure, key=lambda x: x["riskContributionPct"])
        if top_risk_holder["riskContributionPct"] >= 50.0:
            risk_indicators.append(
                {
                    "code": "HIGH_RISK_CONTRIBUTOR",
                    "severity": "HIGH" if top_risk_holder["riskContributionPct"] >= 65.0 else "MEDIUM",
                    "message": f"{top_risk_holder['symbol']} drives {top_risk_holder['riskContributionPct']:.1f}% of portfolio risk.",
                }
            )
            insights.append(
                f"A holding is contributing significantly to overall risk ({top_risk_holder['symbol']} contributes {top_risk_holder['riskContributionPct']:.1f}%)."
            )

        if cash_balance is not None and total_portfolio_value > 0:
            cash_pct = (cash_balance / total_portfolio_value) * 100.0
            if cash_pct < 10.0:
                risk_indicators.append(
                    {
                        "code": "LOW_CASH_BUFFER",
                        "severity": "MEDIUM",
                        "message": f"Cash reserve is {cash_pct:.1f}% of account value.",
                    }
                )
                recommendations.append("Cash reserve is below 10%; keep liquidity available for margin/volatility.")

        if max_drawdown_pct is not None and max_drawdown_pct <= -5.0:
            risk_indicators.append(
                {
                    "code": "DRAWDOWN_ALERT",
                    "severity": "HIGH" if max_drawdown_pct <= -10.0 else "MEDIUM",
                    "message": f"Observed historical max drawdown of {max_drawdown_pct:.2f}%.",
                }
            )

        if not insights:
            insights.append(
                f"Portfolio spans {len(stock_exposure)} positions with a diversification score of {diversification_score}/100."
            )
        if not recommendations:
            recommendations.append("Maintain periodic rebalancing as market prices evolve.")

        return {
            "userId": user_id,
            "dataSource": data_source,
            "totalPortfolioValue": total_portfolio_value,
            "holdingsValue": round(holdings_value, 2),
            "cashBalance": round(cash_balance, 2) if cash_balance is not None else None,
            "totalInvested": round(invested_total, 2),
            "unrealizedPnl": round(unrealized_pnl, 2),
            "unrealizedPnlPercent": round(unrealized_pnl_pct, 2),
            "assetAllocation": asset_allocation,
            "sectorConcentration": sector_concentration,
            "diversificationScore": diversification_score,
            "effectivePositions": effective_positions,
            "concentrationRisk": concentration_risk,
            "topHoldingSymbol": top_stock["symbol"],
            "topHoldingWeightPct": top_stock["weightPct"],
            "stockExposure": stock_exposure,
            "historicalVolatilityPct": historical_volatility_pct,
            "recentVolatilityPct": recent_volatility_pct,
            "volatilityTrend": volatility_trend,
            "maxDrawdownPct": max_drawdown_pct,
            "riskIndicators": risk_indicators,
            "insights": insights,
            "recommendations": recommendations,
            "unavailableInputs": unavailable_inputs,
            "assumptions": assumptions,
        }
