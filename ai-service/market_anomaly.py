import hashlib
import math
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from config import Settings
from storage import RiskStorage


def _severity_from_magnitude(ratio: float, high_cutoff: float, med_cutoff: float) -> str:
    if ratio >= high_cutoff:
        return "HIGH"
    if ratio >= med_cutoff:
        return "MEDIUM"
    return "LOW"


class MarketAnomalyDetector:
    """Module B1: Detects unusual price movements, volume spikes, abnormal volatility,
    price deviations from historical averages, and multivariate market anomalies using
    Pandas, NumPy, Z-score analysis, and Isolation Forest.
    """

    def __init__(self, settings: Settings, storage: RiskStorage):
        self.settings = settings
        self.storage = storage

    def process_price_event(
        self,
        *,
        symbol: str,
        price: float,
        volume: Optional[float] = None,
        open_price: Optional[float] = None,
        high_price: Optional[float] = None,
        low_price: Optional[float] = None,
        event_id: Optional[str] = None,
        timestamp_iso: Optional[str] = None,
        event_ts: Optional[float] = None,
    ) -> Dict[str, Any]:
        sym = symbol.strip().upper()
        ts = event_ts if event_ts is not None else time.time()
        ts_iso = timestamp_iso or datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()

        if not event_id:
            digest = hashlib.sha256(f"{sym}|{ts_iso}|{price:.6f}|{volume}".encode("utf-8")).hexdigest()[:20]
            effective_event_id = f"mkt-{sym}-{digest}"
        else:
            effective_event_id = event_id

        if self.storage.is_market_event_processed(effective_event_id):
            return {
                "eventId": effective_event_id,
                "symbol": sym,
                "observedPrice": round(float(price), 2),
                "duplicate": True,
                "alerts": [],
            }

        history = self.storage.get_market_price_history(sym, limit=200)
        alerts: List[Dict[str, Any]] = []
        unavailable_inputs: List[str] = []

        if volume is None or volume <= 0:
            unavailable_inputs.append("volume (not supplied or zero in tick; volume spike checks skipped)")

        if len(history) < self.settings.market_min_baseline_ticks:
            self.storage.save_market_tick_and_alerts(
                event_id=effective_event_id,
                symbol=sym,
                price=price,
                volume=volume,
                open_price=open_price,
                high_price=high_price,
                low_price=low_price,
                event_ts=ts,
                timestamp_iso=ts_iso,
                alerts=[],
            )
            return {
                "eventId": effective_event_id,
                "symbol": sym,
                "observedPrice": round(float(price), 2),
                "baselineSamples": len(history),
                "duplicate": False,
                "alerts": [],
                "unavailableInputs": unavailable_inputs,
                "note": (
                    f"Collecting baseline ({len(history) + 1}/{self.settings.market_min_baseline_ticks} ticks) "
                    "before statistical anomaly detection activates."
                ),
            }

        df = pd.DataFrame(history)
        prices = df["price"].astype(float)
        baseline_mean = float(prices.mean())
        baseline_std = float(prices.std(ddof=1))
        prev_price = float(prices.iloc[-1])

        returns = prices.pct_change().dropna()
        step_return_pct = ((price - prev_price) / max(prev_price, 1e-6)) * 100.0
        pct_from_mean = ((price - baseline_mean) / max(baseline_mean, 1e-6)) * 100.0

        # Guard against near-zero std in flat simulated stretches
        effective_std = max(baseline_std, baseline_mean * 0.0025, 1e-4)
        price_zscore = (price - baseline_mean) / effective_std

        # 1. Unusual single-step price movement
        ret_mean = float(returns.mean()) if len(returns) >= 3 else 0.0
        ret_std = float(max(returns.std(ddof=1), 0.0025)) if len(returns) >= 3 else 0.005
        step_return_z = ((step_return_pct / 100.0) - ret_mean) / ret_std

        if (
            abs(step_return_pct) >= self.settings.market_jump_pct_threshold
            or abs(step_return_z) >= max(2.8, self.settings.market_price_zscore_threshold + 0.3)
        ):
            sev = _severity_from_magnitude(
                max(abs(step_return_pct) / self.settings.market_jump_pct_threshold, abs(step_return_z) / 3.0),
                high_cutoff=1.8,
                med_cutoff=1.0,
            )
            direction = "surge" if step_return_pct >= 0 else "drop"
            alerts.append(
                {
                    "alertId": str(uuid.uuid4()),
                    "eventId": effective_event_id,
                    "symbol": sym,
                    "anomalyType": "UNUSUAL_PRICE_MOVEMENT",
                    "observedPrice": round(float(price), 2),
                    "historicalBaseline": round(prev_price, 2),
                    "zScore": round(float(step_return_z), 2),
                    "deviationPct": round(float(step_return_pct), 2),
                    "observedVolume": float(volume) if volume is not None else None,
                    "baselineVolume": None,
                    "severity": sev,
                    "timestamp": ts_iso,
                    "explanation": (
                        f"{sym} recorded an abrupt {direction} of {step_return_pct:+.2f}% "
                        f"from ${prev_price:.2f} to ${price:.2f} (return Z-score {step_return_z:+.2f})."
                    ),
                    "metrics": {
                        "previousPrice": round(prev_price, 2),
                        "stepReturnPct": round(float(step_return_pct), 3),
                        "stepReturnZScore": round(float(step_return_z), 3),
                    },
                }
            )

        # 2. Price deviation from historical average (Z-score)
        if abs(price_zscore) >= self.settings.market_price_zscore_threshold:
            sev = _severity_from_magnitude(abs(price_zscore), high_cutoff=3.5, med_cutoff=2.5)
            alerts.append(
                {
                    "alertId": str(uuid.uuid4()),
                    "eventId": effective_event_id,
                    "symbol": sym,
                    "anomalyType": "PRICE_DEVIATION_FROM_AVERAGE",
                    "observedPrice": round(float(price), 2),
                    "historicalBaseline": round(baseline_mean, 2),
                    "zScore": round(float(price_zscore), 2),
                    "deviationPct": round(float(pct_from_mean), 2),
                    "observedVolume": float(volume) if volume is not None else None,
                    "baselineVolume": None,
                    "severity": sev,
                    "timestamp": ts_iso,
                    "explanation": (
                        f"{sym} price ${price:.2f} deviates {pct_from_mean:+.2f}% from the "
                        f"{len(prices)}-tick historical average of ${baseline_mean:.2f} "
                        f"(Z-score {price_zscore:+.2f})."
                    ),
                    "metrics": {
                        "baselineMean": round(baseline_mean, 2),
                        "baselineStd": round(baseline_std, 4),
                        "windowSize": int(len(prices)),
                    },
                }
            )

        # 3. Abnormal volatility (short-window vs baseline return volatility)
        augmented_returns = pd.concat(
            [returns, pd.Series([step_return_pct / 100.0])], ignore_index=True
        )
        baseline_vol = float(returns.std(ddof=1)) if len(returns) >= 4 else 0.0
        recent_vol = float(augmented_returns.tail(5).std(ddof=1)) if len(augmented_returns) >= 5 else 0.0
        if baseline_vol > 0 and recent_vol > 0:
            vol_ratio_volatility = recent_vol / max(baseline_vol, 1e-4)
            if (
                vol_ratio_volatility >= self.settings.market_volatility_ratio_threshold
                and recent_vol >= 0.006
            ):
                sev = _severity_from_magnitude(vol_ratio_volatility, high_cutoff=3.2, med_cutoff=2.2)
                alerts.append(
                    {
                        "alertId": str(uuid.uuid4()),
                        "eventId": effective_event_id,
                        "symbol": sym,
                        "anomalyType": "ABNORMAL_VOLATILITY",
                        "observedPrice": round(float(price), 2),
                        "historicalBaseline": round(baseline_mean, 2),
                        "zScore": round(float(vol_ratio_volatility), 2),
                        "deviationPct": round(float(recent_vol * 100.0), 2),
                        "observedVolume": float(volume) if volume is not None else None,
                        "baselineVolume": None,
                        "severity": sev,
                        "timestamp": ts_iso,
                        "explanation": (
                            f"{sym} short-window return volatility ({recent_vol * 100:.2f}%) surged "
                            f"{vol_ratio_volatility:.2f}x above its baseline volatility ({baseline_vol * 100:.2f}%)."
                        ),
                        "metrics": {
                            "recentVolatilityPct": round(recent_vol * 100.0, 3),
                            "baselineVolatilityPct": round(baseline_vol * 100.0, 3),
                            "volatilityRatio": round(vol_ratio_volatility, 3),
                        },
                    }
                )

        # 4. Sudden volume spike (only when genuine volume data exists)
        baseline_vol_mean: Optional[float] = None
        vol_ratio: Optional[float] = None
        if volume is not None and volume > 0 and "volume" in df.columns:
            valid_vols = df["volume"].dropna().astype(float)
            valid_vols = valid_vols[valid_vols > 0]
            if len(valid_vols) >= self.settings.market_min_baseline_ticks:
                baseline_vol_mean = float(valid_vols.mean())
                vol_std = float(max(valid_vols.std(ddof=1), baseline_vol_mean * 0.15, 1.0))
                vol_zscore = (float(volume) - baseline_vol_mean) / vol_std
                vol_ratio = float(volume) / max(baseline_vol_mean, 1.0)
                if vol_zscore >= self.settings.market_volume_zscore_threshold or vol_ratio >= 3.0:
                    sev = _severity_from_magnitude(vol_zscore, high_cutoff=4.0, med_cutoff=2.5)
                    alerts.append(
                        {
                            "alertId": str(uuid.uuid4()),
                            "eventId": effective_event_id,
                            "symbol": sym,
                            "anomalyType": "SUDDEN_VOLUME_SPIKE",
                            "observedPrice": round(float(price), 2),
                            "historicalBaseline": round(baseline_mean, 2),
                            "zScore": round(float(vol_zscore), 2),
                            "deviationPct": round(float((vol_ratio - 1.0) * 100.0), 2),
                            "observedVolume": float(volume),
                            "baselineVolume": round(baseline_vol_mean, 2),
                            "severity": sev,
                            "timestamp": ts_iso,
                            "explanation": (
                                f"{sym} volume {int(volume):,} is {vol_ratio:.2f}x the historical mean "
                                f"of {baseline_vol_mean:,.0f} (Z-score {vol_zscore:+.2f})."
                            ),
                            "metrics": {
                                "observedVolume": float(volume),
                                "baselineVolumeMean": round(baseline_vol_mean, 2),
                                "volumeZScore": round(float(vol_zscore), 3),
                                "volumeRatio": round(float(vol_ratio), 3),
                            },
                        }
                    )
            else:
                unavailable_inputs.append("historical volume baseline (fewer than minimum ticks with positive volume)")

        # 5. Isolation Forest multivariate unusual market behaviour
        if len(df) >= 12:
            if_alert = self._run_isolation_forest_check(
                sym=sym,
                event_id=effective_event_id,
                df=df,
                price=price,
                baseline_mean=baseline_mean,
                step_return_pct=step_return_pct,
                recent_vol=recent_vol,
                volume=volume,
                baseline_vol_mean=baseline_vol_mean,
                ts_iso=ts_iso,
                already_flagged=len(alerts) > 0,
            )
            if if_alert is not None:
                alerts.append(if_alert)

        self.storage.save_market_tick_and_alerts(
            event_id=effective_event_id,
            symbol=sym,
            price=price,
            volume=volume,
            open_price=open_price,
            high_price=high_price,
            low_price=low_price,
            event_ts=ts,
            timestamp_iso=ts_iso,
            alerts=alerts,
        )

        return {
            "eventId": effective_event_id,
            "symbol": sym,
            "observedPrice": round(float(price), 2),
            "historicalBaseline": round(baseline_mean, 2),
            "priceZScore": round(float(price_zscore), 2),
            "stepReturnPct": round(float(step_return_pct), 2),
            "baselineSamples": len(history),
            "duplicate": False,
            "alerts": alerts,
            "unavailableInputs": unavailable_inputs,
        }

    def _run_isolation_forest_check(
        self,
        *,
        sym: str,
        event_id: str,
        df: pd.DataFrame,
        price: float,
        baseline_mean: float,
        step_return_pct: float,
        recent_vol: float,
        volume: Optional[float],
        baseline_vol_mean: Optional[float],
        ts_iso: str,
        already_flagged: bool,
    ) -> Optional[Dict[str, Any]]:
        work = df.copy()
        work["pct_from_mean"] = ((work["price"] - baseline_mean) / max(baseline_mean, 1e-6)) * 100.0
        work["step_ret"] = work["price"].pct_change().fillna(0.0) * 100.0
        work["roll_vol"] = work["step_ret"].rolling(window=5, min_periods=2).std().fillna(0.0)

        feature_cols = ["pct_from_mean", "step_ret", "roll_vol"]
        has_vol_feat = (
            volume is not None
            and volume > 0
            and baseline_vol_mean is not None
            and baseline_vol_mean > 0
            and work["volume"].notna().all()
        )
        if has_vol_feat:
            work["vol_ratio"] = work["volume"].astype(float) / max(baseline_vol_mean, 1.0)
            feature_cols.append("vol_ratio")

        X_train = work[feature_cols].to_numpy(dtype=float)
        model = IsolationForest(n_estimators=100, contamination=0.05, random_state=42)
        model.fit(X_train)

        current_vec = [
            ((price - baseline_mean) / max(baseline_mean, 1e-6)) * 100.0,
            step_return_pct,
            recent_vol * 100.0,
        ]
        if has_vol_feat and volume is not None and baseline_vol_mean is not None:
            current_vec.append(float(volume) / max(baseline_vol_mean, 1.0))

        X_curr = np.array([current_vec], dtype=float)
        pred = int(model.predict(X_curr)[0])
        decision = float(model.decision_function(X_curr)[0])

        # Only emit standalone UNUSUAL_MARKET_BEHAVIOUR when Isolation Forest is strongly anomalous
        # and rules haven't already captured it (or decision score is strongly negative).
        if pred == -1 and (not already_flagged or decision < -0.08):
            sev = "HIGH" if decision < -0.10 else "MEDIUM"
            return {
                "alertId": str(uuid.uuid4()),
                "eventId": event_id,
                "symbol": sym,
                "anomalyType": "UNUSUAL_MARKET_BEHAVIOUR",
                "observedPrice": round(float(price), 2),
                "historicalBaseline": round(baseline_mean, 2),
                "zScore": round(float(-decision * 10.0), 2),
                "deviationPct": round(float(current_vec[0]), 2),
                "observedVolume": float(volume) if volume is not None else None,
                "baselineVolume": round(baseline_vol_mean, 2) if baseline_vol_mean is not None else None,
                "severity": sev,
                "timestamp": ts_iso,
                "explanation": (
                    f"Isolation Forest detected multivariate market anomaly for {sym} at ${price:.2f} "
                    f"(decision score {decision:.3f} across {', '.join(feature_cols)})."
                ),
                "metrics": {
                    "isolationForestDecision": round(decision, 4),
                    "featuresEvaluated": feature_cols,
                },
            }
        return None

    def get_symbol_summary(self, symbol: str) -> Dict[str, Any]:
        sym = symbol.strip().upper()
        history = self.storage.get_market_price_history(sym, limit=200)
        alerts = self.storage.list_market_alerts(symbol=sym, limit=25)
        if not history:
            return {
                "symbol": sym,
                "sampleCount": 0,
                "latestPrice": None,
                "historicalMean": None,
                "historicalStd": None,
                "rollingVolatilityPct": None,
                "unavailableInputs": ["No market price ticks recorded yet for this symbol."],
                "recentAlerts": alerts,
            }

        df = pd.DataFrame(history)
        prices = df["price"].astype(float)
        returns = prices.pct_change().dropna()
        vol_pct = float(returns.std(ddof=1) * 100.0) if len(returns) >= 2 else None
        unavailable = []
        if df["volume"].isna().all() or (df["volume"].fillna(0) <= 0).all():
            unavailable.append("volume (not emitted by market price feed)")
        if vol_pct is None:
            unavailable.append("rollingVolatilityPct (requires at least 3 ticks)")

        return {
            "symbol": sym,
            "sampleCount": int(len(prices)),
            "latestPrice": round(float(prices.iloc[-1]), 2),
            "historicalMean": round(float(prices.mean()), 2),
            "historicalStd": round(float(prices.std(ddof=1)), 4) if len(prices) >= 2 else None,
            "rollingVolatilityPct": round(vol_pct, 3) if vol_pct is not None else None,
            "unavailableInputs": unavailable,
            "recentAlerts": alerts,
        }
