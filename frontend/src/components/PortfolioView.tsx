import { useEffect, useState } from 'react';
import { AlertTriangle, Info, RefreshCw, Sparkles, TrendingUp } from 'lucide-react';
import { api } from '../services/api';
import type { Portfolio, PortfolioInsights, StockPrice } from '../types/trading';

interface PortfolioViewProps {
  token: string;
  portfolio: Portfolio | null;
  stockMap: Record<string, StockPrice>;
  cashBalance: number;
  loading: boolean;
  onRefresh: () => void;
  onTradeSymbol: (symbol: string) => void;
}

const fmtCurrency = (val: number) =>
  new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(val);

export function PortfolioView({
  token,
  portfolio,
  stockMap,
  cashBalance,
  loading,
  onRefresh,
  onTradeSymbol,
}: PortfolioViewProps) {
  const [insights, setInsights] = useState<PortfolioInsights | null>(null);
  const holdings = portfolio?.holdings ?? [];

  const liveHoldings = holdings.map((h) => {
    const livePrice = stockMap[h.symbol]?.price ?? h.currentPrice;
    const currentValue = livePrice * h.quantity;
    const pnl = currentValue - h.invested;
    const pnlPercent = h.invested > 0 ? (pnl / h.invested) * 100 : 0;
    return {
      ...h,
      livePrice,
      liveValue: currentValue,
      livePnl: pnl,
      livePnlPercent: pnlPercent,
    };
  });

  const totalInvested = liveHoldings.reduce((acc, h) => acc + h.invested, 0);
  const holdingsValue = liveHoldings.reduce((acc, h) => acc + h.liveValue, 0);
  const totalPnl = holdingsValue - totalInvested;
  const totalPnlPct = totalInvested > 0 ? (totalPnl / totalInvested) * 100 : 0;
  const netEquity = cashBalance + holdingsValue;
  const isProfit = totalPnl >= 0;

  useEffect(() => {
    let cancelled = false;
    api
      .getPortfolioInsights(
        {
          cashBalance,
          totalInvested,
          currentValue: holdingsValue,
          holdings: liveHoldings.map((h) => ({
            symbol: h.symbol,
            quantity: h.quantity,
            currentValue: h.liveValue,
            invested: h.invested,
            pnlPercent: h.livePnlPercent,
          })),
        },
        token
      )
      .then((res) => {
        if (!cancelled) setInsights(res);
      })
      .catch(() => {
        if (!cancelled) setInsights(null);
      });

    return () => {
      cancelled = true;
    };
  }, [cashBalance, totalInvested, holdingsValue, holdings.length, token]);

  const exposureBySymbol = new Map(
    (insights?.stockExposure ?? []).map((item) => [item.symbol, item])
  );

  return (
    <div>
      <div className="kpi-strip">
        <div className="kpi-card">
          <div className="kpi-label">Net Account Equity</div>
          <div className="kpi-value mono">{fmtCurrency(netEquity)}</div>
          <div className="kpi-sub mono">
            {insights?.assetAllocation
              ? `${insights.assetAllocation.equitiesPct.toFixed(1)}% Equities / ${
                  insights.assetAllocation.cashPct !== null
                    ? `${insights.assetAllocation.cashPct.toFixed(1)}% Cash`
                    : 'Cash N/A'
                }`
              : 'Cash + Market Value'}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Holdings Market Value</div>
          <div className="kpi-value mono">{fmtCurrency(holdingsValue)}</div>
          <div className="kpi-sub mono">Cost basis {fmtCurrency(totalInvested)}</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Unrealized P&amp;L</div>
          <div className={`kpi-value mono ${isProfit ? 'pos' : 'neg'}`}>
            {isProfit ? '+' : ''}
            {fmtCurrency(totalPnl)}
          </div>
          <div className={`kpi-sub mono ${isProfit ? 'pos' : 'neg'}`}>
            {isProfit ? '+' : ''}
            {totalPnlPct.toFixed(2)}% overall return
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Volatility &amp; Max Drawdown</div>
          <div className="kpi-value mono" style={{ fontSize: '1.2rem' }}>
            {insights?.historicalVolatilityPct !== null &&
            insights?.historicalVolatilityPct !== undefined
              ? `${insights.historicalVolatilityPct.toFixed(2)}%`
              : 'Unavailable'}
          </div>
          <div className="kpi-sub mono">
            Max DD:{' '}
            {insights?.maxDrawdownPct !== null && insights?.maxDrawdownPct !== undefined
              ? `${insights.maxDrawdownPct.toFixed(2)}%`
              : 'Insufficient history'}
            {insights?.volatilityTrend ? ` • ${insights.volatilityTrend}` : ''}
          </div>
        </div>
      </div>

      {insights && (
        <section className="ai-insights-panel">
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
            <span className="panel-title">
              <Sparkles size={15} style={{ color: 'var(--accent)' }} />
              Portfolio Intelligence (Module B2)
            </span>
            <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
              {insights.effectivePositions !== undefined && (
                <span className="mono" style={{ fontSize: '0.74rem', color: 'var(--text-secondary)' }}>
                  Effective Positions: {insights.effectivePositions}
                </span>
              )}
              <span
                className={`status-pill mono ${
                  insights.concentrationRisk === 'HIGH'
                    ? 'status-failed'
                    : insights.concentrationRisk === 'MEDIUM'
                      ? 'status-pending'
                      : 'status-executed'
                }`}
              >
                CONCENTRATION: {insights.concentrationRisk}
              </span>
            </div>
          </div>

          <div className="ai-insights-grid">
            <div>
              <div className="kpi-label">Diversification &amp; Sectors</div>
              <div className="kpi-value mono" style={{ fontSize: '1.35rem', marginTop: 4 }}>
                {insights.diversificationScore} / 100
              </div>
              {insights.topHoldingSymbol && (
                <div className="kpi-sub mono">
                  Top: {insights.topHoldingSymbol} ({insights.topHoldingWeightPct}%)
                </div>
              )}
              {insights.sectorConcentration && insights.sectorConcentration.length > 0 && (
                <div style={{ marginTop: 10, display: 'flex', flexDirection: 'column', gap: 4 }}>
                  {insights.sectorConcentration.map((s) => (
                    <div
                      key={s.sector}
                      className="mono"
                      style={{
                        display: 'flex',
                        justifyContent: 'space-between',
                        fontSize: '0.74rem',
                        color: 'var(--text-secondary)',
                      }}
                    >
                      <span>{s.sector}</span>
                      <span>{s.weightPct.toFixed(1)}%</span>
                    </div>
                  ))}
                </div>
              )}
            </div>

            <div>
              <div className="kpi-label" style={{ marginBottom: 6 }}>
                Risk Indicators &amp; Insights
              </div>
              {insights.riskIndicators && insights.riskIndicators.length > 0 && (
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginBottom: 8 }}>
                  {insights.riskIndicators.map((ind) => (
                    <span
                      key={ind.code}
                      className={`status-pill mono ${
                        ind.severity === 'HIGH'
                          ? 'status-failed'
                          : ind.severity === 'MEDIUM'
                            ? 'status-pending'
                            : 'status-executed'
                      }`}
                      title={ind.message}
                    >
                      <AlertTriangle size={11} style={{ marginRight: 4 }} />
                      {ind.code}
                    </span>
                  ))}
                </div>
              )}
              <ul className="ai-risk-flags">
                {insights.insights.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>

            <div>
              <div className="kpi-label" style={{ marginBottom: 6 }}>
                Recommendations &amp; Data Notes
              </div>
              <ul className="ai-risk-flags">
                {insights.recommendations.map((rec) => (
                  <li key={rec}>{rec}</li>
                ))}
              </ul>
              {insights.unavailableInputs && insights.unavailableInputs.length > 0 && (
                <div
                  style={{
                    marginTop: 10,
                    padding: '7px 10px',
                    borderRadius: 8,
                    background: 'var(--bg-canvas)',
                    border: '1px solid var(--border-subtle)',
                    fontSize: '0.72rem',
                    color: 'var(--text-muted)',
                  }}
                >
                  <div style={{ display: 'flex', alignItems: 'center', gap: 5, color: 'var(--amber)', marginBottom: 3 }}>
                    <Info size={12} />
                    Unavailable Inputs (Not Invented)
                  </div>
                  {insights.unavailableInputs.join(' • ')}
                </div>
              )}
            </div>
          </div>
        </section>
      )}

      <section className="panel">
        <div className="panel-header">
          <span className="panel-title">
            <TrendingUp size={15} />
            Current Positions (Exposure &amp; Risk Contribution)
          </span>
          <button type="button" className="btn-trade-inline" onClick={onRefresh} disabled={loading}>
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
              <RefreshCw size={13} />
              {loading ? 'Refreshing...' : 'Sync Portfolio'}
            </span>
          </button>
        </div>

        {liveHoldings.length === 0 ? (
          <div className="empty-state">
            You do not hold any positions yet. Switch to the Terminal tab to place your first BUY
            order.
          </div>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Sector</th>
                  <th className="num-col">Shares</th>
                  <th className="num-col">Avg Buy</th>
                  <th className="num-col">Live Price</th>
                  <th className="num-col">Market Value</th>
                  <th className="num-col">Weight</th>
                  <th className="num-col">Risk Share</th>
                  <th className="num-col">Unrealized P&amp;L</th>
                  <th className="num-col">Action</th>
                </tr>
              </thead>
              <tbody>
                {liveHoldings.map((h) => {
                  const rowUp = h.livePnl >= 0;
                  const exp = exposureBySymbol.get(h.symbol);
                  return (
                    <tr key={h.symbol}>
                      <td>
                        <strong>{h.symbol}</strong>
                      </td>
                      <td style={{ fontSize: '0.78rem', color: 'var(--text-secondary)' }}>
                        {exp?.sector ?? '—'}
                      </td>
                      <td className="num-col mono">{h.quantity}</td>
                      <td className="num-col mono">{fmtCurrency(h.averageBuyPrice)}</td>
                      <td className="num-col mono">{fmtCurrency(h.livePrice)}</td>
                      <td className="num-col mono">{fmtCurrency(h.liveValue)}</td>
                      <td className="num-col mono">
                        {exp ? `${exp.weightPct.toFixed(1)}%` : '—'}
                      </td>
                      <td className="num-col mono">
                        {exp ? `${exp.riskContributionPct.toFixed(1)}%` : '—'}
                      </td>
                      <td className={`num-col mono ${rowUp ? 'pos' : 'neg'}`}>
                        {rowUp ? '+' : ''}
                        {fmtCurrency(h.livePnl)} ({rowUp ? '+' : ''}
                        {h.livePnlPercent.toFixed(2)}%)
                      </td>
                      <td className="num-col">
                        <button
                          type="button"
                          className="btn-trade-inline"
                          onClick={() => onTradeSymbol(h.symbol)}
                        >
                          Trade
                        </button>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
