import { AlertTriangle, RefreshCw } from 'lucide-react';
import type { MarketAnomalyAlert } from '../types/trading';

interface MarketAnomaliesPanelProps {
  alerts: MarketAnomalyAlert[];
  selectedSymbol: string;
  onRefresh: () => void;
}

export function MarketAnomaliesPanel({
  alerts,
  selectedSymbol,
  onRefresh,
}: MarketAnomaliesPanelProps) {
  return (
    <section className="panel" style={{ marginTop: 16 }}>
      <div className="panel-header">
        <span className="panel-title">
          <AlertTriangle size={15} style={{ color: 'var(--amber)' }} />
          Market Anomaly Alerts ({alerts.length}) — Module B1
        </span>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span className="mono" style={{ fontSize: '0.72rem', color: 'var(--text-muted)' }}>
            Focus: {selectedSymbol}
          </span>
          <button type="button" className="btn-trade-inline" onClick={onRefresh}>
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5 }}>
              <RefreshCw size={12} />
              Refresh
            </span>
          </button>
        </div>
      </div>

      {alerts.length === 0 ? (
        <div className="empty-state" style={{ padding: '22px 16px' }}>
          No market anomalies detected yet. Price ticks from Kafka are continuously analyzed using
          Pandas, Z-score, volatility tracking, and Isolation Forest.
        </div>
      ) : (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Symbol</th>
                <th>Anomaly Type</th>
                <th className="num-col">Observed</th>
                <th className="num-col">Baseline</th>
                <th>Severity</th>
                <th>Explanation</th>
              </tr>
            </thead>
            <tbody>
              {alerts.map((a) => {
                const sevClass =
                  a.severity === 'HIGH'
                    ? 'status-failed'
                    : a.severity === 'MEDIUM'
                      ? 'status-pending'
                      : 'status-executed';

                return (
                  <tr key={a.alertId}>
                    <td className="mono" style={{ fontSize: '0.74rem', color: 'var(--text-secondary)' }}>
                      {new Date(a.timestamp).toLocaleTimeString()}
                    </td>
                    <td>
                      <strong>{a.symbol}</strong>
                    </td>
                    <td className="mono" style={{ fontSize: '0.74rem' }}>
                      {a.anomalyType}
                    </td>
                    <td className="num-col mono">${a.observedPrice.toFixed(2)}</td>
                    <td className="num-col mono">${a.historicalBaseline.toFixed(2)}</td>
                    <td>
                      <span className={`status-pill mono ${sevClass}`}>{a.severity}</span>
                    </td>
                    <td style={{ fontSize: '0.78rem', color: 'var(--text-secondary)' }}>
                      {a.explanation}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
