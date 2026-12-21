/** Horizontal bar chart of event counts by type (plain SVG, no chart lib). */

import type { ByTypeCount } from '../api'

export default function ByTypeChart({ data, total }: { data: ByTypeCount[]; total: number }) {
  if (data.length === 0) {
    return <p className="muted">No events stored yet.</p>
  }

  const max = Math.max(...data.map((d) => d.count))
  return (
    <div className="chart" role="img" aria-label={`Events by type, ${total} total`}>
      {data.map((d) => (
        <div className="bar-row" key={d.event_type}>
          <span className="bar-label">{d.event_type}</span>
          <div className="bar-track">
            <div
              className="bar-fill"
              style={{ width: `${(d.count / max) * 100}%` }}
              title={`${d.count} events (${((d.count / total) * 100).toFixed(1)}%)`}
            />
          </div>
          <span className="bar-value">{d.count}</span>
        </div>
      ))}
      <p className="muted">Total events: {total}</p>
    </div>
  )
}
