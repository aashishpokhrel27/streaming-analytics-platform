import { useCallback, useEffect, useState } from 'react'
import {
  fetchByType,
  fetchThroughput,
  type ByTypeResponse,
  type ThroughputResponse,
} from '../api'
import ByTypeChart from './ByTypeChart'
import ThroughputChart from './ThroughputChart'

const POLL_INTERVAL_MS = 5000

/** Window choices and the bucket size that keeps each chart readable. */
const WINDOWS = [
  { label: 'Last 15 minutes', minutes: 15, bucketSeconds: 60 },
  { label: 'Last hour', minutes: 60, bucketSeconds: 60 },
  { label: 'Last 6 hours', minutes: 360, bucketSeconds: 300 },
] as const

export default function StatsPanel() {
  const [byType, setByType] = useState<ByTypeResponse | null>(null)
  const [throughput, setThroughput] = useState<ThroughputResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [lastUpdated, setLastUpdated] = useState<string | null>(null)
  const [autoRefresh, setAutoRefresh] = useState(true)
  const [windowIndex, setWindowIndex] = useState(1)

  const selectedWindow = WINDOWS[windowIndex]

  const load = useCallback(async () => {
    setError(null)
    try {
      const [byTypeData, throughputData] = await Promise.all([
        fetchByType(),
        fetchThroughput(selectedWindow.minutes, selectedWindow.bucketSeconds),
      ])
      setByType(byTypeData)
      setThroughput(throughputData)
      setLastUpdated(new Date().toLocaleTimeString())
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not reach the backend')
    } finally {
      setLoading(false)
    }
  }, [selectedWindow.minutes, selectedWindow.bucketSeconds])

  useEffect(() => {
    setLoading(true)
    void load()
  }, [load])

  useEffect(() => {
    if (!autoRefresh) return undefined
    const timer = window.setInterval(() => void load(), POLL_INTERVAL_MS)
    return () => window.clearInterval(timer)
  }, [autoRefresh, load])

  return (
    <div>
      <div className="filters">
        <label>
          Window
          <select
            value={windowIndex}
            onChange={(e) => setWindowIndex(Number(e.target.value))}
            aria-label="Throughput window"
          >
            {WINDOWS.map((w, i) => (
              <option key={w.minutes} value={i}>
                {w.label}
              </option>
            ))}
          </select>
        </label>
      </div>

      <label className="auto-refresh">
        <input
          type="checkbox"
          checked={autoRefresh}
          onChange={(e) => setAutoRefresh(e.target.checked)}
        />
        Auto-refresh every {POLL_INTERVAL_MS / 1000}s
      </label>

      {loading && !byType && <p className="muted">Loading charts…</p>}
      {error && <p className="error">{error}</p>}

      {!loading && !error && byType && throughput && (
        <div className="charts">
          <section>
            <h3>Events by type</h3>
            <ByTypeChart data={byType.by_type} total={byType.total} />
          </section>
          <section>
            <h3>Throughput ({selectedWindow.label.toLowerCase()})</h3>
            <ThroughputChart
              buckets={throughput.buckets}
              bucketSeconds={throughput.bucket_seconds}
            />
          </section>
        </div>
      )}

      <p className="muted">
        {lastUpdated ? `Last updated: ${lastUpdated}` : 'Not updated yet'}
        <button
          type="button"
          className="refresh-link"
          onClick={() => {
            setLoading(true)
            void load()
          }}
        >
          Refresh now
        </button>
      </p>
    </div>
  )
}
