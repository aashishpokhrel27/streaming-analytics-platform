import { useCallback, useEffect, useState } from 'react'

const API_URL = import.meta.env.VITE_API_URL ?? 'http://localhost:8000'

type BackendStatus = 'loading' | 'online' | 'offline'

interface HealthResponse {
  status: string
  service: string
  environment: string
}

export default function App() {
  const [backendStatus, setBackendStatus] = useState<BackendStatus>('loading')
  const [health, setHealth] = useState<HealthResponse | null>(null)
  const [lastChecked, setLastChecked] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const checkHealth = useCallback(async () => {
    setBackendStatus('loading')
    setError(null)
    try {
      const response = await fetch(`${API_URL}/health`)
      if (!response.ok) {
        throw new Error(`Backend responded with ${response.status}`)
      }
      const data: HealthResponse = await response.json()
      setHealth(data)
      setBackendStatus('online')
    } catch (err) {
      setHealth(null)
      setBackendStatus('offline')
      setError(err instanceof Error ? err.message : 'Could not reach the backend')
    } finally {
      setLastChecked(new Date().toLocaleTimeString())
    }
  }, [])

  useEffect(() => {
    void checkHealth()
  }, [checkHealth])

  return (
    <div className="app">
      <header className="header">
        <h1>Streaming Analytics</h1>
        <p>Real-time event ingestion, processing, and storage</p>
      </header>

      <main className="grid">
        <section className="card">
          <h2>Backend status</h2>
          <p className={`status status-${backendStatus}`}>
            {backendStatus === 'loading' && 'Checking…'}
            {backendStatus === 'online' && 'Online'}
            {backendStatus === 'offline' && 'Offline'}
          </p>
          {health && (
            <dl>
              <dt>Service</dt>
              <dd>{health.service}</dd>
              <dt>Environment</dt>
              <dd>{health.environment}</dd>
              <dt>API</dt>
              <dd>{API_URL}</dd>
            </dl>
          )}
          {error && <p className="error">{error}</p>}
          {lastChecked && <p className="muted">Last checked: {lastChecked}</p>}
          <button type="button" onClick={() => void checkHealth()}>
            Refresh
          </button>
        </section>

        <section className="card">
          <h2>Live events</h2>
          <p className="muted">
            No events yet. The live feed lands in Milestone 3, once the event
            query API is in place.
          </p>
        </section>

        <section className="card">
          <h2>Throughput</h2>
          <p className="muted">
            Charts land in Milestone 4, once aggregations are computed from
            stored events.
          </p>
        </section>
      </main>
    </div>
  )
}
