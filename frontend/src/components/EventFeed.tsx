import { useCallback, useEffect, useState } from 'react'
import { fetchEvents, type Event } from '../api'

const PAGE_SIZE = 10
const POLL_INTERVAL_MS = 5000

function formatTimestamp(value: string | null): string {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString()
}

function formatPayload(payload: Record<string, unknown> | null): string {
  if (payload === null) return '—'
  return JSON.stringify(payload)
}

export default function EventFeed() {
  const [events, setEvents] = useState<Event[]>([])
  const [total, setTotal] = useState(0)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [lastUpdated, setLastUpdated] = useState<string | null>(null)
  const [autoRefresh, setAutoRefresh] = useState(true)

  // Draft filter values (what the user typed) vs applied values (what the
  // query actually uses), so typing does not refetch on every keystroke.
  const [eventTypeInput, setEventTypeInput] = useState('')
  const [sourceInput, setSourceInput] = useState('')
  const [eventType, setEventType] = useState('')
  const [source, setSource] = useState('')
  const [offset, setOffset] = useState(0)

  const load = useCallback(async () => {
    setError(null)
    try {
      const data = await fetchEvents({
        eventType: eventType || undefined,
        source: source || undefined,
        limit: PAGE_SIZE,
        offset,
      })
      setEvents(data.events)
      setTotal(data.total)
      setLastUpdated(new Date().toLocaleTimeString())
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not reach the backend')
    } finally {
      setLoading(false)
    }
  }, [eventType, source, offset])

  useEffect(() => {
    setLoading(true)
    void load()
  }, [load])

  useEffect(() => {
    if (!autoRefresh) return undefined
    const timer = window.setInterval(() => void load(), POLL_INTERVAL_MS)
    return () => window.clearInterval(timer)
  }, [autoRefresh, load])

  const applyFilters = (e: React.FormEvent) => {
    e.preventDefault()
    setEventType(eventTypeInput.trim())
    setSource(sourceInput.trim())
    setOffset(0)
  }

  const clearFilters = () => {
    setEventTypeInput('')
    setSourceInput('')
    setEventType('')
    setSource('')
    setOffset(0)
  }

  const pageStart = total === 0 ? 0 : offset + 1
  const pageEnd = Math.min(offset + PAGE_SIZE, total)
  const hasPrevious = offset > 0
  const hasNext = offset + PAGE_SIZE < total

  return (
    <div>
      <form className="filters" onSubmit={applyFilters}>
        <label>
          Event type
          <input
            type="text"
            value={eventTypeInput}
            onChange={(e) => setEventTypeInput(e.target.value)}
            placeholder="page_view"
            aria-label="Filter by event type"
          />
        </label>
        <label>
          Source
          <input
            type="text"
            value={sourceInput}
            onChange={(e) => setSourceInput(e.target.value)}
            placeholder="web"
            aria-label="Filter by source"
          />
        </label>
        <button type="submit">Apply filters</button>
        <button type="button" onClick={clearFilters}>
          Clear
        </button>
      </form>

      <label className="auto-refresh">
        <input
          type="checkbox"
          checked={autoRefresh}
          onChange={(e) => setAutoRefresh(e.target.checked)}
        />
        Auto-refresh every {POLL_INTERVAL_MS / 1000}s
      </label>

      {loading && events.length === 0 && <p className="muted">Loading events…</p>}
      {error && <p className="error">{error}</p>}

      {!loading && !error && events.length === 0 && (
        <p className="muted">
          No events match yet. Send one with{' '}
          <code>POST /events</code> and it will show up here.
        </p>
      )}

      {events.length > 0 && (
        <>
          <table className="events-table">
            <thead>
              <tr>
                <th>Received</th>
                <th>Event type</th>
                <th>Source</th>
                <th>Schema</th>
                <th>Payload</th>
              </tr>
            </thead>
            <tbody>
              {events.map((event) => (
                <tr key={event.id}>
                  <td>{formatTimestamp(event.received_at)}</td>
                  <td>{event.event_type}</td>
                  <td>{event.source}</td>
                  <td>v{event.schema_version}</td>
                  <td>
                    <code>{formatPayload(event.payload)}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>

          <div className="pagination">
            <span className="muted">
              Showing {pageStart}–{pageEnd} of {total}
            </span>
            <span>
              <button
                type="button"
                disabled={!hasPrevious}
                onClick={() => setOffset(offset - PAGE_SIZE)}
              >
                Previous
              </button>{' '}
              <button
                type="button"
                disabled={!hasNext}
                onClick={() => setOffset(offset + PAGE_SIZE)}
              >
                Next
              </button>
            </span>
          </div>
        </>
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
