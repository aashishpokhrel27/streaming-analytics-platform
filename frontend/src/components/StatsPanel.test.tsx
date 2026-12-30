import { act } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import StatsPanel from './StatsPanel'
import type { ByTypeResponse, ThroughputResponse } from '../api'

const byType: ByTypeResponse = {
  total: 5,
  by_type: [
    { event_type: 'page_view', count: 3 },
    { event_type: 'click', count: 2 },
  ],
}

const throughput: ThroughputResponse = {
  window_minutes: 60,
  bucket_seconds: 60,
  start: '2026-12-20T09:00:00Z',
  end: '2026-12-20T10:00:00Z',
  buckets: [
    { bucket_start: '2026-12-20T09:00:00Z', count: 1 },
    { bucket_start: '2026-12-20T09:01:00Z', count: 4 },
    { bucket_start: '2026-12-20T09:02:00Z', count: 0 },
  ],
}

const emptyByType: ByTypeResponse = { total: 0, by_type: [] }
const emptyThroughput: ThroughputResponse = { ...throughput, buckets: [] }

function mockFetch(byTypeBody: ByTypeResponse, throughputBody: ThroughputResponse) {
  return vi.fn((url: string) => {
    const body = url.includes('/stats/by-type') ? byTypeBody : throughputBody
    return Promise.resolve({ ok: true, json: () => Promise.resolve(body) })
  })
}

/** Flush the fetch promise chain and the React state updates it triggers. */
async function flush() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0)
  })
}

describe('StatsPanel', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('renders both charts with the fetched data', async () => {
    const fetchMock = mockFetch(byType, throughput)
    vi.stubGlobal('fetch', fetchMock)
    render(<StatsPanel />)
    await flush()

    expect(screen.getByText('Events by type')).toBeInTheDocument()
    expect(screen.getByText('page_view')).toBeInTheDocument()
    expect(screen.getByText('click')).toBeInTheDocument()
    expect(screen.getByText('Total events: 5')).toBeInTheDocument()
    expect(screen.getByText(/Throughput/)).toBeInTheDocument()
    expect(screen.getByText('Peak: 4 events in one bucket')).toBeInTheDocument()
    expect(screen.getByText(/Last updated:/)).toBeInTheDocument()
    // Both endpoints are fetched.
    expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/stats/by-type'))
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/stats/throughput?window_minutes=60&bucket_seconds=60'),
    )
  })

  it('shows empty states when there are no events', async () => {
    vi.stubGlobal('fetch', mockFetch(emptyByType, emptyThroughput))
    render(<StatsPanel />)
    await flush()

    expect(screen.getByText('No events stored yet.')).toBeInTheDocument()
    expect(screen.getByText('No buckets in this window.')).toBeInTheDocument()
  })

  it('shows an error when the backend fails', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({ ok: false, status: 500 }),
    )
    render(<StatsPanel />)
    await flush()

    expect(screen.getByText('Backend responded with 500')).toBeInTheDocument()
  })

  it('refetches throughput with a new window when the selector changes', async () => {
    const fetchMock = mockFetch(byType, throughput)
    vi.stubGlobal('fetch', fetchMock)
    render(<StatsPanel />)
    await flush()

    fireEvent.change(screen.getByLabelText('Throughput window'), {
      target: { value: '2' },
    })
    await flush()

    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/stats/throughput?window_minutes=360&bucket_seconds=300'),
    )
  })

  it('polls every 5 seconds while auto-refresh is on, and stops when off', async () => {
    const fetchMock = mockFetch(byType, throughput)
    vi.stubGlobal('fetch', fetchMock)
    render(<StatsPanel />)
    await flush()
    const callsAfterLoad = fetchMock.mock.calls.length

    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000)
    })
    expect(fetchMock.mock.calls.length).toBeGreaterThan(callsAfterLoad)

    fireEvent.click(screen.getByLabelText(/Auto-refresh/))
    const callsAfterOff = fetchMock.mock.calls.length
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15000)
    })
    expect(fetchMock.mock.calls.length).toBe(callsAfterOff)
  })
})
