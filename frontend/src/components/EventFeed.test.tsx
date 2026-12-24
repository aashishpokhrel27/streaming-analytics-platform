import { act } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import EventFeed from './EventFeed'
import type { EventsResponse } from '../api'

const pageOne: EventsResponse = {
  events: [
    {
      id: 1,
      event_type: 'page_view',
      source: 'web',
      payload: { page: '/pricing' },
      schema_version: 1,
      received_at: '2026-12-19T09:00:00Z',
    },
    {
      id: 2,
      event_type: 'purchase',
      source: 'mobile',
      payload: { amount: 49 },
      schema_version: 1,
      received_at: '2026-12-19T09:01:00Z',
    },
  ],
  total: 12,
  limit: 10,
  offset: 0,
}

const emptyPage: EventsResponse = { events: [], total: 0, limit: 10, offset: 0 }

function mockFetchOnce(response: EventsResponse) {
  return vi.fn().mockResolvedValue({
    ok: true,
    json: () => Promise.resolve(response),
  })
}

/** Flush the fetch promise chain and the React state updates it triggers. */
async function flush() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0)
  })
}

describe('EventFeed', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('renders events returned by the API', async () => {
    const fetchMock = mockFetchOnce(pageOne)
    vi.stubGlobal('fetch', fetchMock)
    render(<EventFeed />)
    await flush()

    expect(screen.getByText('page_view')).toBeInTheDocument()
    expect(screen.getByText('purchase')).toBeInTheDocument()
    expect(screen.getByText('{"page":"/pricing"}')).toBeInTheDocument()
    expect(screen.getAllByText('v1')).toHaveLength(2)
    expect(screen.getByText('Showing 1–10 of 12')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/events?limit=10&offset=0'),
    )
  })

  it('shows the empty state when there are no events', async () => {
    vi.stubGlobal('fetch', mockFetchOnce(emptyPage))
    render(<EventFeed />)
    await flush()

    expect(screen.getByText(/No events match yet/)).toBeInTheDocument()
  })

  it('shows an error when the backend is unreachable', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('Network down')))
    render(<EventFeed />)
    await flush()

    expect(screen.getByText('Network down')).toBeInTheDocument()
  })

  it('applies the event-type filter and resets to the first page', async () => {
    const fetchMock = mockFetchOnce(pageOne)
    vi.stubGlobal('fetch', fetchMock)
    render(<EventFeed />)
    await flush()
    expect(screen.getByText('page_view')).toBeInTheDocument()

    fireEvent.change(screen.getByLabelText('Filter by event type'), {
      target: { value: 'purchase' },
    })
    fireEvent.click(screen.getByText('Apply filters'))
    await flush()

    expect(fetchMock).toHaveBeenLastCalledWith(
      expect.stringContaining('event_type=purchase'),
    )
    expect(fetchMock).toHaveBeenLastCalledWith(expect.stringContaining('offset=0'))
  })

  it('pages forward with the Next button', async () => {
    const fetchMock = mockFetchOnce(pageOne)
    vi.stubGlobal('fetch', fetchMock)
    render(<EventFeed />)
    await flush()
    expect(screen.getByText('page_view')).toBeInTheDocument()

    fireEvent.click(screen.getByText('Next'))
    await flush()

    expect(fetchMock).toHaveBeenLastCalledWith(expect.stringContaining('offset=10'))
  })

  it('polls every 5s while auto-refresh is on and stops when it is off', async () => {
    const fetchMock = mockFetchOnce(pageOne)
    vi.stubGlobal('fetch', fetchMock)
    render(<EventFeed />)
    await flush()
    expect(screen.getByText('page_view')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(1)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000)
    })
    expect(fetchMock).toHaveBeenCalledTimes(2)

    fireEvent.click(screen.getByLabelText(/Auto-refresh/))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })
})
