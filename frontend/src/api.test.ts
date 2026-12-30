import { describe, expect, it, vi } from 'vitest'
import { fetchByType, fetchEvents, fetchThroughput } from './api'

describe('fetchEvents', () => {
  it('passes filters as query parameters', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve({ events: [], total: 0, limit: 10, offset: 0 }),
    })
    vi.stubGlobal('fetch', fetchMock)

    await fetchEvents({ eventType: 'page_view', source: 'web', limit: 10, offset: 20 })

    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/events?event_type=page_view&source=web&limit=10&offset=20'),
    )
  })

  it('omits empty filters from the query string', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve({ events: [], total: 0, limit: 50, offset: 0 }),
    })
    vi.stubGlobal('fetch', fetchMock)

    await fetchEvents({})

    expect(fetchMock).toHaveBeenCalledWith(expect.stringMatching(/\/events$/))
  })

  it('throws on a non-OK response', async () => {
    const fetchMock = vi.fn().mockResolvedValue({ ok: false, status: 422 })
    vi.stubGlobal('fetch', fetchMock)

    await expect(fetchEvents({})).rejects.toThrow('422')
  })
})

describe('fetchByType', () => {
  it('calls the by-type endpoint and returns the counts', async () => {
    const body = {
      total: 3,
      by_type: [
        { event_type: 'page_view', count: 2 },
        { event_type: 'click', count: 1 },
      ],
    }
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve(body),
    })
    vi.stubGlobal('fetch', fetchMock)

    await expect(fetchByType()).resolves.toEqual(body)
    expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/stats/by-type'))
  })

  it('throws on a non-OK response', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({ ok: false, status: 500 }),
    )
    await expect(fetchByType()).rejects.toThrow('500')
  })
})

describe('fetchThroughput', () => {
  it('passes window and bucket size as query parameters', async () => {
    const body = {
      window_minutes: 60,
      bucket_seconds: 60,
      start: '2026-12-20T09:00:00Z',
      end: '2026-12-20T10:00:00Z',
      buckets: [{ bucket_start: '2026-12-20T09:00:00Z', count: 4 }],
    }
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve(body),
    })
    vi.stubGlobal('fetch', fetchMock)

    await expect(fetchThroughput(60, 60)).resolves.toEqual(body)
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/stats/throughput?window_minutes=60&bucket_seconds=60'),
    )
  })

  it('throws on a non-OK response', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({ ok: false, status: 422 }),
    )
    await expect(fetchThroughput(15, 7)).rejects.toThrow('422')
  })
})
