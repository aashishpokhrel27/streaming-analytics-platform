import { describe, expect, it, vi } from 'vitest'
import { fetchEvents } from './api'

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
