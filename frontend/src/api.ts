/** Typed client for the backend event query API (GET /events). */

export const API_URL = import.meta.env.VITE_API_URL ?? 'http://localhost:8000'

export interface Event {
  id: number
  event_type: string
  source: string
  payload: Record<string, unknown> | null
  received_at: string | null
}

export interface EventsResponse {
  events: Event[]
  total: number
  limit: number
  offset: number
}

export interface EventFilters {
  eventType?: string
  source?: string
  limit?: number
  offset?: number
}

export async function fetchEvents(filters: EventFilters = {}): Promise<EventsResponse> {
  const params = new URLSearchParams()
  if (filters.eventType) params.set('event_type', filters.eventType)
  if (filters.source) params.set('source', filters.source)
  if (filters.limit !== undefined) params.set('limit', String(filters.limit))
  if (filters.offset !== undefined) params.set('offset', String(filters.offset))

  const query = params.toString()
  const response = await fetch(`${API_URL}/events${query ? `?${query}` : ''}`)
  if (!response.ok) {
    throw new Error(`Backend responded with ${response.status}`)
  }
  return (await response.json()) as EventsResponse
}
