/** Typed client for the backend event query API (GET /events). */

export const API_URL = import.meta.env.VITE_API_URL ?? 'http://localhost:8000'

export interface Event {
  id: number
  event_type: string
  source: string
  payload: Record<string, unknown> | null
  schema_version: number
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

export interface ByTypeCount {
  event_type: string
  count: number
}

export interface ByTypeResponse {
  total: number
  by_type: ByTypeCount[]
}

export async function fetchByType(): Promise<ByTypeResponse> {
  const response = await fetch(`${API_URL}/stats/by-type`)
  if (!response.ok) {
    throw new Error(`Backend responded with ${response.status}`)
  }
  return (await response.json()) as ByTypeResponse
}

export interface ThroughputBucket {
  bucket_start: string
  count: number
}

export interface ThroughputResponse {
  window_minutes: number
  bucket_seconds: number
  start: string
  end: string
  buckets: ThroughputBucket[]
}

export async function fetchThroughput(
  windowMinutes: number,
  bucketSeconds: number,
): Promise<ThroughputResponse> {
  const params = new URLSearchParams({
    window_minutes: String(windowMinutes),
    bucket_seconds: String(bucketSeconds),
  })
  const response = await fetch(`${API_URL}/stats/throughput?${params.toString()}`)
  if (!response.ok) {
    throw new Error(`Backend responded with ${response.status}`)
  }
  return (await response.json()) as ThroughputResponse
}
