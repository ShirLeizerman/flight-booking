import type { CreatedOrder, Flight, FlightSeatsView, Leg, OrderView } from './types'

/**
 * Order access tokens. The server returns one when an order is created; every
 * later call about that order must send it. It is kept in sessionStorage: it
 * survives a reload of this tab and disappears when the tab is closed, and it
 * is never put in the URL (URLs end up in history, logs and screenshots).
 */
const tokenKey = (orderId: string) => `orderToken:${orderId}`
export const saveOrderToken = (orderId: string, token: string) => sessionStorage.setItem(tokenKey(orderId), token)
export const orderToken = (orderId: string) => sessionStorage.getItem(tokenKey(orderId))
const authHeader = (orderId: string): Record<string, string> => {
  const token = orderToken(orderId)
  return token ? { Authorization: `Bearer ${token}` } : {}
}

export class ApiError extends Error {
  status: number
  code: string
  constructor(status: number, code: string, message: string) {
    super(message)
    this.status = status
    this.code = code
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

/** Every request gives up after this long, so a black-holed connection cannot hang a poll forever. */
const REQUEST_TIMEOUT_MS = 8000

interface RequestOptions {
  body?: unknown
  idempotencyKey?: string
  headers?: Record<string, string>
  /** How many times to retry network errors, 429 and 503 (default 3). Polls use 0: polling is the retry. */
  retries?: number
  /** Aborts the request (e.g. the page that polls it went away). */
  signal?: AbortSignal
}

async function toApiError(res: Response): Promise<ApiError> {
  let code = 'Error'
  let message = `Request failed (${res.status})`
  try {
    const data = await res.json()
    code = data?.error?.code ?? code
    message = data?.error?.message ?? message
  } catch {
    /* non-JSON error body */
  }
  return new ApiError(res.status, code, message)
}

/** Waits before retry n: the server's Retry-After if it sent one, else exponential backoff with jitter. */
function retryDelay(attempt: number, res?: Response): number {
  const retryAfter = Number(res?.headers.get('Retry-After'))
  if (retryAfter > 0) return Math.min(retryAfter, 30) * 1000
  const base = 400 * 2 ** attempt
  return base / 2 + Math.random() * base // jitter: retries from many tabs do not arrive together
}

/**
 * request sends one API call. Network errors, timeouts, 429 and 503 are
 * retried with the SAME Idempotency-Key, so a retry after a lost response
 * never creates a second order or runs a second payment. Other errors are
 * business answers and are final.
 */
async function request<T>(method: string, path: string, opts: RequestOptions = {}): Promise<T> {
  const headers: Record<string, string> = { ...opts.headers }
  if (opts.body !== undefined) headers['Content-Type'] = 'application/json'
  if (opts.idempotencyKey) headers['Idempotency-Key'] = opts.idempotencyKey
  const retries = opts.retries ?? 3

  let lastError: ApiError = new ApiError(0, 'Network', 'Cannot reach the server')
  for (let attempt = 0; attempt <= retries; attempt++) {
    let res: Response
    try {
      const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS)
      res = await fetch(path, {
        method,
        headers,
        body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
        signal: opts.signal ? AbortSignal.any([opts.signal, timeout]) : timeout,
      })
    } catch (err) {
      if (opts.signal?.aborted) throw err // the caller gave up: do not retry
      lastError = new ApiError(0, 'Network', 'Cannot reach the server')
      if (attempt < retries) await sleep(retryDelay(attempt))
      continue
    }
    if (res.ok) return (await res.json()) as T
    lastError = await toApiError(res)
    if (res.status !== 503 && res.status !== 429) break // business errors are final
    if (attempt < retries) await sleep(retryDelay(attempt, res))
  }
  throw lastError
}

/**
 * newKey makes an Idempotency-Key (a random UUID). crypto.randomUUID exists
 * only in secure contexts (HTTPS or localhost); the fallback builds the same
 * v4 UUID from crypto.getRandomValues, which works everywhere.
 */
export const newKey = (): string => {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  const b = crypto.getRandomValues(new Uint8Array(16))
  b[6] = (b[6] & 0x0f) | 0x40
  b[8] = (b[8] & 0x3f) | 0x80
  const h = [...b].map((x) => x.toString(16).padStart(2, '0')).join('')
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`
}

const orderPath = (orderId: string) => `/api/orders/${encodeURIComponent(orderId)}`

export const api = {
  flights: () => request<Flight[]>('GET', '/api/flights'),
  /** One seat-map read (no retries: the caller polls). */
  seats: (flightId: string, orderId: string | undefined, signal?: AbortSignal) =>
    request<FlightSeatsView>(
      'GET',
      `/api/flights/${encodeURIComponent(flightId)}/seats${orderId ? `?orderId=${encodeURIComponent(orderId)}` : ''}`,
      { headers: orderId ? authHeader(orderId) : {}, retries: 0, signal },
    ),
  createOrder: async (flightId: string, key: string) => {
    const created = await request<CreatedOrder>('POST', '/api/orders', { body: { flightId }, idempotencyKey: key })
    saveOrderToken(created.orderId, created.accessToken)
    return created
  },
  updateSeats: (orderId: string, legs: Leg[], key: string) =>
    request<OrderView>('PUT', `${orderPath(orderId)}/seats`, { body: { legs }, idempotencyKey: key, headers: authHeader(orderId) }),
  pay: (orderId: string, code: string, key: string) =>
    request<OrderView>('POST', `${orderPath(orderId)}/payment`, { body: { code }, idempotencyKey: key, headers: authHeader(orderId) }),
  /** Ends an open order; the answer comes once the seats are released. */
  cancel: (orderId: string, key: string) =>
    request<OrderView>('POST', `${orderPath(orderId)}/cancel`, { idempotencyKey: key, headers: authHeader(orderId) }),
}

export interface PolledOrder {
  order: OrderView
  /** Server clock minus browser clock, measured at the middle of the round trip. */
  offsetMs: number
  /** Round-trip time of this poll: the smaller it is, the more precise offsetMs is. */
  rttMs: number
}

/** One order read used by polling (no retries: polling itself is the retry). */
export async function pollOrder(orderId: string, signal?: AbortSignal): Promise<PolledOrder> {
  const sentAt = Date.now()
  const order = await request<OrderView>('GET', orderPath(orderId), { headers: authHeader(orderId), retries: 0, signal })
  const receivedAt = Date.now()
  const offsetMs = new Date(order.serverNow).getTime() - (sentAt + receivedAt) / 2
  return { order, offsetMs, rttMs: receivedAt - sentAt }
}
