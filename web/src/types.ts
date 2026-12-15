// Mirrors internal/domain in the Go code.

export interface Flight {
  id: string
  from: string
  to: string
  departureAt: string
  rows: number
  seatLetters: string
  priceCents: number
}

export type SeatStatus = 'free' | 'held' | 'booked' | 'mine'

export interface SeatView {
  id: string
  status: SeatStatus
}

export interface FlightSeatsView {
  flight: Flight
  seats: SeatView[]
}

export type OrderStatus = 'CREATED' | 'SEATS_HELD' | 'PAYING' | 'CONFIRMED' | 'EXPIRED' | 'FAILED' | 'CANCELLED'

export interface Leg {
  flightId: string
  seats: string[]
}

export interface OrderView {
  orderId: string
  flightId: string
  status: OrderStatus
  legs: Leg[]
  expiresAt?: string
  totalCents: number
  message?: string
  /** Latest moment the seats can be held, however often the timer is refreshed. */
  holdLimitAt?: string
  serverNow: string
  /**
   * Goes up whenever anything the user sees changes. Answers can arrive out
   * of order, so a view with a lower revision than the one shown is old.
   */
  revision: number
}

/** Only the create call returns the order's access token. */
export interface CreatedOrder extends OrderView {
  accessToken: string
}

export const isTerminal = (s: OrderStatus) => s === 'CONFIRMED' || s === 'EXPIRED' || s === 'FAILED' || s === 'CANCELLED'

export const formatPrice = (cents: number) =>
  new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(cents / 100)
