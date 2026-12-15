// Pure booking-screen logic: no React, no DOM. Unit-tested with Node's own
// test runner (logic.test.ts, `npm test`).
import type { FlightSeatsView, OrderStatus, OrderView, SeatStatus } from './types'

const FINISHED: ReadonlySet<OrderStatus> = new Set(['CONFIRMED', 'EXPIRED', 'FAILED', 'CANCELLED'])

/**
 * shouldShow decides whether an order view that just arrived replaces the one
 * on screen. Polls, button answers and retried requests can arrive in any
 * order (a retry is answered with the result of the first attempt), so the
 * server numbers every state (revision) and an older one is ignored. A
 * finished order is never replaced by an unfinished one, as a safety net.
 */
export function shouldShow(shown: OrderView | null, incoming: OrderView): boolean {
  if (!shown) return true
  if (FINISHED.has(shown.status) && !FINISHED.has(incoming.status)) return false
  return (incoming.revision ?? 0) >= (shown.revision ?? 0)
}

/** Mirrors domain.MaxSeatsPerOrder on the server. */
export const MAX_SEATS = 9

export const sameSeats = (a: ReadonlySet<string>, b: readonly string[]) => a.size === b.length && b.every((s) => a.has(s))

/** A seat someone else holds or has booked. Your own seats are 'mine'. */
export const takenByOthers = (status: SeatStatus | undefined) => status === 'held' || status === 'booked'

/**
 * takenSeats returns the selected seats that another customer now holds or
 * has booked. The selection only lives in this browser until "Reserve seats"
 * is pressed, so another customer can take a selected seat in the meantime.
 */
export function takenSeats(selected: Iterable<string>, view: FlightSeatsView): string[] {
  const byId = new Map(view.seats.map((s) => [s.id, s.status]))
  return [...selected].filter((id) => takenByOthers(byId.get(id))).sort()
}

const label: Record<SeatStatus, string> = {
  free: 'available',
  held: 'held by another customer',
  booked: 'booked',
  mine: 'reserved for you, not selected: it is released when you save',
}

/** seatState is what a seat is announced as (its accessible name) and shown as on hover. */
export function seatState(status: SeatStatus, selected: boolean): string {
  if (selected && takenByOthers(status)) return 'just taken by another customer, press to remove it from your selection'
  if (selected) return 'selected'
  return label[status]
}

export function remainingMs(expiresAt: string, now: number) {
  return Math.max(0, new Date(expiresAt).getTime() - now)
}

/** What a screen reader is told, once, as the hold runs down. */
export function countdownAnnouncement(secondsLeft: number, paying: boolean): string {
  if (secondsLeft <= 0) return paying ? '' : 'Your seat hold has ended.'
  if (secondsLeft <= 60) return 'Less than 1 minute left to complete your booking.'
  if (secondsLeft <= 5 * 60) return 'Less than 5 minutes left to complete your booking.'
  return ''
}
