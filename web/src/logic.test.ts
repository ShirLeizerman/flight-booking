// Run with `npm test` (Node's built-in test runner; Node strips the types).
import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  MAX_SEATS,
  countdownAnnouncement,
  remainingMs,
  sameSeats,
  seatState,
  shouldShow,
  takenByOthers,
  takenSeats,
} from './logic.ts'
import type { FlightSeatsView, OrderStatus, OrderView } from './types.ts'

const view = (seats: Record<string, 'free' | 'held' | 'booked' | 'mine'>): FlightSeatsView => ({
  flight: { id: 'LY001', from: 'TLV', to: 'JFK', departureAt: '', rows: 2, seatLetters: 'AB', priceCents: 100 },
  seats: Object.entries(seats).map(([id, status]) => ({ id, status })),
})

test('a selected seat taken by another customer is reported, sorted', () => {
  const v = view({ '1A': 'held', '1B': 'free', '2A': 'booked', '2B': 'mine' })
  assert.deepEqual(takenSeats(['2A', '1B', '1A', '2B'], v), ['1A', '2A'])
  assert.deepEqual(takenSeats([], v), [])
})

test('only held and booked seats count as taken by others', () => {
  assert.equal(takenByOthers('held'), true)
  assert.equal(takenByOthers('booked'), true)
  assert.equal(takenByOthers('mine'), false, 'your own hold is not taken')
  assert.equal(takenByOthers('free'), false)
  assert.equal(takenByOthers(undefined), false)
})

test('seat names say the state in words (not only by colour)', () => {
  assert.equal(seatState('free', false), 'available')
  assert.equal(seatState('free', true), 'selected')
  assert.match(seatState('held', true), /just taken/)
  assert.match(seatState('mine', false), /released when you save/)
})

test('sameSeats ignores order', () => {
  assert.equal(sameSeats(new Set(['1A', '1B']), ['1B', '1A']), true)
  assert.equal(sameSeats(new Set(['1A']), ['1A', '1B']), false)
  assert.equal(MAX_SEATS, 9, 'mirrors domain.MaxSeatsPerOrder')
})

test('remaining time never goes below zero', () => {
  const at = '2026-01-01T12:00:00Z'
  const t = new Date(at).getTime()
  assert.equal(remainingMs(at, t - 1500), 1500)
  assert.equal(remainingMs(at, t + 5000), 0)
})

test('the countdown is announced only at 5 min, 1 min and the end', () => {
  assert.equal(countdownAnnouncement(10 * 60, false), '')
  assert.match(countdownAnnouncement(5 * 60, false), /5 minutes/)
  assert.match(countdownAnnouncement(61, false), /5 minutes/)
  assert.match(countdownAnnouncement(60, false), /1 minute/)
  assert.match(countdownAnnouncement(0, false), /ended/)
  assert.equal(countdownAnnouncement(0, true), '', 'a payment in progress is not told the hold ended')
})

const order = (status: OrderStatus, revision: number, seats = ['1A']): OrderView => ({
  orderId: 'o1',
  flightId: 'LY001',
  status,
  legs: [{ flightId: 'LY001', seats }],
  totalCents: 100,
  serverNow: '2026-01-01T00:00:00Z',
  revision,
})

test('the first view is always shown', () => {
  assert.equal(shouldShow(null, order('CREATED', 1)), true)
})

test('a newer view replaces the shown one, an older one does not', () => {
  assert.equal(shouldShow(order('SEATS_HELD', 2), order('SEATS_HELD', 3, ['2A'])), true)
  assert.equal(shouldShow(order('SEATS_HELD', 3, ['2A']), order('SEATS_HELD', 2)), false)
  assert.equal(shouldShow(order('SEATS_HELD', 3), order('SEATS_HELD', 3)), true, 'same revision, same state')
})

test('a late Pay answer does not cover the confirmed booking', () => {
  // Pay answered "paying" (rev 4), but the answer arrived after a poll had
  // already shown the finished booking (rev 6); polling has stopped by then.
  assert.equal(shouldShow(order('CONFIRMED', 6), order('PAYING', 4)), false)
})

test('a failed payment cycle going back to SEATS_HELD is shown (newer, not finished)', () => {
  assert.equal(shouldShow(order('PAYING', 4), order('SEATS_HELD', 5)), true)
})

test('a poll sent before Cancel cannot bring the open order back', () => {
  assert.equal(shouldShow(order('CANCELLED', 3, []), order('SEATS_HELD', 2)), false)
})

test('a finished order is never replaced by an unfinished one, whatever the revision', () => {
  assert.equal(shouldShow(order('EXPIRED', 5), order('SEATS_HELD', 9)), false)
})
