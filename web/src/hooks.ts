import { useCallback, useEffect, useRef, useState } from 'react'
import { ApiError, api, pollOrder } from './api'
import { shouldShow } from './logic'
import type { FlightSeatsView, OrderView } from './types'
import { isTerminal } from './types'

/** A clock-offset sample this much less precise than the best one is ignored (unless the best is stale). */
const OFFSET_STALE_MS = 60_000

/**
 * useOrder polls the order every second until it is finished. It also tracks
 * the server/browser clock offset so the countdown is right even when the
 * user's clock is off, and reports when the connection is lost. It stops on
 * 404 (no such order) and on 401 (this tab has no valid access token for it).
 */
export function useOrder(orderId: string) {
  const [order, setOrder] = useState<OrderView | null>(null)
  const [offsetMs, setOffsetMs] = useState(0)
  const [notFound, setNotFound] = useState(false)
  const [forbidden, setForbidden] = useState(false)
  const [reconnecting, setReconnecting] = useState(false)
  const failures = useRef(0)
  // The view on screen. Polls and button answers can arrive in any order, so
  // a view replaces it only if it is not older (shouldShow, by revision): a
  // late "paying" answer cannot cover "confirmed", and a poll sent before a
  // cancel cannot bring the open order back.
  const shown = useRef<OrderView | null>(null)
  const show = useCallback((view: OrderView) => {
    if (!shouldShow(shown.current, view)) return
    shown.current = view
    setOrder(view)
  }, [])
  // The offset from the poll with the smallest round trip is the most precise;
  // later noisier samples are ignored, so the countdown does not jitter.
  const bestOffset = useRef<{ rttMs: number; at: number } | null>(null)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    const controller = new AbortController()

    const tick = async () => {
      try {
        const polled = await pollOrder(orderId, controller.signal)
        if (stopped) return
        failures.current = 0
        setReconnecting(false)
        show(polled.order)
        const best = bestOffset.current
        if (!best || polled.rttMs <= best.rttMs || Date.now() - best.at > OFFSET_STALE_MS) {
          bestOffset.current = { rttMs: polled.rttMs, at: Date.now() }
          setOffsetMs(polled.offsetMs)
        }
        // Final state: stop polling. (Decided on what is shown, which is the
        // newest state received, not on this poll alone.)
        if (shown.current && isTerminal(shown.current.status)) return
      } catch (err) {
        if (stopped) return
        if (err instanceof ApiError && err.status === 404) {
          setNotFound(true)
          return
        }
        if (err instanceof ApiError && err.status === 401) {
          setForbidden(true) // no valid access token in this tab
          return
        }
        failures.current += 1
        if (failures.current >= 2) setReconnecting(true)
      }
      timer = setTimeout(tick, 1000)
    }
    tick()
    return () => {
      stopped = true
      clearTimeout(timer)
      controller.abort()
    }
  }, [orderId, show])

  /** Show the view a button's request returned without waiting for the next poll (unless a newer one is shown). */
  const accept = show

  return { order, offsetMs, notFound, forbidden, reconnecting, accept }
}

/** useSeats polls the flight's seat map (as seen by this order) every 2 seconds. */
export function useSeats(flightId: string | undefined, orderId: string, active: boolean) {
  const [seats, setSeats] = useState<FlightSeatsView | null>(null)
  const [version, setVersion] = useState(0)

  useEffect(() => {
    if (!flightId) return
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    const controller = new AbortController()
    const tick = async () => {
      try {
        const view = await api.seats(flightId, orderId, controller.signal)
        if (!stopped) setSeats(view)
      } catch {
        /* the order poller shows connection problems */
      }
      if (!stopped && active) timer = setTimeout(tick, 2000)
    }
    tick()
    return () => {
      stopped = true
      clearTimeout(timer)
      controller.abort() // also drops an in-flight read made stale by refresh()
    }
  }, [flightId, orderId, active, version])

  const refresh = useCallback(() => setVersion((v) => v + 1), [])
  return { seats, refresh }
}

/**
 * useNow re-renders every 250 ms and returns the server-corrected time. Use it
 * only in small components (the countdown), not in whole pages.
 */
export function useNow(offsetMs: number) {
  const [now, setNow] = useState(() => Date.now() + offsetMs)
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now() + offsetMs), 250)
    setNow(Date.now() + offsetMs)
    return () => clearInterval(id)
  }, [offsetMs])
  return now
}

/**
 * useDeadlinePassed is true once the server-corrected clock reaches deadline.
 * It re-renders once at that moment, not on every tick.
 */
export function useDeadlinePassed(deadline: string | undefined, offsetMs: number) {
  const left = () => (deadline ? new Date(deadline).getTime() - (Date.now() + offsetMs) : Infinity)
  const [passed, setPassed] = useState(() => left() <= 0)
  useEffect(() => {
    const ms = left()
    setPassed(ms <= 0)
    if (ms <= 0 || ms === Infinity) return
    const id = setTimeout(() => setPassed(true), ms)
    return () => clearTimeout(id)
    // eslint-disable-next-line react-hooks/exhaustive-deps -- left() only reads these two values
  }, [deadline, offsetMs])
  return passed
}
