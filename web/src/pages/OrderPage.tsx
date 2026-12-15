import { useEffect, useRef, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { ApiError, api, newKey } from '../api'
import { Countdown } from '../components/Countdown'
import { SeatMap } from '../components/SeatMap'
import { useDeadlinePassed, useOrder, useSeats } from '../hooks'
import { MAX_SEATS, sameSeats, takenSeats } from '../logic'
import { formatPrice, isTerminal } from '../types'

/** OrderPage keys the screen by order ID, so moving to another order starts from fresh state. */
export function OrderPage() {
  const { orderId = '' } = useParams()
  return <OrderScreen key={orderId} orderId={orderId} />
}

/** A time of day in the user's locale, e.g. "14:35". */
const clock = (iso: string) => new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })

function OrderScreen({ orderId }: { orderId: string }) {
  const { order, offsetMs, notFound, forbidden, reconnecting, accept } = useOrder(orderId)
  const terminal = order ? isTerminal(order.status) : false
  const { seats, refresh } = useSeats(order?.flightId, orderId, !terminal)
  // Re-renders once when the hold runs out, not on every countdown tick.
  const expired = useDeadlinePassed(order?.expiresAt, offsetMs)

  // The user's unsaved seat selection; null means "show the seats the server holds".
  const [draft, setDraft] = useState<Set<string> | null>(null)
  const [busy, setBusy] = useState<'seats' | 'pay' | 'cancel' | null>(null)
  const [confirmCancel, setConfirmCancel] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [code, setCode] = useState('')

  const cancelButton = useRef<HTMLButtonElement>(null)
  const keepButton = useRef<HTMLButtonElement>(null)
  const resultHeading = useRef<HTMLHeadingElement>(null)

  // The selection is only in this browser until "Reserve seats" is pressed. If
  // the seat map (polled every 2 s, and refreshed after a refused reservation)
  // shows that another customer took a selected seat, drop it from the draft
  // and say so; otherwise every retry would fail on the same seat.
  useEffect(() => {
    if (!draft || !seats) return
    const lost = takenSeats(draft, seats)
    if (lost.length === 0) return
    setDraft(new Set([...draft].filter((id) => !lost.includes(id))))
    setError(
      lost.length === 1
        ? `Seat ${lost[0]} was just taken by another customer, so it was removed from your selection.`
        : `Seats ${lost.join(', ')} were just taken by another customer, so they were removed from your selection.`,
    )
  }, [seats, draft])

  // Focus follows the screen: into the cancel confirmation when it opens, and
  // to the outcome heading when the order ends (the whole layout is replaced).
  useEffect(() => {
    if (confirmCancel) keepButton.current?.focus()
  }, [confirmCancel])
  useEffect(() => {
    if (terminal) resultHeading.current?.focus()
  }, [terminal])

  if (notFound) {
    return (
      <section className="card">
        <h1>Order not found</h1>
        <Link to="/">Back to flights</Link>
      </section>
    )
  }
  if (forbidden) {
    return (
      <section className="card">
        <h1>This order can't be opened here</h1>
        <p className="muted">
          For your security, an order can only be viewed in the browser tab where it was created.
        </p>
        <Link to="/">Back to flights</Link>
      </section>
    )
  }
  if (!order) return <p className="muted" role="status">Loading your order…</p>

  const flight = seats?.flight
  const status = order.status
  const heldSeats = order.legs[0]?.seats ?? []
  const selected: ReadonlySet<string> = draft ?? new Set(heldSeats)
  const canEditSeats = (status === 'CREATED' || status === 'SEATS_HELD') && !expired
  const unsaved = draft !== null && !sameSeats(draft, heldSeats)
  // A seat change restarts the countdown, but never past holdLimitAt (first
  // hold + 1 h). Once the countdown ends at that limit (or always, when the
  // server runs with refresh off), changing seats adds no time.
  const atLimit =
    !!order.holdLimitAt && !!order.expiresAt && new Date(order.holdLimitAt).getTime() <= new Date(order.expiresAt).getTime()
  const price = flight?.priceCents ?? 0

  // Cancel is offered while the order is open and no payment is running (the
  // server refuses it during PAYING). A confirmation left open when a payment
  // started is closed, so it does not reappear by itself afterwards.
  const canCancel = status === 'CREATED' || status === 'SEATS_HELD'
  if (confirmCancel && !canCancel) setConfirmCancel(false)

  const toggle = (seat: string) => {
    setError(null)
    const next = new Set(selected)
    if (next.has(seat)) next.delete(seat)
    else if (next.size < MAX_SEATS) next.add(seat)
    setDraft(next)
  }

  const saveSeats = async () => {
    setBusy('seats')
    setError(null)
    try {
      const view = await api.updateSeats(orderId, [{ flightId: order.flightId, seats: [...selected] }], newKey())
      accept(view)
      setDraft(null)
    } catch (e) {
      // On 409 SeatUnavailable the refresh below brings the new seat map, and
      // the effect above removes the taken seat and explains what happened.
      setError(e instanceof ApiError ? e.message : 'Could not reserve the seats')
    } finally {
      refresh()
      setBusy(null)
    }
  }

  const pay = async () => {
    setBusy('pay')
    setError(null)
    try {
      accept(await api.pay(orderId, code, newKey()))
      setCode('')
    } catch (e) {
      setError(e instanceof ApiError ? e.message : 'Could not start the payment')
    } finally {
      setBusy(null)
    }
  }

  const closeCancel = () => {
    setConfirmCancel(false)
    // The "Cancel order" button is back in the next render; return focus to it.
    requestAnimationFrame(() => cancelButton.current?.focus())
  }

  const cancelOrder = async () => {
    setBusy('cancel')
    setError(null)
    try {
      // The answer comes only after the flight has released the seats.
      accept(await api.cancel(orderId, newKey()))
      setConfirmCancel(false)
    } catch (e) {
      setError(e instanceof ApiError ? e.message : 'Could not cancel the order')
    } finally {
      refresh()
      setBusy(null)
    }
  }

  return (
    <section>
      {reconnecting && (
        <div className="banner" role="status">
          Connection lost — reconnecting… Your order keeps running on the server.
        </div>
      )}

      <header className="order-header">
        <div>
          <h1>{flight ? `${flight.from} → ${flight.to}` : `Flight ${order.flightId}`}</h1>
          <div className="muted">
            Flight {order.flightId} · Order {orderId.slice(0, 8)}
          </div>
        </div>
        {order.expiresAt && (status === 'SEATS_HELD' || status === 'PAYING') && (
          <Countdown expiresAt={order.expiresAt} offsetMs={offsetMs} paying={status === 'PAYING'} atLimit={atLimit} />
        )}
      </header>

      {status === 'CONFIRMED' && (
        <div className="card result result-success">
          <h2 ref={resultHeading} tabIndex={-1}>
            ✓ Booking confirmed
          </h2>
          <p>{order.message}</p>
          <p>
            Seats <strong>{heldSeats.join(', ')}</strong> · Total <strong>{formatPrice(order.totalCents)}</strong>
          </p>
          <Link className="btn btn-primary" to="/">
            Book another flight
          </Link>
        </div>
      )}

      {(status === 'EXPIRED' || status === 'FAILED' || status === 'CANCELLED') && (
        <div className="card result result-fail">
          <h2 ref={resultHeading} tabIndex={-1}>
            {status === 'EXPIRED' ? 'Booking expired' : status === 'CANCELLED' ? 'Order cancelled' : 'Booking failed'}
          </h2>
          <p>{order.message}</p>
          <Link className="btn btn-primary" to="/">
            Start a new booking
          </Link>
        </div>
      )}

      {!terminal && (
        <div className="order-layout">
          <div className="card">
            <h2>1. Choose your seats</h2>
            {seats ? (
              <SeatMap view={seats} selected={selected} disabled={!canEditSeats || busy !== null} onToggle={toggle} />
            ) : (
              <p className="muted">Loading seat map…</p>
            )}
          </div>

          <aside className="card summary" aria-label="Review and pay">
            <h2>2. Review &amp; pay</h2>
            <dl>
              <dt>Selected</dt>
              <dd>{selected.size ? [...selected].sort().join(', ') : '—'}</dd>
              <dt>Total</dt>
              <dd>{formatPrice(selected.size * price)}</dd>
            </dl>
            {canEditSeats && selected.size >= MAX_SEATS && (
              <p className="hint">You can choose up to {MAX_SEATS} seats per order.</p>
            )}

            {canEditSeats && (
              <button
                className="btn btn-secondary"
                disabled={busy !== null || selected.size === 0 || !unsaved}
                onClick={saveSeats}
              >
                {busy === 'seats' ? 'Reserving…' : status === 'CREATED' ? 'Reserve seats' : 'Update seats'}
              </button>
            )}
            {status === 'SEATS_HELD' && !unsaved && (
              <p className="hint">
                {atLimit
                  ? 'You can still change seats. The countdown keeps running: changes do not add time.'
                  : `Changing seats restarts the countdown${order.holdLimitAt ? ` (seats can be held until ${clock(order.holdLimitAt)} at most)` : ''}.`}
              </p>
            )}
            {unsaved && status === 'SEATS_HELD' && <p className="hint">Save your new selection before paying.</p>}

            {error && (
              <div className="alert alert-error" role="alert">
                {error}
              </div>
            )}
            {order.message && status === 'SEATS_HELD' && (
              <div className="alert alert-warn" role="status">
                {order.message}
              </div>
            )}

            {status === 'SEATS_HELD' && (
              <form
                className="pay-form"
                onSubmit={(e) => {
                  e.preventDefault()
                  pay()
                }}
              >
                <label htmlFor="code">5-digit payment code</label>
                <input
                  id="code"
                  type="password"
                  inputMode="numeric"
                  autoComplete="off"
                  maxLength={5}
                  pattern="[0-9]{5}"
                  placeholder="•••••"
                  value={code}
                  onChange={(e) => setCode(e.target.value.replace(/\D/g, '').slice(0, 5))}
                />
                <button
                  className="btn btn-primary"
                  type="submit"
                  disabled={busy !== null || code.length !== 5 || unsaved || expired}
                >
                  {busy === 'pay' ? 'Sending…' : `Pay ${formatPrice(order.totalCents)}`}
                </button>
              </form>
            )}

            {status === 'PAYING' && (
              <div className="processing" role="status">
                <span className="spinner" aria-hidden="true" />
                {expired ? 'Finishing your payment…' : 'Processing payment…'}
              </div>
            )}
            {/* Set by the server when the payment provider is slow to answer. */}
            {status === 'PAYING' && order.message && (
              <div className="alert alert-warn" role="status">
                {order.message}
              </div>
            )}

            {canCancel &&
              (confirmCancel ? (
                <div
                  className="cancel-box"
                  role="alertdialog"
                  aria-labelledby="cancel-question"
                  onKeyDown={(e) => {
                    if (e.key === 'Escape' && busy === null) closeCancel()
                  }}
                >
                  <p id="cancel-question">
                    {heldSeats.length
                      ? `Cancel this order? Seats ${heldSeats.join(', ')} will be released and other customers can take them.`
                      : 'Cancel this order?'}
                  </p>
                  <div className="cancel-actions">
                    <button className="btn btn-danger" disabled={busy !== null} onClick={cancelOrder}>
                      {busy === 'cancel' ? 'Cancelling…' : 'Yes, cancel'}
                    </button>
                    <button ref={keepButton} className="btn btn-secondary" disabled={busy !== null} onClick={closeCancel}>
                      Keep my order
                    </button>
                  </div>
                </div>
              ) : (
                <div className="cancel-box">
                  <button
                    ref={cancelButton}
                    className="btn btn-link"
                    disabled={busy !== null}
                    onClick={() => setConfirmCancel(true)}
                  >
                    Cancel order
                  </button>
                </div>
              ))}
          </aside>
        </div>
      )}
    </section>
  )
}
