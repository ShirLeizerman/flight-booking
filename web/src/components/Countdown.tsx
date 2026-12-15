import { useNow } from '../hooks'
import { countdownAnnouncement, remainingMs } from '../logic'

interface Props {
  expiresAt: string
  /** Server clock minus browser clock (see useOrder). */
  offsetMs: number
  paying: boolean
  /** The hold already ends at the order's latest allowed moment: seat changes do not extend it. */
  atLimit?: boolean
}

/**
 * Countdown owns the 250 ms clock, so only this small component re-renders on
 * every tick, not the whole order page.
 */
export function Countdown({ expiresAt, offsetMs, paying, atLimit = false }: Props) {
  const now = useNow(offsetMs)
  const ms = remainingMs(expiresAt, now)
  const total = Math.ceil(ms / 1000)
  const mm = String(Math.floor(total / 60)).padStart(2, '0')
  const ss = String(total % 60).padStart(2, '0')
  const urgent = total <= 60

  return (
    <div className={`countdown ${urgent ? 'urgent' : ''}`}>
      {/* The ticking time is not announced (role="timer" is not live by default)... */}
      <div role="timer" aria-label="Time left to complete your booking">
        <span className="countdown-label">{paying && total === 0 ? 'Seat hold' : 'Seats held for'}</span>
        <span className="countdown-time">
          {mm}:{ss}
        </span>
      </div>
      {paying && total === 0 && <span className="countdown-note">Finishing your payment…</span>}
      {atLimit && total > 0 && <span className="countdown-note">Changing seats won't add time</span>}
      {/* ...but crossing 5 min, 1 min and the end is, once each: the text only changes at those points. */}
      <span className="sr-only" aria-live="polite">
        {countdownAnnouncement(total, paying)}
      </span>
    </div>
  )
}
