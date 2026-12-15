import { seatState, takenByOthers } from '../logic'
import type { FlightSeatsView } from '../types'

interface Props {
  view: FlightSeatsView
  selected: ReadonlySet<string>
  disabled: boolean
  onToggle: (seat: string) => void
}

/**
 * SeatMap shows one flight's seats. Each row is a named group of toggle
 * buttons whose names carry the seat and its state ("Seat 3A, available"), so
 * a screen reader does not have to rely on colour. (A full ARIA grid with
 * arrow-key navigation would cut the number of Tab stops; it is not built.)
 */
export function SeatMap({ view, selected, disabled, onToggle }: Props) {
  const { flight, seats } = view
  const byId = new Map(seats.map((s) => [s.id, s.status]))
  const letters = flight.seatLetters.split('')
  const aisleAfter = Math.ceil(letters.length / 2) - 1

  return (
    <>
      <div className="seatmap" role="group" aria-label={`Seats on flight ${flight.id}`}>
        <div className="seatmap-row seatmap-head" aria-hidden="true">
          <span className="row-num" />
          {letters.map((l, i) => (
            <span key={l} className={`seat-letter ${i === aisleAfter ? 'aisle' : ''}`}>
              {l}
            </span>
          ))}
        </div>
        {Array.from({ length: flight.rows }, (_, r) => r + 1).map((row) => (
          <div className="seatmap-row" key={row} role="group" aria-label={`Row ${row}`}>
            <span className="row-num" aria-hidden="true">
              {row}
            </span>
            {letters.map((l, i) => {
              const id = `${row}${l}`
              const status = byId.get(id) ?? 'free'
              const isSelected = selected.has(id)
              // Selected but taken by someone else in the meantime. The page drops such
              // seats from the selection on the next poll; until then the seat looks
              // different and can still be clicked, so it can always be removed.
              const lost = isSelected && takenByOthers(status)
              const clickable = !disabled && (status === 'free' || status === 'mine' || isSelected)
              const cls = [
                'seat',
                `seat-${status}`,
                isSelected ? (lost ? 'seat-lost' : 'seat-selected') : '',
                i === aisleAfter ? 'aisle' : '',
              ]
                .filter(Boolean)
                .join(' ')
              const state = seatState(status, isSelected)
              return (
                <button
                  key={id}
                  type="button"
                  className={cls}
                  disabled={!clickable}
                  aria-pressed={isSelected}
                  aria-label={`Seat ${id}, ${state}`}
                  title={`${id} · ${state}`}
                  onClick={() => onToggle(id)}
                >
                  {l}
                </button>
              )
            })}
          </div>
        ))}
      </div>
      <div className="legend" aria-hidden="true">
        <span>
          <i className="seat seat-free" /> Available
        </span>
        <span>
          <i className="seat seat-selected" /> Your selection
        </span>
        <span>
          <i className="seat seat-mine" /> Yours, deselected
        </span>
        <span>
          <i className="seat seat-held" /> Held
        </span>
        <span>
          <i className="seat seat-booked" /> Booked
        </span>
      </div>
    </>
  )
}
