import { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ApiError, api, newKey } from '../api'
import type { Flight } from '../types'
import { formatPrice } from '../types'

export function FlightsPage() {
  const [flights, setFlights] = useState<Flight[] | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [booking, setBooking] = useState<string | null>(null)
  const navigate = useNavigate()

  useEffect(() => {
    api.flights().then(setFlights).catch((e) => setError(e instanceof ApiError ? e.message : 'Cannot load flights'))
  }, [])

  const book = async (flight: Flight) => {
    setBooking(flight.id)
    setError(null)
    try {
      // Retries inside api.createOrder reuse the key, so they return the same
      // order. The server derives the order ID from it and returns the order's
      // access token, which api.createOrder keeps for this tab.
      const order = await api.createOrder(flight.id, newKey())
      navigate(`/orders/${order.orderId}`)
    } catch (e) {
      setError(e instanceof ApiError ? e.message : 'Could not start the booking')
      setBooking(null)
    }
  }

  return (
    <section>
      <h1>Choose a flight</h1>
      {error && (
        <div className="alert alert-error" role="alert">
          {error}
        </div>
      )}
      {!flights && !error && (
        <p className="muted" role="status">
          Loading flights…
        </p>
      )}
      <div className="flight-list">
        {flights?.map((f) => (
          <article key={f.id} className="card flight-card">
            <div>
              <div className="route">
                {f.from} <span className="arrow">→</span> {f.to}
              </div>
              <div className="muted">
                Flight {f.id} ·{' '}
                {new Date(f.departureAt).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' })}
              </div>
            </div>
            <div className="flight-card-right">
              <div className="price">
                {formatPrice(f.priceCents)} <span className="muted">/ seat</span>
              </div>
              <button className="btn btn-primary" disabled={booking !== null} onClick={() => book(f)}>
                {booking === f.id ? 'Starting…' : 'Select seats'}
              </button>
            </div>
          </article>
        ))}
      </div>
    </section>
  )
}
