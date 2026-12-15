import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { BrowserRouter, Link, Route, Routes } from 'react-router-dom'
import { ErrorBoundary } from './components/ErrorBoundary'
import { FlightsPage } from './pages/FlightsPage'
import { OrderPage } from './pages/OrderPage'
import './styles.css'

function NotFound() {
  return (
    <section className="card">
      <h1>Page not found</h1>
      <Link to="/">Back to flights</Link>
    </section>
  )
}

function App() {
  return (
    <BrowserRouter>
      <nav className="topbar">
        <Link to="/" className="brand">✈ SkyBook</Link>
      </nav>
      <main className="container">
        <ErrorBoundary>
        <Routes>
          <Route path="/" element={<FlightsPage />} />
          {/* The order ID lives in the URL and its access token in this tab's
              sessionStorage, so a reload resumes the booking (in this tab only). */}
          <Route path="/orders/:orderId" element={<OrderPage />} />
          <Route path="*" element={<NotFound />} />
        </Routes>
        </ErrorBoundary>
      </main>
    </BrowserRouter>
  )
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
