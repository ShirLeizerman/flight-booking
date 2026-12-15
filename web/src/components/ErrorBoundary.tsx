import { Component, type ErrorInfo, type ReactNode } from 'react'

/**
 * ErrorBoundary keeps a rendering error from blanking the whole app. The
 * booking itself lives on the server, so reloading is always safe.
 */
export class ErrorBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false }

  static getDerivedStateFromError() {
    return { failed: true }
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error('render error', error, info.componentStack)
  }

  render() {
    if (!this.state.failed) return this.props.children
    return (
      <section className="card" role="alert">
        <h1>Something went wrong on this page</h1>
        <p className="muted">Your booking is safe on the server. Reload the page to continue.</p>
        <button className="btn btn-primary" onClick={() => window.location.reload()}>
          Reload
        </button>
      </section>
    )
  }
}
