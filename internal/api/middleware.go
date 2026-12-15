package api

import (
	"context"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

// ---------- client IP ----------

// clientIP is the address the rate limits are keyed on. X-Forwarded-For is
// client-controlled, so it is believed only when the TCP peer is one of our
// own trusted proxies; then the right-most address that is not a trusted
// proxy is the client (anything further left could be forged).
func clientIP(r *http.Request, trusted []netip.Prefix) netip.Addr {
	peer := remoteAddr(r)
	if !peer.IsValid() || !inPrefixes(peer, trusted) {
		return peer
	}
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if err != nil {
			return peer // malformed header: fall back to the proxy itself
		}
		addr = addr.Unmap()
		if !inPrefixes(addr, trusted) {
			return addr
		}
	}
	return peer
}

func remoteAddr(r *http.Request) netip.Addr {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

func inPrefixes(addr netip.Addr, prefixes []netip.Prefix) bool {
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// limitKeys are the buckets a request is counted against. An IPv4 address is
// one client. IPv6 clients are grouped by /64 (one home or server usually owns
// a whole /64, so per-address buckets would give an attacker 2^64 of them),
// and each /48 (a typical end-site allocation) also has one shared bucket,
// networkScale times larger. The /48 bucket is checked first, so an attacker
// with many /64s cannot create /64 entries faster than it allows.
func limitKeys(addr netip.Addr) []limitKey {
	if !addr.IsValid() {
		return []limitKey{{key: "unknown", scale: 1}}
	}
	if addr.Is6() {
		p48, _ := addr.Prefix(48)
		p64, _ := addr.Prefix(64)
		return []limitKey{{key: p48.String(), scale: networkScale}, {key: p64.String(), scale: 1}}
	}
	return []limitKey{{key: addr.String(), scale: 1}}
}

type limitKey struct {
	key   string
	scale int
}

// networkScale: an IPv6 /48 may use this many clients' worth of the limit.
const networkScale = 8

// ---------- rate limiting (per client, token bucket) ----------

const (
	// maxTrackedClients bounds the limiter's memory. When the table is full,
	// new clients share one overflow bucket instead of growing it further.
	// Filling it takes a steady stream of new /64s, which the per-/48 bucket
	// slows down to networkScale × the rate per /48.
	maxTrackedClients = 100_000
	idleAfter         = 3 * time.Minute // a client unseen this long is forgotten
	sweepEvery        = time.Minute
)

type ipRateLimiter struct {
	name      string
	applies   func(*http.Request) bool
	trusted   []netip.Prefix
	rps       rate.Limit
	burst     int
	mu        sync.Mutex
	clients   map[string]*clientLimiter
	overflow  *rate.Limiter
	lastSweep time.Time
	now       func() time.Time
}

type clientLimiter struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

func newIPRateLimiter(name string, rps float64, burst int, trusted []netip.Prefix, applies func(*http.Request) bool) *ipRateLimiter {
	return &ipRateLimiter{
		name: name, applies: applies, trusted: trusted,
		rps: rate.Limit(rps), burst: burst,
		clients:  map[string]*clientLimiter{},
		overflow: rate.NewLimiter(rate.Limit(rps), burst),
		now:      time.Now,
	}
}

// allow takes one token from every bucket in keys, in order, and stops at the
// first empty one (so a refused request creates no further entries).
func (l *ipRateLimiter) allow(keys ...limitKey) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	// Forgetting idle clients is done here, at most once a minute, rather than
	// by a background goroutine that would outlive the handler.
	if now.Sub(l.lastSweep) > sweepEvery {
		l.lastSweep = now
		for key, c := range l.clients {
			if now.Sub(c.lastSeen) > idleAfter {
				delete(l.clients, key)
			}
		}
	}
	for _, k := range keys {
		c, ok := l.clients[k.key]
		if !ok {
			if len(l.clients) >= maxTrackedClients {
				return l.overflow.AllowN(now, 1)
			}
			c = &clientLimiter{limiter: rate.NewLimiter(l.rps*rate.Limit(k.scale), l.burst*k.scale)}
			l.clients[k.key] = c
		}
		c.lastSeen = now
		if !c.limiter.AllowN(now, 1) {
			return false
		}
	}
	return true
}

func (l *ipRateLimiter) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.rps <= 0 || !l.applies(r) {
			next.ServeHTTP(w, r)
			return
		}
		if !l.allow(limitKeys(clientIP(r, l.trusted))...) {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(1/float64(l.rps))))) // seconds until a new token
			writeError(w, http.StatusTooManyRequests, "RateLimited", "too many requests, slow down")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- CORS: only the configured web app origins ----------

func corsMiddleware(allowed []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The answer depends on Origin for every request, so caches must key on it.
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if origin != "" && slices.Contains(allowed, origin) {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
			h.Set("Access-Control-Allow-Headers", "Content-Type, Idempotency-Key, Authorization")
			h.Set("Access-Control-Max-Age", "600")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- security headers ----------

// appCSP fits the built React app: every script and style is a file served by
// us (no inline code), and the app only talks to its own origin.
const appCSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; " +
	"connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"

// apiCSP: JSON responses never need to load or run anything.
const apiCSP = "default-src 'none'; frame-ancestors 'none'"

func securityHeaders(hsts bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
		if hsts {
			h.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			h.Set("Cache-Control", "no-store")
			h.Set("Content-Security-Policy", apiCSP)
		} else {
			h.Set("Content-Security-Policy", appCSP)
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- logging and panic recovery ----------

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status, r.wroteHeader = code, true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	return r.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the real writer (deadlines, flush).
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

type ctxKey int

const requestIDKey ctxKey = 0

// requestID returns the ID logMiddleware gave this request ("" if none), so
// error logs can be tied to the access log line.
func requestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

// logMiddleware logs one line per request. It never logs bodies or headers,
// so neither the payment code nor an order access token reaches the logs.
// (Order IDs in paths are fine to log: without the token they grant nothing.)
func logMiddleware(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := uuid.NewString()
		w.Header().Set("X-Request-Id", reqID)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), requestIDKey, reqID)))
		if r.URL.Path == "/healthz" {
			return
		}
		log.Info("http request", "requestId", reqID, "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "durationMs", time.Since(start).Milliseconds())
	})
}

func recoverMiddleware(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler {
				panic(v) // the documented way to abort a response: let net/http handle it
			}
			log.Error("panic in handler", "requestId", requestID(r.Context()), "path", r.URL.Path, "panic", v)
			if !rec.wroteHeader { // otherwise the response is already on its way
				writeError(rec, http.StatusInternalServerError, "Internal", "internal error")
			}
		}()
		next.ServeHTTP(rec, r)
	})
}
