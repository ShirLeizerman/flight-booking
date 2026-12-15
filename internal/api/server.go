// Package api is the REST layer. It checks order access tokens, validates
// input, applies rate limits and security headers, maps errors to HTTP status
// codes and talks to Temporal through a Backend. It keeps no state: order IDs,
// access tokens and Update IDs are all derived from a server secret (auth.go).
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

const (
	maxBodyBytes   = 16 << 10
	requestTimeout = 25 * time.Second // a seat hold may take up to 20s when the flight is busy
	// ShutdownTimeout lets every in-flight request finish on SIGTERM: longer
	// than the longest request.
	ShutdownTimeout = requestTimeout + 5*time.Second
	idempotencyHdr  = "Idempotency-Key"
)

// Server is the HTTP API.
type Server struct {
	backend Backend
	cfg     config.Config
	auth    *orderAuth
	flights map[string]domain.Flight
	log     *slog.Logger
	now     func() time.Time
}

// NewServer needs the API secret (see auth.go): it derives order IDs, order
// access tokens and Update IDs.
func NewServer(b Backend, cfg config.Config, secret []byte, log *slog.Logger) (*Server, error) {
	auth, err := newOrderAuth(secret)
	if err != nil {
		return nil, err
	}
	flights := make(map[string]domain.Flight, len(cfg.Flights))
	for _, f := range cfg.Flights {
		flights[f.ID] = f
	}
	return &Server{backend: b, cfg: cfg, auth: auth, flights: flights, log: log, now: time.Now}, nil
}

// Handler returns the full handler with all middleware applied.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /api/flights", s.listFlights)
	mux.HandleFunc("GET /api/flights/{flightId}/seats", s.flightSeats)
	mux.HandleFunc("POST /api/orders", s.createOrder)
	mux.HandleFunc("GET /api/orders/{orderId}", s.getOrder)
	mux.HandleFunc("PUT /api/orders/{orderId}/seats", s.updateSeats)
	mux.HandleFunc("POST /api/orders/{orderId}/payment", s.submitPayment)
	mux.HandleFunc("POST /api/orders/{orderId}/cancel", s.cancelOrder)
	// Any other /api/ path is an API 404 in the API's JSON error format, never
	// the web app's index.html.
	mux.HandleFunc("/api/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "NotFound", "no such API endpoint")
	})
	if s.cfg.StaticDir != "" {
		mux.Handle("/", spaHandler(s.cfg.StaticDir))
	}

	// Two limits per client: all API calls, and a much stricter one on new
	// orders, because each order is a workflow that can hold seats.
	apiLimiter := newIPRateLimiter("api", s.cfg.RateLimitRPS, s.cfg.RateLimitBurst, s.cfg.TrustedProxies,
		// /readyz calls Temporal, so it is limited like the API.
		func(r *http.Request) bool { return strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/readyz" })
	createLimiter := newIPRateLimiter("create-order", s.cfg.OrderCreatePerMinute/60, s.cfg.OrderCreateBurst, s.cfg.TrustedProxies,
		func(r *http.Request) bool { return r.Method == http.MethodPost && r.URL.Path == "/api/orders" })
	var h http.Handler = mux
	h = createLimiter.middleware(h)
	h = apiLimiter.middleware(h)
	h = corsMiddleware(s.cfg.AllowedOrigins, h)
	h = securityHeaders(s.cfg.TLSCertFile != "", h)
	h = recoverMiddleware(s.log, h)
	h = logMiddleware(s.log, h) // outermost: gives every request its ID
	return h
}

// ---------- handlers ----------

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.backend.Ready(ctx); err != nil {
		s.log.Warn("not ready", "error", err) // the reason goes to the log, not to the caller
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "Unavailable", "not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) listFlights(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.cfg.Flights)
}

// flightSeats returns the seat map. Anyone may see which seats are free; to
// see an order's own seats marked "mine", the caller must hold that order's token.
func (s *Server) flightSeats(w http.ResponseWriter, r *http.Request) {
	flight, ok := s.flights[r.PathValue("flightId")]
	if !ok {
		writeError(w, http.StatusNotFound, "NotFound", "flight not found")
		return
	}
	viewer := r.URL.Query().Get("orderId")
	if viewer != "" {
		if !validOrderID(viewer) {
			writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "orderId must be a UUID")
			return
		}
		if !s.authorize(w, r, viewer) {
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.GetSeats(ctx, flight.ID, viewer)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

type createOrderBody struct {
	FlightID string `json:"flightId"`
}

// createOrderResponse is the only response that carries the access token.
type createOrderResponse struct {
	domain.OrderView
	AccessToken string `json:"accessToken"`
}

func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	var body createOrderBody
	if !s.decode(w, r, &body) {
		return
	}
	flight, ok := s.flights[body.FlightID]
	if !ok {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "unknown flight")
		return
	}
	// The order ID is derived from the browser's Idempotency-Key, so a retried
	// "create" (e.g. after a timeout) returns the same order and token; only
	// the holder of the key can do that, and the ID does not reveal the key.
	key, ok := s.idempotencyKey(w, r)
	if !ok {
		return
	}
	orderID := s.auth.orderIDFor(key)
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.CreateOrder(ctx, orderID, flight)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view.ServerNow = s.now().UTC()
	w.Header().Set("Location", "/api/orders/"+orderID)
	writeJSON(w, http.StatusCreated, createOrderResponse{OrderView: view, AccessToken: s.auth.tokenFor(orderID)})
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	orderID, ok := s.authorizedOrder(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.GetOrder(ctx, orderID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.writeOrder(w, http.StatusOK, view)
}

func (s *Server) updateSeats(w http.ResponseWriter, r *http.Request) {
	orderID, ok := s.authorizedOrder(w, r)
	if !ok {
		return
	}
	var body domain.UpdateSeatsRequest
	if !s.decode(w, r, &body) {
		return
	}
	if len(body.Legs) == 0 {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "legs are required")
		return
	}
	updateID, ok := s.updateID(w, r, orderID, "seats", body)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.UpdateSeats(ctx, orderID, updateID, body)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.writeOrder(w, http.StatusOK, view)
}

func (s *Server) submitPayment(w http.ResponseWriter, r *http.Request) {
	orderID, ok := s.authorizedOrder(w, r)
	if !ok {
		return
	}
	var body domain.SubmitPaymentRequest
	if !s.decode(w, r, &body) {
		return
	}
	if !domain.ValidPaymentCode(body.Code) {
		writeError(w, http.StatusUnprocessableEntity, domain.ErrInvalidPaymentCode, "payment code must be exactly 5 digits")
		return
	}
	updateID, ok := s.updateID(w, r, orderID, "payment", body)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.SubmitPayment(ctx, orderID, updateID, body)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// 202: the payment runs in the background; poll GET /api/orders/{id}.
	s.writeOrder(w, http.StatusAccepted, view)
}

// ---------- access control ----------

// authorizedOrder reads the order ID from the path and checks its token
// BEFORE anything else runs, so an unauthorized caller never reaches Temporal.
func (s *Server) authorizedOrder(w http.ResponseWriter, r *http.Request) (string, bool) {
	orderID, ok := s.orderID(w, r)
	if !ok || !s.authorize(w, r, orderID) {
		return "", false
	}
	return orderID, true
}

// authorize answers the same 401 for a missing token, a wrong token and an
// order that does not exist, so it reveals nothing about which orders exist.
func (s *Server) authorize(w http.ResponseWriter, r *http.Request, orderID string) bool {
	if s.auth.validToken(orderID, bearerToken(r)) {
		return true
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="orders"`)
	writeError(w, http.StatusUnauthorized, "Unauthorized", "a valid order access token is required")
	return false
}

// updateID turns the Idempotency-Key into a Temporal Update ID that is bound
// to this order, this operation and this exact body (see orderAuth.updateIDFor).
func (s *Server) updateID(w http.ResponseWriter, r *http.Request, orderID, operation string, body any) (string, bool) {
	key, ok := s.idempotencyKey(w, r)
	if !ok {
		return "", false
	}
	id, err := s.auth.updateIDFor(orderID, operation, key, body)
	if err != nil {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "invalid request")
		return "", false
	}
	return id, true
}

// cancelOrder ends an open order and releases its seats. No body. 200 with the
// CANCELLED order; 409 while a payment is running or once the order is closed.
func (s *Server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	orderID, ok := s.authorizedOrder(w, r)
	if !ok {
		return
	}
	updateID, ok := s.updateID(w, r, orderID, "cancel", struct{}{})
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	view, err := s.backend.CancelOrder(ctx, orderID, updateID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.writeOrder(w, http.StatusOK, view)
}

// ---------- helpers ----------

func (s *Server) writeOrder(w http.ResponseWriter, status int, view domain.OrderView) {
	view.ServerNow = s.now().UTC()
	writeJSON(w, status, view)
}

func (s *Server) orderID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("orderId")
	if !validOrderID(id) {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "order id must be a UUID")
		return "", false
	}
	return id, true
}

// idempotencyKey reads the Idempotency-Key header: a random (version 4) UUID.
// Without one, a fresh key is generated: the request still works but a retry
// is not deduplicated. The key decides the order ID, so a guessable key (the
// nil UUID, a time-based v1) could collide with another client's order; only
// random keys are accepted.
func (s *Server) idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := r.Header.Get(idempotencyHdr)
	if key == "" {
		return uuid.NewString(), true
	}
	if !validUUID(key, 4) {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "Idempotency-Key must be a random (version 4) UUID")
		return "", false
	}
	return strings.ToLower(key), true
}

// validOrderID: order IDs are derived by the server (orderAuth.orderIDFor) as
// version 8 UUIDs, so nothing else can name an order.
func validOrderID(id string) bool { return validUUID(id, 8) }

// validUUID: a UUID in its canonical text form, RFC 4122 variant, of this version.
func validUUID(id string, version uuid.Version) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.String() == strings.ToLower(id) && u.Variant() == uuid.RFC4122 && u.Version() == version
}

// decode reads a JSON body strictly. Only application/json is accepted: a
// cross-site HTML form can send text/plain or form data without a CORS
// preflight, but it cannot send application/json.
func (s *Server) decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, domain.ErrInvalidRequest, "Content-Type must be application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, domain.ErrInvalidRequest, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "invalid JSON body")
		return false
	}
	if _, err := dec.Token(); err != io.EOF {
		writeError(w, http.StatusBadRequest, domain.ErrInvalidRequest, "invalid JSON body")
		return false
	}
	return true
}

// fail maps backend errors to HTTP responses. Business errors carry their
// message to the user; infrastructure errors become a generic 503.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "NotFound", "not found")
		return
	}
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		if status, ok := businessStatus[appErr.Type()]; ok {
			writeError(w, status, appErr.Type(), appErr.Message())
			return
		}
	}
	reqID := requestID(r.Context())
	if r.Context().Err() != nil {
		// The caller went away (closed the tab, navigated): nothing is wrong
		// with the backend, and nobody will read the answer.
		s.log.Info("client gave up before the answer", "requestId", reqID, "path", r.URL.Path)
		writeError(w, http.StatusServiceUnavailable, "Unavailable", "request cancelled")
		return
	}
	if isTransient(err) {
		s.log.Warn("backend unavailable", "requestId", reqID, "path", r.URL.Path, "error", err)
		w.Header().Set("Retry-After", "2")
		writeError(w, http.StatusServiceUnavailable, "Unavailable", "the booking service is temporarily unavailable, please retry")
		return
	}
	s.log.Error("unexpected backend error", "requestId", reqID, "path", r.URL.Path, "error", err)
	w.Header().Set("Retry-After", "2")
	writeError(w, http.StatusServiceUnavailable, "Unavailable", "the booking service is temporarily unavailable, please retry")
}

var businessStatus = map[string]int{
	domain.ErrInvalidRequest:     http.StatusBadRequest,
	domain.ErrInvalidPaymentCode: http.StatusUnprocessableEntity,
	domain.ErrSeatUnavailable:    http.StatusConflict,
	domain.ErrInvalidState:       http.StatusConflict,
	domain.ErrHoldExpired:        http.StatusConflict,
}

// isTransient: Temporal is busy, down, or did not answer in time. The SDK
// reports an update that ran out of time as WorkflowUpdateServiceTimeoutOrCanceledError
// wrapping a gRPC DeadlineExceeded, not context.DeadlineExceeded.
func isTransient(err error) bool {
	var (
		unavailable   *serviceerror.Unavailable
		exhausted     *serviceerror.ResourceExhausted
		deadline      *serviceerror.DeadlineExceeded
		canceled      *serviceerror.Canceled
		updateTimeout *client.WorkflowUpdateServiceTimeoutOrCanceledError
	)
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.As(err, &unavailable) || errors.As(err, &exhausted) || errors.As(err, &deadline) ||
		errors.As(err, &canceled) || errors.As(err, &updateTimeout) || isAppType(err, "Unavailable")
}

func isAppType(err error, t string) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.Type() == t
}

type errorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	var b errorBody
	b.Error.Code, b.Error.Message = code, msg
	writeJSON(w, status, b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// spaHandler serves the built React app and falls back to index.html so
// deep links like /orders/<id> survive a page reload.
func spaHandler(dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := filepath.Join(dir, filepath.Clean("/"+r.URL.Path))
		if st, err := os.Stat(p); err != nil || st.IsDir() {
			http.ServeFile(w, r, filepath.Join(dir, "index.html"))
			return
		}
		fs.ServeHTTP(w, r)
	})
}
