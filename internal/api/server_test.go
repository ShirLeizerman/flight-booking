package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// idemKey is a client Idempotency-Key; the server derives the order ID from it.
const idemKey = "0b6f4c0e-6a49-4a43-9d2a-7c3b1f6f8e21"

var testSecret = bytes.Repeat([]byte{42}, 32)

// testAuth derives the same IDs and tokens as the test server.
func testAuth(t *testing.T) *orderAuth {
	t.Helper()
	a, err := newOrderAuth(testSecret)
	require.NoError(t, err)
	return a
}

type fakeBackend struct {
	createdIDs  []string
	updateIDs   []string
	paymentReqs []domain.SubmitPaymentRequest
	seatViewers []string
	err         error
	readyErr    error
}

func (f *fakeBackend) CreateOrder(_ context.Context, id string, _ domain.Flight) (domain.OrderView, error) {
	f.createdIDs = append(f.createdIDs, id)
	return domain.OrderView{OrderID: id, FlightID: "LY001", Status: domain.StatusCreated}, f.err
}
func (f *fakeBackend) GetOrder(_ context.Context, id string) (domain.OrderView, error) {
	return domain.OrderView{OrderID: id, FlightID: "LY001", Status: domain.StatusCreated}, f.err
}
func (f *fakeBackend) UpdateSeats(_ context.Context, id, updateID string, _ domain.UpdateSeatsRequest) (domain.OrderView, error) {
	f.updateIDs = append(f.updateIDs, updateID)
	return domain.OrderView{OrderID: id, Status: domain.StatusSeatsHeld}, f.err
}
func (f *fakeBackend) SubmitPayment(_ context.Context, id, updateID string, req domain.SubmitPaymentRequest) (domain.OrderView, error) {
	f.updateIDs = append(f.updateIDs, updateID)
	f.paymentReqs = append(f.paymentReqs, req)
	return domain.OrderView{OrderID: id, Status: domain.StatusPaying}, f.err
}
func (f *fakeBackend) CancelOrder(_ context.Context, id, updateID string) (domain.OrderView, error) {
	f.updateIDs = append(f.updateIDs, updateID)
	return domain.OrderView{OrderID: id, Status: domain.StatusCancelled}, f.err
}
func (f *fakeBackend) GetSeats(_ context.Context, flightID, viewer string) (domain.FlightSeatsView, error) {
	f.seatViewers = append(f.seatViewers, viewer)
	return domain.FlightSeatsView{Flight: domain.Flight{ID: flightID}}, f.err
}
func (f *fakeBackend) Ready(context.Context) error { return f.readyErr }

func testServer(b Backend, mutate ...func(*config.Config)) http.Handler {
	cfg := config.Config{
		AllowedOrigins: []string{"http://localhost:5173"},
		RateLimitRPS:   1000, RateLimitBurst: 1000,
		OrderCreatePerMinute: 60000, OrderCreateBurst: 1000,
		Flights: domain.SeedFlights(),
	}
	for _, m := range mutate {
		m(&cfg)
	}
	s, err := NewServer(b, cfg, testSecret, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		panic(err)
	}
	s.now = func() time.Time { return time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC) }
	return s.Handler()
}

func do(h http.Handler, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var b errorBody
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &b))
	return b.Error.Code
}

// createOrder creates an order and returns its ID and access token.
func createOrder(t *testing.T, h http.Handler, key string) (string, string) {
	t.Helper()
	rec := do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Idempotency-Key", key)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var resp createOrderResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.NotEmpty(t, resp.AccessToken)
	return resp.OrderID, resp.AccessToken
}

func bearer(token string) []string { return []string{"Authorization", "Bearer " + token} }

// ---------- order IDs and access tokens ----------

func TestCreateOrderIsIdempotentAndHidesTheKey(t *testing.T) {
	b := &fakeBackend{}
	h := testServer(b)
	id1, tok1 := createOrder(t, h, idemKey)
	id2, tok2 := createOrder(t, h, idemKey) // a retried create
	require.Equal(t, id1, id2, "same key, same order")
	require.Equal(t, tok1, tok2, "the retry gets the same token")
	require.NotEqual(t, idemKey, id1, "the order ID does not reveal the key")
	require.True(t, validOrderID(id1))
	require.Equal(t, []string{id1, id1}, b.createdIDs)

	otherID, otherTok := createOrder(t, h, "11111111-2222-4333-8444-555555555555")
	require.NotEqual(t, id1, otherID)
	require.NotEqual(t, tok1, otherTok)
}

func TestOrderEndpointsRequireTheOrdersToken(t *testing.T) {
	b := &fakeBackend{}
	h := testServer(b)
	id, token := createOrder(t, h, idemKey)
	_, otherToken := createOrder(t, h, "11111111-2222-4333-8444-555555555555")

	calls := []struct{ method, path, body string }{
		{"GET", "/api/orders/" + id, ""},
		{"PUT", "/api/orders/" + id + "/seats", `{"legs":[{"flightId":"LY001","seats":["1A"]}]}`},
		{"POST", "/api/orders/" + id + "/payment", `{"code":"12345"}`},
		{"POST", "/api/orders/" + id + "/cancel", ""},
		{"GET", "/api/flights/LY001/seats?orderId=" + id, ""},
	}
	for _, c := range calls {
		t.Run(c.method+" "+c.path, func(t *testing.T) {
			for name, headers := range map[string][]string{
				"no token":           nil,
				"another order's":    bearer(otherToken),
				"garbage":            bearer("x"),
				"token without type": {"Authorization", token},
			} {
				rec := do(h, c.method, c.path, c.body, headers...)
				require.Equal(t, http.StatusUnauthorized, rec.Code, name)
				require.Equal(t, "Unauthorized", errCode(t, rec), name)
				require.NotEmpty(t, rec.Header().Get("WWW-Authenticate"), name)
			}
			rec := do(h, c.method, c.path, c.body, bearer(token)...)
			require.Less(t, rec.Code, 300, "the right token works: %s", rec.Body.String())
		})
	}
	require.Len(t, b.updateIDs, 3, "only the authorized seat change, payment and cancel reached the backend")
}

func TestCancelOrder(t *testing.T) {
	b := &fakeBackend{}
	h := testServer(b)
	id, token := createOrder(t, h, idemKey)
	rec := do(h, "POST", "/api/orders/"+id+"/cancel", "", append(bearer(token), "Idempotency-Key", idemKey)...)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var v domain.OrderView
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &v))
	require.Equal(t, domain.StatusCancelled, v.Status)
	require.True(t, strings.HasPrefix(b.updateIDs[0], "cancel-"), "the cancel has its own Update ID namespace")
}

func TestUnknownOrderLooksLikeAWrongToken(t *testing.T) {
	h := testServer(&fakeBackend{})
	rec := do(h, "GET", "/api/orders/22222222-3333-8444-8555-666666666666", "", bearer("whatever")...)
	require.Equal(t, http.StatusUnauthorized, rec.Code, "no 404 oracle for which orders exist")
}

func TestSeatMapWithoutViewerNeedsNoToken(t *testing.T) {
	b := &fakeBackend{}
	rec := do(testServer(b), "GET", "/api/flights/LY001/seats", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, []string{""}, b.seatViewers)
}

// ---------- idempotency keys become Update IDs bound to the request ----------

func TestUpdateIDIsBoundToKeyOperationAndBody(t *testing.T) {
	b := &fakeBackend{}
	h := testServer(b)
	id, token := createOrder(t, h, idemKey)
	auth := append(bearer(token), "Idempotency-Key", idemKey)

	do(h, "PUT", "/api/orders/"+id+"/seats", `{"legs":[{"flightId":"LY001","seats":["1A"]}]}`, auth...)
	do(h, "PUT", "/api/orders/"+id+"/seats", `{"legs":[{"flightId":"LY001","seats":["1A"]}]}`, auth...) // retry
	do(h, "PUT", "/api/orders/"+id+"/seats", `{"legs":[{"flightId":"LY001","seats":["2B"]}]}`, auth...) // same key, other body
	do(h, "POST", "/api/orders/"+id+"/payment", `{"code":"12345"}`, auth...)                            // same key, other endpoint
	require.Len(t, b.updateIDs, 4)
	require.Equal(t, b.updateIDs[0], b.updateIDs[1], "an identical retry is deduplicated")
	require.NotEqual(t, b.updateIDs[0], b.updateIDs[2], "a different body is a different request")
	require.NotEqual(t, b.updateIDs[0], b.updateIDs[3], "a different operation is a different request")
	for _, u := range b.updateIDs {
		require.NotContains(t, u, idemKey)
		require.NotContains(t, u, "12345", "the code cannot be read from the Update ID")
	}
}

// ---------- input validation ----------

func TestCreateOrderValidation(t *testing.T) {
	h := testServer(&fakeBackend{})
	require.Equal(t, http.StatusBadRequest, do(h, "POST", "/api/orders", `{"flightId":"NOPE"}`).Code)
	require.Equal(t, http.StatusBadRequest, do(h, "POST", "/api/orders", `{"flightId":"LY001","x":1}`).Code, "unknown fields are rejected")
	require.Equal(t, http.StatusBadRequest, do(h, "POST", "/api/orders", `{"flightId":"LY001"}{}`).Code, "trailing data is rejected")
	require.Equal(t, http.StatusBadRequest, do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Idempotency-Key", "../../etc").Code)
	// Valid JSON for an existing flight, made large with whitespace: without the
	// size limit it would be accepted (201), so 413 proves the limit works.
	big := `{"flightId":"LY001"` + strings.Repeat(" ", 20000) + `}`
	require.Equal(t, http.StatusRequestEntityTooLarge, do(h, "POST", "/api/orders", big).Code, "body size is limited")
}

func TestOnlyJSONBodiesAreAccepted(t *testing.T) {
	h := testServer(&fakeBackend{})
	for _, ct := range []string{"text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x", ""} {
		rec := do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Content-Type", ct)
		require.Equal(t, http.StatusUnsupportedMediaType, rec.Code, "content type %q (a cross-site form can send it)", ct)
	}
	rec := do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Content-Type", "application/json; charset=utf-8")
	require.Equal(t, http.StatusCreated, rec.Code)
}

func TestOrderIDMustBeUUID(t *testing.T) {
	h := testServer(&fakeBackend{})
	rec := do(h, "GET", "/api/orders/not-a-uuid", "")
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestGetOrderIncludesServerTime(t *testing.T) {
	h := testServer(&fakeBackend{})
	id, token := createOrder(t, h, idemKey)
	rec := do(h, "GET", "/api/orders/"+id, "", bearer(token)...)
	require.Equal(t, http.StatusOK, rec.Code)
	var v domain.OrderView
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &v))
	require.Equal(t, time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC), v.ServerNow)
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	require.NotContains(t, rec.Body.String(), "accessToken", "the token is only returned at creation")
}

func TestPaymentCodeIsCheckedBeforeTemporal(t *testing.T) {
	b := &fakeBackend{}
	h := testServer(b)
	id, token := createOrder(t, h, idemKey)
	for _, code := range []string{"1234", "123456", "12a45", ""} {
		rec := do(h, "POST", "/api/orders/"+id+"/payment", `{"code":"`+code+`"}`, bearer(token)...)
		require.Equal(t, http.StatusUnprocessableEntity, rec.Code, code)
	}
	require.Empty(t, b.paymentReqs)

	rec := do(h, "POST", "/api/orders/"+id+"/payment", `{"code":"12345"}`, append(bearer(token), "Idempotency-Key", idemKey)...)
	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Len(t, b.paymentReqs, 1)
	require.NotContains(t, rec.Body.String(), "12345", "the code is never echoed back")
}

func TestErrorMapping(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"seat taken", temporal.NewApplicationError("seat 1A is no longer available", domain.ErrSeatUnavailable), http.StatusConflict, domain.ErrSeatUnavailable},
		{"hold expired", temporal.NewApplicationError("expired", domain.ErrHoldExpired), http.StatusConflict, domain.ErrHoldExpired},
		{"closed order", temporal.NewApplicationError("closed", domain.ErrInvalidState), http.StatusConflict, domain.ErrInvalidState},
		{"bad seats", temporal.NewApplicationError("bad", domain.ErrInvalidRequest), http.StatusBadRequest, domain.ErrInvalidRequest},
		{"not found", ErrNotFound, http.StatusNotFound, "NotFound"},
		{"temporal down", serviceerror.NewUnavailable("connection refused"), http.StatusServiceUnavailable, "Unavailable"},
		{"timeout", context.DeadlineExceeded, http.StatusServiceUnavailable, "Unavailable"},
		{"unknown", errors.New("boom"), http.StatusServiceUnavailable, "Unavailable"},
	}
	orderID := testAuth(t).orderIDFor(idemKey)
	token := testAuth(t).tokenFor(orderID)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := testServer(&fakeBackend{err: tc.err})
			rec := do(h, "PUT", "/api/orders/"+orderID+"/seats", `{"legs":[{"flightId":"LY001","seats":["1A"]}]}`, bearer(token)...)
			require.Equal(t, tc.wantStatus, rec.Code)
			require.Equal(t, tc.wantCode, errCode(t, rec))
			if tc.wantStatus == http.StatusServiceUnavailable {
				require.NotEmpty(t, rec.Header().Get("Retry-After"))
				require.NotContains(t, rec.Body.String(), "connection refused", "internal details are not leaked")
			}
		})
	}
}

// ---------- health ----------

func TestReadyz(t *testing.T) {
	require.Equal(t, http.StatusOK, do(testServer(&fakeBackend{}), "GET", "/readyz", "").Code)
	rec := do(testServer(&fakeBackend{readyErr: errors.New("dial tcp 10.0.0.7:7233: refused")}), "GET", "/readyz", "")
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NotContains(t, rec.Body.String(), "Temporal")
	require.NotContains(t, rec.Body.String(), "10.0.0.7", "no internal details")
	require.Equal(t, http.StatusOK, do(testServer(&fakeBackend{readyErr: errors.New("down")}), "GET", "/healthz", "").Code,
		"liveness does not depend on Temporal")
}

// ---------- browser protections ----------

func TestCORSOnlyAllowsConfiguredOrigins(t *testing.T) {
	h := testServer(&fakeBackend{})
	ok := do(h, "OPTIONS", "/api/orders", "", "Origin", "http://localhost:5173")
	require.Equal(t, http.StatusNoContent, ok.Code)
	require.Equal(t, "http://localhost:5173", ok.Header().Get("Access-Control-Allow-Origin"))
	require.Contains(t, ok.Header().Get("Access-Control-Allow-Headers"), "Idempotency-Key")
	require.Contains(t, ok.Header().Get("Access-Control-Allow-Headers"), "Authorization")
	require.Empty(t, ok.Header().Get("Access-Control-Allow-Credentials"), "no cookies are used")

	evil := do(h, "GET", "/api/flights", "", "Origin", "https://evil.example")
	require.Empty(t, evil.Header().Get("Access-Control-Allow-Origin"))
}

func TestSecurityHeaders(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html>"), 0o600))
	h := testServer(&fakeBackend{}, func(c *config.Config) { c.StaticDir = dir })

	page := do(h, "GET", "/orders/abc", "")
	require.Equal(t, http.StatusOK, page.Code)
	csp := page.Header().Get("Content-Security-Policy")
	require.Contains(t, csp, "script-src 'self'")
	require.Contains(t, csp, "frame-ancestors 'none'")
	require.NotContains(t, csp, "unsafe-inline")
	require.Equal(t, "nosniff", page.Header().Get("X-Content-Type-Options"))
	require.Empty(t, page.Header().Get("Strict-Transport-Security"), "no HSTS over plain HTTP")

	api := do(h, "GET", "/api/flights", "")
	require.Equal(t, "default-src 'none'; frame-ancestors 'none'", api.Header().Get("Content-Security-Policy"))

	tlsServer := testServer(&fakeBackend{}, func(c *config.Config) { c.TLSCertFile, c.TLSKeyFile = "c", "k" })
	require.Contains(t, do(tlsServer, "GET", "/api/flights", "").Header().Get("Strict-Transport-Security"), "max-age=")
}

// ---------- rate limits ----------

func TestRateLimit(t *testing.T) {
	h := testServer(&fakeBackend{}, func(c *config.Config) { c.RateLimitRPS = 1; c.RateLimitBurst = 3 })
	codes := map[int]int{}
	for range 6 {
		codes[do(h, "GET", "/api/flights", "").Code]++
	}
	require.Equal(t, 3, codes[http.StatusOK])
	require.Equal(t, 3, codes[http.StatusTooManyRequests])
}

func TestCreatingOrdersHasItsOwnStricterLimit(t *testing.T) {
	h := testServer(&fakeBackend{}, func(c *config.Config) { c.OrderCreatePerMinute = 6; c.OrderCreateBurst = 2 })
	codes := map[int]int{}
	for range 4 {
		codes[do(h, "POST", "/api/orders", `{"flightId":"LY001"}`).Code]++
	}
	require.Equal(t, 2, codes[http.StatusCreated])
	require.Equal(t, 2, codes[http.StatusTooManyRequests])
	rec := do(h, "POST", "/api/orders", `{"flightId":"LY001"}`)
	require.Equal(t, "10", rec.Header().Get("Retry-After"), "6 per minute = one every 10 s")
	require.Equal(t, http.StatusOK, do(h, "GET", "/api/flights", "").Code, "other calls are not affected")
}

func TestClientIP(t *testing.T) {
	proxy := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	req := func(remote string, xff ...string) *http.Request {
		r := httptest.NewRequest("GET", "/api/flights", nil)
		r.RemoteAddr = remote
		for _, v := range xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		return r
	}
	ip := func(r *http.Request, trusted []netip.Prefix) string { return clientIP(r, trusted).String() }

	require.Equal(t, "203.0.113.9", ip(req("203.0.113.9:5000", "1.2.3.4"), nil), "XFF is ignored without trusted proxies")
	require.Equal(t, "203.0.113.9", ip(req("203.0.113.9:5000", "1.2.3.4"), proxy), "XFF is ignored from an untrusted peer")
	require.Equal(t, "198.51.100.7", ip(req("10.1.1.1:5000", "6.6.6.6, 198.51.100.7"), proxy), "right-most untrusted hop; the forged left part is ignored")
	require.Equal(t, "198.51.100.7", ip(req("10.1.1.1:5000", "198.51.100.7, 10.2.2.2"), proxy), "trusted hops are skipped")
	require.Equal(t, "10.1.1.1", ip(req("10.1.1.1:5000", "not-an-ip"), proxy), "malformed XFF falls back to the peer")

	key := func(ip string) string { k := limitKeys(netip.MustParseAddr(ip)); return k[len(k)-1].key }
	a, b, c := key("2001:db8:1:2:aaaa::1"), key("2001:db8:1:2:bbbb::2"), key("2001:db8:1:3::1")
	require.Equal(t, a, b, "one IPv6 /64 is one client")
	require.NotEqual(t, a, c)
	require.Equal(t, "2001:db8:1::/48", limitKeys(netip.MustParseAddr("2001:db8:1:3::1"))[0].key, "and its /48 is counted too")
	require.Equal(t, "192.0.2.1", key(netip.MustParseAddr("::ffff:192.0.2.1").Unmap().String()))
}

func TestLimiterMemoryIsBounded(t *testing.T) {
	l := newIPRateLimiter("t", 1, 1, nil, func(*http.Request) bool { return true })
	l.lastSweep = time.Now() // no sweep during the test
	for i := 0; i < maxTrackedClients; i++ {
		l.clients[strconv.Itoa(i)] = &clientLimiter{limiter: l.overflow, lastSeen: time.Now()}
	}
	one := limitKey{key: "new-client-1", scale: 1}
	two := limitKey{key: "new-client-2", scale: 1}
	require.True(t, l.allow(one), "the overflow bucket has one token")
	require.False(t, l.allow(two), "new clients share the overflow bucket")
	require.Len(t, l.clients, maxTrackedClients, "the table did not grow")
}

// Many /64s from one /48 share the /48's bucket (networkScale × one client),
// so an attacker with a large IPv6 block cannot fill the table quickly.
func TestLimiterCapsAnIPv6NetworkAsAWhole(t *testing.T) {
	l := newIPRateLimiter("t", 0.001, 1, nil, func(*http.Request) bool { return true })
	allowed := 0
	for i := 0; i < 100; i++ {
		addr := netip.MustParseAddr(fmt.Sprintf("2001:db8:1:%x::1", i)) // 100 different /64s, one /48
		if l.allow(limitKeys(addr)...) {
			allowed++
		}
	}
	require.Equal(t, networkScale, allowed, "one /48 gets networkScale × one client's burst")
	require.LessOrEqual(t, len(l.clients), networkScale+1, "refused requests create no /64 entries")
	require.True(t, l.allow(limitKeys(netip.MustParseAddr("2001:db8:2::1"))...), "another /48 is not affected")
}

// Idle clients are forgotten (memory does not grow forever), without a
// background goroutine.
func TestLimiterForgetsIdleClients(t *testing.T) {
	now := time.Now()
	l := newIPRateLimiter("t", 1, 1, nil, func(*http.Request) bool { return true })
	l.now = func() time.Time { return now }
	require.True(t, l.allow(limitKeys(netip.MustParseAddr("192.0.2.1"))...))
	now = now.Add(idleAfter + sweepEvery + time.Second)
	require.True(t, l.allow(limitKeys(netip.MustParseAddr("192.0.2.2"))...))
	require.NotContains(t, l.clients, "192.0.2.1")
}

// An unknown API path answers in the API's JSON error format, also when the
// server serves the web app (it must never return index.html for /api/...).
func TestUnknownAPIPathIsAJSON404(t *testing.T) {
	for _, staticDir := range []string{"", t.TempDir()} {
		h := testServer(&fakeBackend{}, func(c *config.Config) { c.StaticDir = staticDir })
		rec := do(h, "GET", "/api/nope", "")
		require.Equal(t, http.StatusNotFound, rec.Code, "static dir %q", staticDir)
		require.Contains(t, rec.Body.String(), `"code":"NotFound"`)
		require.Equal(t, "application/json", strings.Split(rec.Header().Get("Content-Type"), ";")[0])
	}
}

// The Idempotency-Key decides the order ID, so only random (v4) UUIDs are
// accepted: a nil or time-based key could be guessed and collide with another
// client's order. Order IDs are the server's own (v8); nothing else names one.
func TestOnlyRandomKeysAndServerOrderIDsAreAccepted(t *testing.T) {
	h := testServer(&fakeBackend{})
	for _, key := range []string{
		"00000000-0000-0000-0000-000000000000", // nil
		"6ba7b810-9dad-11d1-80b4-00c04fd430c8", // v1 (time-based)
		"22222222-3333-8444-8555-666666666666", // v8
	} {
		rec := do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Idempotency-Key", key)
		require.Equal(t, http.StatusBadRequest, rec.Code, key)
	}
	require.Equal(t, http.StatusCreated, do(h, "POST", "/api/orders", `{"flightId":"LY001"}`, "Idempotency-Key", idemKey).Code)

	v4 := "22222222-3333-4444-8555-666666666666"
	require.Equal(t, http.StatusBadRequest, do(h, "GET", "/api/orders/"+v4, "", bearer("whatever")...).Code)
}
