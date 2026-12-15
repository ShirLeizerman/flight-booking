package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"flightbooking/internal/config"
)

// orderAuth turns the server's secret into three things, all without storing
// any state:
//
//   - the order ID, derived from the client's Idempotency-Key. A retried
//     create gets the same order, yet the ID (which appears in URLs, logs and
//     the Temporal UI) does not reveal the key.
//   - the order access token = HMAC(secret, order ID). It is returned once, at
//     creation, and every later call about the order must present it. Knowing
//     an order ID is therefore not enough to read, change or pay for it.
//   - the Update ID for a seat change or payment, derived from the key AND the
//     request, so a key only deduplicates the identical request. The payment
//     code is part of that input, which is why it is an HMAC (a plain hash of
//     a 5-digit code could be reversed by trying all 100 000 codes).
type orderAuth struct {
	secret []byte
}

const minSecretBytes = 32

func newOrderAuth(secret []byte) (*orderAuth, error) {
	if len(secret) < minSecretBytes {
		return nil, fmt.Errorf("API secret must be at least %d bytes", minSecretBytes)
	}
	return &orderAuth{secret: secret}, nil
}

// LoadAPISecret reads the base64 secret file created by `make keys`.
func LoadAPISecret(path string) ([]byte, error) {
	data, err := config.ReadSecretFile(path)
	if err != nil {
		return nil, fmt.Errorf("read API secret (create it with `make keys`): %w", err)
	}
	secret, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, errors.New("API secret file is not valid base64") // never echo the content
	}
	if len(secret) < minSecretBytes {
		return nil, fmt.Errorf("API secret must be at least %d bytes", minSecretBytes)
	}
	return secret, nil
}

func (a *orderAuth) mac(purpose string, parts ...[]byte) []byte {
	m := hmac.New(sha256.New, a.secret)
	m.Write([]byte(purpose))
	for _, p := range parts {
		// Length-prefix every part so ("ab","c") and ("a","bc") differ.
		fmt.Fprintf(m, "|%d|", len(p))
		m.Write(p)
	}
	return m.Sum(nil)
}

// orderIDFor derives the order ID from the client's Idempotency-Key.
func (a *orderAuth) orderIDFor(idempotencyKey string) string {
	var u uuid.UUID
	copy(u[:], a.mac("order-id", []byte(idempotencyKey)))
	u[6] = (u[6] & 0x0f) | 0x80 // version 8: custom (RFC 9562)
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 variant
	return u.String()
}

// tokenFor is the order's access token.
func (a *orderAuth) tokenFor(orderID string) string {
	return base64.RawURLEncoding.EncodeToString(a.mac("order-token", []byte(orderID)))
}

// validToken compares in constant time, so timing does not reveal the token.
func (a *orderAuth) validToken(orderID, token string) bool {
	want := a.tokenFor(orderID)
	return token != "" && hmac.Equal([]byte(token), []byte(want))
}

// updateIDFor binds the Idempotency-Key to the operation and its exact body.
func (a *orderAuth) updateIDFor(orderID, operation, idempotencyKey string, body any) (string, error) {
	canonical, err := json.Marshal(body) // struct fields marshal in a fixed order
	if err != nil {
		return "", err
	}
	sum := a.mac("update-id", []byte(orderID), []byte(operation), []byte(idempotencyKey), canonical)
	return operation + "-" + base64.RawURLEncoding.EncodeToString(sum[:18]), nil
}

// bearerToken reads "Authorization: Bearer <token>".
func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	scheme, token, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}
