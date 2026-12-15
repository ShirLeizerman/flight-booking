// Package domain holds the types shared by the API, the workflows and the activities.
package domain

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

// ---------- Flights and seats ----------

// Flight is a bookable flight. Seats are laid out as Rows × SeatLetters (e.g. 12A).
type Flight struct {
	ID          string    `json:"id"`
	From        string    `json:"from"`
	To          string    `json:"to"`
	DepartureAt time.Time `json:"departureAt"`
	Rows        int       `json:"rows"`
	SeatLetters string    `json:"seatLetters"`
	PriceCents  int64     `json:"priceCents"`
}

// SeatIDs returns every seat of the flight in display order.
func (f Flight) SeatIDs() []string {
	ids := make([]string, 0, f.Rows*len(f.SeatLetters))
	for r := 1; r <= f.Rows; r++ {
		for _, l := range f.SeatLetters {
			ids = append(ids, fmt.Sprintf("%d%c", r, l))
		}
	}
	return ids
}

// HasSeat reports whether the seat exists on this flight.
func (f Flight) HasSeat(seat string) bool {
	var row int
	var letter rune
	if n, err := fmt.Sscanf(seat, "%d%c", &row, &letter); n != 2 || err != nil {
		return false
	}
	return fmt.Sprintf("%d%c", row, letter) == seat && row >= 1 && row <= f.Rows && strings.ContainsRune(f.SeatLetters, letter)
}

// SeedFlights is the demo inventory.
func SeedFlights() []Flight {
	day := time.Date(2027, 1, 20, 0, 0, 0, 0, time.UTC)
	return []Flight{
		{ID: "LY001", From: "TLV", To: "JFK", DepartureAt: day.Add(23*time.Hour + 30*time.Minute), Rows: 20, SeatLetters: "ABCDEF", PriceCents: 89900},
		{ID: "LY315", From: "TLV", To: "LHR", DepartureAt: day.Add(8 * time.Hour), Rows: 15, SeatLetters: "ABCDEF", PriceCents: 42000},
		{ID: "LY081", From: "TLV", To: "BKK", DepartureAt: day.Add(19*time.Hour + 45*time.Minute), Rows: 25, SeatLetters: "ABCDEFGH", PriceCents: 61500},
	}
}

// SeatStatus as seen by one viewer (one order).
type SeatStatus string

const (
	SeatFree   SeatStatus = "free"
	SeatHeld   SeatStatus = "held"   // held by someone else
	SeatBooked SeatStatus = "booked" // booked by someone else
	SeatMine   SeatStatus = "mine"   // held or booked by the viewing order
)

type SeatView struct {
	ID     string     `json:"id"`
	Status SeatStatus `json:"status"`
}

type FlightSeatsView struct {
	Flight Flight     `json:"flight"`
	Seats  []SeatView `json:"seats"`
}

// ---------- Orders ----------

type OrderStatus string

const (
	StatusCreated   OrderStatus = "CREATED"
	StatusSeatsHeld OrderStatus = "SEATS_HELD"
	StatusPaying    OrderStatus = "PAYING"
	StatusConfirmed OrderStatus = "CONFIRMED"
	StatusExpired   OrderStatus = "EXPIRED"
	StatusFailed    OrderStatus = "FAILED"    // payment failed on every allowed Pay click, or the charge was declined
	StatusCancelled OrderStatus = "CANCELLED" // the user cancelled; seats released, nothing charged
)

func (s OrderStatus) Terminal() bool {
	return s == StatusConfirmed || s == StatusExpired || s == StatusFailed || s == StatusCancelled
}

// Leg is one flight within an order. Orders carry a list of legs so a
// multi-flight (connecting) order can be added without changing the model;
// today exactly one leg is accepted.
type Leg struct {
	FlightID string   `json:"flightId"`
	Seats    []string `json:"seats"`
}

// OrderView is what the user may see. It deliberately has no payment code and
// no attempt counter.
type OrderView struct {
	OrderID    string      `json:"orderId"`
	FlightID   string      `json:"flightId"`
	Status     OrderStatus `json:"status"`
	Legs       []Leg       `json:"legs"`
	ExpiresAt  *time.Time  `json:"expiresAt,omitempty"`
	TotalCents int64       `json:"totalCents"`
	Message    string      `json:"message,omitempty"`
	// HoldLimitAt is the latest moment the seats can be held, however often
	// the timer is refreshed (first hold + MaxHoldDuration).
	HoldLimitAt *time.Time `json:"holdLimitAt,omitempty"`
	// ServerNow is filled in by the API so the browser can correct clock skew.
	ServerNow time.Time `json:"serverNow"`
	// Revision goes up every time anything above (except ServerNow) changes.
	// Answers can reach the browser out of order (a slow answer, or a retry
	// answered from the first result), so the browser shows a view only if
	// its revision is not lower than the one on screen.
	Revision int `json:"revision"`
}

// ---------- Update / activity payloads ----------

type UpdateSeatsRequest struct {
	Legs []Leg `json:"legs"`
}

// SubmitPaymentRequest carries the secret payment code. It travels only as an
// encrypted Temporal payload (temporalx codec), is never logged or returned,
// and feeds the Update ID only through an HMAC (api/auth.go).
type SubmitPaymentRequest struct {
	Code string `json:"code"`
}

// HoldSeatsRequest replaces an order's holds on a flight with exactly Seats.
type HoldSeatsRequest struct {
	FlightID string    `json:"flightId"`
	OrderID  string    `json:"orderId"`
	Seats    []string  `json:"seats"`
	Deadline time.Time `json:"deadline"` // expiresAt + Grace: the flight's backup expiry
	// ExpectedGeneration is the generation of the order's holds that this
	// change is based on (from the flight's last answer; 0 before the first).
	// The flight refuses the change (ErrStaleHolds) if the order's holds have
	// moved on since, so a late or repeated old request can never overwrite
	// newer state.
	ExpectedGeneration int `json:"expectedGeneration"`
}

// SettleRefundRequest is an operator's statement that an order's pending
// refund was made by hand (in the provider's dashboard): the order stops
// retrying it. Only reachable through Temporal (cmd/ops), never the REST API.
type SettleRefundRequest struct {
	By        string `json:"by"`        // who settled it
	Reference string `json:"reference"` // the provider's refund ID or a ticket
}

type ReleaseSeatsRequest struct {
	FlightID string `json:"flightId"`
	OrderID  string `json:"orderId"`
}

// ConfirmSeatsRequest turns an order's holds into bookings. There is no seat
// list: the flight books exactly what it holds for the order, provided the
// order's copy is current (ExpectedGeneration), and answers with the booking.
type ConfirmSeatsRequest struct {
	FlightID           string `json:"flightId"`
	OrderID            string `json:"orderId"`
	ExpectedGeneration int    `json:"expectedGeneration"`
}

// OrderHolds is the flight's answer about one order. The flight is the only
// owner of which seats an order holds or has booked; the order keeps a copy
// of the latest answer and never repairs it by writing, only by asking again.
type OrderHolds struct {
	// Generation increases with every change to this order's holds or
	// bookings (and with every SyncHolds, which fences off older requests).
	Generation int      `json:"generation"`
	Held       []string `json:"held,omitempty"`
	Booked     []string `json:"booked,omitempty"`
	// HeldUntil is when the flight's backup expiry frees the Held seats (the
	// Deadline of the request that set them); zero when nothing is held. The
	// order takes its countdown from it, so the two never disagree, even when
	// the request that set the seats was not the one the order last sent.
	HeldUntil time.Time `json:"heldUntil,omitempty"`
}

type ValidatePaymentRequest struct {
	OrderID string `json:"orderId"`
	Code    string `json:"code"`
	// MaxAttempts is the retry policy's attempt count. The simulated gateway
	// uses it to turn the per-payment failure rate into a per-attempt rate.
	MaxAttempts int `json:"maxAttempts"`
}

type ChargeRequest struct {
	OrderID        string `json:"orderId"`
	AmountCents    int64  `json:"amountCents"`
	IdempotencyKey string `json:"idempotencyKey"` // sent to the provider: a retry never charges twice
}

type ChargeResult struct {
	ChargeID string `json:"chargeId"`
}

type ConfirmationRequest struct {
	OrderID  string   `json:"orderId"`
	FlightID string   `json:"flightId"`
	Seats    []string `json:"seats"`
	ChargeID string   `json:"chargeId"`
}

// ---------- Error types (ApplicationError.Type values, mapped to HTTP codes by the API) ----------

const (
	ErrInvalidRequest     = "InvalidRequest"     // 400
	ErrInvalidPaymentCode = "InvalidPaymentCode" // 422
	ErrSeatUnavailable    = "SeatUnavailable"    // 409
	ErrInvalidState       = "InvalidState"       // 409
	ErrHoldExpired        = "HoldExpired"        // 409
	ErrChargeDeclined     = "ChargeDeclined"
	// ErrStaleHolds: a seat change was based on an older picture of the
	// order's holds than the flight has; nothing was changed.
	ErrStaleHolds = "StaleHolds"
	// ErrPaymentValidationFailed is a transient validation failure (gateway
	// error or timeout). Retried automatically, up to the payment's attempts.
	ErrPaymentValidationFailed = "PaymentValidationFailed"
	// ErrPaymentDeclined is a payment provider's definite "this code is wrong".
	// Never retried. The simulated gateway does not produce it (its failures
	// are transient), but a real integration must map declines to it.
	ErrPaymentDeclined = "PaymentDeclined"
)

// ---------- Validation helpers ----------

// MaxSeatsPerOrder limits one order (abuse protection).
const MaxSeatsPerOrder = 9

var paymentCodeRe = regexp.MustCompile(`^[0-9]{5}$`)

func ValidPaymentCode(code string) bool { return paymentCodeRe.MatchString(code) }

// NormalizeSeats returns the seats sorted, and an error if any is invalid or duplicated.
func NormalizeSeats(f Flight, seats []string) ([]string, error) {
	if len(seats) == 0 {
		return nil, fmt.Errorf("select at least one seat")
	}
	if len(seats) > MaxSeatsPerOrder {
		return nil, fmt.Errorf("at most %d seats per order", MaxSeatsPerOrder)
	}
	seen := make(map[string]bool, len(seats))
	out := make([]string, 0, len(seats))
	for _, s := range seats {
		s = strings.ToUpper(strings.TrimSpace(s))
		if !f.HasSeat(s) {
			return nil, fmt.Errorf("seat %q does not exist on flight %s", s, f.ID)
		}
		if seen[s] {
			return nil, fmt.Errorf("seat %s selected twice", s)
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out, nil
}

// FlightWorkflowID and OrderWorkflowID are the stable workflow IDs.
func FlightWorkflowID(flightID string) string { return "flight-" + flightID }
func OrderWorkflowID(orderID string) string   { return "order-" + orderID }
