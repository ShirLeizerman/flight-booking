package workflows

import (
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"flightbooking/internal/domain"
)

// Names of the FlightWorkflow's updates and query.
const (
	UpdateHoldSeats     = "HoldSeats"
	UpdateReleaseSeats  = "ReleaseSeats"
	UpdateConfirmSeats  = "ConfirmSeats"
	UpdateCancelBooking = "CancelBooking"
	UpdateSyncHolds     = "SyncHolds"
	QueryGetSeats       = "GetSeats"
)

// genRetention: a generation entry for an order with no holds and no bookings
// is dropped at ContinueAsNew once it has been idle this long. An order talks
// to the flight only within its first ~2 hours, so it is long gone by then.
const genRetention = 24 * time.Hour

// SeatHold is a temporary hold of one seat by one order.
type SeatHold struct {
	OrderID  string    `json:"orderId"`
	Deadline time.Time `json:"deadline"` // backup expiry: order expiresAt + Grace
}

// OrderGeneration is how many times an order's holds or bookings on this
// flight have changed (see domain.OrderHolds), and when it last changed.
type OrderGeneration struct {
	Gen int       `json:"gen"`
	At  time.Time `json:"at"`
}

// FlightInput starts (or continues-as-new) a FlightWorkflow.
type FlightInput struct {
	Flight       domain.Flight              `json:"flight"`
	HistoryLimit int                        `json:"historyLimit"`
	Holds        map[string]SeatHold        `json:"holds,omitempty"`       // seat -> hold
	Booked       map[string]string          `json:"booked,omitempty"`      // seat -> orderID
	Generations  map[string]OrderGeneration `json:"generations,omitempty"` // orderID -> generation
}

type flightState struct {
	in      FlightInput
	holds   map[string]SeatHold
	booked  map[string]string
	gens    map[string]OrderGeneration
	version int // bumped on every change; wakes the main loop
}

// FlightWorkflow is an entity workflow that owns the seat inventory of one flight.
//
// It is the ONLY owner of which seats each order holds or has booked. Every
// answer to an order carries the order's holds and their generation; an order
// keeps a copy and, when an answer is lost, asks again (SyncHolds) instead of
// writing its copy back. Changes name the generation they are based on, so a
// stale request is refused rather than applied.
//
// Holds can never race: the validators and handlers here never block (no
// activity, timer or Await), so each update runs from check to write in one
// step of the workflow's single thread, and the next update sees its result.
// Two orders asking for the same seat are therefore serialized, and the
// validator rejects the loser before anything is written to history. Adding
// a blocking call to a handler would break this; keep them non-blocking.
//
// It also enforces the backup expiry: holds whose deadline passed are cleared
// even if the order workflow that owns them never releases them.
func FlightWorkflow(ctx workflow.Context, in FlightInput) error {
	s := &flightState{in: in, holds: in.Holds, booked: in.Booked, gens: in.Generations}
	if s.holds == nil {
		s.holds = map[string]SeatHold{}
	}
	if s.booked == nil {
		s.booked = map[string]string{}
	}
	if s.gens == nil {
		s.gens = map[string]OrderGeneration{}
	}
	if err := s.register(ctx); err != nil {
		return err
	}

	for {
		s.expireHolds(ctx)
		if s.shouldContinueAsNew(ctx) {
			// Let in-flight updates finish first, so no caller loses an answer.
			if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
				return err
			}
			s.expireHolds(ctx)
			s.pruneGenerations(ctx)
			workflow.GetLogger(ctx).Info("continuing as new", "historyLength", workflow.GetInfo(ctx).GetCurrentHistoryLength())
			return workflow.NewContinueAsNewError(ctx, FlightWorkflow, FlightInput{
				Flight: s.in.Flight, HistoryLimit: s.in.HistoryLimit, Holds: s.holds, Booked: s.booked, Generations: s.gens,
			})
		}

		seen := s.version
		changed := func() bool { return s.version != seen || s.shouldContinueAsNew(ctx) }
		next, ok := s.nextDeadline()
		var err error
		if !ok {
			err = workflow.Await(ctx, changed)
		} else {
			// Wake just after the earliest deadline (a hold is valid up to and including its deadline).
			wait := next.Sub(workflow.Now(ctx)) + time.Millisecond
			if wait < time.Millisecond {
				wait = time.Millisecond
			}
			_, err = workflow.AwaitWithTimeout(ctx, wait, changed)
		}
		if err != nil {
			return err // workflow cancelled
		}
	}
}

func (s *flightState) register(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateHoldSeats, s.holdSeats,
		workflow.UpdateHandlerOptions{Validator: s.validateHold}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateReleaseSeats, s.releaseSeats,
		workflow.UpdateHandlerOptions{Validator: s.validateOrderOnly}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateConfirmSeats, s.confirmSeats,
		workflow.UpdateHandlerOptions{Validator: s.validateConfirm}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateCancelBooking, s.cancelBooking,
		workflow.UpdateHandlerOptions{Validator: s.validateOrderOnly}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateSyncHolds, s.syncHolds,
		workflow.UpdateHandlerOptions{Validator: s.validateOrderOnly}); err != nil {
		return err
	}
	return workflow.SetQueryHandler(ctx, QueryGetSeats, s.view)
}

// ---------- HoldSeats: replace this order's holds with exactly these seats ----------

func (s *flightState) validateHold(ctx workflow.Context, req domain.HoldSeatsRequest) error {
	if req.OrderID == "" || req.FlightID != s.in.Flight.ID {
		return invalid("order id and matching flight id are required")
	}
	seats, err := domain.NormalizeSeats(s.in.Flight, req.Seats)
	if err != nil {
		return invalid(err.Error())
	}
	now := workflow.Now(ctx)
	if !req.Deadline.After(now) {
		return invalid("hold deadline must be in the future")
	}
	for seat, owner := range s.booked {
		if owner == req.OrderID {
			return temporal.NewApplicationError(fmt.Sprintf("order already booked seat %s", seat), domain.ErrInvalidState)
		}
	}
	for _, seat := range seats {
		if _, ok := s.booked[seat]; ok {
			return seatTaken(seat)
		}
		if h, ok := s.holds[seat]; ok && h.OrderID != req.OrderID && !now.After(h.Deadline) {
			return seatTaken(seat)
		}
	}
	// Asking for exactly what the order already holds changes nothing, so it
	// is accepted whatever its generation (a repeat of the same request).
	if !slices.Equal(s.heldBy(req.OrderID), seats) && req.ExpectedGeneration != s.gens[req.OrderID].Gen {
		return temporal.NewApplicationError(fmt.Sprintf(
			"seat change is based on an outdated view of the order's seats (generation %d, current %d)",
			req.ExpectedGeneration, s.gens[req.OrderID].Gen), domain.ErrStaleHolds)
	}
	return nil
}

func (s *flightState) holdSeats(ctx workflow.Context, req domain.HoldSeatsRequest) (domain.OrderHolds, error) {
	seats, _ := domain.NormalizeSeats(s.in.Flight, req.Seats) // already validated
	if slices.Equal(s.heldBy(req.OrderID), seats) {
		// A repeat changes nothing, not even the deadline: the deadline belongs
		// to the request that set these seats, and the answer reports it
		// (HeldUntil), so the order counts down to what the flight really holds.
		return s.holdsOf(req.OrderID), nil
	}
	s.dropHolds(req.OrderID)
	for _, seat := range seats {
		s.holds[seat] = SeatHold{OrderID: req.OrderID, Deadline: req.Deadline}
	}
	s.bump(ctx, req.OrderID)
	s.version++
	return s.holdsOf(req.OrderID), nil
}

// ---------- ReleaseSeats / CancelBooking ----------

func (s *flightState) validateOrderOnly(_ workflow.Context, req domain.ReleaseSeatsRequest) error {
	if req.OrderID == "" || req.FlightID != s.in.Flight.ID {
		return invalid("order id and matching flight id are required")
	}
	return nil
}

// releaseSeats drops the order's holds. Idempotent: releasing twice is a no-op.
// It also moves the generation on, so an older hold request arriving late is
// refused instead of holding seats again.
func (s *flightState) releaseSeats(ctx workflow.Context, req domain.ReleaseSeatsRequest) error {
	s.dropHolds(req.OrderID)
	s.bump(ctx, req.OrderID)
	s.version++
	return nil
}

// cancelBooking drops the order's holds AND bookings. Used when a payment
// cycle is cut off or a charge is declined after the seats were booked.
func (s *flightState) cancelBooking(ctx workflow.Context, req domain.ReleaseSeatsRequest) error {
	s.dropHolds(req.OrderID)
	for seat, owner := range s.booked {
		if owner == req.OrderID {
			delete(s.booked, seat)
		}
	}
	s.bump(ctx, req.OrderID)
	s.version++
	return nil
}

// syncHolds answers "what does this order hold?" after an answer was lost. It
// also moves the generation on: any older request still on its way is then
// refused, so the answer stays true. It never fails for business reasons.
func (s *flightState) syncHolds(ctx workflow.Context, req domain.ReleaseSeatsRequest) (domain.OrderHolds, error) {
	s.bump(ctx, req.OrderID)
	s.version++
	return s.holdsOf(req.OrderID), nil
}

// ---------- ConfirmSeats: turn holds into bookings ----------

func (s *flightState) validateConfirm(ctx workflow.Context, req domain.ConfirmSeatsRequest) error {
	if req.OrderID == "" || req.FlightID != s.in.Flight.ID {
		return invalid("order id and matching flight id are required")
	}
	// Book exactly what the flight holds for the order, provided the order's
	// copy of it is current.
	now := workflow.Now(ctx)
	held := s.heldBy(req.OrderID)
	if len(held) == 0 && len(s.bookedBy(req.OrderID)) > 0 {
		return nil // a retry after the booking was made: answered with the booking
	}
	if len(held) == 0 {
		return temporal.NewApplicationError("the order holds no seats (its hold has expired)", domain.ErrHoldExpired)
	}
	for _, seat := range held {
		if now.After(s.holds[seat].Deadline) {
			// The deadline check is what makes the order/flight timer race safe:
			// a late confirm is refused, and since seats are confirmed BEFORE
			// charging, the worst case is "no seats, no charge".
			return temporal.NewApplicationError(fmt.Sprintf("hold on seat %s has expired", seat), domain.ErrHoldExpired)
		}
	}
	if req.ExpectedGeneration != s.gens[req.OrderID].Gen {
		return temporal.NewApplicationError("the order's seats changed since it last asked; nothing was booked", domain.ErrStaleHolds)
	}
	return nil
}

func (s *flightState) confirmSeats(ctx workflow.Context, req domain.ConfirmSeatsRequest) (domain.OrderHolds, error) {
	seats := s.heldBy(req.OrderID) // book what the flight holds (empty on a retry)
	if len(seats) > 0 {
		s.dropHolds(req.OrderID)
		for _, seat := range seats {
			s.booked[seat] = req.OrderID
		}
		s.bump(ctx, req.OrderID)
	}
	s.version++
	return s.holdsOf(req.OrderID), nil
}

// ---------- Query ----------

// view returns the seat map as seen by viewerOrderID (may be empty). It never
// reveals other orders' IDs.
func (s *flightState) view(viewerOrderID string) (domain.FlightSeatsView, error) {
	ids := s.in.Flight.SeatIDs()
	out := domain.FlightSeatsView{Flight: s.in.Flight, Seats: make([]domain.SeatView, 0, len(ids))}
	for _, id := range ids {
		st := domain.SeatFree
		if owner, ok := s.booked[id]; ok {
			st = domain.SeatBooked
			if viewerOrderID != "" && owner == viewerOrderID {
				st = domain.SeatMine
			}
		} else if h, ok := s.holds[id]; ok {
			st = domain.SeatHeld
			if viewerOrderID != "" && h.OrderID == viewerOrderID {
				st = domain.SeatMine
			}
		}
		out.Seats = append(out.Seats, domain.SeatView{ID: id, Status: st})
	}
	return out, nil
}

// ---------- helpers ----------

// heldBy and bookedBy list an order's seats, sorted the same way as
// domain.NormalizeSeats, so they compare directly with a request's seats.
func (s *flightState) heldBy(orderID string) []string {
	var out []string
	for seat, h := range s.holds {
		if h.OrderID == orderID {
			out = append(out, seat)
		}
	}
	slices.Sort(out)
	return out
}

func (s *flightState) bookedBy(orderID string) []string {
	var out []string
	for seat, owner := range s.booked {
		if owner == orderID {
			out = append(out, seat)
		}
	}
	slices.Sort(out)
	return out
}

func (s *flightState) holdsOf(orderID string) domain.OrderHolds {
	h := domain.OrderHolds{Generation: s.gens[orderID].Gen, Held: s.heldBy(orderID), Booked: s.bookedBy(orderID)}
	for _, seat := range h.Held { // all set by one request; the earliest, to be safe
		if d := s.holds[seat].Deadline; h.HeldUntil.IsZero() || d.Before(h.HeldUntil) {
			h.HeldUntil = d
		}
	}
	return h
}

func (s *flightState) bump(ctx workflow.Context, orderID string) {
	s.gens[orderID] = OrderGeneration{Gen: s.gens[orderID].Gen + 1, At: workflow.Now(ctx)}
}

// pruneGenerations forgets orders that hold and booked nothing and have been
// idle for genRetention, so the state carried across ContinueAsNew stays small.
func (s *flightState) pruneGenerations(ctx workflow.Context) {
	now := workflow.Now(ctx)
	for orderID, g := range s.gens {
		if now.Sub(g.At) > genRetention && len(s.heldBy(orderID)) == 0 && len(s.bookedBy(orderID)) == 0 {
			delete(s.gens, orderID)
		}
	}
}

func (s *flightState) dropHolds(orderID string) {
	for seat, h := range s.holds {
		if h.OrderID == orderID {
			delete(s.holds, seat)
		}
	}
}

// expireHolds is the backup expiry (failure scenario #4): holds whose owner
// never released them are cleared once their deadline passes.
func (s *flightState) expireHolds(ctx workflow.Context) {
	now := workflow.Now(ctx)
	expired := 0
	affected := map[string]bool{}
	for seat, h := range s.holds {
		if now.After(h.Deadline) {
			delete(s.holds, seat)
			affected[h.OrderID] = true
			expired++
		}
	}
	for orderID := range affected {
		s.bump(ctx, orderID)
	}
	if expired > 0 {
		workflow.GetLogger(ctx).Warn("backup expiry released seats", "count", expired)
		s.version++
	}
}

func (s *flightState) nextDeadline() (time.Time, bool) {
	var next time.Time
	for _, h := range s.holds {
		if next.IsZero() || h.Deadline.Before(next) {
			next = h.Deadline
		}
	}
	return next, !next.IsZero()
}

func (s *flightState) shouldContinueAsNew(ctx workflow.Context) bool {
	info := workflow.GetInfo(ctx)
	if info.GetContinueAsNewSuggested() {
		return true
	}
	return s.in.HistoryLimit > 0 && info.GetCurrentHistoryLength() >= s.in.HistoryLimit
}

func invalid(msg string) error {
	return temporal.NewApplicationError(msg, domain.ErrInvalidRequest)
}

func seatTaken(seat string) error {
	return temporal.NewApplicationError(fmt.Sprintf("seat %s is no longer available", seat), domain.ErrSeatUnavailable)
}
