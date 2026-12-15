package workflows

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"flightbooking/internal/domain"
)

var testFlight = domain.Flight{ID: "LY001", From: "TLV", To: "JFK", Rows: 3, SeatLetters: "AB", PriceCents: 10000}

type updateResult struct {
	done     bool
	rejected error
	err      error
	value    any
}

// sendUpdate sends an update and records what happened to it.
func sendUpdate(env *testsuite.TestWorkflowEnvironment, name, id string, args ...any) *updateResult {
	r := &updateResult{}
	env.UpdateWorkflow(name, id, &testsuite.TestUpdateCallback{
		OnReject:   func(err error) { r.rejected = err; r.done = true },
		OnComplete: func(v any, err error) { r.value = v; r.err = err; r.done = true },
	}, args...)
	return r
}

func errType(err error) string {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Type()
	}
	return ""
}

func seatStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment, viewer, seat string) domain.SeatStatus {
	t.Helper()
	v, err := env.QueryWorkflow(QueryGetSeats, viewer)
	require.NoError(t, err)
	var view domain.FlightSeatsView
	require.NoError(t, v.Get(&view))
	for _, s := range view.Seats {
		if s.ID == seat {
			return s.Status
		}
	}
	t.Fatalf("seat %s not in view", seat)
	return ""
}

func newFlightEnv() *testsuite.TestWorkflowEnvironment {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(FlightWorkflow)
	return env
}

// hold is an order's first hold (based on generation 0).
func hold(order string, deadline time.Time, seats ...string) domain.HoldSeatsRequest {
	return domain.HoldSeatsRequest{FlightID: testFlight.ID, OrderID: order, Seats: seats, Deadline: deadline}
}

// confirmAt books what the order holds, based on generation g.
func confirmAt(order string, g int) domain.ConfirmSeatsRequest {
	return domain.ConfirmSeatsRequest{FlightID: testFlight.ID, OrderID: order, ExpectedGeneration: g}
}

func TestFlight_TwoOrdersRaceForOneSeat(t *testing.T) {
	env := newFlightEnv()
	var a, b, again *updateResult
	env.RegisterDelayedCallback(func() {
		deadline := env.Now().Add(time.Hour)
		a = sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", deadline, "1A"))
		b = sendUpdate(env, UpdateHoldSeats, "b", hold("order-b", deadline, "1A", "1B"))
		again = sendUpdate(env, UpdateHoldSeats, "a2", hold("order-a", deadline, "1A")) // idempotent repeat
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatMine, seatStatus(t, env, "order-a", "1A"))
		require.Equal(t, domain.SeatHeld, seatStatus(t, env, "order-b", "1A"))
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-b", "1B"), "a rejected hold must not keep any seat")
		env.CancelWorkflow()
	}, 2*time.Second)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.True(t, a.done && b.done && again.done)
	require.NoError(t, a.err)
	require.NoError(t, again.err)
	require.Error(t, b.rejected)
	require.Equal(t, domain.ErrSeatUnavailable, errType(b.rejected))
}

func TestFlight_BackupExpiryReleasesAbandonedHolds(t *testing.T) {
	env := newFlightEnv()
	env.RegisterDelayedCallback(func() {
		sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", env.Now().Add(time.Minute), "2A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatMine, seatStatus(t, env, "order-a", "2A"))
	}, 30*time.Second)
	env.RegisterDelayedCallback(func() {
		// The order workflow never released it: the flight did, on its own.
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-b", "2A"))
		env.CancelWorkflow()
	}, 2*time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})
}

func TestFlight_ConfirmAfterDeadlineIsRefused(t *testing.T) {
	env := newFlightEnv()
	var confirm *updateResult
	env.RegisterDelayedCallback(func() {
		sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", env.Now().Add(time.Minute), "1A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		confirm = sendUpdate(env, UpdateConfirmSeats, "c", confirmAt("order-a", 1))
	}, 90*time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 2*time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Error(t, confirm.rejected)
	require.Equal(t, domain.ErrHoldExpired, errType(confirm.rejected))
}

func TestFlight_ConfirmBooksAndCancelFrees(t *testing.T) {
	env := newFlightEnv()
	var confirm, other, confirmAgain *updateResult
	env.RegisterDelayedCallback(func() {
		sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", env.Now().Add(time.Minute), "1A", "1B"))
		confirm = sendUpdate(env, UpdateConfirmSeats, "c", confirmAt("order-a", 1))
		confirmAgain = sendUpdate(env, UpdateConfirmSeats, "c2", confirmAt("order-a", 1))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		// Booked seats do not expire with the hold deadline.
		require.Equal(t, domain.SeatBooked, seatStatus(t, env, "order-b", "1A"))
		other = sendUpdate(env, UpdateHoldSeats, "b", hold("order-b", env.Now().Add(time.Minute), "1A"))
		sendUpdate(env, UpdateCancelBooking, "x", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-a"})
	}, 5*time.Minute)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-b", "1A"))
		env.CancelWorkflow()
	}, 6*time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.NoError(t, confirm.err)
	require.NoError(t, confirmAgain.err, "confirm must be idempotent")
	require.Equal(t, domain.ErrSeatUnavailable, errType(other.rejected))
}

func TestFlight_RejectsInvalidSeats(t *testing.T) {
	env := newFlightEnv()
	var bad, dup *updateResult
	env.RegisterDelayedCallback(func() {
		bad = sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", env.Now().Add(time.Minute), "99Z"))
		dup = sendUpdate(env, UpdateHoldSeats, "b", hold("order-a", env.Now().Add(time.Minute), "1A", "1A"))
		env.CancelWorkflow()
	}, time.Second)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})
	require.Equal(t, domain.ErrInvalidRequest, errType(bad.rejected))
	require.Equal(t, domain.ErrInvalidRequest, errType(dup.rejected))
}

func TestFlight_ContinueAsNewKeepsState(t *testing.T) {
	env := newFlightEnv()
	env.RegisterDelayedCallback(func() {
		deadline := env.Now().Add(time.Hour)
		sendUpdate(env, UpdateHoldSeats, "h1", hold("order-a", deadline, "1A"))
		sendUpdate(env, UpdateHoldSeats, "h2", hold("order-b", deadline, "2B"))
		sendUpdate(env, UpdateConfirmSeats, "c", confirmAt("order-b", 1))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		// The test server does not count history events, so simulate the
		// server's "history is getting large" suggestion instead.
		env.SetContinueAsNewSuggested(true)
		sendUpdate(env, UpdateReleaseSeats, "r", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-x"})
	}, 2*time.Second)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight, HistoryLimit: 10})

	var canErr *workflow.ContinueAsNewError
	require.True(t, errors.As(env.GetWorkflowError(), &canErr), "expected continue-as-new, got %v", env.GetWorkflowError())
	var next FlightInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(canErr.Input, &next))
	require.Equal(t, "order-a", next.Holds["1A"].OrderID)
	require.Equal(t, "order-b", next.Booked["2B"])
	require.Equal(t, 10, next.HistoryLimit)
	require.Equal(t, 1, next.Generations["order-a"].Gen, "generations survive ContinueAsNew: an old request stays refused")
	require.Equal(t, 2, next.Generations["order-b"].Gen)
}

// After the order cancelled its booking at the grace limit, a ConfirmSeats
// that was still on its way is refused even though the hold deadline has not
// passed: the order no longer holds the seat.
func TestFlight_ConfirmAfterCancelBookingIsRefused(t *testing.T) {
	env := newFlightEnv()
	var confirm *updateResult
	env.RegisterDelayedCallback(func() {
		sendUpdate(env, UpdateHoldSeats, "a", hold("order-a", env.Now().Add(time.Hour), "1A"))
		sendUpdate(env, UpdateCancelBooking, "x", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-a"})
		confirm = sendUpdate(env, UpdateConfirmSeats, "c", confirmAt("order-a", 1))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-b", "1A"))
		env.CancelWorkflow()
	}, time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Error(t, confirm.rejected, "a late confirm cannot book a seat the order gave up")
}

// ---------- The flight as the single owner of an order's seats ----------

// answerOf reads the flight's answer (domain.OrderHolds) from an update result.
func answerOf(t *testing.T, r *updateResult) domain.OrderHolds {
	t.Helper()
	require.True(t, r.done, "the update was answered")
	require.NoError(t, r.rejected)
	require.NoError(t, r.err)
	switch v := r.value.(type) {
	case domain.OrderHolds:
		return v
	case converter.EncodedValue:
		var out domain.OrderHolds
		require.NoError(t, v.Get(&out))
		return out
	}
	t.Fatalf("unexpected update result %T", r.value)
	return domain.OrderHolds{}
}

// utc puts an answer's HeldUntil in UTC without a monotonic reading, so
// answers compare with require.Equal.
func utc(h domain.OrderHolds) domain.OrderHolds {
	if !h.HeldUntil.IsZero() {
		h.HeldUntil = h.HeldUntil.UTC().Round(0)
	}
	return h
}

func holdAt(order string, deadline time.Time, g int, seats ...string) domain.HoldSeatsRequest {
	r := hold(order, deadline, seats...)
	r.ExpectedGeneration = g
	return r
}

// Every answer carries the order's seats and a generation that moves on with
// each change. A change based on an older generation is refused and changes
// nothing; asking for what the order already holds is accepted whatever its
// generation (a repeat), and moves neither the generation nor the deadline.
func TestFlight_ChangesNameTheGenerationTheyAreBasedOn(t *testing.T) {
	env := newFlightEnv()
	var first, second, stale, repeat *updateResult
	var deadline time.Time
	env.RegisterDelayedCallback(func() {
		d := env.Now().Add(time.Hour)
		deadline = d.UTC()
		first = sendUpdate(env, UpdateHoldSeats, "h1", holdAt("order-a", d, 0, "1A"))
		second = sendUpdate(env, UpdateHoldSeats, "h2", holdAt("order-a", d, 1, "2A"))
		stale = sendUpdate(env, UpdateHoldSeats, "h3", holdAt("order-a", d, 1, "3A"))                 // based on the 1A picture
		repeat = sendUpdate(env, UpdateHoldSeats, "h4", holdAt("order-a", d.Add(time.Hour), 0, "2A")) // an old copy of the 2A change
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatMine, seatStatus(t, env, "order-a", "2A"))
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-a", "3A"))
		env.CancelWorkflow()
	}, time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Equal(t, domain.OrderHolds{Generation: 1, Held: []string{"1A"}, HeldUntil: deadline}, utc(answerOf(t, first)))
	require.Equal(t, domain.OrderHolds{Generation: 2, Held: []string{"2A"}, HeldUntil: deadline}, utc(answerOf(t, second)))
	require.Equal(t, domain.ErrStaleHolds, errType(stale.rejected))
	require.Equal(t, domain.OrderHolds{Generation: 2, Held: []string{"2A"}, HeldUntil: deadline}, utc(answerOf(t, repeat)), "the repeat moved nothing")
}

// SyncHolds answers what the order holds and fences: a change still on its
// way from before the sync is refused, so the answer the order adopted stays
// true. This is how an order settles a lost answer without writing anything.
func TestFlight_SyncFencesOffOlderRequests(t *testing.T) {
	env := newFlightEnv()
	var sync, late *updateResult
	var deadline time.Time
	env.RegisterDelayedCallback(func() {
		d := env.Now().Add(time.Hour)
		deadline = d.UTC()
		sendUpdate(env, UpdateHoldSeats, "h1", holdAt("order-a", d, 0, "1A"))
		sync = sendUpdate(env, UpdateSyncHolds, "s", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-a"})
		late = sendUpdate(env, UpdateHoldSeats, "h2", holdAt("order-a", d, 1, "2A")) // sent before the sync, arrives after
	}, time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Equal(t, domain.OrderHolds{Generation: 2, Held: []string{"1A"}, HeldUntil: deadline}, utc(answerOf(t, sync)))
	require.Equal(t, domain.ErrStaleHolds, errType(late.rejected))
}

// ConfirmSeats with a generation books what the flight holds for the order and
// answers with the booking; the order charges for that answer. A retry after
// the booking answers the same booking. A confirm based on an older picture
// books nothing.
func TestFlight_ConfirmBooksWhatTheFlightHolds(t *testing.T) {
	env := newFlightEnv()
	confirm := func(g int) domain.ConfirmSeatsRequest {
		return confirmAt("order-a", g)
	}
	var stale, ok, retry *updateResult
	env.RegisterDelayedCallback(func() {
		d := env.Now().Add(time.Hour)
		sendUpdate(env, UpdateHoldSeats, "h1", holdAt("order-a", d, 0, "1A", "1B"))
		stale = sendUpdate(env, UpdateConfirmSeats, "c0", confirm(0))
		ok = sendUpdate(env, UpdateConfirmSeats, "c1", confirm(1))
		retry = sendUpdate(env, UpdateConfirmSeats, "c2", confirm(1))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatBooked, seatStatus(t, env, "order-b", "1B"))
		env.CancelWorkflow()
	}, time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Equal(t, domain.ErrStaleHolds, errType(stale.rejected))
	require.Equal(t, domain.OrderHolds{Generation: 2, Booked: []string{"1A", "1B"}}, answerOf(t, ok))
	require.Equal(t, answerOf(t, ok), answerOf(t, retry))
}

// The backup expiry also moves the generation on, and a confirm after it is
// refused as an expired hold (the seats are gone), not as stale.
func TestFlight_BackupExpiryMovesTheGenerationOn(t *testing.T) {
	env := newFlightEnv()
	var confirm, sync *updateResult
	env.RegisterDelayedCallback(func() {
		sendUpdate(env, UpdateHoldSeats, "h1", holdAt("order-a", env.Now().Add(time.Minute), 0, "1A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		confirm = sendUpdate(env, UpdateConfirmSeats, "c", confirmAt("order-a", 1))
		sync = sendUpdate(env, UpdateSyncHolds, "s", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-a"})
	}, 5*time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	require.Equal(t, domain.ErrHoldExpired, errType(confirm.rejected))
	require.Equal(t, domain.OrderHolds{Generation: 3}, answerOf(t, sync), "hold 1, expiry 2, sync 3; nothing held")
}

// Generations of orders that are long finished are dropped at ContinueAsNew;
// those of orders with seats are kept.
func TestFlight_OldGenerationsArePruned(t *testing.T) {
	env := newFlightEnv()
	start := env.Now()
	env.RegisterDelayedCallback(func() {
		env.SetContinueAsNewSuggested(true)
		sendUpdate(env, UpdateReleaseSeats, "r", domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "order-x"})
	}, time.Second)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight, HistoryLimit: 10,
		Booked: map[string]string{"3A": "order-booked"},
		Generations: map[string]OrderGeneration{
			"order-old":    {Gen: 4, At: start.Add(-2 * genRetention)},
			"order-booked": {Gen: 2, At: start.Add(-2 * genRetention)},
			"order-recent": {Gen: 3, At: start.Add(-time.Hour)},
		}})

	var canErr *workflow.ContinueAsNewError
	require.True(t, errors.As(env.GetWorkflowError(), &canErr), "expected continue-as-new, got %v", env.GetWorkflowError())
	var next FlightInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(canErr.Input, &next))
	require.NotContains(t, next.Generations, "order-old")
	require.Contains(t, next.Generations, "order-booked")
	require.Contains(t, next.Generations, "order-recent")
}

// A repeat of the order's current seats changes nothing, not even the backup
// expiry: an old copy carries an earlier deadline, and a later deadline must
// come from a real change. Every answer reports the deadline that set the
// seats (HeldUntil), and the seats are freed then.
func TestFlight_RepeatKeepsTheBackupExpiryAndReportsIt(t *testing.T) {
	env := newFlightEnv()
	start := env.Now()
	set := start.Add(10 * time.Minute)
	var first, earlier, later *updateResult
	env.RegisterDelayedCallback(func() {
		first = sendUpdate(env, UpdateHoldSeats, "h1", holdAt("order-a", set, 0, "1A"))
		earlier = sendUpdate(env, UpdateHoldSeats, "h2", holdAt("order-a", start.Add(2*time.Minute), 0, "1A")) // a late old copy
		later = sendUpdate(env, UpdateHoldSeats, "h3", holdAt("order-a", start.Add(30*time.Minute), 1, "1A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatMine, seatStatus(t, env, "order-a", "1A"), "still held after the old copy's deadline")
	}, 5*time.Minute)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.SeatFree, seatStatus(t, env, "order-a", "1A"), "freed at the deadline that set it")
		env.CancelWorkflow()
	}, 11*time.Minute)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})

	want := domain.OrderHolds{Generation: 1, Held: []string{"1A"}, HeldUntil: set}
	for _, r := range []*updateResult{first, earlier, later} {
		got := answerOf(t, r)
		require.True(t, got.HeldUntil.Equal(want.HeldUntil), "HeldUntil %s, want %s", got.HeldUntil, want.HeldUntil)
		got.HeldUntil = want.HeldUntil
		require.Equal(t, want, got)
	}
}
