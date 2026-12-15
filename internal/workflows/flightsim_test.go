package workflows

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/domain"
)

// flightSim answers the order's seat activities the way the real flight does
// for one order: it owns what the order holds and until when, counts
// generations, refuses stale changes and confirms with nothing held, and
// answers every call with the order's current holds. (It has no backup
// expiry: the order tests end before it would matter.) Its hooks make the network between the order and
// the flight misbehave. (TestFlightSim_AgreesWithTheFlight checks it against
// the real FlightWorkflow.)
type flightSim struct {
	mu     sync.Mutex
	gen    int
	held   []string
	until  time.Time // the backup expiry of held: the Deadline that set them
	booked []string

	// loseReply: the flight applies this hold, but the answer never arrives.
	loseReply func(domain.HoldSeatsRequest) bool
	// neverArrives: this hold is lost on the way: nothing applied, no answer.
	neverArrives func(domain.HoldSeatsRequest) bool
	syncDown     bool // SyncHolds goes unanswered (the flight is unreachable)

	holds    []domain.HoldSeatsRequest // every hold received, in order
	syncs    int
	confirms []domain.ConfirmSeatsRequest
	releases int
}

func (f *flightSim) answer() domain.OrderHolds {
	a := domain.OrderHolds{Generation: f.gen, Held: slices.Clone(f.held), Booked: slices.Clone(f.booked)}
	if len(f.held) > 0 {
		a.HeldUntil = f.until
	}
	return a
}

func (f *flightSim) hold(_ context.Context, r domain.HoldSeatsRequest) (domain.OrderHolds, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.neverArrives != nil && f.neverArrives(r) {
		return domain.OrderHolds{}, errNoAnswer
	}
	f.holds = append(f.holds, r) // only holds that reached the flight
	seats := slices.Sorted(slices.Values(r.Seats))
	if !slices.Equal(seats, f.held) {
		if r.ExpectedGeneration != f.gen {
			return domain.OrderHolds{}, temporal.NewNonRetryableApplicationError("stale", domain.ErrStaleHolds, nil)
		}
		f.held, f.until = seats, r.Deadline
		f.gen++
	} // a repeat changes nothing, not even the deadline
	if f.loseReply != nil && f.loseReply(r) {
		return domain.OrderHolds{}, errNoAnswer
	}
	return f.answer(), nil
}

func (f *flightSim) confirm(_ context.Context, r domain.ConfirmSeatsRequest) (domain.OrderHolds, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confirms = append(f.confirms, r)
	// The same checks, in the same order, as the real flight's validateConfirm.
	switch {
	case len(f.held) == 0 && len(f.booked) > 0:
		return f.answer(), nil // a retry after the booking was made
	case len(f.held) == 0:
		return domain.OrderHolds{}, temporal.NewNonRetryableApplicationError("the order holds no seats", domain.ErrHoldExpired, nil)
	case r.ExpectedGeneration != f.gen:
		return domain.OrderHolds{}, temporal.NewNonRetryableApplicationError("stale", domain.ErrStaleHolds, nil)
	}
	f.booked, f.held = f.held, nil
	f.gen++
	return f.answer(), nil
}

func (f *flightSim) sync(context.Context, domain.ReleaseSeatsRequest) (domain.OrderHolds, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncs++
	if f.syncDown {
		return domain.OrderHolds{}, errNoAnswer
	}
	f.gen++
	return f.answer(), nil
}

// release stands in for both ReleaseSeats and CancelBooking.
func (f *flightSim) release(context.Context, domain.ReleaseSeatsRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases++
	f.held, f.booked = nil, nil
	f.gen++
	return nil
}

func (f *flightSim) setSyncDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncDown = down
}

func bookedAnswer(gen int, booked ...string) domain.OrderHolds {
	return domain.OrderHolds{Generation: gen, Booked: booked}
}

// TestFlightSim_AgreesWithTheFlight sends one script of requests to the real
// FlightWorkflow and to flightSim, and requires the same answer (or the same
// refusal) at every step. The order tests rely on flightSim behaving like the
// flight, so a change to one that is not made to the other fails here.
func TestFlightSim_AgreesWithTheFlight(t *testing.T) {
	// Far ahead (no backup expiry during the script), and different for every
	// hold, so the answers show which request set the seats.
	d := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(h int) time.Time { return d.Add(time.Duration(h) * time.Hour) }
	const order = "order-a"
	release := domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: order}
	type step struct {
		name   string
		update string
		arg    any
	}
	script := []step{
		{"first hold", UpdateHoldSeats, holdAt(order, at(0), 0, "1A")},
		{"change", UpdateHoldSeats, holdAt(order, at(1), 1, "2A")},
		{"stale change", UpdateHoldSeats, holdAt(order, at(2), 1, "3A")},
		{"old copy of the current seats, later deadline", UpdateHoldSeats, holdAt(order, at(3), 0, "2A")},
		{"sync", UpdateSyncHolds, release},
		{"stale confirm", UpdateConfirmSeats, confirmAt(order, 2)},
		{"confirm", UpdateConfirmSeats, confirmAt(order, 3)},
		{"confirm retried", UpdateConfirmSeats, confirmAt(order, 3)},
		{"cancel booking", UpdateCancelBooking, release},
		{"confirm with nothing held", UpdateConfirmSeats, confirmAt(order, 5)},
		{"hold again", UpdateHoldSeats, holdAt(order, at(4), 5, "1B")},
		{"release", UpdateReleaseSeats, release},
	}
	type outcome struct {
		errType string
		answer  domain.OrderHolds
	}

	// The real flight.
	env := newFlightEnv()
	results := make([]*updateResult, len(script))
	env.RegisterDelayedCallback(func() {
		for i, s := range script {
			results[i] = sendUpdate(env, s.update, fmt.Sprint(i), s.arg)
		}
		env.CancelWorkflow()
	}, time.Second)
	env.ExecuteWorkflow(FlightWorkflow, FlightInput{Flight: testFlight})
	real := make([]outcome, len(script))
	for i, r := range results {
		require.True(t, r.done, script[i].name)
		switch {
		case r.rejected != nil:
			real[i].errType = errType(r.rejected)
		case r.err != nil:
			real[i].errType = errType(r.err)
		case script[i].update != UpdateReleaseSeats && script[i].update != UpdateCancelBooking:
			real[i].answer = answerOf(t, r)
		}
	}

	// The simulator.
	sim := &flightSim{}
	ctx := context.Background()
	for i, s := range script {
		var got outcome
		var err error
		switch arg := s.arg.(type) {
		case domain.HoldSeatsRequest:
			got.answer, err = sim.hold(ctx, arg)
		case domain.ConfirmSeatsRequest:
			got.answer, err = sim.confirm(ctx, arg)
		case domain.ReleaseSeatsRequest:
			if s.update == UpdateSyncHolds {
				got.answer, err = sim.sync(ctx, arg)
			} else {
				err = sim.release(ctx, arg)
			}
		}
		if err != nil {
			got = outcome{errType: errType(err)}
		}
		// nil and empty seat lists mean the same.
		norm := func(o outcome) outcome {
			if len(o.answer.Held) == 0 {
				o.answer.Held = nil
			}
			if len(o.answer.Booked) == 0 {
				o.answer.Booked = nil
			}
			return o
		}
		require.Equal(t, norm(real[i]), norm(got), "step %d (%s)", i+1, s.name)
	}
}
