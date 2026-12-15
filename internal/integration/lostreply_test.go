//go:build integration

// Package integration runs the real workflows and activities against a real
// Temporal server. It covers what the unit tests cannot: behaviour that lives
// inside the Temporal server itself, such as de-duplicating a repeated Update
// ID. Run with `make test-integration` (needs the `temporal` CLI on PATH; it
// starts its own throwaway dev server on a free port, in memory).
package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	"flightbooking/internal/activities"
	"flightbooking/internal/api"
	"flightbooking/internal/config"
	"flightbooking/internal/domain"
	"flightbooking/internal/temporalx"
	"flightbooking/internal/workflows"
)

// lossyFlightClient is the client the activities use to send Updates to the
// flight. For the hold of loseSeat it lets the first call reach the flight
// (which applies it), then reports a network error instead of the answer:
// exactly "the flight did it, but the reply was lost".
//
// With giveUp, every hold of loseSeat is applied and its answer lost, with an
// error the activity does not retry. That stands in for the activity running
// out of its 20 s budget without an answer (without making the test wait 20 s):
// the order then cannot know what the flight did.
type lossyFlightClient struct {
	real     client.Client
	loseSeat string

	mu        sync.Mutex
	lost      bool
	giveUp    bool
	updateIDs []string // Update IDs of every call for loseSeat, in order
}

func (c *lossyFlightClient) UpdateWorkflow(ctx context.Context, o client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	h, err := c.real.UpdateWorkflow(ctx, o)
	req, isHold := firstArg[domain.HoldSeatsRequest](o.Args)
	if !isHold || !slices.Contains(req.Seats, c.loseSeat) {
		return h, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateIDs = append(c.updateIDs, o.UpdateID)
	if err == nil && c.giveUp {
		if err := h.Get(ctx, nil); err != nil {
			return nil, err
		}
		return nil, temporal.NewNonRetryableApplicationError("no answer from the flight (simulated: the activity gave up)", "ReplyLost", nil)
	}
	if err == nil && !c.lost {
		if err := h.Get(ctx, nil); err != nil { // make sure the flight really applied it
			return nil, err
		}
		c.lost = true
		return nil, serviceerror.NewUnavailable("connection reset by peer (simulated: reply lost)")
	}
	return h, err
}

func firstArg[T any](args []any) (T, bool) {
	var zero T
	if len(args) != 1 {
		return zero, false
	}
	v, ok := args[0].(T)
	return v, ok
}

type system struct {
	client  client.Client
	backend *api.TemporalBackend
	flight  domain.Flight
	lossy   *lossyFlightClient
}

// start runs a throwaway dev server, a real worker (both workflows, the real
// activities, payload encryption on) and the API's Temporal backend.
func start(t *testing.T) *system {
	t.Helper()
	bin, err := exec.LookPath("temporal")
	if err != nil {
		t.Fatal("the integration tests need the Temporal CLI on PATH (brew install temporal)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	key := make([]byte, 32) // a throwaway key; never used outside this test
	_, err = rand.Read(key)
	require.NoError(t, err)
	keys, err := temporalx.NewKeyring("it", map[string][]byte{"it": key})
	require.NoError(t, err)
	dc := temporalx.NewDataConverter(keys, false)

	quiet := tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  bin,
		ExtraArgs:     []string{"--search-attribute", "OrderCleanupPending=Bool", "--search-attribute", "OrderRefundPending=Bool"},
		ClientOptions: &client.Options{DataConverter: dc, FailureConverter: temporalx.NewFailureConverter(dc), Logger: quiet},
		Stdout:        io.Discard,
		Stderr:        io.Discard,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Stop() })
	c := srv.Client()

	cfg, err := config.Load()
	require.NoError(t, err)
	flight := cfg.Flights[0]
	lossy := &lossyFlightClient{real: c, loseSeat: "2A"}

	w := worker.New(c, config.TaskQueue, worker.Options{})
	w.RegisterWorkflow(workflows.FlightWorkflow)
	w.RegisterWorkflow(workflows.OrderWorkflow)
	w.RegisterActivity(&activities.Activities{Client: lossy, Sim: activities.Simulation{}}) // no simulated failures
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	b := &api.TemporalBackend{Client: c, Cfg: cfg}
	require.NoError(t, b.EnsureFlights(ctx))
	return &system{client: c, backend: b, flight: flight, lossy: lossy}
}

// acceptedUpdates counts how many times the server accepted an Update with
// this ID in a workflow's history. A repeated ID that Temporal de-duplicated
// is accepted once; one that was applied twice would show twice.
func acceptedUpdates(t *testing.T, c client.Client, workflowID, updateID string) int {
	t.Helper()
	n := 0
	it := c.GetWorkflowHistory(context.Background(), workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		require.NoError(t, err)
		if a := e.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil && a.GetAcceptedRequest().GetMeta().GetUpdateId() == updateID {
			n++
		}
	}
	return n
}

// flightHoldsBy counts the seat holds the flight accepted from one order
// (whatever their Update IDs): a change applied twice would count twice.
func flightHoldsBy(t *testing.T, c client.Client, flightID, orderID string) int {
	return flightUpdatesBy(t, c, flightID, orderID, workflows.UpdateHoldSeats)
}

// flightUpdatesBy counts the updates of one kind the flight accepted from one order.
func flightUpdatesBy(t *testing.T, c client.Client, flightID, orderID, name string) int {
	t.Helper()
	n := 0
	it := c.GetWorkflowHistory(context.Background(), domain.FlightWorkflowID(flightID), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		require.NoError(t, err)
		a := e.GetWorkflowExecutionUpdateAcceptedEventAttributes()
		if a != nil && a.GetAcceptedRequest().GetInput().GetName() == name &&
			strings.HasPrefix(a.GetAcceptedRequest().GetMeta().GetUpdateId(), domain.OrderWorkflowID(orderID)+"/") {
			n++
		}
	}
	return n
}

func seatStatus(t *testing.T, s *system, orderID string) map[string]domain.SeatStatus {
	t.Helper()
	view, err := s.backend.GetSeats(context.Background(), s.flight.ID, orderID)
	require.NoError(t, err)
	out := map[string]domain.SeatStatus{}
	for _, seat := range view.Seats {
		out[seat.ID] = seat.Status
	}
	return out
}

func seatsReq(flightID string, seats ...string) domain.UpdateSeatsRequest {
	return domain.UpdateSeatsRequest{Legs: []domain.Leg{{FlightID: flightID, Seats: seats}}}
}

// A → B: the flight applies the change but its reply is lost. The activity is
// retried with the same Update ID, and the Temporal server answers it from the
// first result instead of applying it again. The order ends up with B, the
// flight holds B and has freed A, and the flight accepted the change once.
func TestLostFlightReplyIsAnsweredByTheFirstResult(t *testing.T) {
	s := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	orderID := uuid.NewString()
	_, err := s.backend.CreateOrder(ctx, orderID, s.flight)
	require.NoError(t, err)
	_, err = s.backend.UpdateSeats(ctx, orderID, "seats-1", seatsReq(s.flight.ID, "1A"))
	require.NoError(t, err)

	view, err := s.backend.UpdateSeats(ctx, orderID, "seats-2", seatsReq(s.flight.ID, "2A"))
	require.NoError(t, err, "the user's seat change succeeds despite the lost reply")
	require.Equal(t, domain.StatusSeatsHeld, view.Status)
	require.Equal(t, []string{"2A"}, view.Legs[0].Seats)

	s.lossy.mu.Lock()
	ids := slices.Clone(s.lossy.updateIDs)
	s.lossy.mu.Unlock()
	require.True(t, s.lossy.lost, "the reply really was lost once")
	require.Len(t, ids, 2, "one lost call and one retry")
	require.Equal(t, 2, flightHoldsBy(t, s.client, s.flight.ID, orderID),
		"the flight applied two holds (1A, then 2A once): the retry was answered from the first result, not applied again")
	require.Equal(t, ids[0], ids[1], "the retry sent the same Update ID")

	seats := seatStatus(t, s, orderID)
	require.Equal(t, domain.SeatMine, seats["2A"])
	require.Equal(t, domain.SeatFree, seats["1A"], "the old seat was released")
}

// The reply to the browser is lost instead: the browser sends the same request
// again, and the API turns its Idempotency-Key into the same Update ID. The
// order workflow answers from the first result; the seat change is not run twice.
func TestRepeatedOrderUpdateIsNotAppliedTwice(t *testing.T) {
	s := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	orderID := uuid.NewString()
	_, err := s.backend.CreateOrder(ctx, orderID, s.flight)
	require.NoError(t, err)
	first, err := s.backend.UpdateSeats(ctx, orderID, "seats-same-key", seatsReq(s.flight.ID, "3A"))
	require.NoError(t, err)
	again, err := s.backend.UpdateSeats(ctx, orderID, "seats-same-key", seatsReq(s.flight.ID, "3A"))
	require.NoError(t, err)

	require.Equal(t, first.Legs, again.Legs)
	require.Equal(t, first.ExpiresAt, again.ExpiresAt, "the same answer, not a second run")
	require.Equal(t, 1, acceptedUpdates(t, s.client, domain.OrderWorkflowID(orderID), "seats-same-key"))
}

// A repeated Update ID for an order that does not exist is still "not found":
// de-duplication never invents an answer.
func TestUpdateOfAMissingOrderIsNotFound(t *testing.T) {
	s := start(t)
	_, err := s.backend.UpdateSeats(context.Background(), uuid.NewString(), "x", seatsReq(s.flight.ID, "4A"))
	require.True(t, errors.Is(err, api.ErrNotFound), "got %v", err)
}

// waitForOutcome polls the order until it ends (the payment runs in the background).
func waitForOutcome(t *testing.T, s *system, orderID string) domain.OrderView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for {
		v, err := s.backend.GetOrder(ctx, orderID)
		require.NoError(t, err)
		if v.Status.Terminal() {
			return v
		}
		select {
		case <-ctx.Done():
			t.Fatalf("order %s did not finish: %s", orderID, v.Status)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// A → B: the flight applies the change, and no answer ever reaches the order
// (not even from a retry). The order does not write A back: it asks the flight
// (SyncHolds) what it holds, adopts the answer (B), and tells the user the
// change went through. Paying books and charges B.
func TestUnansweredSeatChangeIsSettledByAskingTheFlight(t *testing.T) {
	s := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	orderID := uuid.NewString()
	_, err := s.backend.CreateOrder(ctx, orderID, s.flight)
	require.NoError(t, err)
	_, err = s.backend.UpdateSeats(ctx, orderID, "seats-1", seatsReq(s.flight.ID, "1A"))
	require.NoError(t, err)

	s.lossy.mu.Lock()
	s.lossy.giveUp = true
	s.lossy.mu.Unlock()
	view, err := s.backend.UpdateSeats(ctx, orderID, "seats-2", seatsReq(s.flight.ID, "2A"))
	require.NoError(t, err, "the flight says the order holds 2A, so the change is reported as done")
	require.Equal(t, []string{"2A"}, view.Legs[0].Seats)
	require.Equal(t, 1, flightUpdatesBy(t, s.client, s.flight.ID, orderID, workflows.UpdateSyncHolds), "settled by asking once")
	require.Equal(t, 2, flightHoldsBy(t, s.client, s.flight.ID, orderID), "nothing was written back: 1A, then 2A")

	seats := seatStatus(t, s, orderID)
	require.Equal(t, domain.SeatMine, seats["2A"])
	require.Equal(t, domain.SeatFree, seats["1A"])

	_, err = s.backend.SubmitPayment(ctx, orderID, "pay-1", domain.SubmitPaymentRequest{Code: "12345"})
	require.NoError(t, err)
	done := waitForOutcome(t, s, orderID)
	require.Equal(t, domain.StatusConfirmed, done.Status, done.Message)
	require.Equal(t, []string{"2A"}, done.Legs[0].Seats)
	require.Equal(t, s.flight.PriceCents, done.TotalCents)
	require.Equal(t, domain.SeatBooked, seatStatus(t, s, "someone-else")["2A"])
}

// An older seat change that arrives late (sent before the order's latest
// change, delayed in the network) is refused by the flight: it names an old
// generation. The order's seats stay as they are.
func TestLateOlderSeatChangeIsRefusedByTheFlight(t *testing.T) {
	s := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	orderID := uuid.NewString()
	_, err := s.backend.CreateOrder(ctx, orderID, s.flight)
	require.NoError(t, err)
	_, err = s.backend.UpdateSeats(ctx, orderID, "seats-1", seatsReq(s.flight.ID, "1A"))
	require.NoError(t, err)

	old := 0 // the generation before the order's first hold
	h, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   domain.FlightWorkflowID(s.flight.ID),
		UpdateName:   workflows.UpdateHoldSeats,
		Args:         []any{domain.HoldSeatsRequest{FlightID: s.flight.ID, OrderID: orderID, Seats: []string{"5A"}, Deadline: time.Now().Add(time.Hour), ExpectedGeneration: old}},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		err = h.Get(ctx, nil)
	}
	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr), "got %v", err)
	require.Equal(t, domain.ErrStaleHolds, appErr.Type())

	seats := seatStatus(t, s, orderID)
	require.Equal(t, domain.SeatMine, seats["1A"])
	require.Equal(t, domain.SeatFree, seats["5A"])
}

// A browser retry is answered from the first result, which is older than what
// the order shows by then. Its revision says so: equal to the first answer's,
// lower than the order's current one, so the page keeps the newer state.
func TestRepeatedAnswerCarriesItsOlderRevision(t *testing.T) {
	s := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	orderID := uuid.NewString()
	_, err := s.backend.CreateOrder(ctx, orderID, s.flight)
	require.NoError(t, err)
	first, err := s.backend.UpdateSeats(ctx, orderID, "key-1", seatsReq(s.flight.ID, "7A"))
	require.NoError(t, err)
	second, err := s.backend.UpdateSeats(ctx, orderID, "key-2", seatsReq(s.flight.ID, "7B"))
	require.NoError(t, err)
	repeat, err := s.backend.UpdateSeats(ctx, orderID, "key-1", seatsReq(s.flight.ID, "7A"))
	require.NoError(t, err)
	now, err := s.backend.GetOrder(ctx, orderID)
	require.NoError(t, err)

	require.Equal(t, []string{"7A"}, repeat.Legs[0].Seats, "the first answer, again")
	require.Equal(t, first.Revision, repeat.Revision)
	require.Equal(t, []string{"7B"}, now.Legs[0].Seats, "the repeat did not run again")
	require.Equal(t, second.Revision, now.Revision)
	require.Less(t, repeat.Revision, now.Revision)
}
