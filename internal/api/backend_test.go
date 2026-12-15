package api

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
	"flightbooking/internal/workflows"
)

// Tests of TemporalBackend against a mocked Temporal client: the paths where
// Temporal's own answers (already started, not found) become API answers.

func testBackend(t *testing.T) (*TemporalBackend, *mocks.Client) {
	t.Helper()
	c := mocks.NewClient(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	return &TemporalBackend{Client: c, Cfg: cfg}, c
}

// queryAnswers makes the order query return view (or err).
func queryAnswers(c *mocks.Client, orderID string, view domain.OrderView, err error) {
	if err != nil {
		c.On("QueryWorkflow", mock.Anything, domain.OrderWorkflowID(orderID), "", workflows.QueryGetStatus).Return(nil, err)
		return
	}
	v := &mocks.Value{}
	v.On("Get", mock.Anything).Run(func(args mock.Arguments) { *args.Get(0).(*domain.OrderView) = view }).Return(nil)
	c.On("QueryWorkflow", mock.Anything, domain.OrderWorkflowID(orderID), "", workflows.QueryGetStatus).Return(v, nil)
}

var alreadyStarted = serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "", "")

func TestBackend_FlightsAreStartedWithoutReplacingClosedOnes(t *testing.T) {
	b, c := testBackend(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.MatchedBy(func(o client.StartWorkflowOptions) bool {
		return o.WorkflowIDConflictPolicy == enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING &&
			o.WorkflowIDReusePolicy == enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	}), mock.Anything, mock.Anything).Return(&mocks.WorkflowRun{}, nil)
	require.NoError(t, b.EnsureFlights(context.Background()))
}

// A flight workflow that an operator terminated must not be replaced by an
// empty one (it would sell the seats of confirmed orders again).
func TestBackend_ClosedFlightStopsStartup(t *testing.T) {
	b, c := testBackend(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, alreadyStarted)
	err := b.EnsureFlights(context.Background())
	require.ErrorContains(t, err, "sell booked seats again")
}

// The same Idempotency-Key retried is the same order (no error), but reusing a
// key for another flight is refused instead of returning the wrong order.
func TestBackend_CreateOrderIsIdempotentPerFlight(t *testing.T) {
	flight := domain.SeedFlights()[0]
	other := domain.SeedFlights()[1]

	b, c := testBackend(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, alreadyStarted)
	queryAnswers(c, "o1", domain.OrderView{OrderID: "o1", FlightID: flight.ID}, nil)
	view, err := b.CreateOrder(context.Background(), "o1", flight)
	require.NoError(t, err, "a retry of the same create")
	require.Equal(t, "o1", view.OrderID)

	_, err = b.CreateOrder(context.Background(), "o1", other)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, domain.ErrInvalidState, appErr.Type())
}

// An update to a workflow that is gone: a finished order is "closed" (409),
// an order that never existed is "not found" (404).
func TestBackend_UpdateOfAMissingWorkflow(t *testing.T) {
	notFound := serviceerror.NewNotFound("workflow not found")

	b, c := testBackend(t)
	c.On("UpdateWorkflow", mock.Anything, mock.Anything).Return(nil, notFound)
	queryAnswers(c, "done", domain.OrderView{OrderID: "done", Status: domain.StatusConfirmed}, nil)
	_, err := b.SubmitPayment(context.Background(), "done", "u1", domain.SubmitPaymentRequest{Code: "12345"})
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, domain.ErrInvalidState, appErr.Type())

	b, c = testBackend(t)
	c.On("UpdateWorkflow", mock.Anything, mock.Anything).Return(nil, notFound)
	queryAnswers(c, "nope", domain.OrderView{}, notFound)
	_, err = b.SubmitPayment(context.Background(), "nope", "u1", domain.SubmitPaymentRequest{Code: "12345"})
	require.True(t, errors.Is(err, ErrNotFound), "got %v", err)
}

// Cancelling an order that is already cancelled (its workflow has finished and
// takes no more updates) answers with that order, not an error.
func TestBackend_CancelIsIdempotentAfterTheWorkflowEnded(t *testing.T) {
	b, c := testBackend(t)
	c.On("UpdateWorkflow", mock.Anything, mock.MatchedBy(func(o client.UpdateWorkflowOptions) bool {
		return o.UpdateName == workflows.CancelOrder && o.Args == nil
	})).Return(nil, serviceerror.NewNotFound("workflow not found"))
	queryAnswers(c, "o1", domain.OrderView{OrderID: "o1", Status: domain.StatusCancelled}, nil)

	view, err := b.CancelOrder(context.Background(), "o1", "c1")
	require.NoError(t, err)
	require.Equal(t, domain.StatusCancelled, view.Status)
}

// A successful update returns the workflow's answer, and the Update ID the
// API derived from the Idempotency-Key is passed through (Temporal de-duplicates on it).
func TestBackend_UpdatePassesTheUpdateID(t *testing.T) {
	b, c := testBackend(t)
	h := &mocks.WorkflowUpdateHandle{}
	h.On("Get", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		*args.Get(1).(*domain.OrderView) = domain.OrderView{OrderID: "o1", Status: domain.StatusSeatsHeld}
	}).Return(nil)
	c.On("UpdateWorkflow", mock.Anything, mock.MatchedBy(func(o client.UpdateWorkflowOptions) bool {
		return o.UpdateID == "seats-abc" && o.WaitForStage == client.WorkflowUpdateStageCompleted
	})).Return(h, nil)

	view, err := b.UpdateSeats(context.Background(), "o1", "seats-abc", domain.UpdateSeatsRequest{})
	require.NoError(t, err)
	require.Equal(t, domain.StatusSeatsHeld, view.Status)
}

// Temporal being slow or down is a retryable 503, logged as a warning, not an
// "unexpected" error. The SDK reports an update that ran out of time as its own
// error type wrapping a gRPC DeadlineExceeded, not context.DeadlineExceeded.
func TestTransientTemporalErrors(t *testing.T) {
	for _, err := range []error{
		client.NewWorkflowUpdateServiceTimeoutOrCanceledError(serviceerror.NewDeadlineExceeded("deadline")),
		serviceerror.NewDeadlineExceeded("deadline"),
		serviceerror.NewUnavailable("down"),
		serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "busy"),
		context.DeadlineExceeded,
	} {
		require.True(t, isTransient(err), "%T should be transient", err)
	}
	require.False(t, isTransient(errors.New("bug")))
}
