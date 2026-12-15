package activities

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/domain"
)

// fakeFlight stands in for the flight workflow: it records the update it was
// sent and answers with err (from the call itself, or from the handle).
type fakeFlight struct {
	sent      client.UpdateWorkflowOptions
	callErr   error
	resultErr error
}

func (f *fakeFlight) UpdateWorkflow(_ context.Context, o client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	f.sent = o
	if f.callErr != nil {
		return nil, f.callErr
	}
	return fakeHandle{err: f.resultErr}, nil
}

type fakeHandle struct{ err error }

func (fakeHandle) WorkflowID() string               { return "" }
func (fakeHandle) RunID() string                    { return "" }
func (fakeHandle) UpdateID() string                 { return "" }
func (h fakeHandle) Get(context.Context, any) error { return h.err }

func runHold(t *testing.T, f *fakeFlight) error {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestActivityEnvironment()
	acts := &Activities{Client: f}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.HoldSeats, domain.HoldSeatsRequest{FlightID: "FB101", OrderID: "o1", Seats: []string{"1A"}})
	return err
}

// The flight's business answers (seat taken, hold expired...) do not change
// on retry, so they come back non-retryable with the SAME type: that is what
// makes a refused seat fail fast and map to the right HTTP status.
func TestUpdateFlight_RejectionIsFinalAndKeepsItsType(t *testing.T) {
	f := &fakeFlight{resultErr: temporal.NewApplicationError("seat 1A is taken", domain.ErrSeatUnavailable)}
	err := runHold(t, f)

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr), "got %v", err)
	require.Equal(t, domain.ErrSeatUnavailable, appErr.Type())
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Error(), "seat 1A is taken")

	require.Equal(t, domain.FlightWorkflowID("FB101"), f.sent.WorkflowID)
	require.Equal(t, flightUpdateHold, f.sent.UpdateName)
	require.Equal(t, client.WorkflowUpdateStageCompleted, f.sent.WaitForStage)
	require.NotEmpty(t, f.sent.UpdateID, "a stable update ID lets Temporal de-duplicate retries")
}

// An infrastructure failure (Temporal busy, network) may succeed on retry: it
// must NOT be turned into a non-retryable error.
func TestUpdateFlight_InfrastructureErrorIsRetryable(t *testing.T) {
	err := runHold(t, &fakeFlight{callErr: serviceerror.NewUnavailable("frontend busy")})

	require.Error(t, err)
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		require.False(t, appErr.NonRetryable(), "got %v", err)
	}
}

func TestUpdateFlight_Success(t *testing.T) {
	require.NoError(t, runHold(t, &fakeFlight{}))
}

// The simulated provider honours idempotency keys: the same key returns the
// same charge (no second debit), a decline stores nothing, and a refund
// forgets the key.
func TestFakeProvider_IdempotencyKeys(t *testing.T) {
	p := &fakeProvider{charges: map[string]string{}}

	id1, err := p.charge("charge-o1", 100, false)
	require.NoError(t, err)
	id2, err := p.charge("charge-o1", 100, true) // even a "decline" draw returns the existing charge
	require.NoError(t, err)
	require.Equal(t, id1, id2, "same key, same charge")

	_, err = p.charge("charge-o2", 100, true)
	require.Error(t, err, "declined")
	id3, err := p.charge("charge-o2", 100, false)
	require.NoError(t, err, "a declined key can be charged later")
	require.NotEqual(t, id1, id3)

	p.refund("charge-o1")
	p.refund("never-charged") // no-op
	id4, err := p.charge("charge-o1", 100, false)
	require.NoError(t, err)
	require.NotEqual(t, id1, id4, "after a refund the key is forgotten (a real provider would refuse it; see README)")
}

func TestChargePayment_InvalidAmountIsNotADecline(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestActivityEnvironment()
	acts := &Activities{}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.ChargePayment, domain.ChargeRequest{OrderID: "o1", IdempotencyKey: "k", AmountCents: 0})

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, domain.ErrInvalidRequest, appErr.Type())
}
