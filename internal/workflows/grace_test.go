package workflows

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// Tests for what happens when a payment cycle is cut off: at the grace limit
// (expiresAt + Grace) or by a cancel while it is still validating.
//
// Timeline used below: seats held at 1 s, so expiresAt = 1 s + 15 min; Pay is
// clicked 9 s before that; the grace limit is expiresAt + 66 s.

var grace = config.PaymentGrace(config.DefaultPaymentPolicy())

// payJustBeforeExpiry clicks Pay 9 s before the hold (taken at 1 s) ends.
func payJustBeforeExpiry(env *testsuite.TestWorkflowEnvironment, send func()) {
	env.RegisterDelayedCallback(send, hold15-9*time.Second)
}

// Every validation attempt is started with the heartbeat timeout from the
// payment policy; without it a cancel could not reach a running attempt.
func TestGrace_ValidationAttemptsAreStartedWithAHeartbeatTimeout(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	var hb time.Duration
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name == "ValidatePayment" {
			hb = info.HeartbeatTimeout
		}
	})
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	require.Equal(t, 2*time.Second, hb)
	require.Equal(t, config.DefaultPaymentPolicy().HeartbeatTimeout, hb)
}

// A worker that dies mid-attempt stops heartbeating. Temporal reports a
// heartbeat timeout, and that attempt is retried like any other failure.
func TestGrace_HeartbeatTimeoutIsRetried(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(temporal.NewHeartbeatTimeoutError()).Once()
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).Once()
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 2)
}

// When the payment is cut off while an attempt is still waiting on the
// gateway, the workflow sends that attempt a cancel and does NOT wait for it
// to acknowledge: the order is cleaned up at once, though the attempt (which
// never answers here) would otherwise run for its full 10 s. (That the real
// activity then stops on its next heartbeat is tested in internal/activities:
// the SDK test environment does not deliver cancels into activity code.)
func TestGrace_CancelIsSentToTheRunningAttemptAndNotWaitedFor(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(time.Hour) // gateway never answers
	var cancelledType string
	var cancelledAt, cleanedAt time.Time
	env.SetOnActivityCanceledListener(func(info *activity.Info) {
		cancelledType, cancelledAt = info.ActivityType.Name, env.Now()
	})
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Run(func(mock.Arguments) { cleanedAt = env.Now() }).Return(nil)
	payAt := time.Minute
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, payAt)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, payAt+time.Second)
	start := env.Now()
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, "ValidatePayment", cancelledType, "the running attempt was sent a cancel")
	require.WithinDuration(t, start.Add(payAt+time.Second), cancelledAt, 0)
	require.WithinDuration(t, cancelledAt, cleanedAt, 0, "seats are freed right away, without waiting for the attempt")
	require.Equal(t, domain.StatusCancelled, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ConfirmSeats", 0)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

// The same at the grace limit itself: the attempt still running there is sent
// a cancel exactly at expiresAt + Grace, and the seats are freed at that moment.
func TestGrace_LimitCancelsTheRunningAttempt(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "CancelBooking")
	start := env.Now()
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(time.Hour) // e.g. its worker is gone
	var cancelledType string
	var cancelledAt, cleanedAt time.Time
	env.SetOnActivityCanceledListener(func(info *activity.Info) {
		cancelledType, cancelledAt = info.ActivityType.Name, env.Now()
	})
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Run(func(mock.Arguments) { cleanedAt = env.Now() }).Return(nil)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	payJustBeforeExpiry(env, func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) })
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	limit := start.Add(time.Second + hold15 + grace)
	require.Equal(t, "ValidatePayment", cancelledType)
	require.WithinDuration(t, limit, cancelledAt, 0, "cancelled exactly at the grace limit")
	require.WithinDuration(t, limit, cleanedAt, 0, "and the seats freed at that moment")
	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Equal(t, "Your payment could not be completed in time. Your seats were released and you were not charged.", v.Message)
	env.AssertActivityNumberOfCalls(t, "ConfirmSeats", 0)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

// At the grace limit the workflow does not wait for the stuck step to
// acknowledge the cancel (the flight here never answers), but it does wait
// for CancelBooking, retrying it until the flight confirms the seats are free.
func TestGrace_LimitRetriesCancelBookingUntilTheFlightConfirms(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats", "CancelBooking")
	start := env.Now()
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{}, nil).After(time.Hour) // never answers
	var cancelCalls int
	var freedAt time.Time
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(
		func(context.Context, domain.ReleaseSeatsRequest) error {
			cancelCalls++
			if cancelCalls < 3 {
				return temporal.NewApplicationError("flight unreachable", "Unavailable")
			}
			freedAt = env.Now()
			return nil
		})
	var statusBeforeFreed domain.OrderStatus
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	payJustBeforeExpiry(env, func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) })
	env.RegisterDelayedCallback(func() { // the limit has passed, CancelBooking is still failing
		statusBeforeFreed = orderStatus(t, env).Status
	}, time.Second+hold15+grace+500*time.Millisecond)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusPaying, statusBeforeFreed, "the order does not claim EXPIRED before the seats are really free")
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Equal(t, "Your payment could not be completed in time. Your seats were released and you were not charged.", v.Message)
	require.Equal(t, 3, cancelCalls, "retried until the flight confirmed")
	require.True(t, freedAt.After(start.Add(time.Second+hold15+grace)))
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

// Once the seats are booked the order has no deadline, so a charge that is
// still running (and retrying) at the grace limit is never cut off.
func TestGrace_ChargeInProgressIsNeverCutOff(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
	start := env.Now()
	limit := start.Add(time.Second + hold15 + grace)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	var chargedAt time.Time
	// The provider is slow and failing until past the limit: each attempt
	// takes 4 s and errors, with the charge's own backoff in between.
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(
		func(context.Context, domain.ChargeRequest) (domain.ChargeResult, error) {
			if env.Now().Before(limit) {
				return domain.ChargeResult{}, temporal.NewApplicationError("provider timeout", "Unavailable")
			}
			chargedAt = env.Now()
			return domain.ChargeResult{ChargeID: "ch_1"}, nil
		}).After(4 * time.Second)
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	payJustBeforeExpiry(env, func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) })
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.True(t, chargedAt.After(limit), "the charge finished after the grace limit")
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 0)
}

// The grace limit can only be reached when something is stuck (e.g. a worker
// down longer than the recovery budget): a normal cycle, even one that starts
// a moment before the hold ends and uses all its attempts, always fits.
func TestGrace_SlowestNormalCycleFitsInsideGrace(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats", "CancelBooking")
	// Attempts 1 and 2 hit their 10 s timeout (the test environment does not
	// enforce StartToClose for mocks, so the timeout is returned explicitly).
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).
		Return(temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil)).After(10 * time.Second).Times(2)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(9 * time.Second).Once()
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(bookedAnswer(2, "1A"), nil).After(4 * time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Second+hold15-time.Millisecond)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status, "10+1+10+2+9 s validating and 4 s booking fit in the 66 s grace")
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 3)
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 0)
}

// An operator cancelling the workflow (Temporal UI/CLI) while the card is
// being charged must not free the seats under a charge that then succeeds:
// the charge is waited for, and a paid order stays booked.
func TestGrace_OutsideCancelDuringChargeKeepsAPaidBooking(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{ChargeID: "ch_1"}, nil).After(4 * time.Second)
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute+2*time.Second) // mid-charge
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 1)
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 0)
	require.Equal(t, domain.StatusConfirmed, v.Status, "the customer paid, so the seats stay theirs")
}

// An operator cancel during validation (nothing booked or charged yet) ends
// the order as CANCELLED and frees the seats.
func TestGrace_OutsideCancelDuringValidationFreesTheSeats(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(time.Hour)
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute+time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusCancelled, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 1)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

// Once the seats are booked the order has no deadline at all, so neither the
// hold nor the grace limit can interrupt the charge. (The charge also runs on
// a disconnected context; the test above covers that protection, this one
// covers the deadline rule on its own.)
func TestGrace_BookedSeatsHaveNoDeadline(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	o := &order{in: orderInput(), grace: grace, status: domain.StatusPaying, expiresAt: now.Add(-time.Hour)}

	d, ok := o.currentDeadline(now)
	require.True(t, ok, "a cycle that has not booked yet is limited")
	require.Equal(t, o.expiresAt.Add(grace), d)

	o.seatsBooked = true
	_, ok = o.currentDeadline(now)
	require.False(t, ok, "booked: no deadline, even long past expiresAt + Grace")
}
