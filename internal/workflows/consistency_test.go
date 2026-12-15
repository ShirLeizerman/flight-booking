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

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// The order, the flight and the payment must stay consistent when a call's
// outcome is unknown and when the workflow is cancelled from outside.
// (singleowner_test.go covers lost answers from the flight.)

// An operator cancel while a user's CancelOrder is still releasing the seats:
// the workflow must still wait for that handler, so the user gets an answer
// (otherwise it would finish early and the caller would see "workflow completed").
func TestConsistency_OutsideCancelWaitsForRunningHandlers(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ReleaseSeats")
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Return(nil).After(5 * time.Second)
	var cancel *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { cancel = sendUpdate(env, CancelOrder, "c1") }, time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute+time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.True(t, cancel.done, "the user's cancel was answered")
	require.NoError(t, cancel.err)
	require.Equal(t, domain.StatusCancelled, cancel.value.(domain.OrderView).Status)
}

var errNoAnswer = temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil)

// When charging before confirming, the seats are only held, and the hold ends
// at expiresAt + Grace. The charge may not keep retrying past that (it would
// charge for seats that are gone): its total time is capped to the hold.
// In the default mode the seats are booked first, so it may retry for an hour.
func TestConsistency_ChargeRetriesAreBoundedByTheHoldOnlyWhenChargingFirst(t *testing.T) {
	for _, confirmFirst := range []bool{true, false} {
		env := newOrderEnv()
		mockSeatsAndMoney(env)
		env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
		var giveUp time.Duration
		env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
			if info.ActivityType.Name == "ChargePayment" {
				giveUp = info.ScheduleToCloseTimeout
			}
		})
		in := orderInput()
		in.Payment.ConfirmBeforeCharge = confirmFirst
		payNow(env)
		env.ExecuteWorkflow(OrderWorkflow, in)

		require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
		if confirmFirst {
			require.Equal(t, time.Hour, giveUp)
		} else {
			require.Greater(t, giveUp, in.Payment.ChargeTimeout)
			require.Less(t, giveUp, hold15+config.PaymentGrace(in.Payment), "ends before the flight's backup expiry")
		}
	}
}

// The grace in the order's input is the one used for the flight's backup
// expiry, so a later change to the formula cannot move a running order's cutoff.
func TestConsistency_GraceIsFrozenInTheInput(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "HoldSeats")
	var deadline time.Time
	env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { deadline = args.Get(1).(domain.HoldSeatsRequest).Deadline }).Return((&flightSim{}).hold)
	start := env.Now()
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute)
	in := orderInput()
	in.Grace = 7 * time.Minute
	env.ExecuteWorkflow(OrderWorkflow, in)

	require.True(t, start.Add(time.Second+hold15+7*time.Minute).Equal(deadline), "deadline %v", deadline)
}

// An operator cancels while a seat change is still finding out what the
// flight holds (the hold's answer was lost; the order is asking the flight).
// The cancel must wait for the seat change, then release what the flight
// holds: the order ends CANCELLED and no seat stays blocked.
func TestConsistency_OutsideCancelDuringASeatChangeReleasesWhatTheFlightHolds(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("1A")}
	orderWithSlowSync(env, sim, 5*time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 3*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusCancelled, v.Status)
	require.Empty(t, sim.held, "the seat the flight held for the order was released")
	require.GreaterOrEqual(t, sim.releases, 1)
}

// The same during a Pay click that first checks uncertain seats with the
// flight: the order must not start paying after it was cancelled.
func TestConsistency_OutsideCancelDuringAPaymentCheckEndsTheOrder(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("2A"), syncDown: true}
	charged := orderWithSlowSync(env, sim, 5*time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute) // lost; asking fails too
	env.RegisterDelayedCallback(func() { sim.setSyncDown(false) }, 3*time.Minute)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 4*time.Minute) // asks first (5 s)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 4*time.Minute+2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusCancelled, v.Status)
	require.Empty(t, sim.held)
	require.Empty(t, *charged)
}
