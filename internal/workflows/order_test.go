package workflows

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/activities"
	"flightbooking/internal/config"
	"flightbooking/internal/domain"
	"flightbooking/internal/temporalx"
)

const hold15 = 15 * time.Minute

func newOrderEnv() *testsuite.TestWorkflowEnvironment {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(OrderWorkflow)
	env.RegisterActivity(&activities.Activities{})
	return env
}

// orderInput is an order as the API starts it by default: seat changes
// refresh the countdown, capped at DefaultMaxHoldDuration.
func orderInput() OrderInput {
	return OrderInput{OrderID: "o1", Flight: testFlight, HoldDuration: hold15, RefreshHoldOnChange: true, Payment: config.DefaultPaymentPolicy()}
}

func seatsReq(seats ...string) domain.UpdateSeatsRequest {
	return domain.UpdateSeatsRequest{Legs: []domain.Leg{{FlightID: testFlight.ID, Seats: seats}}}
}

func payReq(code string) domain.SubmitPaymentRequest { return domain.SubmitPaymentRequest{Code: code} }

var errValidation = temporal.NewApplicationError("gateway rejected", domain.ErrPaymentValidationFailed)

// mockSeatsAndMoney makes every activity except ValidatePayment succeed.
// Activities named in skip are left for the test to mock itself (testify uses
// the first matching expectation, so defaults must not shadow them).
func mockSeatsAndMoney(env *testsuite.TestWorkflowEnvironment, skip ...string) {
	skipped := map[string]bool{}
	for _, s := range skip {
		skipped[s] = true
	}
	sim := &flightSim{}
	defaults := map[string]func(){
		"HoldSeats":     func() { env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).Return(sim.hold).Maybe() },
		"SyncHolds":     func() { env.OnActivity(a.SyncHolds, mock.Anything, mock.Anything).Return(sim.sync).Maybe() },
		"ReleaseSeats":  func() { env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Return(nil).Maybe() },
		"CancelBooking": func() { env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(nil).Maybe() },
		"ConfirmSeats":  func() { env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(sim.confirm).Maybe() },
		"ChargePayment": func() {
			env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{ChargeID: "ch_1"}, nil).Maybe()
		},
		"SendConfirmation": func() { env.OnActivity(a.SendConfirmation, mock.Anything, mock.Anything).Return(nil).Maybe() },
	}
	for name, register := range defaults {
		if !skipped[name] {
			register()
		}
	}
}

func orderStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment) domain.OrderView {
	t.Helper()
	v, err := env.QueryWorkflow(QueryGetStatus)
	require.NoError(t, err)
	var view domain.OrderView
	require.NoError(t, v.Get(&view))
	return view
}

func finalOrder(t *testing.T, env *testsuite.TestWorkflowEnvironment) domain.OrderView {
	t.Helper()
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var view domain.OrderView
	require.NoError(t, env.GetWorkflowResult(&view))
	return view
}

func TestOrder_HappyPath(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1a", "1B")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusSeatsHeld, v.Status)
		require.Equal(t, []string{"1A", "1B"}, v.Legs[0].Seats, "seats are normalized")
		require.Equal(t, int64(20000), v.TotalCents)
		sendUpdate(env, SubmitPayment, "p1", payReq("12345"))
	}, 2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.Nil(t, v.ExpiresAt)
	env.AssertActivityNumberOfCalls(t, "ConfirmSeats", 1)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 1)
	env.AssertActivityNumberOfCalls(t, "SendConfirmation", 1)
}

// The same order flow with payload encryption on, as the real server and
// worker run it: every Update argument, activity input and query result goes
// through the AES-GCM codec, and the code still reaches the activity intact.
func TestOrder_HappyPathWithPayloadEncryption(t *testing.T) {
	keys, err := temporalx.NewKeyring("test", map[string][]byte{"test": bytes.Repeat([]byte{7}, 32)})
	require.NoError(t, err)
	env := newOrderEnv()
	dc := temporalx.NewDataConverter(keys, false)
	env.SetDataConverter(dc)
	env.SetFailureConverter(temporalx.NewFailureConverter(dc))
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.MatchedBy(func(r domain.ValidatePaymentRequest) bool {
		return r.Code == "12345"
	})).Return(nil).Once()

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 1)
}

// With HOLD_REFRESH_ON_CHANGE=false the countdown is per order: 1A, then
// 1A+2A, then back to 1A. Each change is applied (1A is never let go), but none
// of them adds time: the seats are released 15 min after the FIRST hold.
func TestOrder_WithoutRefresh_CountdownIsPerOrder(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "HoldSeats", "ReleaseSeats")
	var holds []domain.HoldSeatsRequest
	env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		holds = append(holds, args.Get(1).(domain.HoldSeatsRequest))
	}).Return((&flightSim{}).hold)
	var releasedAt time.Time
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Run(func(mock.Arguments) { releasedAt = env.Now() }).Return(nil)

	var firstHold time.Time
	env.RegisterDelayedCallback(func() {
		firstHold = env.Now()
		sendUpdate(env, UpdateSeats, "s1", seatsReq("1A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s2", seatsReq("1A", "2A")) }, 5*time.Minute)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, []string{"1A", "2A"}, v.Legs[0].Seats, "the change itself is applied")
		require.WithinDuration(t, firstHold.Add(hold15), *v.ExpiresAt, 0, "adding a seat adds no time")
		sendUpdate(env, UpdateSeats, "s3", seatsReq("1A"))
	}, 6*time.Minute)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, []string{"1A"}, v.Legs[0].Seats)
		require.WithinDuration(t, firstHold.Add(hold15), *v.ExpiresAt, 0, "removing it again adds no time either")
		require.WithinDuration(t, firstHold.Add(hold15), *v.HoldLimitAt, 0, "the UI is told the countdown cannot grow")
	}, 7*time.Minute)
	in := orderInput()
	in.RefreshHoldOnChange = false
	env.ExecuteWorkflow(OrderWorkflow, in)

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Equal(t, "Your seat hold expired and the seats were released.", v.Message)
	require.WithinDuration(t, firstHold.Add(hold15), releasedAt, 0, "released 15 min after the first hold")
	require.Len(t, holds, 3)
	for _, h := range holds {
		require.WithinDuration(t, firstHold.Add(hold15+config.PaymentGrace(config.DefaultPaymentPolicy())), h.Deadline, 0,
			"the flight's backup expiry never moves either")
	}
}

// HOLD_REFRESH_ON_CHANGE=true (the default): the spec's "timer refreshes on
// seat changes".
func TestOrder_SeatChangeRefreshesTimerWhenEnabled(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ReleaseSeats")
	start := env.Now()
	var releasedAt time.Time
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Run(func(mock.Arguments) { releasedAt = env.Now() }).Return(nil)

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, 10*time.Minute)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusSeatsHeld, v.Status, "15 min after the first hold, the refreshed hold is still active")
		require.WithinDuration(t, start.Add(10*time.Minute+hold15), *v.ExpiresAt, 0)
	}, 20*time.Minute)
	in := orderInput() // refresh is on by default
	env.ExecuteWorkflow(OrderWorkflow, in)

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.WithinDuration(t, start.Add(10*time.Minute+hold15), releasedAt, 0, "seats are released exactly when the refreshed timer ends")
}

// Refreshing every 14 minutes (by adding a seat, then removing it again) keeps
// the seats only until first hold + 1 hour, then they are released no matter what.
func TestOrder_RefreshCannotHoldSeatsPastTheHourLimit(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ReleaseSeats")
	var releasedAt time.Time
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Run(func(mock.Arguments) { releasedAt = env.Now() }).Return(nil)

	var firstHold time.Time
	env.RegisterDelayedCallback(func() {
		firstHold = env.Now()
		sendUpdate(env, UpdateSeats, "s0", seatsReq("1A"))
	}, time.Second)
	for i := 1; i <= 5; i++ { // real changes at 14, 28, 42, 56 and 70 minutes: add 1B, remove it, ...
		i := i
		seats := seatsReq("1A", "1B")
		if i%2 == 0 {
			seats = seatsReq("1A")
		}
		env.RegisterDelayedCallback(func() {
			sendUpdate(env, UpdateSeats, fmt.Sprintf("s%d", i), seats)
		}, time.Second+time.Duration(i)*14*time.Minute)
	}
	env.RegisterDelayedCallback(func() { // after the 56-min refresh was applied
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusSeatsHeld, v.Status)
		require.WithinDuration(t, firstHold.Add(time.Hour), *v.ExpiresAt, 0, "the refresh at 56 min is cut to the 1 h limit")
		require.WithinDuration(t, firstHold.Add(time.Hour), *v.HoldLimitAt, 0)
	}, 57*time.Minute)
	in := orderInput() // refresh is on by default
	in.MaxHoldDuration = time.Hour
	env.ExecuteWorkflow(OrderWorkflow, in)

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Contains(t, v.Message, "at most 1 hour")
	require.WithinDuration(t, firstHold.Add(time.Hour), releasedAt, 0)
}

// Anti code-guessing: the 3rd failed Pay click ends the order (FAILED), even
// with time left, and a 4th click is impossible.
func TestOrder_ThreeFailedPayCyclesFailTheOrder(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(errValidation)

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	for i, at := range []time.Duration{time.Minute, 2 * time.Minute, 3 * time.Minute} {
		i := i
		env.RegisterDelayedCallback(func() {
			v := orderStatus(t, env)
			require.Equal(t, domain.StatusSeatsHeld, v.Status, "before Pay click %d", i+1)
			sendUpdate(env, SubmitPayment, fmt.Sprintf("p%d", i), payReq("12345"))
		}, at)
	}
	var fourth *updateResult
	env.RegisterDelayedCallback(func() { fourth = sendUpdate(env, SubmitPayment, "p4", payReq("12345")) }, 4*time.Minute)
	in := orderInput()
	in.MaxPaymentCycles = 3
	env.ExecuteWorkflow(OrderWorkflow, in)

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusFailed, v.Status)
	require.Equal(t, "Payment failed. Your seats were released and you were not charged.", v.Message)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 9) // 3 clicks × 3 automatic attempts
	env.AssertActivityNumberOfCalls(t, "ReleaseSeats", 1)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
	// The 3rd failed cycle ends the order at once, so a 4th click never reaches it
	// (the callback at 4 min never runs: the workflow has already completed).
	require.Nil(t, fourth, "the order ended after the 3rd cycle")
}

// The guard behind the 3-cycle limit, tested directly: the workflow ends the
// order on the 3rd failure, so the API never gets to send a 4th payment.
func TestOrder_CheckPaymentRefusesAfterTheLastCycle(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	o := &order{in: OrderInput{MaxPaymentCycles: 3}, status: domain.StatusSeatsHeld, expiresAt: now.Add(time.Minute),
		legs: []domain.Leg{{FlightID: "FB101", Seats: []string{"1A"}}}}
	req := domain.SubmitPaymentRequest{Code: "12345"}
	for o.payCycles = 0; o.payCycles < 3; o.payCycles++ {
		require.NoError(t, o.checkPayment(now, req), "cycle %d", o.payCycles+1)
	}
	err := o.checkPayment(now, req)
	require.ErrorContains(t, err, "no payment attempts left")
	o.status = domain.StatusPaying
	require.NoError(t, o.checkPayment(now, req), "a repeat click while paying is a no-op, not a new cycle")
}

// A provider's definite decline is final: no automatic retries of a wrong code.
func TestOrder_DeclinedCodeIsNotRetried(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	declined := temporal.NewNonRetryableApplicationError("wrong code", domain.ErrPaymentDeclined, nil)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(declined).Once()
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("11111")) }, time.Minute)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.StatusSeatsHeld, orderStatus(t, env).Status)
		sendUpdate(env, SubmitPayment, "p2", payReq("12345"))
	}, 2*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 2) // one per click: the decline was not retried
}

func TestOrder_FailedCycleWithTimeLeftKeepsSeatsAndTimerRuns(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	// First Pay: all 3 attempts fail, 10s each. Second Pay: succeeds.
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(errValidation).After(10 * time.Second).Times(3)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).Once()

	var expiresBefore time.Time
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		expiresBefore = *orderStatus(t, env).ExpiresAt
		sendUpdate(env, SubmitPayment, "p1", payReq("12345"))
	}, time.Minute)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusSeatsHeld, v.Status)
		require.Equal(t, "We could not validate your payment. Please try again.", v.Message)
		// The timer did not pause and was not refreshed: the cycle's ~33s came off the clock.
		require.WithinDuration(t, expiresBefore, *v.ExpiresAt, 0)
		sendUpdate(env, SubmitPayment, "p2", payReq("12345"))
	}, 2*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 4)
	env.AssertActivityNumberOfCalls(t, "ReleaseSeats", 0)
}

func TestOrder_HoldEndsMidPayment_ThirdAttemptSucceeds(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(errValidation).After(5 * time.Second).Times(2)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(5 * time.Second).Once()

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	// Hold ends at 15:01. Pay with 10 seconds left.
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, hold15-9*time.Second)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusPaying, v.Status, "the hold is over but the cycle keeps going")
	}, hold15+5*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 3)
}

func TestOrder_HoldEndsMidPayment_AllAttemptsFail(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(errValidation).After(5 * time.Second)

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, hold15-9*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Contains(t, v.Message, "not charged")
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 3)
	env.AssertActivityNumberOfCalls(t, "ReleaseSeats", 1)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

func TestOrder_GraceLimitCancelsAStuckCycle(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats", "CancelBooking")
	start := env.Now()
	var cancelledAt time.Time
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{}, nil).After(time.Hour) // flight never answers
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Run(func(mock.Arguments) { cancelledAt = env.Now() }).Return(nil)

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, hold15-9*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	grace := config.PaymentGrace(config.DefaultPaymentPolicy())
	require.WithinDuration(t, start.Add(time.Second+hold15+grace), cancelledAt, 0, "cut off exactly at expiresAt + Grace")
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

func TestOrder_DoublePayClickRunsOneCycle(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(5 * time.Second)

	var second *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.RegisterDelayedCallback(func() { second = sendUpdate(env, SubmitPayment, "p2", payReq("12345")) }, 3*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	require.NoError(t, second.rejected)
	require.NoError(t, second.err)
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 1)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 1)
}

func TestOrder_RejectsBadRequests(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "HoldSeats")
	env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{},
		temporal.NewNonRetryableApplicationError("seat 1A is no longer available", domain.ErrSeatUnavailable, nil)).Once()
	env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).Return((&flightSim{}).hold)

	var taken, payTooEarly, badCode, wrongFlight *updateResult
	env.RegisterDelayedCallback(func() {
		taken = sendUpdate(env, UpdateSeats, "s1", seatsReq("1A"))
		payTooEarly = sendUpdate(env, SubmitPayment, "p0", payReq("12345"))
		wrongFlight = sendUpdate(env, UpdateSeats, "s2", domain.UpdateSeatsRequest{Legs: []domain.Leg{{FlightID: "XX999", Seats: []string{"1A"}}}})
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.StatusCreated, orderStatus(t, env).Status, "a refused hold changes nothing")
		sendUpdate(env, UpdateSeats, "s3", seatsReq("2A"))
	}, 2*time.Second)
	env.RegisterDelayedCallback(func() { badCode = sendUpdate(env, SubmitPayment, "p1", payReq("12a45")) }, 3*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.ErrSeatUnavailable, errType(taken.err))
	require.Equal(t, domain.ErrInvalidState, errType(payTooEarly.rejected))
	require.Equal(t, domain.ErrInvalidRequest, errType(wrongFlight.rejected))
	require.Equal(t, domain.ErrInvalidPaymentCode, errType(badCode.rejected))
	require.Equal(t, domain.StatusExpired, finalOrder(t, env).Status)
}

func TestOrder_AbandonedBeforeChoosingSeats(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())
	require.Equal(t, domain.StatusExpired, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ReleaseSeats", 0)
}

func TestOrder_HoldLostBeforeConfirmMeansNoCharge(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{},
		temporal.NewNonRetryableApplicationError("hold on seat 1A has expired", domain.ErrHoldExpired, nil))

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, v.Status)
	require.Contains(t, v.Message, "not charged")
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 0)
}

func TestOrder_ChargeDeclinedCancelsBooking(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{},
		temporal.NewNonRetryableApplicationError("card declined", domain.ErrChargeDeclined, nil))

	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusFailed, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 1)
	env.AssertActivityNumberOfCalls(t, "SendConfirmation", 0)
}

func TestOrder_ChargeFirstModeRefundsWhenSeatsAreLost(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{},
		temporal.NewNonRetryableApplicationError("hold on seat 1A has expired", domain.ErrHoldExpired, nil))
	env.OnActivity(a.RefundPayment, mock.Anything, mock.Anything).Return(nil).Once()

	in := orderInput()
	in.Payment.ConfirmBeforeCharge = false
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, in)

	require.Equal(t, domain.StatusExpired, finalOrder(t, env).Status)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 1)
	env.AssertActivityNumberOfCalls(t, "RefundPayment", 1)
}

// Cancel on an open order releases its seats on the flight before answering,
// ends the order as CANCELLED, charges nothing, and is idempotent.
func TestOrder_CancelReleasesTheSeats(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ReleaseSeats")
	var released []domain.ReleaseSeatsRequest
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		released = append(released, args.Get(1).(domain.ReleaseSeatsRequest))
	}).Return(nil)

	var cancel, again, payAfter *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A", "2A")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		// All three arrive together while the order is still open, so each is
		// accepted by its validator and then queued behind the cancel's lock:
		// this checks that the handlers re-check the state after waiting.
		cancel = sendUpdate(env, CancelOrder, "c1")
		again = sendUpdate(env, CancelOrder, "c2")
		payAfter = sendUpdate(env, SubmitPayment, "p1", payReq("12345"))
	}, 2*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, cancel.rejected)
	require.NoError(t, cancel.err)
	require.Equal(t, domain.StatusCancelled, cancel.value.(domain.OrderView).Status, "the answer comes after the seats were released")
	require.Len(t, released, 1, "the held seats are released exactly once")
	require.Equal(t, domain.ReleaseSeatsRequest{FlightID: testFlight.ID, OrderID: "o1"}, released[0])
	require.True(t, again.done && payAfter.done, "both queued updates were answered")
	require.NoError(t, again.rejected)
	require.NoError(t, again.err, "cancelling twice is harmless")
	require.Equal(t, domain.StatusCancelled, again.value.(domain.OrderView).Status)
	require.NoError(t, payAfter.rejected, "accepted while the order was still open...")
	require.Equal(t, domain.ErrInvalidState, errType(payAfter.err), "...but refused once the cancel went through")

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusCancelled, v.Status)
	require.Contains(t, v.Message, "seats were released")
	require.Nil(t, v.ExpiresAt, "no countdown on a cancelled order")
	env.AssertNotCalled(t, "ChargePayment", mock.Anything, mock.Anything)
	env.AssertNotCalled(t, "ValidatePayment", mock.Anything, mock.Anything)
}

// Before any seat was chosen there is nothing to release.
func TestOrder_CancelBeforeChoosingSeats(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.RegisterDelayedCallback(func() { sendUpdate(env, CancelOrder, "c1") }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusCancelled, finalOrder(t, env).Status)
	env.AssertNotCalled(t, "ReleaseSeats", mock.Anything, mock.Anything)
}

// While a payment runs, cancel is refused: the seats may already be booked and
// the card charged. The payment finishes normally.
func TestOrder_CannotCancelWhilePaying(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).After(5 * time.Second).Return(nil)

	var cancel *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.RegisterDelayedCallback(func() { cancel = sendUpdate(env, CancelOrder, "c1") }, time.Minute+2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.ErrInvalidState, errType(cancel.rejected))
	require.Contains(t, cancel.rejected.Error(), "payment is in progress")
	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
}
