package workflows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// The flight is the single owner of which seats an order holds. When an
// answer from the flight is lost, the order asks the flight again (SyncHolds)
// and adopts its answer; it never writes its own copy back.

// orderWithSim runs the order against a simulated flight (and an always-working
// payment). It returns the simulator and the amounts charged.
func orderWithSim(env *testsuite.TestWorkflowEnvironment, sim *flightSim) *[]int64 {
	return orderWithSlowSync(env, sim, 0)
}

// orderWithSlowSync is orderWithSim where every SyncHolds takes syncTime to answer.
func orderWithSlowSync(env *testsuite.TestWorkflowEnvironment, sim *flightSim, syncTime time.Duration) *[]int64 {
	mockSeatsAndMoney(env, "HoldSeats", "SyncHolds", "ConfirmSeats", "ReleaseSeats", "CancelBooking", "ChargePayment")
	env.OnActivity(a.HoldSeats, mock.Anything, mock.Anything).Return(sim.hold)
	env.OnActivity(a.SyncHolds, mock.Anything, mock.Anything).Return(sim.sync).After(syncTime)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(sim.confirm)
	env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Return(sim.release)
	env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(sim.release)
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	var charged []int64
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		charged = append(charged, args.Get(1).(domain.ChargeRequest).AmountCents)
	}).Return(domain.ChargeResult{ChargeID: "ch_1"}, nil)
	return &charged
}

func holdOf(seat string) func(domain.HoldSeatsRequest) bool {
	return func(r domain.HoldSeatsRequest) bool { return len(r.Seats) == 1 && r.Seats[0] == seat }
}

// 1A → 2A: the flight applies the change but the answer is lost (every retry
// too). The order asks the flight, learns it holds 2A, and reports the change
// as done. Paying books and charges 2A, with nothing released or cancelled.
func TestSingleOwner_LostAnswerIsSettledByAskingTheFlight(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("2A")}
	charged := orderWithSim(env, sim)
	var change *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { change = sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 3*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, change.err, "the change went through, and the user is told so")
	require.Equal(t, []string{"2A"}, change.value.(domain.OrderView).Legs[0].Seats)
	require.Equal(t, 1, sim.syncs, "settled by one question to the flight")

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.Equal(t, []string{"2A"}, v.Legs[0].Seats)
	require.Equal(t, []string{"2A"}, sim.booked)
	require.Equal(t, []int64{testFlight.PriceCents}, *charged)
	require.Zero(t, sim.releases, "nothing to undo: the order and the flight agree")
}

// The change to 2A never reached the flight. Asking the flight shows the order
// still holds 1A: the user is told so, and paying books 1A.
func TestSingleOwner_ChangeThatNeverArrivedKeepsTheOldSeats(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{neverArrives: holdOf("2A")}
	charged := orderWithSim(env, sim)
	var change *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { change = sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 3*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.ErrorContains(t, change.err, "You still hold seats 1A")
	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.Equal(t, []string{"1A"}, sim.booked)
	require.Equal(t, []int64{testFlight.PriceCents}, *charged)
}

// The answer is lost AND the flight cannot be asked right away. The user is
// told the change did not go through; the order knows its copy is uncertain.
// When the user pays, the order asks the flight first: it holds 2A, so the
// payment is refused with the real seats (nothing charged, no Pay cycle used),
// and the next Pay books 2A.
func TestSingleOwner_UncertainSeatsAreCheckedBeforePaying(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("2A"), syncDown: true}
	charged := orderWithSim(env, sim)
	var change, firstPay, secondPay *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { change = sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute)
	env.RegisterDelayedCallback(func() { sim.setSyncDown(false) }, 2*time.Minute)
	env.RegisterDelayedCallback(func() { firstPay = sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 3*time.Minute)
	env.RegisterDelayedCallback(func() { secondPay = sendUpdate(env, SubmitPayment, "p2", payReq("12345")) }, 4*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Error(t, change.err)
	require.ErrorContains(t, firstPay.err, "Your seats are 2A. Please check them and pay again.")
	require.NoError(t, secondPay.err)
	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.Equal(t, []string{"2A"}, sim.booked)
	require.Equal(t, []int64{testFlight.PriceCents}, *charged, "charged once, for the seat that was booked")
	env.AssertActivityNumberOfCalls(t, "ValidatePayment", 1) // the refused click started no payment
}

// The first hold's answer is lost and the flight stays unreachable. The order
// holds nothing it knows of, but the flight may hold 1A for it: when the order
// expires, it releases on the flight anyway.
func TestSingleOwner_UnknownFirstHoldIsReleasedWhenTheOrderEnds(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("1A"), syncDown: true}
	orderWithSim(env, sim)
	var hold, pay *updateResult
	env.RegisterDelayedCallback(func() { hold = sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { pay = sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Error(t, hold.err)
	require.Error(t, pay.rejected, "no payment for seats the order does not know it holds")
	require.Equal(t, domain.StatusExpired, finalOrder(t, env).Status)
	require.GreaterOrEqual(t, sim.releases, 1, "whatever the flight did is undone")
	require.Empty(t, sim.held)
}

// The order books by generation: the ConfirmSeats it sends names the
// generation of the flight's last answer (it has no seat list), and the order's
// seats and price come from the flight's booking.
func TestSingleOwner_ConfirmNamesTheGenerationAndAdoptsTheBooking(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{}
	charged := orderWithSim(env, sim)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s2", seatsReq("1A", "2B")) }, time.Minute)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Len(t, sim.confirms, 1)
	require.Equal(t, 2, sim.confirms[0].ExpectedGeneration, "1A was generation 1, 1A+2B generation 2")
	v := finalOrder(t, env)
	require.Equal(t, domain.StatusConfirmed, v.Status)
	require.Equal(t, []string{"1A", "2B"}, v.Legs[0].Seats)
	require.Equal(t, 2*testFlight.PriceCents, v.TotalCents)
	require.Equal(t, []int64{2 * testFlight.PriceCents}, *charged)
}

// If the flight refuses the booking because the order's copy is out of date,
// nothing is booked or charged, the order releases whatever it may hold, and
// the user is told the seat change could not be confirmed. When charging
// first, the charge is refunded.
func TestSingleOwner_StaleConfirmIsNeverBookedOrCharged(t *testing.T) {
	for _, confirmFirst := range []bool{true, false} {
		env := newOrderEnv()
		sim := &flightSim{}
		charged := orderWithSim(env, sim)
		refunds := 0
		env.OnActivity(a.RefundPayment, mock.Anything, mock.Anything).Run(func(mock.Arguments) { refunds++ }).Return(nil).Maybe()
		env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
		env.RegisterDelayedCallback(func() {
			sim.mu.Lock()
			sim.gen++ // the flight moved on without the order hearing about it
			sim.mu.Unlock()
			sendUpdate(env, SubmitPayment, "p1", payReq("12345"))
		}, time.Minute)
		in := orderInput()
		in.Payment.ConfirmBeforeCharge = confirmFirst
		env.ExecuteWorkflow(OrderWorkflow, in)

		v := finalOrder(t, env)
		require.Equal(t, domain.StatusFailed, v.Status)
		require.Empty(t, sim.booked)
		require.Empty(t, sim.held, "released")
		if confirmFirst {
			require.Equal(t, msgSeatChangeUnconfirmed, v.Message)
			require.Empty(t, *charged)
		} else {
			require.Equal(t, msgSeatChangeUnconfirmedRefunded, v.Message)
			require.Equal(t, 1, refunds)
		}
	}
}

// The timer refreshes on a change. Sending the seats the order already holds
// (in another spelling) is not one: no new countdown, and the flight is not
// asked. A real change afterwards still restarts the countdown.
func TestSingleOwner_SameSeatsDoNotRestartTheCountdown(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{}
	orderWithSim(env, sim)
	var first, same, change *updateResult
	var start time.Time
	env.RegisterDelayedCallback(func() {
		start = env.Now()
		first = sendUpdate(env, UpdateSeats, "s1", seatsReq("1A"))
	}, time.Second)
	env.RegisterDelayedCallback(func() { same = sendUpdate(env, UpdateSeats, "s2", seatsReq(" 1a ")) }, 10*time.Minute)
	env.RegisterDelayedCallback(func() { change = sendUpdate(env, UpdateSeats, "s3", seatsReq("2A")) }, 11*time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 12*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, same.err, "a harmless repeat, not an error")
	firstEnd := *first.value.(domain.OrderView).ExpiresAt
	require.True(t, firstEnd.Equal(*same.value.(domain.OrderView).ExpiresAt), "the same seats keep the deadline")
	require.Equal(t, []string{"1A"}, same.value.(domain.OrderView).Legs[0].Seats)
	require.NoError(t, change.err)
	require.True(t, start.Add(-time.Second+11*time.Minute+hold15).Equal(*change.value.(domain.OrderView).ExpiresAt),
		"a real change restarts the countdown")
	require.Len(t, sim.holds, 2, "1A and 2A reached the flight; the repeat did not")
}

// The same seats while the order is unsure what the flight holds (an earlier
// change got no answer and asking failed too): the flight is asked, which
// settles it, but the deadline is kept.
func TestSingleOwner_SameSeatsWhileUnsureAskTheFlightButKeepTheDeadline(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{neverArrives: holdOf("2A"), syncDown: true}
	orderWithSim(env, sim)
	var first, lost, same *updateResult
	env.RegisterDelayedCallback(func() { first = sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { lost = sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute)
	env.RegisterDelayedCallback(func() { sim.setSyncDown(false) }, 3*time.Minute)
	env.RegisterDelayedCallback(func() { same = sendUpdate(env, UpdateSeats, "s3", seatsReq("1A")) }, 5*time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 6*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Error(t, lost.err, "the change to 2A never arrived and could not be checked")
	require.NoError(t, same.err)
	require.Equal(t, []string{"1A"}, same.value.(domain.OrderView).Legs[0].Seats)
	require.True(t, first.value.(domain.OrderView).ExpiresAt.Equal(*same.value.(domain.OrderView).ExpiresAt), "no new countdown")
	require.Len(t, sim.holds, 2, "the flight was asked again about 1A")
	require.True(t, sim.holds[1].Deadline.Equal(sim.holds[0].Deadline), "with the same backup expiry")
}

// The order counts down to what the flight really holds. At 1 min the change
// to 2A is applied but its answer is lost, and asking the flight fails too. At
// 5 min the user asks for 2A again; that request never arrives, but asking the
// flight now works: it holds 2A, as requested. The hold is the one made at
// 1 min, so the countdown must end at 16 min (as the flight's backup expiry
// does), not at 20 min as the 5-min request would have set.
func TestSingleOwner_CountdownComesFromTheFlightNotTheLastRequest(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("2A"), syncDown: true}
	orderWithSim(env, sim)
	start := env.Now()
	var lost, again *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { lost = sendUpdate(env, UpdateSeats, "s2", seatsReq("2A")) }, time.Minute)
	env.RegisterDelayedCallback(func() {
		sim.mu.Lock()
		sim.neverArrives, sim.syncDown = holdOf("2A"), false
		sim.mu.Unlock()
	}, 3*time.Minute)
	env.RegisterDelayedCallback(func() { again = sendUpdate(env, UpdateSeats, "s3", seatsReq("2A")) }, 5*time.Minute)
	heldUntil := start.Add(time.Minute + hold15)
	env.RegisterDelayedCallback(func() {
		require.Equal(t, domain.StatusSeatsHeld, orderStatus(t, env).Status)
	}, time.Minute+hold15-time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Error(t, lost.err, "the 1-min change could not be confirmed")
	require.NoError(t, again.err)
	v := again.value.(domain.OrderView)
	require.Equal(t, []string{"2A"}, v.Legs[0].Seats)
	require.True(t, heldUntil.Equal(*v.ExpiresAt), "countdown ends %s, want %s (the flight's hold)", v.ExpiresAt, heldUntil)
	require.True(t, sim.until.Equal(heldUntil.Add(config.PaymentGrace(config.DefaultPaymentPolicy()))), "the flight's backup expiry is that + grace")

	final := finalOrder(t, env)
	require.Equal(t, domain.StatusExpired, final.Status, "released with the flight's hold, at 16 min")
	require.Equal(t, 1, sim.releases)
}

// The same for a first hold: its answer is lost and asking fails; the retry 4
// minutes later never arrives, asking works. The order holds seats from the
// first request: the countdown and the 1-hour limit both count from then.
func TestSingleOwner_FirstHoldTimeComesFromTheFlight(t *testing.T) {
	env := newOrderEnv()
	sim := &flightSim{loseReply: holdOf("1A"), syncDown: true}
	orderWithSim(env, sim)
	start := env.Now()
	var lost, again *updateResult
	env.RegisterDelayedCallback(func() { lost = sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		sim.mu.Lock()
		sim.neverArrives, sim.syncDown = holdOf("1A"), false
		sim.mu.Unlock()
	}, 3*time.Minute)
	env.RegisterDelayedCallback(func() { again = sendUpdate(env, UpdateSeats, "s2", seatsReq("1A")) }, 4*time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 6*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Error(t, lost.err)
	require.NoError(t, again.err)
	v := again.value.(domain.OrderView)
	firstHold := start.Add(time.Second)
	require.Equal(t, domain.StatusSeatsHeld, v.Status)
	require.True(t, firstHold.Add(hold15).Equal(*v.ExpiresAt), "countdown ends %s, want %s", v.ExpiresAt, firstHold.Add(hold15))
	require.True(t, firstHold.Add(DefaultMaxHoldDuration).Equal(*v.HoldLimitAt), "hold limit %s, want %s", v.HoldLimitAt, firstHold.Add(DefaultMaxHoldDuration))
}
