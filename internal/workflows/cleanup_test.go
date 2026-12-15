package workflows

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/domain"
)

// brokenFlight answers a cleanup activity with a non-retryable refusal (as a
// bug or a deploy mismatch would), or with no answer at all if silent (an
// outage, or a flight stuck on a bug), until fixed() says it works again.
type brokenFlight struct {
	mu     sync.Mutex
	calls  []time.Time
	fixed  func(now time.Time) bool
	silent bool
	now    func() time.Time
	marked []bool // every OrderCleanupPending value the order set
}

func (b *brokenFlight) cleanup(_ context.Context, _ domain.ReleaseSeatsRequest) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.calls = append(b.calls, now)
	if b.fixed(now) {
		return nil
	}
	if b.silent {
		return errors.New("flight did not answer") // what a timed-out update looks like: retryable
	}
	return temporal.NewNonRetryableApplicationError("order id and matching flight id are required", domain.ErrInvalidRequest, nil)
}

func (b *brokenFlight) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.calls)
}

// withBrokenCleanup mocks the order's activities, with activity ("ReleaseSeats"
// or "CancelBooking") refused until fixed says otherwise, and records
// the cleanup search attribute.
func withBrokenCleanup(env *testsuite.TestWorkflowEnvironment, activity string, fixed func(time.Time) bool, skip ...string) *brokenFlight {
	b := &brokenFlight{fixed: fixed, now: env.Now}
	mockSeatsAndMoney(env, append(skip, activity)...)
	if activity == cleanupRelease {
		env.OnActivity(a.ReleaseSeats, mock.Anything, mock.Anything).Return(b.cleanup)
	} else {
		env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Return(b.cleanup)
	}
	env.OnUpsertTypedSearchAttributes(mock.Anything).Run(func(args mock.Arguments) {
		v, _ := args.Get(0).(temporal.SearchAttributes).GetBool(CleanupPendingKey)
		b.mu.Lock()
		b.marked = append(b.marked, v)
		b.mu.Unlock()
	}).Return(nil)
	return b
}

func failsTimes(n int, b **brokenFlight) func(time.Time) bool {
	return func(time.Time) bool { return len((*b).calls) > n }
}

// The user cancels, and the flight refuses the release for good (twice). The
// user still gets CANCELLED at once, told the seats WILL be released; the
// order is marked for operators and keeps retrying (5 min, then 10 min) until
// the flight accepts, then says "were released", unmarks itself and completes.
func TestCleanup_UserCancelWhoseReleaseFailsIsRetriedUntilDone(t *testing.T) {
	env := newOrderEnv()
	var b *brokenFlight
	b = withBrokenCleanup(env, cleanupRelease, failsTimes(2, &b))
	var cancel *updateResult
	var cancelledAt time.Time
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		cancelledAt = env.Now()
		cancel = sendUpdate(env, CancelOrder, "c1")
	}, time.Minute)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusCancelled, v.Status)
		require.Contains(t, v.Message, "will be released")
		require.False(t, env.IsWorkflowCompleted(), "the workflow stays open until the flight let go")
	}, 10*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, cancel.err)
	answer := cancel.value.(domain.OrderView)
	require.Equal(t, domain.StatusCancelled, answer.Status)
	require.Equal(t, "Your order was cancelled. The seats will be released and you were not charged.", answer.Message)

	final := finalOrder(t, env)
	require.Equal(t, domain.StatusCancelled, final.Status)
	require.Equal(t, "Your order was cancelled. The seats were released and you were not charged.", final.Message)
	require.Len(t, b.calls, 3)
	require.Equal(t, cleanupRetryFirst, b.calls[1].Sub(cancelledAt).Round(time.Second))
	require.Equal(t, 2*cleanupRetryFirst, b.calls[2].Sub(b.calls[1]).Round(time.Second))
	require.Equal(t, []bool{true, false}, b.marked, "marked when it failed, unmarked when done")
}

// The hold runs out and the release is refused: the same, for an expiry.
func TestCleanup_ExpiryWhoseReleaseFailsSaysSoAndRetries(t *testing.T) {
	env := newOrderEnv()
	var b *brokenFlight
	b = withBrokenCleanup(env, cleanupRelease, failsTimes(1, &b))
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusExpired, v.Status)
		require.Equal(t, "Your seat hold expired and the seats will be released.", v.Message)
	}, hold15+time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	final := finalOrder(t, env)
	require.Equal(t, "Your seat hold expired and the seats were released.", final.Message)
	require.Len(t, b.calls, 2)
	require.Equal(t, []bool{true, false}, b.marked)
}

// Booked seats have no backup expiry: if CancelBooking (after a declined
// charge) is refused, only the retry frees them, however long it takes. The
// retries back off to one an hour.
func TestCleanup_BookedSeatsAreFreedOnceTheFlightAcceptsTheCancel(t *testing.T) {
	env := newOrderEnv()
	start := env.Now()
	fixAt := start.Add(10 * time.Hour)
	b := withBrokenCleanup(env, cleanupCancelBooking, func(now time.Time) bool { return !now.Before(fixAt) }, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{},
		temporal.NewNonRetryableApplicationError("card declined", domain.ErrChargeDeclined, nil))
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, 2*time.Second)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusFailed, v.Status, "the user's answer does not wait for the fix")
		require.Equal(t, "Your payment was declined. The seats will be released and you were not charged.", v.Message)
	}, time.Hour)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	final := finalOrder(t, env)
	require.Equal(t, domain.StatusFailed, final.Status)
	require.Equal(t, msgChargeDeclined, final.Message)
	last := b.calls[len(b.calls)-1]
	require.False(t, last.Before(fixAt), "retried until the fix")
	require.Less(t, last.Sub(fixAt), cleanupRetryMax, "within an hour of it")
	// 1 at the decline, then after 5, 10, 20, 40 min and every hour: about 13 calls in 10 h, not 120.
	require.LessOrEqual(t, b.count(), 14)
	for i := 2; i < len(b.calls); i++ {
		require.LessOrEqual(t, b.calls[i].Sub(b.calls[i-1]).Round(time.Second), cleanupRetryMax)
	}
	require.Equal(t, []bool{true, false}, b.marked)
}

// A cleanup that works the first time changes nothing: no mark, no retry.
func TestCleanup_NoMarkWhenTheReleaseWorks(t *testing.T) {
	env := newOrderEnv()
	b := withBrokenCleanup(env, cleanupRelease, func(time.Time) bool { return true })
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, CancelOrder, "c1") }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, "Your order was cancelled. The seats were released and you were not charged.", finalOrder(t, env).Message)
	require.Len(t, b.calls, 1)
	require.Empty(t, b.marked)
}

// The flight is stuck (a bug in its code: it answers nothing until a fix is
// deployed, 2 hours later). The user's cancel still gets an answer within
// cleanupWait, below the API's 25 s limit: CANCELLED, the seats "will be
// released". The order is marked, keeps retrying without adding history, and
// completes soon after the flight works again.
func TestCleanup_StuckFlightDoesNotHoldTheUserOrTheOrderHostage(t *testing.T) {
	env := newOrderEnv()
	start := env.Now()
	fixAt := start.Add(time.Minute + 2*time.Hour)
	b := withBrokenCleanup(env, cleanupRelease, func(now time.Time) bool { return !now.Before(fixAt) })
	b.silent = true
	var cancel *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { cancel = sendUpdate(env, CancelOrder, "c1") }, time.Minute)
	env.RegisterDelayedCallback(func() {
		require.True(t, cancel.done, "the cancel was answered within the API's 25 s")
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusCancelled, v.Status)
		require.Equal(t, "Your order was cancelled. The seats will be released and you were not charged.", v.Message)
	}, time.Minute+25*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, cancel.err)
	require.Equal(t, domain.StatusCancelled, cancel.value.(domain.OrderView).Status)
	final := finalOrder(t, env)
	require.Equal(t, "Your order was cancelled. The seats were released and you were not charged.", final.Message)
	last := b.calls[len(b.calls)-1]
	require.False(t, last.Before(fixAt))
	require.Less(t, last.Sub(fixAt), time.Minute, "done within a retry interval of the fix")
	require.Equal(t, []bool{true, false}, b.marked)
}

// A short blip (10 s) is not an outage: the cancel waits it out and the seats
// are released before it answers. No mark, no background retry.
func TestCleanup_ShortBlipIsWaitedOut(t *testing.T) {
	env := newOrderEnv()
	start := env.Now()
	b := withBrokenCleanup(env, cleanupRelease, func(now time.Time) bool { return !now.Before(start.Add(time.Minute + 10*time.Second)) })
	b.silent = true
	var cancel *updateResult
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { cancel = sendUpdate(env, CancelOrder, "c1") }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, cancel.err)
	require.Equal(t, "Your order was cancelled. The seats were released and you were not charged.", cancel.value.(domain.OrderView).Message)
	require.Empty(t, b.marked)
}
