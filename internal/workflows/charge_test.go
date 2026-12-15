package workflows

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/domain"
)

// Tests for a charge that does not simply succeed: a definite decline, a
// provider that never answers, and a reply that is lost after the money moved.

var (
	errChargeNoAnswer = temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil)
	errChargeDeclined = temporal.NewNonRetryableApplicationError("card declined", domain.ErrChargeDeclined, nil)
)

// callLog records the order in which the money and seat activities ran.
type callLog struct{ calls []string }

func (l *callLog) track(env *testsuite.TestWorkflowEnvironment, names ...string) {
	for _, n := range names {
		n := n
		switch n {
		case "RefundPayment":
			env.OnActivity(a.RefundPayment, mock.Anything, mock.Anything).Run(func(mock.Arguments) { l.calls = append(l.calls, n) }).Return(nil)
		case "CancelBooking":
			env.OnActivity(a.CancelBooking, mock.Anything, mock.Anything).Run(func(mock.Arguments) { l.calls = append(l.calls, n) }).Return(nil)
		}
	}
}

func payNow(env *testsuite.TestWorkflowEnvironment) {
	env.RegisterDelayedCallback(func() { sendUpdate(env, UpdateSeats, "s1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { sendUpdate(env, SubmitPayment, "p1", payReq("12345")) }, time.Minute)
}

// The provider never answers. The charge may have gone through, so it is NOT
// reported as declined: it is refunded by its idempotency key first, then the
// seats are released, and the user is told exactly that.
func TestCharge_NoAnswerIsRefundedThenSeatsReleased(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, errChargeNoAnswer).After(5 * time.Second)
	var refunded domain.ChargeRequest
	var log callLog
	env.OnActivity(a.RefundPayment, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		refunded = args.Get(1).(domain.ChargeRequest)
		log.calls = append(log.calls, "RefundPayment")
	}).Return(nil)
	log.track(env, "CancelBooking")
	payNow(env)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusFailed, v.Status)
	require.Equal(t, msgChargeUnknown, v.Message, "never claims 'declined' or 'not charged'")
	require.Equal(t, "charge-o1", refunded.IdempotencyKey, "the refund targets the same key the charge used")
	require.Equal(t, []string{"RefundPayment", "CancelBooking"}, log.calls, "money back first, then the seats")
	env.AssertActivityNumberOfCalls(t, "SendConfirmation", 0)
}

// The first attempt charged the card but its reply was lost. The retry sends
// the same idempotency key, the provider returns the existing charge, and the
// order is confirmed with exactly one charge and no refund.
func TestCharge_LostReplyIsRecoveredByTheIdempotencyKey(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	provider := map[string]string{} // idempotency key -> charge ID, like a real provider
	var keys []string
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req domain.ChargeRequest) (domain.ChargeResult, error) {
			keys = append(keys, req.IdempotencyKey)
			if id, ok := provider[req.IdempotencyKey]; ok {
				return domain.ChargeResult{ChargeID: id}, nil
			}
			provider[req.IdempotencyKey] = "ch_1"
			return domain.ChargeResult{}, errChargeNoAnswer // charged, but the reply never arrives
		})
	payNow(env)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	require.Equal(t, []string{"charge-o1", "charge-o1"}, keys, "the retry reuses the key")
	require.Len(t, provider, 1, "one charge, not two")
	env.AssertActivityNumberOfCalls(t, "RefundPayment", 0)
	env.AssertActivityNumberOfCalls(t, "CancelBooking", 0)
}

// A provider that is down for longer than the old 5-minute limit but answers
// within ChargeGiveUpAfter (1 h): the order waits with its seats booked and
// ends CONFIRMED instead of being given up on.
func TestCharge_SlowProviderBeyondFiveMinutesStillConfirms(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	var firstTry, chargedAt time.Time
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(
		func(context.Context, domain.ChargeRequest) (domain.ChargeResult, error) {
			if firstTry.IsZero() {
				firstTry = env.Now()
			}
			if env.Now().Sub(firstTry) < 6*time.Minute {
				return domain.ChargeResult{}, errChargeNoAnswer
			}
			chargedAt = env.Now()
			return domain.ChargeResult{ChargeID: "ch_1"}, nil
		}).After(40 * time.Second)
	payNow(env)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, domain.StatusConfirmed, finalOrder(t, env).Status)
	require.GreaterOrEqual(t, chargedAt.Sub(firstTry), 6*time.Minute)
	env.AssertActivityNumberOfCalls(t, "RefundPayment", 0)
}

// A definite "no" from the provider means no money moved: no refund, seats
// released, and the user is told the card was declined.
func TestCharge_DeclineIsNotRefunded(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, errChargeDeclined)
	var log callLog
	log.track(env, "RefundPayment", "CancelBooking")
	payNow(env)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusFailed, v.Status)
	require.Equal(t, msgChargeDeclined, v.Message)
	require.Equal(t, []string{"CancelBooking"}, log.calls)
	env.AssertActivityNumberOfCalls(t, "ChargePayment", 1)
}

// Charge-first mode (PAYMENT_CONFIRM_BEFORE_CHARGE=false): the seats are only
// HELD when the charge fails. They must still be released right away; before
// the fix the order said "released" while they stayed held until the flight's
// backup expiry.
func TestCharge_ChargeFirstModeReleasesHeldSeats(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		wantMsg    string
		wantCalls  []string
		chargeWait time.Duration
	}{
		{"declined", errChargeDeclined, msgChargeDeclined, []string{"CancelBooking"}, 0},
		{"no answer", errChargeNoAnswer, msgChargeUnknown, []string{"RefundPayment", "CancelBooking"}, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newOrderEnv()
			mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
			env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
			env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, tc.err).After(tc.chargeWait)
			var log callLog
			log.track(env, "RefundPayment", "CancelBooking")
			in := orderInput()
			in.Payment.ConfirmBeforeCharge = false
			payNow(env)
			env.ExecuteWorkflow(OrderWorkflow, in)

			v := finalOrder(t, env)
			require.Equal(t, domain.StatusFailed, v.Status)
			require.Equal(t, tc.wantMsg, v.Message)
			require.Equal(t, tc.wantCalls, log.calls, "the held seats are released (after any refund)")
			env.AssertActivityNumberOfCalls(t, "ConfirmSeats", 0)
		})
	}
}

// An operator cancel while the provider is not answering: the charge is still
// waited for, and its unknown outcome is handled the same way (refund, then
// release), not reported as "cancelled, not charged".
func TestCharge_OutsideCancelDuringUnansweredChargeRefunds(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment", "CancelBooking")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, errChargeNoAnswer).After(5 * time.Second)
	var log callLog
	log.track(env, "RefundPayment", "CancelBooking")
	payNow(env)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute+2*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	v := finalOrder(t, env)
	require.Equal(t, domain.StatusFailed, v.Status)
	require.Equal(t, msgChargeUnknown, v.Message)
	require.Equal(t, []string{"RefundPayment", "CancelBooking"}, log.calls)
}

// A charge still running after 3 attempt timeouts (15 s) tells the user why
// they are waiting; the final status then replaces the notice.
func TestCharge_SlowChargeShowsANotice(t *testing.T) {
	for _, tc := range []struct {
		name         string
		confirmFirst bool
		want         string
	}{
		{"seats booked first", true, msgChargeSlowBooked},
		{"charge-first mode does not claim booked seats", false, msgChargeSlow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newOrderEnv()
			mockSeatsAndMoney(env, "ChargePayment")
			env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
			env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{ChargeID: "ch_1"}, nil).After(25 * time.Second)
			var early, late domain.OrderView
			payNow(env) // the charge starts at 1 min
			env.RegisterDelayedCallback(func() { early = orderStatus(t, env) }, time.Minute+14*time.Second)
			env.RegisterDelayedCallback(func() { late = orderStatus(t, env) }, time.Minute+16*time.Second)
			in := orderInput()
			in.Payment.ConfirmBeforeCharge = tc.confirmFirst
			env.ExecuteWorkflow(OrderWorkflow, in)

			require.Equal(t, domain.StatusPaying, early.Status)
			require.Empty(t, early.Message, "no notice before 15 s")
			require.Equal(t, domain.StatusPaying, late.Status)
			require.Equal(t, tc.want, late.Message)
			v := finalOrder(t, env)
			require.Equal(t, domain.StatusConfirmed, v.Status)
			require.Contains(t, v.Message, "Booking confirmed")
		})
	}
}

// A charge that answers in time never shows the notice, and a charge that
// gives up replaces it with the refund message.
func TestCharge_NoticeIsReplacedByTheOutcome(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, errChargeNoAnswer).After(5 * time.Second)
	var during domain.OrderView
	payNow(env)
	env.RegisterDelayedCallback(func() { during = orderStatus(t, env) }, time.Minute+20*time.Second)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.Equal(t, msgChargeSlowBooked, during.Message)
	require.Equal(t, msgChargeUnknown, finalOrder(t, env).Message)
}
