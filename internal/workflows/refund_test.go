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

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// brokenRefunds answers RefundPayment with no answer (silent: a provider
// outage) or a refusal (a non-retryable error) until fixed() says it works.
type brokenRefunds struct {
	mu     sync.Mutex
	calls  []time.Time
	silent bool
	fixed  func(time.Time) bool
	now    func() time.Time
	marks  map[string][]bool // search attribute -> every value the order set
}

func (b *brokenRefunds) refund(context.Context, domain.ChargeRequest) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.calls = append(b.calls, now)
	switch {
	case b.fixed(now):
		return nil
	case b.silent:
		return errors.New("payment provider did not answer")
	}
	return temporal.NewNonRetryableApplicationError("refund refused", "RefundRefused", nil)
}

func withBrokenRefunds(env *testsuite.TestWorkflowEnvironment, silent bool, fixed func(time.Time) bool) *brokenRefunds {
	b := &brokenRefunds{silent: silent, fixed: fixed, now: env.Now, marks: map[string][]bool{}}
	env.OnActivity(a.RefundPayment, mock.Anything, mock.Anything).Return(b.refund)
	env.OnUpsertTypedSearchAttributes(mock.Anything).Run(func(args mock.Arguments) {
		sa := args.Get(0).(temporal.SearchAttributes)
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, key := range []temporal.SearchAttributeKeyBool{RefundPendingKey, CleanupPendingKey} {
			if v, ok := sa.GetBool(key); ok {
				b.marks[key.GetName()] = append(b.marks[key.GetName()], v)
			}
		}
	}).Return(nil)
	return b
}

// The provider stops answering: the charge's outcome is unknown (after the
// charge's own give-up time, an hour), and the refund gets no answer either
// (until 2 hours later). The order does not wait in PAYING for the refund: it
// fails within refundWait, says the amount WILL be refunded (if
// the card was charged), and is marked for operators. It keeps retrying, and
// once the provider answers it says "has been refunded" and completes.
func TestRefund_ProviderOutageDoesNotKeepTheOrderPaying(t *testing.T) {
	env := newOrderEnv()
	start := env.Now()
	giveUp := config.DefaultPaymentPolicy().ChargeGiveUpAfter
	fixAt := start.Add(giveUp + 2*time.Hour)
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{}, errChargeNoAnswer).After(5 * time.Second)
	b := withBrokenRefunds(env, true, func(now time.Time) bool { return !now.Before(fixAt) })
	payNow(env)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusFailed, v.Status, "ended, not stuck in PAYING")
		require.Equal(t, "We could not confirm your payment with the payment provider. "+
			"Your seats were released, and if your card was charged, the amount will be refunded.", v.Message)
	}, time.Minute+giveUp+time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	final := finalOrder(t, env)
	require.Equal(t, msgChargeUnknown, final.Message)
	last := b.calls[len(b.calls)-1]
	require.False(t, last.Before(fixAt))
	require.Less(t, last.Sub(fixAt), time.Minute, "refunded within a retry interval of the provider's return")
	require.Equal(t, []bool{true, false}, b.marks[RefundPendingKey.GetName()])
	require.Empty(t, b.marks[CleanupPendingKey.GetName()], "the seats were released as usual")
}

// Charge-first mode: the card was charged, then the seats could not be
// booked, and the provider refuses the refund (twice). The user is told the
// charge WILL be refunded, never that it was, until the provider confirms;
// the refusals are retried after 5 and 10 minutes.
func TestRefund_RefusedRefundIsRetriedAndNotClaimedUntilDone(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ConfirmSeats")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{},
		temporal.NewNonRetryableApplicationError("hold on seat 1A has expired", domain.ErrHoldExpired, nil))
	var b *brokenRefunds
	b = withBrokenRefunds(env, false, func(time.Time) bool { return len(b.calls) > 2 })
	in := orderInput()
	in.Payment.ConfirmBeforeCharge = false
	payNow(env)
	env.RegisterDelayedCallback(func() {
		v := orderStatus(t, env)
		require.Equal(t, domain.StatusExpired, v.Status)
		require.Equal(t, "Your seat hold expired before the payment completed. The charge will be refunded.", v.Message)
	}, 3*time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, in)

	final := finalOrder(t, env)
	require.Equal(t, "Your seat hold expired before the payment completed. The charge was refunded.", final.Message)
	require.Len(t, b.calls, 3)
	require.Equal(t, cleanupRetryFirst, b.calls[1].Sub(b.calls[0]).Round(time.Second))
	require.Equal(t, 2*cleanupRetryFirst, b.calls[2].Sub(b.calls[1]).Round(time.Second))
	require.Equal(t, []bool{true, false}, b.marks[RefundPendingKey.GetName()])
}

// chargeFirstWithLostSeats: the card is charged, the seats cannot be booked,
// so the order must refund; the refund goes to b.
func chargeFirstWithLostSeats(env *testsuite.TestWorkflowEnvironment) OrderInput {
	mockSeatsAndMoney(env, "ConfirmSeats")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.ConfirmSeats, mock.Anything, mock.Anything).Return(domain.OrderHolds{},
		temporal.NewNonRetryableApplicationError("hold on seat 1A has expired", domain.ErrHoldExpired, nil))
	in := orderInput()
	in.Payment.ConfirmBeforeCharge = false
	payNow(env)
	return in
}

// The provider refuses the refund forever. Three hours later an operator
// refunds by hand and settles it (cmd/ops settle-refund): the order stops
// retrying at once, says the charge was refunded, clears its mark and
// completes.
func TestRefund_OperatorCanSettleARefundTheProviderKeepsRefusing(t *testing.T) {
	env := newOrderEnv()
	b := withBrokenRefunds(env, false, func(time.Time) bool { return false })
	in := chargeFirstWithLostSeats(env)
	var settle *updateResult
	var settledAt time.Time
	env.RegisterDelayedCallback(func() {
		settledAt = env.Now()
		settle = sendUpdate(env, SettleRefund, "settle", domain.SettleRefundRequest{By: "dana (ops)", Reference: "re_123"})
	}, 3*time.Hour)
	env.ExecuteWorkflow(OrderWorkflow, in)

	require.NoError(t, settle.rejected)
	require.NoError(t, settle.err)
	require.Equal(t, "Your seat hold expired before the payment completed. The charge was refunded.",
		settle.value.(domain.OrderView).Message, "the operator's answer already says it")
	final := finalOrder(t, env)
	require.Equal(t, "Your seat hold expired before the payment completed. The charge was refunded.", final.Message)
	for _, c := range b.calls {
		require.True(t, c.Before(settledAt), "no refund attempt after the settlement")
	}
	require.Greater(t, len(b.calls), 3, "it had been retrying")
	require.Equal(t, []bool{true, false}, b.marks[RefundPendingKey.GetName()])
}

// A settlement is refused when there is no pending refund, or without a name
// and a reference: the history must say who settled what.
func TestRefund_SettlementNeedsAPendingRefundAndANameAndReference(t *testing.T) {
	env := newOrderEnv()
	withBrokenRefunds(env, false, func(time.Time) bool { return false })
	in := chargeFirstWithLostSeats(env)
	var early, noName, noRef, ok *updateResult
	env.RegisterDelayedCallback(func() {
		early = sendUpdate(env, SettleRefund, "early", domain.SettleRefundRequest{By: "dana", Reference: "re_1"})
	}, 30*time.Second) // before paying: nothing to refund
	env.RegisterDelayedCallback(func() {
		noName = sendUpdate(env, SettleRefund, "n", domain.SettleRefundRequest{By: "  ", Reference: "re_1"})
		noRef = sendUpdate(env, SettleRefund, "r", domain.SettleRefundRequest{By: "dana"})
		ok = sendUpdate(env, SettleRefund, "ok", domain.SettleRefundRequest{By: "dana", Reference: "re_1"})
	}, time.Hour)
	env.ExecuteWorkflow(OrderWorkflow, in)

	require.Equal(t, domain.ErrInvalidState, errType(early.rejected))
	require.Equal(t, domain.ErrInvalidRequest, errType(noName.rejected))
	require.Equal(t, domain.ErrInvalidRequest, errType(noRef.rejected))
	require.NoError(t, ok.rejected)
	require.Equal(t, domain.StatusExpired, finalOrder(t, env).Status)
}

// The same while the provider is silent, so a refund attempt is in progress
// when the operator settles: it is cancelled, and the order completes.
func TestRefund_SettlementStopsARefundStillWaitingForTheProvider(t *testing.T) {
	env := newOrderEnv()
	b := withBrokenRefunds(env, true, func(time.Time) bool { return false })
	in := chargeFirstWithLostSeats(env)
	var settledAt time.Time
	env.RegisterDelayedCallback(func() {
		settledAt = env.Now()
		sendUpdate(env, SettleRefund, "settle", domain.SettleRefundRequest{By: "dana", Reference: "re_9"})
	}, 3*time.Hour)
	env.ExecuteWorkflow(OrderWorkflow, in)

	require.Equal(t, "Your seat hold expired before the payment completed. The charge was refunded.", finalOrder(t, env).Message)
	for _, c := range b.calls {
		require.True(t, c.Before(settledAt.Add(time.Second)), "no refund attempt after the settlement")
	}
	require.Equal(t, []bool{true, false}, b.marks[RefundPendingKey.GetName()])
}
