package activities

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	"flightbooking/internal/domain"
)

// Simulate many payments (one Pay click = up to 3 attempts, as the retry
// policy does) and check that 15% of PAYMENTS fail, not 15% of attempts.
func TestPaymentFailureRateIsPerPayment(t *testing.T) {
	const (
		payments  = 200_000
		rate      = 0.15
		attempts  = 3
		slowShare = 0.1
	)
	rng := rand.New(rand.NewPCG(1, 2))
	failedPayments, failedAttempts, totalAttempts, hangs := 0, 0, 0, 0
	for range payments {
		paid := false
		for range attempts {
			totalAttempts++
			switch decideAttempt(rng.Float64(), rate, attempts, slowShare) {
			case attemptSucceeds:
				paid = true
			case attemptHangs:
				hangs++
				failedAttempts++
			case attemptFails:
				failedAttempts++
			}
			if paid {
				break
			}
		}
		if !paid {
			failedPayments++
		}
	}
	paymentRate := float64(failedPayments) / payments
	attemptRate := float64(failedAttempts) / float64(totalAttempts)
	t.Logf("failed payments %.2f%%, failed attempts %.2f%%, hung attempts %.2f%%",
		100*paymentRate, 100*attemptRate, 100*float64(hangs)/float64(totalAttempts))
	require.InDelta(t, 0.15, paymentRate, 0.004, "15%% of payments must fail")
	require.InDelta(t, 0.531, attemptRate, 0.01, "so about 53%% of single attempts fail")
}

func TestDecideAttemptEdges(t *testing.T) {
	require.Equal(t, attemptSucceeds, decideAttempt(0, 0, 3, 0.1), "rate 0 never fails")
	require.Equal(t, attemptFails, decideAttempt(0.999, 1, 3, 0), "rate 1 always fails")
	require.Equal(t, attemptHangs, decideAttempt(0.01, 0.15, 3, 0.1), "lowest band of failures hangs")
	require.Equal(t, attemptFails, decideAttempt(0.4, 0.15, 3, 0.1))
	require.Equal(t, attemptSucceeds, decideAttempt(0.6, 0.15, 3, 0.1))
}

func runValidate(t *testing.T, sim Simulation, code string) error {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestActivityEnvironment()
	env.RegisterActivity(&Activities{Sim: sim})
	_, err := env.ExecuteActivity((&Activities{}).ValidatePayment,
		domain.ValidatePaymentRequest{OrderID: "o1", Code: code, MaxAttempts: 3})
	return err
}

func TestValidatePayment(t *testing.T) {
	fixed := func(v float64) func() float64 { return func() float64 { return v } }

	// A wrong code is the user's mistake: non-retryable, no retries wasted.
	err := runValidate(t, Simulation{FailureRate: 0.15, Rand: fixed(0.99)}, "12a45")
	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, domain.ErrInvalidPaymentCode, appErr.Type())
	require.True(t, appErr.NonRetryable())

	// Random draw inside the failure band: retryable gateway rejection.
	err = runValidate(t, Simulation{FailureRate: 0.15, Rand: fixed(0.3)}, "12345")
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, domain.ErrPaymentValidationFailed, appErr.Type())
	require.False(t, appErr.NonRetryable(), "gateway failures are retried")

	// Random draw outside the band: success.
	require.NoError(t, runValidate(t, Simulation{FailureRate: 0.15, Rand: fixed(0.9)}, "12345"))
}

// A validation attempt waiting on a gateway that never answers keeps
// heartbeating, and stops as soon as it is cancelled (as the workflow does at
// the grace limit) instead of running on to its 10 s timeout.
func TestValidatePaymentHeartbeatsAndStopsWhenCancelled(t *testing.T) {
	bg, cancel := context.WithCancel(context.Background())
	defer cancel()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestActivityEnvironment()
	env.SetWorkerOptions(worker.Options{BackgroundActivityContext: bg})
	var beats atomic.Int32
	env.SetOnActivityHeartbeatListener(func(*activity.Info, converter.EncodedValues) { beats.Add(1) })
	// r=0 with SlowShare=1: this attempt hangs (the gateway never answers).
	env.RegisterActivity(&Activities{Sim: Simulation{FailureRate: 0.15, SlowShare: 1, Rand: func() float64 { return 0 }}})

	time.AfterFunc(1200*time.Millisecond, cancel)
	start := time.Now()
	_, err := env.ExecuteActivity((&Activities{}).ValidatePayment,
		domain.ValidatePaymentRequest{OrderID: "o1", Code: "12345", MaxAttempts: 3})

	require.ErrorContains(t, err, "canceled")
	require.Less(t, time.Since(start), 3*time.Second, "stops right after the cancel, not at a timeout")
	require.GreaterOrEqual(t, beats.Load(), int32(2), "it heartbeats while waiting")
}
