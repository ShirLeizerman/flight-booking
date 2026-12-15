// Package config holds every tunable of the system. Values are read from the
// environment once at process start and then passed around explicitly, so the
// workflows receive them as input and stay deterministic.
package config

import (
	"math"
	"time"

	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/domain"
)

// PaymentPolicy is the single source of truth for everything that decides how
// long a payment cycle may take. The same struct builds the Temporal retry
// policy AND the grace time, so the two can never drift apart.
type PaymentPolicy struct {
	// Validation attempts (the "3 tries of 10 seconds").
	MaxAttempts        int           `json:"maxAttempts"`
	AttemptTimeout     time.Duration `json:"attemptTimeout"`
	InitialInterval    time.Duration `json:"initialInterval"`
	BackoffCoefficient float64       `json:"backoffCoefficient"`
	MaxInterval        time.Duration `json:"maxInterval"`
	// HeartbeatTimeout: a validation attempt reports "still alive" to Temporal
	// while it waits for the gateway. Cancelling the payment reaches the attempt
	// on its next heartbeat (every 0.8 × this), so it stops in ~2 s instead of
	// running on to its 10 s timeout; a crashed worker is also noticed in 2 s.
	// Zero disables it.
	HeartbeatTimeout time.Duration `json:"heartbeatTimeout"`

	// ConfirmBeforeCharge books the seats before money moves, so a user can
	// never be charged without seats.
	ConfirmBeforeCharge bool          `json:"confirmBeforeCharge"`
	ConfirmSeatsTimeout time.Duration `json:"confirmSeatsTimeout"`
	ChargeTimeout       time.Duration `json:"chargeTimeout"`
	// ChargeGiveUpAfter is how long a charge whose outcome is unknown (the
	// provider does not answer) keeps being retried with the same idempotency
	// key. Booked seats do not expire, so waiting is safe; only after this
	// limit is the charge refunded by its key and the seats released.
	ChargeGiveUpAfter time.Duration `json:"chargeGiveUpAfter"`

	// SchedulingBuffer absorbs normal latency (task queue, network).
	SchedulingBuffer time.Duration `json:"schedulingBuffer"`

	// Recovery budget for ONE worker crash during the cycle.
	WorkflowTaskTimeout time.Duration `json:"workflowTaskTimeout"` // also given to Temporal
	WorkerRestartTime   time.Duration `json:"workerRestartTime"`   // measured (scripts/chaos-payment.sh)
	ReplayAllowance     time.Duration `json:"replayAllowance"`     // time to rebuild state by replay
}

// DefaultPaymentPolicy returns the values from the assignment plus measured defaults.
func DefaultPaymentPolicy() PaymentPolicy {
	return PaymentPolicy{
		MaxAttempts:         3,
		AttemptTimeout:      10 * time.Second,
		InitialInterval:     1 * time.Second,
		BackoffCoefficient:  2.0,
		MaxInterval:         5 * time.Second,
		HeartbeatTimeout:    2 * time.Second,
		ConfirmBeforeCharge: true,
		ConfirmSeatsTimeout: 5 * time.Second,
		ChargeTimeout:       5 * time.Second,
		ChargeGiveUpAfter:   time.Hour,
		SchedulingBuffer:    2 * time.Second,
		WorkflowTaskTimeout: 10 * time.Second,
		WorkerRestartTime:   15 * time.Second,
		ReplayAllowance:     1 * time.Second,
	}
}

// RecoveryBudget is how long the system needs to resume after one worker crash:
// Temporal notices the lost workflow task, a worker comes back, and the
// workflow state is rebuilt by replay. (A crash inside a validation attempt is
// already covered by AttemptTimeout, and noticed after HeartbeatTimeout: it
// simply counts as a failed attempt.)
func (p PaymentPolicy) RecoveryBudget() time.Duration {
	return p.WorkflowTaskTimeout + p.WorkerRestartTime + p.ReplayAllowance
}

// BackoffTotal is the sum of the waits between validation attempts.
func (p PaymentPolicy) BackoffTotal() time.Duration {
	var total time.Duration
	wait := p.InitialInterval
	for i := 1; i < p.MaxAttempts; i++ {
		if p.MaxInterval > 0 && wait > p.MaxInterval {
			wait = p.MaxInterval
		}
		total += wait
		wait = time.Duration(float64(wait) * p.BackoffCoefficient)
	}
	return total
}

// PaymentGrace is the longest time a payment cycle that started before the
// seat hold ran out may keep the seats after it ran out. The SAME value is
// used for:
//   - the order's hard limit on a payment cycle (expiresAt + Grace), and
//   - the flight's backup expiry on held seats (holdDeadline = expiresAt + Grace).
//
// It covers every step until the seats are booked; once booked, seats no
// longer expire, so later steps do not count.
func PaymentGrace(p PaymentPolicy) time.Duration {
	total := time.Duration(p.MaxAttempts) * p.AttemptTimeout
	total += p.BackoffTotal()
	if p.ConfirmBeforeCharge {
		total += p.ConfirmSeatsTimeout
	} else {
		total += p.ChargeTimeout + p.ConfirmSeatsTimeout
	}
	total += p.SchedulingBuffer
	total += p.RecoveryBudget()
	return total
}

// ValidationRetryPolicy builds the Temporal retry policy from the same values.
func (p PaymentPolicy) ValidationRetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:    p.InitialInterval,
		BackoffCoefficient: p.BackoffCoefficient,
		MaximumInterval:    p.MaxInterval,
		MaximumAttempts:    int32(p.MaxAttempts),
		// Retry only what a retry can fix (timeouts, outages, our own crashes).
		// A malformed code, or a provider's definite "this code is wrong", is
		// final: retrying it would only give a guesser more tries.
		NonRetryableErrorTypes: []string{domain.ErrInvalidPaymentCode, domain.ErrPaymentDeclined},
	}
}

// AttemptFailureRate turns a per-payment failure rate into a per-attempt rate.
// A payment (one Pay click) fails only if ALL its attempts fail, so
// perAttempt^attempts = perPayment. With 15% and 3 attempts: 0.15^(1/3) ≈ 53.1%
// of attempts fail, and 0.531^3 = 15% of payments fail.
func AttemptFailureRate(perPayment float64, attempts int) float64 {
	switch {
	case perPayment <= 0:
		return 0
	case perPayment >= 1:
		return 1
	case attempts < 1:
		attempts = 1
	}
	return math.Pow(perPayment, 1/float64(attempts))
}
