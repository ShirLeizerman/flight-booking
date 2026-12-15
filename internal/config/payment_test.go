package config

import (
	"testing"
	"time"
)

func TestPaymentGraceDefaults(t *testing.T) {
	// 3×10s attempts + 1s + 2s backoff + 5s confirm + 2s buffer + (10s + 15s + 1s) recovery
	got := PaymentGrace(DefaultPaymentPolicy())
	if want := 66 * time.Second; got != want {
		t.Fatalf("PaymentGrace = %v, want %v", got, want)
	}
}

func TestPaymentGraceReactsToEveryInput(t *testing.T) {
	base := DefaultPaymentPolicy()
	baseGrace := PaymentGrace(base)

	tests := []struct {
		name   string
		modify func(*PaymentPolicy)
		delta  time.Duration
	}{
		{"one more attempt adds its timeout and the next backoff wait", func(p *PaymentPolicy) { p.MaxAttempts = 4 }, 10*time.Second + 4*time.Second},
		{"charging first adds the charge step", func(p *PaymentPolicy) { p.ConfirmBeforeCharge = false }, 5 * time.Second},
		{"max interval caps the waits", func(p *PaymentPolicy) { p.MaxInterval = 1 * time.Second }, -1 * time.Second},
		{"slower worker restart", func(p *PaymentPolicy) { p.WorkerRestartTime = 45 * time.Second }, 30 * time.Second},
		{"longer workflow task timeout", func(p *PaymentPolicy) { p.WorkflowTaskTimeout = 20 * time.Second }, 10 * time.Second},
		{"single attempt has no backoff", func(p *PaymentPolicy) { p.MaxAttempts = 1 }, -20*time.Second - 3*time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := base
			tc.modify(&p)
			if got, want := PaymentGrace(p), baseGrace+tc.delta; got != want {
				t.Fatalf("PaymentGrace = %v, want %v", got, want)
			}
		})
	}
}

func TestRetryPolicyMatchesPolicy(t *testing.T) {
	p := DefaultPaymentPolicy()
	rp := p.ValidationRetryPolicy()
	if rp.MaximumAttempts != int32(p.MaxAttempts) || rp.InitialInterval != p.InitialInterval ||
		rp.BackoffCoefficient != p.BackoffCoefficient || rp.MaximumInterval != p.MaxInterval {
		t.Fatalf("retry policy %+v does not match payment policy %+v", rp, p)
	}
	want := map[string]bool{"InvalidPaymentCode": true, "PaymentDeclined": true}
	if len(rp.NonRetryableErrorTypes) != len(want) {
		t.Fatalf("non-retryable types %v, want %v", rp.NonRetryableErrorTypes, want)
	}
	for _, typ := range rp.NonRetryableErrorTypes {
		if !want[typ] {
			t.Fatalf("unexpected non-retryable type %q", typ)
		}
	}
}

func TestAttemptFailureRate(t *testing.T) {
	q := AttemptFailureRate(0.15, 3)
	if q < 0.531 || q > 0.532 {
		t.Fatalf("per-attempt rate = %.4f, want ≈0.5313", q)
	}
	if got := q * q * q; got < 0.1499 || got > 0.1501 {
		t.Fatalf("all 3 attempts fail with probability %.4f, want 0.15", got)
	}
	cases := []struct {
		perPayment float64
		attempts   int
		want       float64
	}{
		{0.15, 1, 0.15}, // a single attempt: per attempt == per payment
		{0, 3, 0},
		{1, 3, 1},
		{0.25, 2, 0.5},
		{0.15, 0, 0.15}, // nonsense attempt count is treated as 1
	}
	for _, c := range cases {
		if got := AttemptFailureRate(c.perPayment, c.attempts); got < c.want-1e-9 || got > c.want+1e-9 {
			t.Errorf("AttemptFailureRate(%v, %d) = %v, want %v", c.perPayment, c.attempts, got, c.want)
		}
	}
}

// The heartbeat only changes how fast a stuck or cancelled attempt is noticed;
// it never changes how long a payment may take, so the grace time ignores it.
func TestPaymentGraceIgnoresTheHeartbeat(t *testing.T) {
	p := DefaultPaymentPolicy()
	base := PaymentGrace(p)
	for _, hb := range []time.Duration{0, time.Second, 9 * time.Second} {
		p.HeartbeatTimeout = hb
		if got := PaymentGrace(p); got != base {
			t.Fatalf("heartbeat %v changed the grace to %v (want %v)", hb, got, base)
		}
	}
}

// The grace limit must never cut off a payment that is merely slow: for any
// policy, Grace is at least the longest a cycle can run until its seats are
// booked (all attempts timing out, every backoff wait, and the booking step;
// in charge-first mode the charge too). Only something stuck beyond that, such
// as a worker down longer than the recovery budget, can reach the limit.
func TestPaymentGraceCoversTheSlowestCycle(t *testing.T) {
	for _, attempts := range []int{1, 2, 3, 5, 8} {
		for _, timeout := range []time.Duration{time.Second, 10 * time.Second, time.Minute} {
			for _, maxInterval := range []time.Duration{0, time.Second, 5 * time.Second, time.Minute} {
				for _, confirmFirst := range []bool{true, false} {
					p := DefaultPaymentPolicy()
					p.MaxAttempts, p.AttemptTimeout, p.MaxInterval, p.ConfirmBeforeCharge = attempts, timeout, maxInterval, confirmFirst

					slowest := time.Duration(attempts) * timeout
					wait := p.InitialInterval
					for i := 1; i < attempts; i++ { // waits between attempts, computed independently
						if maxInterval > 0 && wait > maxInterval {
							wait = maxInterval
						}
						slowest += wait
						wait = time.Duration(float64(wait) * p.BackoffCoefficient)
					}
					slowest += p.ConfirmSeatsTimeout
					if !confirmFirst {
						slowest += p.ChargeTimeout
					}

					grace := PaymentGrace(p)
					if grace < slowest {
						t.Fatalf("attempts=%d timeout=%v maxInterval=%v confirmFirst=%v: grace %v < slowest cycle %v",
							attempts, timeout, maxInterval, confirmFirst, grace, slowest)
					}
					if margin := grace - slowest; margin != p.SchedulingBuffer+p.RecoveryBudget() {
						t.Fatalf("margin above the slowest cycle = %v, want buffer + recovery budget = %v",
							margin, p.SchedulingBuffer+p.RecoveryBudget())
					}
				}
			}
		}
	}
}
