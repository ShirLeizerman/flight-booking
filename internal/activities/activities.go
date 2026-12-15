// Package activities holds the short, stateless steps the workflows run.
// Every activity is idempotent: Temporal may run it more than once.
package activities

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// UpdateClient is the part of the Temporal client the activities need.
type UpdateClient interface {
	UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
}

// Simulation controls the fake payment provider.
type Simulation struct {
	FailureRate       float64       // share of PAYMENTS that fail after all attempts (0.15)
	SlowShare         float64       // share of failing attempts that hang until the timeout
	Latency           time.Duration // fixed extra latency per attempt
	ChargeFailureRate float64       // share of charges that are declined
	Rand              func() float64
}

// Activities implements every activity. Register it with worker.RegisterActivity.
type Activities struct {
	Client UpdateClient
	Sim    Simulation

	provider *fakeProvider
	once     sync.Once
}

// Names the flight-update helpers below call (mirrors workflows.Update*; kept
// here to avoid an import cycle).
const (
	flightUpdateHold    = "HoldSeats"
	flightUpdateRelease = "ReleaseSeats"
	flightUpdateConfirm = "ConfirmSeats"
	flightUpdateCancel  = "CancelBooking"
	flightUpdateSync    = "SyncHolds"
)

// ---------- Seat activities: proxies to the FlightWorkflow's updates ----------
// A workflow cannot send an Update to another workflow, so the order workflow
// reaches the flight workflow through these activities.

// HoldSeats replaces the order's holds and returns what the flight now holds
// for the order (the flight owns that answer).
func (a *Activities) HoldSeats(ctx context.Context, req domain.HoldSeatsRequest) (domain.OrderHolds, error) {
	var out domain.OrderHolds
	err := a.updateFlight(ctx, req.FlightID, flightUpdateHold, req, &out)
	return out, err
}

func (a *Activities) ReleaseSeats(ctx context.Context, req domain.ReleaseSeatsRequest) error {
	return a.updateFlight(ctx, req.FlightID, flightUpdateRelease, req, nil)
}

// ConfirmSeats books the order's holds and returns what was booked.
func (a *Activities) ConfirmSeats(ctx context.Context, req domain.ConfirmSeatsRequest) (domain.OrderHolds, error) {
	var out domain.OrderHolds
	err := a.updateFlight(ctx, req.FlightID, flightUpdateConfirm, req, &out)
	return out, err
}

func (a *Activities) CancelBooking(ctx context.Context, req domain.ReleaseSeatsRequest) error {
	return a.updateFlight(ctx, req.FlightID, flightUpdateCancel, req, nil)
}

// SyncHolds asks the flight what it holds for the order, after an answer was
// lost. The flight also fences off any older request still on its way.
func (a *Activities) SyncHolds(ctx context.Context, req domain.ReleaseSeatsRequest) (domain.OrderHolds, error) {
	var out domain.OrderHolds
	err := a.updateFlight(ctx, req.FlightID, flightUpdateSync, req, &out)
	return out, err
}

func (a *Activities) updateFlight(ctx context.Context, flightID, name string, arg, result any) error {
	info := activity.GetInfo(ctx)
	// The update ID is stable across retries of this activity, so Temporal
	// de-duplicates a retried update instead of applying it twice.
	updateID := fmt.Sprintf("%s/%s/%s", info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID)
	h, err := a.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   domain.FlightWorkflowID(flightID),
		UpdateID:     updateID,
		UpdateName:   name,
		Args:         []any{arg},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		err = h.Get(ctx, result)
	}
	if err == nil {
		return nil
	}
	// A business rejection from the flight (seat taken, hold expired...) will
	// not change on retry: surface it as non-retryable with the same type.
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return temporal.NewNonRetryableApplicationError(appErr.Message(), appErr.Type(), nil)
	}
	return err // infrastructure error: let Temporal retry
}

// ---------- Payment ----------

// ValidatePayment checks the 5-digit code against the (simulated) payment
// gateway. The workflow gives each attempt AttemptTimeout and retries it
// automatically; the attempt number is logged but never shown to the user.
// The code itself is never logged.
//
// Error types decide retries (config.ValidationRetryPolicy):
//   - PaymentValidationFailed: transient (gateway error or timeout), retried.
//   - InvalidPaymentCode, PaymentDeclined: final, never retried. A real
//     provider's "this code is wrong" must map to PaymentDeclined; the
//     simulation only produces transient failures.
//
// While it waits for the gateway it heartbeats. That is how a cancel reaches
// it: the workflow cancels the payment at the grace limit, the next heartbeat
// carries the cancel back, ctx is cancelled and the attempt stops at once
// instead of running on to its 10 s timeout.
//
// A real provider whose "validate" places an authorization hold on the card
// would also need a VoidAuthorization activity, run like CancelBooking
// (disconnected context, retried until the provider confirms), whenever a
// cycle is abandoned. Here validating holds no money, so there is nothing to void.
func (a *Activities) ValidatePayment(ctx context.Context, req domain.ValidatePaymentRequest) error {
	info := activity.GetInfo(ctx)
	logger := activity.GetLogger(ctx)
	logger.Info("validating payment code", "orderId", req.OrderID, "attempt", info.Attempt)

	if !domain.ValidPaymentCode(req.Code) {
		return temporal.NewNonRetryableApplicationError("payment code must be exactly 5 digits", domain.ErrInvalidPaymentCode, nil)
	}

	outcome := decideAttempt(a.rand(), a.Sim.FailureRate, req.MaxAttempts, a.Sim.SlowShare)

	latency := a.Sim.Latency + time.Duration(100+a.rand()*700)*time.Millisecond
	if outcome == attemptHangs {
		latency = time.Hour // the gateway never answers: the 10s attempt timeout cuts it off
		logger.Warn("simulating a gateway that does not answer", "orderId", req.OrderID, "attempt", info.Attempt)
	}
	if err := waitWithHeartbeat(ctx, latency); err != nil {
		logger.Info("payment validation stopped: cancelled by the workflow", "orderId", req.OrderID, "attempt", info.Attempt)
		return err
	}

	if outcome == attemptFails {
		logger.Warn("payment validation failed", "orderId", req.OrderID, "attempt", info.Attempt)
		return temporal.NewApplicationError("payment gateway rejected the validation", domain.ErrPaymentValidationFailed)
	}
	logger.Info("payment code validated", "orderId", req.OrderID, "attempt", info.Attempt)
	return nil
}

// heartbeatEvery is how often an activity says it is alive. The SDK batches
// these and sends at most one every 0.8 × HeartbeatTimeout to the server, whose
// answer carries any cancel request.
const heartbeatEvery = 500 * time.Millisecond

// waitWithHeartbeat waits d (the simulated gateway call) while heartbeating,
// and returns ctx.Err() as soon as the activity is cancelled.
func waitWithHeartbeat(ctx context.Context, d time.Duration) error {
	done := time.NewTimer(d)
	defer done.Stop()
	tick := time.NewTicker(heartbeatEvery)
	defer tick.Stop()
	activity.RecordHeartbeat(ctx)
	for {
		select {
		case <-done.C:
			return nil
		case <-tick.C:
			activity.RecordHeartbeat(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type attemptOutcome int

const (
	attemptSucceeds attemptOutcome = iota
	attemptFails                   // the gateway answers "rejected"
	attemptHangs                   // the gateway never answers (also a failure, via timeout)
)

// decideAttempt decides one validation attempt from a single random number r
// in [0,1). FailureRate is per PAYMENT: a payment fails only when all of its
// attempts fail, so each attempt fails with AttemptFailureRate(rate, attempts)
// (15% and 3 attempts → 53.1% per attempt → 0.531³ = 15% of payments).
// slowShare of the failing attempts hang instead of erroring, to show the timeout.
func decideAttempt(r, perPaymentRate float64, maxAttempts int, slowShare float64) attemptOutcome {
	q := config.AttemptFailureRate(perPaymentRate, maxAttempts)
	switch {
	case r < q*slowShare:
		return attemptHangs
	case r < q:
		return attemptFails
	default:
		return attemptSucceeds
	}
}

// ChargePayment takes the money. The idempotency key goes to the provider, so
// if this activity is retried after the provider already charged (e.g. a
// timeout on the way back), the provider returns the original charge instead
// of charging twice.
func (a *Activities) ChargePayment(ctx context.Context, req domain.ChargeRequest) (domain.ChargeResult, error) {
	if req.AmountCents <= 0 {
		return domain.ChargeResult{}, temporal.NewNonRetryableApplicationError("invalid amount", domain.ErrInvalidRequest, nil)
	}
	id, err := a.fake().charge(req.IdempotencyKey, req.AmountCents, a.rand() < a.Sim.ChargeFailureRate)
	if err != nil {
		return domain.ChargeResult{}, temporal.NewNonRetryableApplicationError(err.Error(), domain.ErrChargeDeclined, nil)
	}
	activity.GetLogger(ctx).Info("charged", "orderId", req.OrderID, "chargeId", id, "amountCents", req.AmountCents)
	return domain.ChargeResult{ChargeID: id}, nil
}

// RefundPayment refunds the charge made with this idempotency key, if any
// (a key that was never charged is a no-op). Used when the charge's outcome
// stayed unknown (no answer within ChargeGiveUpAfter), and, when charging
// before confirming, when the seats are lost after the charge.
func (a *Activities) RefundPayment(ctx context.Context, req domain.ChargeRequest) error {
	a.fake().refund(req.IdempotencyKey)
	activity.GetLogger(ctx).Info("refunded", "orderId", req.OrderID)
	return nil
}

// SendConfirmation simulates sending the confirmation (e.g. an email). The
// order is already CONFIRMED when this runs; it retries without limit and
// never fails the order.
func (a *Activities) SendConfirmation(ctx context.Context, req domain.ConfirmationRequest) error {
	activity.GetLogger(ctx).Info("confirmation sent", "orderId", req.OrderID, "flightId", req.FlightID, "seats", req.Seats, "chargeId", req.ChargeID)
	return nil
}

func (a *Activities) rand() float64 {
	if a.Sim.Rand != nil {
		return a.Sim.Rand()
	}
	return rand.Float64()
}

func (a *Activities) fake() *fakeProvider {
	a.once.Do(func() { a.provider = &fakeProvider{charges: map[string]string{}} })
	return a.provider
}

// fakeProvider stands in for a real payment provider that honours idempotency
// keys. Simulation only: the keys live in this worker process's memory (lost
// on restart, not shared between workers), a refund forgets the key, and it
// can decline a charge but never loses a reply or goes down. See "The
// simulated payment provider" in the README for every limitation.
type fakeProvider struct {
	mu      sync.Mutex
	charges map[string]string
	seq     int
}

func (p *fakeProvider) charge(key string, _ int64, decline bool) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id, ok := p.charges[key]; ok {
		return id, nil // same key: same charge, no second debit
	}
	if decline {
		return "", errors.New("card declined")
	}
	p.seq++
	id := fmt.Sprintf("ch_%06d", p.seq)
	p.charges[key] = id
	return id, nil
}

func (p *fakeProvider) refund(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.charges, key)
}
