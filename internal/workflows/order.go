package workflows

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"flightbooking/internal/activities"
	"flightbooking/internal/config"
	"flightbooking/internal/domain"
)

// Names of the OrderWorkflow's updates and query.
const (
	UpdateSeats    = "UpdateSeats"
	SubmitPayment  = "SubmitPayment"
	CancelOrder    = "CancelOrder"
	QueryGetStatus = "GetStatus"
	// SettleRefund is for operators only (cmd/ops settle-refund): the REST
	// API never sends it.
	SettleRefund = "SettleRefundManually"
)

// OrderInput starts an OrderWorkflow. Every tunable is part of the input, so
// the workflow is deterministic and the grace time is computed from the same
// policy that builds the retry options.
type OrderInput struct {
	OrderID      string        `json:"orderId"`
	Flight       domain.Flight `json:"flight"`
	HoldDuration time.Duration `json:"holdDuration"`
	// RefreshHoldOnChange: every seat change restarts the countdown (the
	// spec's "timer refreshes on seat changes"; the API's default), capped at
	// first hold + MaxHoldDuration. Off: one countdown per order, from the
	// first hold; seat changes add no time.
	RefreshHoldOnChange bool `json:"refreshHoldOnChange"`
	// MaxHoldDuration caps the total hold from the first reservation when
	// RefreshHoldOnChange is on. Zero means DefaultMaxHoldDuration.
	MaxHoldDuration time.Duration `json:"maxHoldDuration"`
	// MaxPaymentCycles is how many Pay clicks one order gets. Zero means
	// DefaultMaxPaymentCycles.
	MaxPaymentCycles int                  `json:"maxPaymentCycles"`
	Payment          config.PaymentPolicy `json:"payment"`
	// Grace is config.PaymentGrace(Payment), computed once by the starter and
	// frozen in the input, so a deploy that changes the formula never moves the
	// cutoff of a running order away from the backup expiry its flight already
	// stored. Zero means config.PaymentGrace(Payment).
	Grace time.Duration `json:"grace,omitempty"`
}

// Abuse limits applied when the input leaves them unset (fail closed).
const (
	DefaultMaxHoldDuration  = time.Hour
	DefaultMaxPaymentCycles = 3
)

type paymentOutcome int

const (
	outcomeConfirmed paymentOutcome = iota + 1
	outcomeValidationFailed
	outcomeHoldLost
	outcomeChargeDeclined // the provider answered "no": nothing was charged
	outcomeChargeUnknown  // the provider never answered: refunded by key to be safe
	outcomeCancelled
)

type order struct {
	in    OrderInput
	grace time.Duration

	status      domain.OrderStatus
	legs        []domain.Leg
	expiresAt   time.Time
	createdAt   time.Time
	firstHeldAt time.Time // when the order first held seats: its countdown starts here
	payCycles   int       // Pay clicks so far (each = up to MaxAttempts attempts)
	message     string
	chargeID    string

	// code is never returned by the query. It is in the (encrypted) history as
	// the update argument and the validation input; it is cleared once used.
	code        string
	seatsBooked bool // set once ConfirmSeats succeeded: seats no longer expire
	// The flight owns which seats this order holds: legs is a copy of its
	// latest answer, which had generation gen.
	gen int
	// holdUncertain: the order's copy of its seats may not match the flight
	// (an answer was lost and asking again failed too, or the flight refused a
	// booking as based on an outdated copy). Terminal paths then release
	// whatever the flight holds for this order, and a payment first asks the
	// flight again.
	holdUncertain bool
	// cleanupPending is the flight cleanup (ReleaseSeats or CancelBooking)
	// that did not get done: the flight refused it for good (a bug or a bad
	// deploy), or did not answer within cleanupWait (an outage, or a flight
	// stuck on a bug). The order still ends as it would, says the seats WILL
	// be released, and keeps retrying before it completes.
	cleanupPending string
	// cleanupRefused: the last failure was a refusal, so the next try waits
	// (retrying at once would get the same answer). After a timeout, the next
	// try starts at once and keeps retrying inside the activity.
	cleanupRefused bool
	// refundPending: a refund the provider has not confirmed (it refused, or
	// did not answer within refundWait). The order says the money WILL be
	// refunded, and keeps retrying before it completes; refundRefused works
	// like cleanupRefused.
	refundPending bool
	refundRefused bool
	// refundSettled: an operator made the pending refund by hand
	// (SettleRefund); the order stops retrying it.
	refundSettled *domain.SettleRefundRequest

	// rev is the revision of what the user sees (domain.OrderView.Revision);
	// published is the view it belongs to (without Revision).
	rev       int
	published domain.OrderView
	busy      bool // a seat change / expiry is talking to the flight

	wake      workflow.Channel
	payFuture workflow.Future
	payCancel workflow.CancelFunc
}

// a is only used to reference activity methods by name.
var a *activities.Activities

// OrderWorkflow runs one booking from seat selection to confirmation or expiry.
//
// Timeline rules:
//   - The countdown starts when seats are first held and ends HoldDuration
//     (15 min) later. With RefreshHoldOnChange (the default), each seat
//     change restarts it, but never past first hold + MaxHoldDuration (1 h),
//     so adding and removing a seat cannot hold seats forever. Without it,
//     seat changes keep the first deadline.
//   - The timer never pauses. A payment cycle that started before it ran out
//     is allowed to finish, up to expiresAt + Grace.
//   - All attempts of a cycle failed: if time is left and the order has Pay
//     cycles left (MaxPaymentCycles, 3), the user may pay again; otherwise
//     the seats are released and the order ends.
func OrderWorkflow(ctx workflow.Context, in OrderInput) (domain.OrderView, error) {
	if in.MaxHoldDuration <= 0 {
		in.MaxHoldDuration = DefaultMaxHoldDuration
	}
	if in.MaxPaymentCycles <= 0 {
		in.MaxPaymentCycles = DefaultMaxPaymentCycles
	}
	// The API always fills these in (and they are then frozen in the input);
	// the defaults are for callers that leave them unset, such as tests.
	if in.Payment.ChargeGiveUpAfter <= 0 {
		in.Payment.ChargeGiveUpAfter = config.DefaultPaymentPolicy().ChargeGiveUpAfter
	}
	if in.Grace <= 0 {
		in.Grace = config.PaymentGrace(in.Payment)
	}
	o := &order{
		in:        in,
		grace:     in.Grace,
		status:    domain.StatusCreated,
		createdAt: workflow.Now(ctx),
		wake:      workflow.NewBufferedChannel(ctx, 1),
	}
	if err := o.register(ctx); err != nil {
		return domain.OrderView{}, err
	}
	o.startPublisher(ctx)
	logger := workflow.GetLogger(ctx)
	logger.Info("order started", "orderId", in.OrderID, "flightId", in.Flight.ID, "grace", o.grace)

	for !o.status.Terminal() {
		if ctx.Err() != nil { // workflow cancelled from outside (an operator, via Temporal)
			o.onOutsideCancel(ctx)
			break
		}
		if o.status == domain.StatusPaying && o.payFuture == nil {
			o.startPaymentCycle(ctx)
		}
		o.waitForNextEvent(ctx)
	}

	if o.status == domain.StatusConfirmed {
		// Disconnected: an order confirmed while an operator cancel was arriving
		// still gets its confirmation.
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		o.sendConfirmation(dctx)
	}
	// Do not finish while an update handler is still answering a caller.
	// Disconnected: after an operator cancel, ctx is cancelled and Await on it
	// would return at once, cutting off a user's running CancelOrder.
	// The user already has the order's final state; the workflow stays open
	// until the flight has really let go of its seats (finishCleanup), and
	// answers a repeated CancelOrder meanwhile.
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	o.finishRefund(dctx)
	o.finishCleanup(dctx)
	_ = workflow.Await(dctx, func() bool { return workflow.AllHandlersFinished(dctx) })
	logger.Info("order finished", "orderId", in.OrderID, "status", o.status)
	return o.view(), nil
}

// waitForNextEvent blocks until the deadline, the payment result or an update.
func (o *order) waitForNextEvent(ctx workflow.Context) {
	now := workflow.Now(ctx)
	deadline, hasDeadline := o.currentDeadline(now)

	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()

	fired := false
	sel := workflow.NewSelector(ctx)
	if hasDeadline {
		wait := deadline.Sub(now)
		if wait <= 0 {
			fired = true
		} else {
			sel.AddFuture(workflow.NewTimer(timerCtx, wait), func(f workflow.Future) {
				fired = f.Get(ctx, nil) == nil
			})
		}
	}
	if o.payFuture != nil {
		sel.AddFuture(o.payFuture, func(f workflow.Future) {
			var out paymentOutcome
			_ = f.Get(ctx, &out)
			o.onPaymentDone(ctx, out)
		})
	}
	sel.AddReceive(o.wake, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
	sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})

	if !fired {
		sel.Select(ctx)
	}
	if fired && !o.status.Terminal() {
		o.onDeadline(ctx)
	}
}

// currentDeadline is the next moment something must happen on its own.
func (o *order) currentDeadline(now time.Time) (time.Time, bool) {
	switch o.status {
	case domain.StatusCreated:
		return o.createdAt.Add(o.in.HoldDuration), true // abandoned before choosing seats
	case domain.StatusSeatsHeld:
		return o.expiresAt, true
	case domain.StatusPaying:
		if o.seatsBooked {
			return time.Time{}, false // committed: only the payment result matters now
		}
		if now.Before(o.expiresAt) {
			return o.expiresAt, true // hold still running
		}
		return o.expiresAt.Add(o.grace), true // hard limit for a cycle that outlived the hold
	}
	return time.Time{}, false
}

func (o *order) onDeadline(ctx workflow.Context) {
	o.lock(ctx)
	defer o.unlock()
	now := workflow.Now(ctx)
	if d, ok := o.currentDeadline(now); !ok || now.Before(d) {
		return // the state changed meanwhile (e.g. payment started, or a refresh with RefreshHoldOnChange)
	}
	switch o.status {
	case domain.StatusCreated:
		o.releaseSeats(ctx) // only does something after an unanswered first hold
		o.status = domain.StatusExpired
		o.message = "This order expired before any seats were reserved."
	case domain.StatusSeatsHeld:
		o.releaseSeats(ctx)
		o.status = domain.StatusExpired
		o.message = "Your seat hold expired and the seats were released."
		if limit, ok := o.holdLimit(); ok && o.in.RefreshHoldOnChange && !o.expiresAt.Before(limit) {
			o.message = "Seats can be held for at most " + humanDuration(o.in.MaxHoldDuration) + " per order. The seats were released."
		}
	case domain.StatusPaying:
		if now.Before(o.expiresAt.Add(o.grace)) {
			// The hold ran out mid-payment: let the cycle finish (within Grace).
			workflow.GetLogger(ctx).Info("hold expired during payment, waiting for the cycle", "orderId", o.in.OrderID)
			return
		}
		// Hard limit: the cycle took longer than Grace. Stop it and clean up.
		workflow.GetLogger(ctx).Warn("payment cycle exceeded grace, cancelling", "orderId", o.in.OrderID)
		o.payCancel()
		var out paymentOutcome
		_ = o.payFuture.Get(ctx, &out)
		o.payFuture, o.payCancel = nil, nil
		switch out {
		case outcomeConfirmed:
			o.setConfirmed()
		case outcomeChargeDeclined, outcomeChargeUnknown:
			o.finishFailedCharge(ctx, out)
		default:
			o.cancelEverything(ctx, "Your payment could not be completed in time. Your seats were released and you were not charged.")
		}
	}
}

// onOutsideCancel handles a cancel of the workflow itself (an operator, via the
// Temporal UI or CLI; users cancel with the CancelOrder update, which is
// refused during a payment). A payment cycle in progress is cancelled where it
// still can be, but its outcome is waited for first: once the seats are booked
// the charge runs on a disconnected context and cannot be stopped, and if it
// succeeds the customer has paid, so the booking must stand. Freeing the seats
// under a successful charge would leave the customer charged without seats.
//
// It takes the lock first: a seat change (or a Pay click checking its seats)
// may still be finding out what the flight holds, and must finish before the
// order releases "everything it holds"; otherwise it would release nothing and
// the handler would then record seats on a cancelled order.
func (o *order) onOutsideCancel(ctx workflow.Context) {
	o.lock(ctx)
	defer o.unlock()
	if o.status.Terminal() {
		return // a handler ended it (e.g. the user's own cancel) while we waited
	}
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	if o.payFuture != nil {
		o.payCancel() // already cancelled with ctx; kept explicit
		var out paymentOutcome
		_ = o.payFuture.Get(dctx, &out)
		o.payFuture, o.payCancel = nil, nil
		o.code = ""
		switch out {
		case outcomeConfirmed:
			workflow.GetLogger(ctx).Warn("order cancelled from outside during the charge; the charge succeeded, so the booking stands", "orderId", o.in.OrderID)
			o.setConfirmed()
			return
		case outcomeChargeDeclined, outcomeChargeUnknown:
			o.finishFailedCharge(dctx, out)
			return
		}
	}
	o.cancelEverything(dctx, "This order was cancelled. Your seats were released and you were not charged.")
	o.status = domain.StatusCancelled
}

// ---------- Payment cycle ----------

func (o *order) startPaymentCycle(ctx workflow.Context) {
	payCtx, cancel := workflow.WithCancel(ctx)
	fut, settable := workflow.NewFuture(ctx)
	o.payFuture, o.payCancel = fut, cancel
	code := o.code
	workflow.Go(payCtx, func(gctx workflow.Context) {
		settable.Set(o.runPaymentCycle(gctx, code), nil)
	})
}

// runPaymentCycle: validate (with automatic retries) → confirm seats → charge.
// With ConfirmBeforeCharge the money moves last, so any failure before it
// leaves the user uncharged.
func (o *order) runPaymentCycle(ctx workflow.Context, code string) paymentOutcome {
	p := o.in.Payment
	vctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: p.AttemptTimeout,
		// The attempt heartbeats, so a cancel (grace limit, workflow cancel)
		// reaches it within ~HeartbeatTimeout and it stops talking to the
		// gateway. The workflow does not wait for that acknowledgement
		// (WaitForCancellation is false): validating moves no money, and what
		// must be confirmed (releasing the seats) is awaited separately.
		HeartbeatTimeout: p.HeartbeatTimeout,
		RetryPolicy:      p.ValidationRetryPolicy(),
	})
	err := workflow.ExecuteActivity(vctx, a.ValidatePayment, domain.ValidatePaymentRequest{
		OrderID: o.in.OrderID, Code: code, MaxAttempts: p.MaxAttempts,
	}).Get(vctx, nil)
	if ctx.Err() != nil {
		return outcomeCancelled
	}
	if err != nil {
		workflow.GetLogger(ctx).Info("payment cycle failed", "orderId", o.in.OrderID, "error", err)
		return outcomeValidationFailed
	}

	if !p.ConfirmBeforeCharge {
		return o.chargeThenConfirm(ctx)
	}

	if err := o.confirmSeats(ctx); err != nil {
		if ctx.Err() != nil {
			return outcomeCancelled
		}
		return o.holdLost(err)
	}
	if ctx.Err() != nil {
		return outcomeCancelled // cut off right after booking: caller cancels the booking
	}
	o.seatsBooked = true

	// Committed: from here on nothing may cancel us half-way through the money step.
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	if err := o.charge(dctx, o.in.Payment.ChargeGiveUpAfter); err != nil {
		return o.chargeFailed(dctx, err) // the caller releases the seats
	}
	return outcomeConfirmed
}

// chargeFailed tells a definite decline from an unknown outcome. A decline
// means no money moved. Anything else means the provider never answered
// within ChargeGiveUpAfter: the card MAY have been charged (e.g. the charge
// went through and only the reply was lost), so the charge is refunded by its
// idempotency key before the order ends. Refunding a key that was never
// charged does nothing. With the simulated provider this is safe either way.
// With a real one, an attempt still in flight could land AFTER the refund;
// the provider must then refuse later charges on a refunded key (or the
// payments team reconciles by key). See "simulated payment provider" in the README.
func (o *order) chargeFailed(dctx workflow.Context, err error) paymentOutcome {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.Type() == domain.ErrChargeDeclined {
		return outcomeChargeDeclined
	}
	workflow.GetLogger(dctx).Error("charge outcome unknown after retrying; refunding by idempotency key",
		"orderId", o.in.OrderID, "error", err)
	o.refund(dctx)
	return outcomeChargeUnknown
}

// refund returns the money for this order's charge key, retried until the
// provider confirms.
// refund gives the charge back by its idempotency key, retrying for up to
// refundWait, so a provider outage cannot keep the order in PAYING. If the
// provider has not confirmed it by then (no answer, or a refusal), that is
// not ignored: it is logged at error level, the order is marked
// (OrderRefundPending), says the money WILL be refunded, and finishRefund
// retries it before the order completes.
func (o *order) refund(dctx workflow.Context) {
	o.chargeID = ""
	err := o.runRefund(dctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Second,
		ScheduleToCloseTimeout: refundWait,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 5 * time.Second},
	})
	if err == nil {
		return
	}
	o.refundPending, o.refundRefused = true, isRefusal(err)
	workflow.GetLogger(dctx).Error("refund not confirmed by the payment provider; will keep retrying",
		"orderId", o.in.OrderID, "refused", o.refundRefused, "error", err)
	o.markPending(dctx, RefundPendingKey, true)
}

// runRefund runs on the ctx it is given: refund passes a disconnected one
// (a payment cycle being cut off must not stop it), finishRefund one it
// cancels when an operator settles the refund by hand.
func (o *order) runRefund(ctx workflow.Context, opts workflow.ActivityOptions) error {
	actx := workflow.WithActivityOptions(ctx, opts)
	return workflow.ExecuteActivity(actx, a.RefundPayment, o.chargeRequest()).Get(actx, nil)
}

// refundWait bounds how long a payment cycle waits for a refund. The charge
// that is being refunded usually failed because the provider did not answer,
// so the refund may not get an answer soon either: the order ends and the
// refund is retried in the background (finishRefund).
const refundWait = 20 * time.Second

// RefundPendingKey marks orders with a refund the provider has not confirmed
// yet, so operators can find them (OrderRefundPending = true). Like
// CleanupPendingKey, it must be registered on the Temporal server.
var RefundPendingKey = temporal.NewSearchAttributeKeyBool("OrderRefundPending")

// chargeThenConfirm is the spec's original order, kept behind
// PAYMENT_CONFIRM_BEFORE_CHARGE=false. If the seats are lost after charging,
// the money must be refunded.
func (o *order) chargeThenConfirm(ctx workflow.Context) paymentOutcome {
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	// The seats are only held here, and the hold ends at expiresAt + Grace, so
	// the charge may not retry past that (minus the confirm step): unlike the
	// default mode, waiting longer would charge for seats that are gone.
	giveUp := o.expiresAt.Add(o.grace).Sub(workflow.Now(ctx)) - o.in.Payment.ConfirmSeatsTimeout
	giveUp = min(max(giveUp, o.in.Payment.ChargeTimeout), o.in.Payment.ChargeGiveUpAfter)
	if err := o.charge(dctx, giveUp); err != nil {
		return o.chargeFailed(dctx, err) // the caller releases the held seats
	}
	// The amount was computed from the order's copy of its seats. The flight
	// books only if that copy is current (the generation matches), so what is
	// booked is always what was charged; otherwise the charge is refunded.
	if err := o.confirmSeats(dctx); err != nil {
		o.refund(dctx)
		return o.holdLost(err)
	}
	o.seatsBooked = true
	return outcomeConfirmed
}

func (o *order) onPaymentDone(ctx workflow.Context, out paymentOutcome) {
	o.payFuture, o.payCancel = nil, nil
	o.code = ""
	now := workflow.Now(ctx)
	switch out {
	case outcomeConfirmed:
		o.setConfirmed()
	case outcomeValidationFailed:
		if now.Before(o.expiresAt) && o.payCycles < o.in.MaxPaymentCycles {
			o.status = domain.StatusSeatsHeld
			// Not "check your code": only its format is checked (before paying),
			// so a failed cycle says nothing about the code itself.
			o.message = "We could not validate your payment. Please try again."
			return
		}
		o.lock(ctx)
		defer o.unlock()
		o.releaseSeats(ctx)
		if o.payCycles >= o.in.MaxPaymentCycles {
			// Bounded so the Pay button cannot be used to guess the code.
			o.status = domain.StatusFailed
			o.message = "Payment failed. Your seats were released and you were not charged."
			return
		}
		o.status = domain.StatusExpired
		o.message = "Payment failed and your seat hold has expired. The seats were released and you were not charged."
	case outcomeHoldLost:
		uncertain := o.holdUncertain // cancelEverything does not change it
		o.cancelEverything(ctx, o.holdLostMessage())
		if uncertain {
			// The hold did not run out: the flight held other seats than the
			// order (a seat change whose reply was lost could not be undone).
			o.status = domain.StatusFailed
			o.message = msgSeatChangeUnconfirmed
			if !o.in.Payment.ConfirmBeforeCharge {
				o.message = msgSeatChangeUnconfirmedRefunded
			}
		}
	case outcomeChargeDeclined, outcomeChargeUnknown:
		o.finishFailedCharge(ctx, out)
	case outcomeCancelled:
		o.cancelEverything(ctx, "Your payment could not be completed in time. Your seats were released and you were not charged.")
	}
}

// holdLostMessage: in the default mode the seats are lost before any money
// moves; when charging first, the charge was made and then refunded.
func (o *order) holdLostMessage() string {
	if o.in.Payment.ConfirmBeforeCharge {
		return "Your seat hold expired before the payment completed. You were not charged."
	}
	return "Your seat hold expired before the payment completed. The charge was refunded."
}

// msgSeatChangeUnconfirmed: a seat change got no answer from the flight and
// the order could not put the flight back to its previous seats, so at
// payment the flight held other seats than the order. Nothing was booked.
const (
	msgSeatChangeUnconfirmed = "We could not book your seats because your last seat change could not be confirmed. " +
		"The seats were released and you were not charged."
	msgSeatChangeUnconfirmedRefunded = "We could not book your seats because your last seat change could not be confirmed. " +
		"The seats were released and the charge was refunded."
)

const (
	msgChargeDeclined = "Your payment was declined. The seats were released and you were not charged."
	msgChargeUnknown  = "We could not confirm your payment with the payment provider. " +
		"Your seats were released, and if your card was charged, the amount has been refunded."
)

// finishFailedCharge ends an order whose charge did not go through, in either
// mode: its seats (held, or already booked) are released on the flight, and
// the message says only what is known about the money.
func (o *order) finishFailedCharge(ctx workflow.Context, out paymentOutcome) {
	o.cancelEverything(ctx, "")
	o.status = domain.StatusFailed
	o.message = msgChargeDeclined
	if out == outcomeChargeUnknown {
		o.message = msgChargeUnknown
	}
}

func (o *order) setConfirmed() {
	o.seatsBooked = true
	o.status = domain.StatusConfirmed
	o.message = "Booking confirmed! Your seats are booked and a confirmation is on its way."
}

// ---------- Update handlers ----------

func (o *order) register(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateSeats, o.handleUpdateSeats,
		workflow.UpdateHandlerOptions{Validator: o.validateUpdateSeats}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, SubmitPayment, o.handleSubmitPayment,
		workflow.UpdateHandlerOptions{Validator: o.validateSubmitPayment}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, CancelOrder, o.handleCancelOrder,
		workflow.UpdateHandlerOptions{Validator: o.validateCancelOrder}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, SettleRefund, o.handleSettleRefund,
		workflow.UpdateHandlerOptions{Validator: o.validateSettleRefund}); err != nil {
		return err
	}
	return workflow.SetQueryHandler(ctx, QueryGetStatus, func() (domain.OrderView, error) { return o.queryView(), nil })
}

// validateSettleRefund accepts a manual settlement only while a refund is
// pending (not yet confirmed by the provider), from a named operator with a
// reference to the refund made, so the history records who settled what.
func (o *order) validateSettleRefund(_ workflow.Context, req domain.SettleRefundRequest) error {
	if !o.refundPending || o.refundSettled != nil {
		return temporal.NewApplicationError("this order has no pending refund", domain.ErrInvalidState)
	}
	for _, f := range []struct{ name, v string }{{"by", req.By}, {"reference", req.Reference}} {
		if v := strings.TrimSpace(f.v); v == "" || len(v) > 200 {
			return invalid(f.name + " is required (at most 200 characters)")
		}
	}
	return nil
}

// handleSettleRefund records the settlement; finishRefund then stops retrying.
func (o *order) handleSettleRefund(ctx workflow.Context, req domain.SettleRefundRequest) (domain.OrderView, error) {
	req.By, req.Reference = strings.TrimSpace(req.By), strings.TrimSpace(req.Reference)
	o.refundSettled = &req
	workflow.GetLogger(ctx).Warn("refund settled manually by an operator", "orderId", o.in.OrderID,
		"by", req.By, "reference", req.Reference)
	return o.view(), nil
}

func (o *order) validateUpdateSeats(ctx workflow.Context, req domain.UpdateSeatsRequest) error {
	_, err := o.checkSeatChange(workflow.Now(ctx), req)
	return err
}

func (o *order) checkSeatChange(now time.Time, req domain.UpdateSeatsRequest) ([]string, error) {
	switch o.status {
	case domain.StatusCreated, domain.StatusSeatsHeld:
	case domain.StatusPaying:
		return nil, temporal.NewApplicationError("seats cannot be changed while a payment is in progress", domain.ErrInvalidState)
	default:
		return nil, temporal.NewApplicationError("this order is closed", domain.ErrInvalidState)
	}
	if o.status == domain.StatusSeatsHeld && !now.Before(o.expiresAt) {
		return nil, temporal.NewApplicationError("your seat hold has expired", domain.ErrHoldExpired)
	}
	// Multi-flight orders are modelled (Legs) but not enabled yet.
	if len(req.Legs) != 1 || req.Legs[0].FlightID != o.in.Flight.ID {
		return nil, invalid(fmt.Sprintf("exactly one leg on flight %s is supported", o.in.Flight.ID))
	}
	seats, err := domain.NormalizeSeats(o.in.Flight, req.Legs[0].Seats)
	if err != nil {
		return nil, invalid(err.Error())
	}
	return seats, nil
}

func (o *order) handleUpdateSeats(ctx workflow.Context, req domain.UpdateSeatsRequest) (domain.OrderView, error) {
	o.lock(ctx)
	defer o.unlock()
	now := workflow.Now(ctx)
	seats, err := o.checkSeatChange(now, req) // state may have changed while waiting for the lock
	if err != nil {
		return domain.OrderView{}, err
	}
	// The timer refreshes on a CHANGE. Sending the seats the order already
	// holds (in any spelling: they are normalized) changes nothing, so it
	// starts no new countdown. If the order is sure of its seats, it is a
	// plain repeat and the flight is not even asked; if an earlier answer was
	// lost, the flight is asked (to settle it), but the deadline is kept.
	if o.status == domain.StatusSeatsHeld && slices.Equal(seats, o.seats()) {
		if !o.holdUncertain {
			return o.view(), nil
		}
		return o.changeSeats(ctx, seats, o.expiresAt)
	}
	return o.changeSeats(ctx, seats, o.nextExpiry(now))
}

// holdOptions: the user is waiting on a seat change, so it gives up after 20 s.
var holdOptions = workflow.ActivityOptions{
	StartToCloseTimeout:    5 * time.Second,
	ScheduleToCloseTimeout: 20 * time.Second,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 500 * time.Millisecond},
}

// seatsChanged records a seat change the flight has applied (adopt has
// already taken the countdown from the flight's answer).
func (o *order) seatsChanged() domain.OrderView {
	o.status = domain.StatusSeatsHeld
	o.message = ""
	o.notify()
	return o.view()
}

// changeSeats asks the flight (the owner) to hold exactly seats, based on the
// generation of its last answer, and keeps the flight's answer as the order's
// copy. A definite refusal (seat taken) changed nothing. Any other outcome
// (no answer, or the order's copy was outdated) is settled by asking the
// flight what it holds, never by writing the old seats back: the order then
// shows what it really holds, and tells the user whether the change went through.
func (o *order) changeSeats(ctx workflow.Context, seats []string, expiresAt time.Time) (domain.OrderView, error) {
	actx := workflow.WithActivityOptions(ctx, holdOptions)
	var res domain.OrderHolds
	err := workflow.ExecuteActivity(actx, a.HoldSeats, domain.HoldSeatsRequest{
		FlightID:           o.in.Flight.ID,
		OrderID:            o.in.OrderID,
		Seats:              seats,
		Deadline:           expiresAt.Add(o.grace), // the flight's backup expiry uses the same Grace
		ExpectedGeneration: o.gen,
	}).Get(actx, &res)
	if err != nil && isFlightRejection(err) {
		return domain.OrderView{}, userError(err)
	}
	if err != nil { // unanswered, or refused as based on an outdated copy
		workflow.GetLogger(ctx).Warn("seat change not confirmed; asking the flight what this order holds", "orderId", o.in.OrderID, "error", err)
		synced, serr := o.syncHolds(ctx)
		if serr != nil {
			return domain.OrderView{}, userError(err)
		}
		res = synced
	}
	o.adopt(res)
	if !slices.Equal(res.Held, seats) { // the flight did not apply this change
		o.notify()
		return domain.OrderView{}, temporal.NewApplicationError(o.seatChangeNotDone(), domain.ErrInvalidState)
	}
	return o.seatsChanged(), nil
}

// syncHolds asks the flight what it holds for this order (bounded: the user
// may be waiting). The flight also fences off older requests still on their
// way, so the answer stays true. If the flight cannot be reached, the order
// marks its copy as uncertain.
func (o *order) syncHolds(ctx workflow.Context) (domain.OrderHolds, error) {
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	actx := workflow.WithActivityOptions(dctx, workflow.ActivityOptions{
		StartToCloseTimeout:    5 * time.Second,
		ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 500 * time.Millisecond},
	})
	var res domain.OrderHolds
	err := workflow.ExecuteActivity(actx, a.SyncHolds, domain.ReleaseSeatsRequest{
		FlightID: o.in.Flight.ID, OrderID: o.in.OrderID,
	}).Get(actx, &res)
	if err != nil {
		o.holdUncertain = true
		workflow.GetLogger(ctx).Warn("could not ask the flight what this order holds", "orderId", o.in.OrderID, "error", err)
	}
	return res, err
}

// adopt makes the flight's answer the order's copy of its seats, and of how
// long they are held. The countdown is taken from the flight (its backup
// expiry minus the same Grace), never from the request the order last sent:
// after a lost answer, the seats the flight holds may have been set by an
// earlier request, with an earlier deadline. Likewise the first hold, which
// the hold limit counts from: before it, the only hold the flight can have
// applied for this order is the first (anything else is refused as stale,
// and a repeat changes nothing), and a first hold ends HoldDuration after it
// was made.
func (o *order) adopt(res domain.OrderHolds) {
	o.gen = res.Generation
	o.holdUncertain = false
	seats := res.Held
	if len(res.Booked) > 0 {
		seats = res.Booked
	}
	if len(seats) == 0 {
		o.legs = nil
		return
	}
	o.legs = []domain.Leg{{FlightID: o.in.Flight.ID, Seats: slices.Clone(seats)}}
	if len(res.Booked) > 0 || res.HeldUntil.IsZero() {
		return
	}
	expiresAt := res.HeldUntil.Add(-o.grace)
	if o.firstHeldAt.IsZero() {
		o.firstHeldAt = expiresAt.Add(-o.in.HoldDuration)
	}
	if o.status == domain.StatusCreated {
		o.status = domain.StatusSeatsHeld // it holds seats, so it counts down
	}
	if !expiresAt.Equal(o.expiresAt) {
		o.expiresAt = expiresAt
		o.notify() // the main loop's timer follows it
	}
}

func (o *order) seatChangeNotDone() string {
	if len(o.seats()) == 0 {
		return "Your seat change did not go through, and this order holds no seats. Please choose your seats again."
	}
	return "Your seat change did not go through. You still hold seats " + strings.Join(o.seats(), ", ") + "."
}

// holdLost: the flight refused to book. A refusal because the order's copy of
// its seats was outdated is reported as a seat change that could not be
// confirmed (not as an expired hold), and everything the order may hold on
// the flight is released.
func (o *order) holdLost(err error) paymentOutcome {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.Type() == domain.ErrStaleHolds {
		o.holdUncertain = true
	}
	return outcomeHoldLost
}

// isFlightRejection: the flight's validator refused the change (so it applied
// nothing), as opposed to an unanswered call whose effect is unknown.
func isFlightRejection(err error) bool {
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		return false
	}
	switch appErr.Type() {
	case domain.ErrSeatUnavailable, domain.ErrInvalidRequest, domain.ErrHoldExpired, domain.ErrInvalidState:
		return true
	}
	return false
}

// nextExpiry is when a hold made now ends: now + HoldDuration, but never past
// holdLimit. With RefreshHoldOnChange a seat change restarts the countdown up
// to first hold + MaxHoldDuration; without it the limit is the first deadline,
// so a seat change keeps it.
func (o *order) nextExpiry(now time.Time) time.Time {
	expiresAt := now.Add(o.in.HoldDuration)
	if limit, ok := o.holdLimit(); ok && expiresAt.After(limit) {
		return limit
	}
	return expiresAt
}

// holdLimit is the latest moment this order may hold seats (none before the
// first hold): first hold + HoldDuration for the per-order countdown, or
// first hold + MaxHoldDuration when seat changes refresh the timer.
func (o *order) holdLimit() (time.Time, bool) {
	if o.firstHeldAt.IsZero() {
		return time.Time{}, false
	}
	if !o.in.RefreshHoldOnChange {
		return o.firstHeldAt.Add(o.in.HoldDuration), true
	}
	return o.firstHeldAt.Add(o.in.MaxHoldDuration), true
}

func (o *order) validateSubmitPayment(ctx workflow.Context, req domain.SubmitPaymentRequest) error {
	return o.checkPayment(workflow.Now(ctx), req)
}

func (o *order) checkPayment(now time.Time, req domain.SubmitPaymentRequest) error {
	if !domain.ValidPaymentCode(req.Code) {
		return temporal.NewApplicationError("payment code must be exactly 5 digits", domain.ErrInvalidPaymentCode)
	}
	switch o.status {
	case domain.StatusPaying:
		return nil // a second click while paying is a no-op (and does not use up a Pay cycle)
	case domain.StatusSeatsHeld:
	case domain.StatusCreated:
		return temporal.NewApplicationError("reserve seats before paying", domain.ErrInvalidState)
	default:
		return temporal.NewApplicationError("this order is closed", domain.ErrInvalidState)
	}
	if !now.Before(o.expiresAt) {
		return temporal.NewApplicationError("your seat hold has expired", domain.ErrHoldExpired)
	}
	if len(o.seats()) == 0 && !o.holdUncertain {
		return temporal.NewApplicationError("choose your seats before paying", domain.ErrInvalidState)
	}
	if o.payCycles >= o.in.MaxPaymentCycles {
		return temporal.NewApplicationError("no payment attempts left for this order", domain.ErrInvalidState)
	}
	return nil
}

// ---------- Cancel ----------

// checkCancel: an open order (no seats yet, or seats held) can be cancelled.
// A payment in progress cannot: its seats may already be booked and the card
// charged, so the user waits for the result. Cancelling twice is a no-op.
func (o *order) checkCancel() error {
	switch o.status {
	case domain.StatusCreated, domain.StatusSeatsHeld, domain.StatusCancelled:
		return nil
	case domain.StatusPaying:
		return temporal.NewApplicationError("the order cannot be cancelled while a payment is in progress", domain.ErrInvalidState)
	default:
		return temporal.NewApplicationError("this order is closed", domain.ErrInvalidState)
	}
}

func (o *order) validateCancelOrder(workflow.Context) error { return o.checkCancel() }

// handleCancelOrder releases the order's held seats on the flight and ends the
// order as CANCELLED. It answers only after the flight has released them, so
// when the caller sees CANCELLED, other customers can already take the seats.
func (o *order) handleCancelOrder(ctx workflow.Context) (domain.OrderView, error) {
	o.lock(ctx)
	defer o.unlock()
	if err := o.checkCancel(); err != nil { // a payment may have started while waiting for the lock
		return domain.OrderView{}, err
	}
	if o.status == domain.StatusCancelled {
		return o.view(), nil
	}
	o.releaseSeats(ctx) // no-op when no seats were held yet
	o.status = domain.StatusCancelled
	o.message = "Your order was cancelled. The seats were released and you were not charged."
	o.notify()
	return o.view(), nil
}

func (o *order) handleSubmitPayment(ctx workflow.Context, req domain.SubmitPaymentRequest) (domain.OrderView, error) {
	o.lock(ctx)
	defer o.unlock()
	if o.status == domain.StatusPaying {
		return o.view(), nil
	}
	if err := o.checkPayment(workflow.Now(ctx), req); err != nil {
		return domain.OrderView{}, err
	}
	if o.holdUncertain {
		// Never take a payment for seats the order is unsure about: ask first.
		before := slices.Clone(o.seats())
		res, err := o.syncHolds(ctx)
		if err != nil {
			return domain.OrderView{}, temporal.NewApplicationError(
				"the booking service is temporarily unavailable, please retry", "Unavailable")
		}
		o.adopt(res)
		if !slices.Equal(before, o.seats()) {
			o.notify()
			if len(o.seats()) == 0 {
				return domain.OrderView{}, temporal.NewApplicationError(
					"This order holds no seats. Please choose your seats again.", domain.ErrInvalidState)
			}
			return domain.OrderView{}, temporal.NewApplicationError(
				"Your seats are "+strings.Join(o.seats(), ", ")+". Please check them and pay again.", domain.ErrInvalidState)
		}
	}
	o.code = req.Code
	o.payCycles++
	o.status = domain.StatusPaying
	o.message = ""
	o.notify()
	return o.view(), nil
}

// ---------- Activity helpers ----------

func (o *order) releaseSeats(ctx workflow.Context) {
	if len(o.legs) == 0 && !o.holdUncertain {
		return
	}
	o.cleanup(ctx, cleanupRelease)
}

func (o *order) cancelBookingActivity(ctx workflow.Context) {
	o.cleanup(ctx, cleanupCancelBooking)
}

// The flight cleanups, by activity name. CancelBooking also drops holds, so it
// covers a pending ReleaseSeats.
const (
	cleanupRelease       = "ReleaseSeats"
	cleanupCancelBooking = "CancelBooking"
)

// CleanupPendingKey marks orders whose flight cleanup is not done yet and is
// being retried, so operators can find them (OrderCleanupPending = true). It
// must be registered on the Temporal server (the worker checks at startup).
// Many marked orders on one flight point at that flight (stuck, or refusing).
var CleanupPendingKey = temporal.NewSearchAttributeKeyBool("OrderCleanupPending")

// cleanupWait bounds how long ending an order waits for the flight to release
// its seats. It is below the API's 25 s request limit, so a user's cancel
// always gets an answer, even from a flight that is stuck on a bug and will
// not answer until a fix is deployed.
const cleanupWait = 20 * time.Second

// cleanup asks the flight to release (or cancel) everything of this order,
// retrying for up to cleanupWait. If that is not enough (no answer: an outage
// or a stuck flight) or the flight refuses (a non-retryable error: a bug or a
// deploy mismatch), the failure is not ignored: it is logged, the order is
// marked, and finishCleanup retries it before the order completes.
func (o *order) cleanup(ctx workflow.Context, name string) {
	err := o.runCleanup(ctx, name, workflow.ActivityOptions{
		StartToCloseTimeout:    5 * time.Second,
		ScheduleToCloseTimeout: cleanupWait,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 5 * time.Second},
	})
	if err == nil {
		return
	}
	if o.cleanupPending != cleanupCancelBooking {
		o.cleanupPending = name
	}
	o.cleanupRefused = isRefusal(err)
	msg := "flight refused the cleanup; seats may still be held or booked, will retry"
	if !o.cleanupRefused {
		msg = "flight did not answer the cleanup in time (outage or stuck flight); seats may still be held or booked, will keep retrying"
	}
	workflow.GetLogger(ctx).Error(msg, "orderId", o.in.OrderID, "flightId", o.in.Flight.ID, "activity", name, "error", err)
	o.markPending(ctx, CleanupPendingKey, true)
}

// isRefusal: the flight answered no (non-retryable). Anything else (a
// timeout, or the last of several "no answer" errors when time ran out) means
// the flight did not answer.
func isRefusal(err error) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.NonRetryable()
}

func (o *order) runCleanup(ctx workflow.Context, name string, opts workflow.ActivityOptions) error {
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	actx := workflow.WithActivityOptions(dctx, opts)
	req := domain.ReleaseSeatsRequest{FlightID: o.in.Flight.ID, OrderID: o.in.OrderID}
	if name == cleanupCancelBooking {
		return workflow.ExecuteActivity(actx, a.CancelBooking, req).Get(actx, nil)
	}
	return workflow.ExecuteActivity(actx, a.ReleaseSeats, req).Get(actx, nil)
}

func (o *order) markPending(ctx workflow.Context, key temporal.SearchAttributeKeyBool, pending bool) {
	if err := workflow.UpsertTypedSearchAttributes(ctx, key.ValueSet(pending)); err != nil {
		workflow.GetLogger(ctx).Error("could not mark the order", "orderId", o.in.OrderID, "attribute", key.GetName(), "error", err)
	}
}

// retryUntilDone retries work that did not get done while the order was
// ending, until it is done. Each try retries an unanswered call for as long as
// it takes (foreverOptions, no history growth); a refusal ends a try, and the
// next one waits (cleanupRetryFirst, doubling up to cleanupRetryMax). It
// stops early, without the work done, if ctx is cancelled.
func (o *order) retryUntilDone(ctx workflow.Context, what string, refused bool, try func(workflow.ActivityOptions) error) {
	delay := cleanupRetryFirst
	for ctx.Err() == nil {
		if refused {
			_ = workflow.Sleep(ctx, delay)
			delay = min(2*delay, cleanupRetryMax)
			if ctx.Err() != nil {
				return
			}
		}
		err := try(foreverOptions(5 * time.Second))
		if err == nil {
			workflow.GetLogger(ctx).Info(what+" done after earlier failures", "orderId", o.in.OrderID)
			return
		}
		if ctx.Err() != nil {
			return
		}
		// Normally a refusal (foreverOptions retries silence without limit);
		// whatever it is, the next try follows the same rule.
		refused = isRefusal(err)
		workflow.GetLogger(ctx).Error(what+" still not done", "orderId", o.in.OrderID,
			"flightId", o.in.Flight.ID, "refused", refused, "error", err)
	}
}

// finishRefund runs after the order has ended (before finishCleanup: money
// first): it retries an unconfirmed refund until the provider confirms it, or
// until an operator settles it by hand (SettleRefund), which cancels the
// retries.
func (o *order) finishRefund(ctx workflow.Context) {
	if !o.refundPending {
		return
	}
	rctx, stop := workflow.WithCancel(ctx)
	done := false
	workflow.Go(rctx, func(gctx workflow.Context) {
		o.retryUntilDone(gctx, "refund", o.refundRefused, func(opts workflow.ActivityOptions) error { return o.runRefund(gctx, opts) })
		done = true
	})
	_ = workflow.Await(ctx, func() bool { return done || o.refundSettled != nil })
	stop()
	_ = workflow.Await(ctx, func() bool { return done }) // let the retry loop see the cancel and end
	o.refundPending = false
	o.markPending(ctx, RefundPendingKey, false)
}

// Retry delays after the flight refused a cleanup: from 5 minutes, doubling,
// up to an hour, so an order stuck for days adds little history. (A flight
// that does not answer is retried inside one activity, which adds none.)
const (
	cleanupRetryFirst = 5 * time.Minute
	cleanupRetryMax   = time.Hour
)

// finishCleanup runs after the order has ended: it retries a failed cleanup
// until the flight does it (when the outage ends, or once a fix is deployed).
// Each try retries a flight that does not answer for as long as it takes
// (foreverOptions); only a refusal ends a try, and the next one waits. Held
// seats are also freed by the flight's backup expiry, once the flight runs;
// booked seats have none, so this is what frees them.
func (o *order) finishCleanup(ctx workflow.Context) {
	if o.cleanupPending == "" {
		return
	}
	for o.cleanupPending != "" {
		name := o.cleanupPending
		o.retryUntilDone(ctx, "flight cleanup "+name, o.cleanupRefused, func(opts workflow.ActivityOptions) error {
			return o.runCleanup(ctx, name, opts)
		})
		if o.cleanupPending == name {
			o.cleanupPending = ""
		}
	}
	o.markPending(ctx, CleanupPendingKey, false)
}

// cancelEverything removes holds AND any booking of this order, then expires it.
func (o *order) cancelEverything(ctx workflow.Context, msg string) {
	if len(o.legs) > 0 || o.holdUncertain {
		o.cancelBookingActivity(ctx)
	}
	o.seatsBooked = false
	o.status = domain.StatusExpired
	o.message = msg
}

// confirmSeats books the order's seats. The flight books exactly what it holds
// for the order at the order's generation, and the order keeps the flight's
// answer: the charge is for what was booked.
func (o *order) confirmSeats(ctx workflow.Context) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: o.in.Payment.ConfirmSeatsTimeout,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 500 * time.Millisecond},
	})
	var res domain.OrderHolds
	if err := workflow.ExecuteActivity(actx, a.ConfirmSeats, domain.ConfirmSeatsRequest{
		FlightID: o.in.Flight.ID, OrderID: o.in.OrderID, ExpectedGeneration: o.gen,
	}).Get(actx, &res); err != nil {
		return err
	}
	o.adopt(res)
	return nil
}

func (o *order) charge(ctx workflow.Context, giveUpAfter time.Duration) error {
	// Every attempt sends the same idempotency key, so retrying can never
	// charge twice: if an earlier attempt went through and only its reply was
	// lost, the provider returns that charge. So an unanswered charge is
	// retried (up to ChargeGiveUpAfter) rather than given up on.
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    o.in.Payment.ChargeTimeout,
		ScheduleToCloseTimeout: giveUpAfter,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 30 * time.Second},
	})
	fut := workflow.ExecuteActivity(actx, a.ChargePayment, o.chargeRequest())

	// If the provider is slow, tell the user what is going on instead of an
	// endless spinner.
	noticeCtx, cancelNotice := workflow.WithCancel(ctx)
	defer cancelNotice()
	workflow.Go(noticeCtx, func(gctx workflow.Context) {
		if workflow.Sleep(gctx, slowChargeAfter(o.in.Payment)) == nil {
			o.message = o.slowChargeMessage()
			o.notify()
		}
	})

	var res domain.ChargeResult
	if err := fut.Get(actx, &res); err != nil {
		return err
	}
	o.chargeID = res.ChargeID
	o.message = ""
	return nil
}

// slowChargeAfter is when a running charge counts as slow: three attempt
// timeouts (15 s by default), i.e. the provider has already missed answering
// at least twice.
func slowChargeAfter(p config.PaymentPolicy) time.Duration { return 3 * p.ChargeTimeout }

const (
	msgChargeSlowBooked = "The payment provider is slow to answer. Your seats are booked and we are still trying; " +
		"you don't need to do anything."
	msgChargeSlow = "The payment provider is slow to answer. We are still trying; you don't need to do anything."
)

// slowChargeMessage: only claim the seats are booked when they are (in
// charge-first mode the charge runs before the seats are booked).
func (o *order) slowChargeMessage() string {
	if o.seatsBooked {
		return msgChargeSlowBooked
	}
	return msgChargeSlow
}

func (o *order) chargeRequest() domain.ChargeRequest {
	return domain.ChargeRequest{OrderID: o.in.OrderID, AmountCents: o.total(), IdempotencyKey: "charge-" + o.in.OrderID}
}

func (o *order) sendConfirmation(ctx workflow.Context) {
	actx := workflow.WithActivityOptions(ctx, foreverOptions(10*time.Second))
	err := workflow.ExecuteActivity(actx, a.SendConfirmation, domain.ConfirmationRequest{
		OrderID: o.in.OrderID, FlightID: o.in.Flight.ID, Seats: o.seats(), ChargeID: o.chargeID,
	}).Get(actx, nil)
	if err != nil {
		// Not reached today (retried without limit on a context that is never
		// cancelled). Kept so a future non-retryable error is logged, not
		// silently dropped: the booking stands either way.
		workflow.GetLogger(ctx).Error("confirmation could not be sent", "orderId", o.in.OrderID, "error", err)
	}
}

// foreverOptions: retry until it succeeds (cleanup steps that must happen).
func foreverOptions(timeout time.Duration) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: timeout,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 30 * time.Second},
	}
}

// ---------- small helpers ----------

// lock serializes everything that talks to the flight or ends the order: the
// update handlers, the hold expiry and an operator cancel, so none of them can
// act while another is half-way through. (onPaymentDone does not need it: it
// only runs while PAYING, when no handler talks to the flight.) It waits on a
// disconnected context: on a cancelled ctx, Await would return at once and two
// of them could hold the "lock" together.
func (o *order) lock(ctx workflow.Context) {
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	_ = workflow.Await(dctx, func() bool { return !o.busy })
	o.busy = true
}

func (o *order) unlock() { o.busy = false }

func (o *order) notify() { o.wake.SendAsync(true) }

func (o *order) seats() []string {
	if len(o.legs) == 0 {
		return nil
	}
	return o.legs[0].Seats
}

func (o *order) total() int64 { return int64(len(o.seats())) * o.in.Flight.PriceCents }

// ---------- What the user sees, and its revision ----------

// startPublisher gives every change of the visible state a new revision. The
// state changes in many places (handlers, the main loop, the payment
// goroutine); rather than bump a counter at each, one coroutine waits for the
// view to differ from the last published one. Temporal re-checks Await
// conditions whenever any coroutine yields, so the revision is up to date
// before a workflow task ends, and so before any query is answered. It runs
// on a disconnected context so it keeps working during an operator cancel.
// It adds no commands: replay of existing histories is unaffected.
func (o *order) startPublisher(ctx workflow.Context) {
	o.publish()
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	workflow.Go(dctx, func(gctx workflow.Context) {
		for {
			_ = workflow.Await(gctx, func() bool { return !reflect.DeepEqual(o.snapshot(), o.published) })
			o.publish()
		}
	})
}

// publish moves the revision on if the visible state changed since the last one.
func (o *order) publish() {
	v := o.snapshot()
	if o.rev > 0 && reflect.DeepEqual(v, o.published) {
		return
	}
	o.rev++
	o.published = v
}

// view is the answer to an update and the workflow's result. Handlers return
// right after changing the state, before the publisher runs, so it publishes
// first: an answer always carries the revision of the state it shows.
func (o *order) view() domain.OrderView {
	o.publish()
	v := o.snapshot()
	v.Revision = o.rev
	return v
}

// queryView answers the status query. Queries must not change workflow state,
// so it does not publish. It would only see an unpublished change if a query
// were answered mid-task; it then shows that change as the next revision.
func (o *order) queryView() domain.OrderView {
	v := o.snapshot()
	rev := o.rev
	if !reflect.DeepEqual(v, o.published) {
		rev++
	}
	v.Revision = rev
	return v
}

// snapshot is the visible state, without its revision.
func (o *order) snapshot() domain.OrderView {
	v := domain.OrderView{
		OrderID:    o.in.OrderID,
		FlightID:   o.in.Flight.ID,
		Status:     o.status,
		Legs:       o.legs,
		TotalCents: o.total(),
		Message:    o.message,
	}
	if o.cleanupPending != "" {
		// Every message about the cleanup says the seats "were released";
		// until the flight has done it, they will be.
		v.Message = strings.ReplaceAll(v.Message, "were released", "will be released")
	}
	if o.refundPending && o.refundSettled == nil {
		// Likewise "was/has been refunded", until the provider (or an operator
		// who made it by hand) confirms it.
		v.Message = strings.NewReplacer("was refunded", "will be refunded", "has been refunded", "will be refunded").Replace(v.Message)
	}
	if v.Legs == nil {
		v.Legs = []domain.Leg{}
	}
	if o.status == domain.StatusSeatsHeld || o.status == domain.StatusPaying {
		t := o.expiresAt
		v.ExpiresAt = &t
		if limit, ok := o.holdLimit(); ok {
			v.HoldLimitAt = &limit
		}
	}
	return v
}

// humanDuration writes 1h as "1 hour" and 90m as "90 minutes".
func humanDuration(d time.Duration) string {
	switch {
	case d == time.Hour:
		return "1 hour"
	case d%time.Hour == 0:
		return fmt.Sprintf("%d hours", d/time.Hour)
	default:
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
}

// Only these error types may carry their message to the user. Their messages
// are written by us (validators in the flight workflow); anything else, such as
// an infrastructure error, gets a generic message so no internals leak.
var userFacingErrors = map[string]bool{
	domain.ErrInvalidRequest:  true,
	domain.ErrSeatUnavailable: true,
	domain.ErrInvalidState:    true,
	domain.ErrHoldExpired:     true,
}

// userError turns an activity failure into a clean error for the API caller.
func userError(err error) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && userFacingErrors[appErr.Type()] {
		return temporal.NewApplicationError(appErr.Message(), appErr.Type())
	}
	return temporal.NewApplicationError("temporary problem, please try again", "Unavailable")
}
