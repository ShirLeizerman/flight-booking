package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
	"flightbooking/internal/workflows"
)

// Backend is everything the HTTP layer needs. The HTTP layer holds no
// business logic and no state: it checks the order's access token, validates
// input and calls the backend. The backend trusts the IDs it is given.
type Backend interface {
	// CreateOrder starts the order (or finds the one this ID already names) and returns it.
	CreateOrder(ctx context.Context, orderID string, flight domain.Flight) (domain.OrderView, error)
	GetOrder(ctx context.Context, orderID string) (domain.OrderView, error)
	UpdateSeats(ctx context.Context, orderID, updateID string, req domain.UpdateSeatsRequest) (domain.OrderView, error)
	SubmitPayment(ctx context.Context, orderID, updateID string, req domain.SubmitPaymentRequest) (domain.OrderView, error)
	CancelOrder(ctx context.Context, orderID, updateID string) (domain.OrderView, error)
	GetSeats(ctx context.Context, flightID, viewerOrderID string) (domain.FlightSeatsView, error)
	Ready(ctx context.Context) error
}

// ErrNotFound means the order (workflow) does not exist.
var ErrNotFound = errors.New("not found")

// TemporalBackend implements Backend on top of the Temporal client.
type TemporalBackend struct {
	Client client.Client
	Cfg    config.Config
}

// EnsureFlights starts one FlightWorkflow per seeded flight. Safe to call on
// every boot: a running flight workflow is reused, not replaced.
//
// A flight workflow that was CLOSED (cancelled or terminated by an operator)
// is never silently replaced: a fresh one would start with no holds and no
// bookings, and sell the seats of confirmed orders again. Startup fails
// instead, so an operator restores the flight's state on purpose.
func (b *TemporalBackend) EnsureFlights(ctx context.Context) error {
	for _, f := range b.Cfg.Flights {
		_, err := b.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                       domain.FlightWorkflowID(f.ID),
			TaskQueue:                config.TaskQueue,
			WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
			WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			WorkflowTaskTimeout:      b.Cfg.Payment.WorkflowTaskTimeout,
		}, workflows.FlightWorkflow, workflows.FlightInput{Flight: f, HistoryLimit: b.Cfg.FlightHistoryLimit})
		var closed *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &closed) {
			return fmt.Errorf("flight %s: its workflow was closed (cancelled or terminated), so its bookings are not "+
				"in a running workflow; refusing to start an empty one that would sell booked seats again", f.ID)
		}
		if err != nil {
			return fmt.Errorf("start flight %s: %w", f.ID, err)
		}
	}
	return nil
}

func (b *TemporalBackend) CreateOrder(ctx context.Context, orderID string, flight domain.Flight) (domain.OrderView, error) {
	_, err := b.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        domain.OrderWorkflowID(orderID),
		TaskQueue: config.TaskQueue,
		// The order ID is derived from the Idempotency-Key, so the same key twice
		// is the same order, never a second one.
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowTaskTimeout:      b.Cfg.Payment.WorkflowTaskTimeout,
		// Safety net only: an order ends within MaxHoldDuration + grace (plus
		// the confirmation e-mail's retries).
		WorkflowExecutionTimeout: 24 * time.Hour,
	}, workflows.OrderWorkflow, workflows.OrderInput{
		OrderID:             orderID,
		Flight:              flight,
		HoldDuration:        b.Cfg.HoldDuration,
		RefreshHoldOnChange: b.Cfg.HoldRefreshOnChange,
		MaxHoldDuration:     b.Cfg.MaxHoldDuration,
		MaxPaymentCycles:    b.Cfg.MaxPaymentCycles,
		Payment:             b.Cfg.Payment,
		Grace:               config.PaymentGrace(b.Cfg.Payment),
	})
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if err != nil && !errors.As(err, &started) {
		return domain.OrderView{}, err
	}
	// One read serves both purposes: the response, and (for a retry with the
	// same key) a check that it really is the same order.
	view, err := b.GetOrder(ctx, orderID)
	if err != nil {
		return domain.OrderView{}, err
	}
	if view.FlightID != flight.ID {
		return domain.OrderView{}, temporal.NewApplicationError("this idempotency key was already used for another order", domain.ErrInvalidState)
	}
	return view, nil
}

func (b *TemporalBackend) GetOrder(ctx context.Context, orderID string) (domain.OrderView, error) {
	var view domain.OrderView
	v, err := b.Client.QueryWorkflow(ctx, domain.OrderWorkflowID(orderID), "", workflows.QueryGetStatus)
	if err != nil {
		return view, mapNotFound(err)
	}
	return view, v.Get(&view)
}

func (b *TemporalBackend) UpdateSeats(ctx context.Context, orderID, updateID string, req domain.UpdateSeatsRequest) (domain.OrderView, error) {
	return b.update(ctx, orderID, updateID, workflows.UpdateSeats, req)
}

func (b *TemporalBackend) SubmitPayment(ctx context.Context, orderID, updateID string, req domain.SubmitPaymentRequest) (domain.OrderView, error) {
	return b.update(ctx, orderID, updateID, workflows.SubmitPayment, req)
}

// CancelOrder releases the order's seats and ends it (CANCELLED). Cancelling
// is idempotent: once the workflow has finished it no longer takes updates, so
// a repeated cancel of an already-cancelled order returns that order.
func (b *TemporalBackend) CancelOrder(ctx context.Context, orderID, updateID string) (domain.OrderView, error) {
	view, err := b.update(ctx, orderID, updateID, workflows.CancelOrder, nil)
	if err != nil {
		if v, qerr := b.GetOrder(ctx, orderID); qerr == nil && v.Status == domain.StatusCancelled {
			return v, nil
		}
	}
	return view, err
}

// updateArgs: an update with no argument (CancelOrder) is sent with none.
func updateArgs(arg any) []any {
	if arg == nil {
		return nil
	}
	return []any{arg}
}

func (b *TemporalBackend) update(ctx context.Context, orderID, updateID, name string, arg any) (domain.OrderView, error) {
	var view domain.OrderView
	h, err := b.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: domain.OrderWorkflowID(orderID),
		// Derived from the Idempotency-Key, the operation and the body (orderAuth.updateIDFor):
		// an identical retry is de-duplicated by Temporal.
		UpdateID:     updateID,
		UpdateName:   name,
		Args:         updateArgs(arg),
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		err = h.Get(ctx, &view)
	}
	if err == nil {
		return view, nil
	}
	var nf *serviceerror.NotFound
	if errors.As(err, &nf) {
		// Either the order never existed, or it finished and accepts no more changes.
		if _, qerr := b.GetOrder(ctx, orderID); qerr == nil {
			return view, temporal.NewApplicationError("this order is closed", domain.ErrInvalidState)
		}
		return view, ErrNotFound
	}
	return view, err
}

func (b *TemporalBackend) GetSeats(ctx context.Context, flightID, viewerOrderID string) (domain.FlightSeatsView, error) {
	var view domain.FlightSeatsView
	v, err := b.Client.QueryWorkflow(ctx, domain.FlightWorkflowID(flightID), "", workflows.QueryGetSeats, viewerOrderID)
	if err != nil {
		return view, mapNotFound(err)
	}
	return view, v.Get(&view)
}

func (b *TemporalBackend) Ready(ctx context.Context) error {
	_, err := b.Client.CheckHealth(ctx, &client.CheckHealthRequest{})
	return err
}

func mapNotFound(err error) error {
	var nf *serviceerror.NotFound
	if errors.As(err, &nf) {
		return ErrNotFound
	}
	return err
}
