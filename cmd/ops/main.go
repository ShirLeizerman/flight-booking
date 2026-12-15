// Command ops is the operators' tool. It talks to Temporal directly, with the
// same payload encryption as the worker, so it needs both Temporal access and
// the encryption key file: none of this is reachable through the REST API.
//
//	ops pending                                      orders whose refund or seat cleanup is not done yet
//	ops settle-refund -order ID -by NAME -reference REF   record a refund made by hand; the order stops retrying it
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"flightbooking/internal/config"
	"flightbooking/internal/domain"
	"flightbooking/internal/temporalx"
	"flightbooking/internal/workflows"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "ops:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: ops pending | ops settle-refund -order ID -by NAME -reference REF")
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := temporalx.Dial(ctx, cfg, logger)
	if err != nil {
		return fmt.Errorf("cannot connect to Temporal: %w", err)
	}
	defer c.Close()

	switch args[0] {
	case "pending":
		return pending(ctx, c, cfg.TemporalNamespace)
	case "settle-refund":
		return settleRefund(ctx, c, args[1:])
	}
	return fmt.Errorf("unknown command %q", args[0])
}

// pending lists the orders still retrying a refund or a seat cleanup.
func pending(ctx context.Context, c client.Client, namespace string) error {
	for _, key := range []string{workflows.RefundPendingKey.GetName(), workflows.CleanupPendingKey.GetName()} {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespace,
			Query:     key + " = true",
		})
		if err != nil {
			return fmt.Errorf("list %s: %w", key, err)
		}
		fmt.Printf("%s: %d\n", key, len(resp.GetExecutions()))
		for _, e := range resp.GetExecutions() {
			fmt.Printf("  %s  (started %s)\n", e.GetExecution().GetWorkflowId(), e.GetStartTime().AsTime().Format(time.RFC3339))
		}
	}
	return nil
}

// settleRefund tells an order that its pending refund was made by hand. The
// order refuses it unless a refund is pending, and records who and what.
func settleRefund(ctx context.Context, c client.Client, args []string) error {
	fs := flag.NewFlagSet("settle-refund", flag.ContinueOnError)
	orderID := fs.String("order", "", "order ID")
	by := fs.String("by", "", "your name (recorded in the order's history)")
	ref := fs.String("reference", "", "the provider's refund ID, or a ticket")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if _, err := uuid.Parse(*orderID); err != nil {
		return fmt.Errorf("-order must be an order ID: %w", err)
	}
	h, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: domain.OrderWorkflowID(strings.ToLower(*orderID)),
		// A fresh ID per run: a corrected retry after a refused one is a new
		// request. Settling twice is refused by the order itself (no refund is
		// pending any more).
		UpdateID:     "settle-refund/" + uuid.NewString(),
		UpdateName:   workflows.SettleRefund,
		Args:         []any{domain.SettleRefundRequest{By: *by, Reference: *ref}},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("settle refund: %w", err)
	}
	var view domain.OrderView
	if err := h.Get(ctx, &view); err != nil {
		return fmt.Errorf("settle refund: %w", err)
	}
	fmt.Printf("order %s: %s. %s\n", view.OrderID, view.Status, view.Message)
	return nil
}
