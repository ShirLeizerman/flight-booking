// Command worker runs the FlightWorkflow, the OrderWorkflow and all activities.
// It holds no state of its own: kill it at any time and Temporal resumes the
// work on the next worker that polls the task queue.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"flightbooking/internal/activities"
	"flightbooking/internal/config"
	"flightbooking/internal/temporalx"
	"flightbooking/internal/workflows"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("worker stopped", "error", err)
		os.Exit(1) // after run's deferred cleanup (closing the Temporal client)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	c, err := temporalx.Dial(ctx, cfg, logger)
	cancel()
	if err != nil {
		return fmt.Errorf("cannot connect to Temporal: %w", err)
	}
	defer c.Close()
	if err := checkSearchAttributes(c, cfg.TemporalNamespace); err != nil {
		return err
	}

	w := worker.New(c, config.TaskQueue, worker.Options{
		// Concurrency limits protect the worker (and the fake gateway) under load.
		MaxConcurrentActivityExecutionSize:     cfg.MaxConcurrentActivities,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.MaxConcurrentWorkflowTasks,
		// On SIGTERM, running activities get this long to finish (a charge
		// takes up to CHARGE_TIMEOUT) before they are cancelled and retried
		// elsewhere: a deploy does not turn in-flight payments into retries.
		WorkerStopTimeout: cfg.Payment.ChargeTimeout + 5*time.Second,
	})
	w.RegisterWorkflow(workflows.FlightWorkflow)
	w.RegisterWorkflow(workflows.OrderWorkflow)
	w.RegisterActivity(&activities.Activities{
		Client: c,
		Sim: activities.Simulation{
			FailureRate:       cfg.PaymentFailureRate,
			SlowShare:         cfg.PaymentSlowShare,
			Latency:           cfg.PaymentLatency,
			ChargeFailureRate: cfg.ChargeFailureRate,
		},
	})

	// Only the simulation settings are logged: hold and payment timing (hold
	// duration, refresh, grace, attempts) are read by the API server and frozen
	// into each order's input, so this process's copy of them is not used.
	logger.Info("worker started", "taskQueue", config.TaskQueue, "pid", os.Getpid(),
		"paymentFailureRate", cfg.PaymentFailureRate,
		"attemptFailureRate", config.AttemptFailureRate(cfg.PaymentFailureRate, cfg.Payment.MaxAttempts))
	return w.Run(worker.InterruptCh())
}

// checkSearchAttributes fails fast if the server lacks the search attributes
// orders set when a flight cleanup or a refund could not be done: without
// them, that order's workflow task would fail exactly when it most needs to
// be seen.
func checkSearchAttributes(c client.Client, namespace string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := c.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: namespace})
	if err != nil {
		return fmt.Errorf("cannot list Temporal search attributes: %w", err)
	}
	for _, key := range []temporal.SearchAttributeKeyBool{workflows.CleanupPendingKey, workflows.RefundPendingKey} {
		name := key.GetName()
		if resp.GetCustomAttributes()[name] != enumspb.INDEXED_VALUE_TYPE_BOOL {
			// `make temporal` registers it on a new dev database; start-dev
			// skips it on an existing one, which needs the command once.
			return fmt.Errorf("search attribute %s (Bool) is not registered in namespace %q; register it once with: "+
				"temporal operator search-attribute create --namespace %s --name %s --type Bool",
				name, namespace, namespace, name)
		}
	}
	return nil
}
