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
