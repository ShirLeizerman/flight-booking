// Command server runs the REST API. It is stateless: every request goes to
// Temporal, so it can be restarted or scaled out freely.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"flightbooking/internal/api"
	"flightbooking/internal/config"
	"flightbooking/internal/temporalx"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	secret, err := api.LoadAPISecret(cfg.APISecretFile)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dialCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	c, err := temporalx.Dial(dialCtx, cfg, logger)
	cancel()
	if err != nil {
		return err
	}
	defer c.Close()

	backend := &api.TemporalBackend{Client: c, Cfg: cfg}
	startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = backend.EnsureFlights(startCtx)
	cancel()
	if err != nil {
		return err
	}
	logger.Info("flight workflows running", "count", len(cfg.Flights))

	apiServer, err := api.NewServer(backend, cfg, secret, logger)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
	}
	useTLS := cfg.TLSCertFile != ""
	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", cfg.HTTPAddr, "tls", useTLS, "holdDuration", cfg.HoldDuration,
			"holdRefreshOnChange", cfg.HoldRefreshOnChange, "maxHoldDuration", cfg.MaxHoldDuration, "maxPaymentCycles", cfg.MaxPaymentCycles,
			"paymentGrace", config.PaymentGrace(cfg.Payment))
		if !useTLS {
			logger.Warn("serving plain HTTP: put a TLS-terminating proxy in front, or set TLS_CERT_FILE/TLS_KEY_FILE")
			errCh <- srv.ListenAndServe()
			return
		}
		errCh <- srv.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile)
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		stop() // a second Ctrl-C / SIGTERM now kills the process at once
		logger.Info("shutting down: finishing in-flight requests", "timeout", api.ShutdownTimeout)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), api.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			// Some requests were cut off. Their workflows keep running in
			// Temporal, and clients retry with the same Idempotency-Key.
			logger.Warn("shutdown timed out; remaining connections closed", "error", err)
		}
	}
	return nil
}
