// Package temporalx connects to Temporal with retries, so the server and the
// worker can start before Temporal is ready (e.g. in docker-compose).
package temporalx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"

	"flightbooking/internal/config"
)

// Dial connects to Temporal, retrying with backoff until ctx is done. Every
// payload the client (and a worker built on it) sends to Temporal is encrypted
// with the keys in cfg.EncryptionKeyFile; see codec.go.
func Dial(ctx context.Context, cfg config.Config, logger *slog.Logger) (client.Client, error) {
	keys, err := LoadKeyring(cfg.EncryptionKeyFile)
	if err != nil {
		return nil, fmt.Errorf("load Temporal encryption keys (create them with `make keys`): %w", err)
	}
	logger.Info("payload encryption enabled", "algorithm", "AES-256-GCM", "activeKeyId", keys.ActiveKeyID(),
		"failuresEncrypted", true, "plaintextAccepted", cfg.AllowPlaintextPayloads)
	if cfg.AllowPlaintextPayloads {
		logger.Warn("ALLOW_PLAINTEXT_PAYLOADS is on: unencrypted payloads are accepted (migration only)")
	}
	dc := NewDataConverter(keys, cfg.AllowPlaintextPayloads)

	tlsCfg, err := temporalTLS(cfg)
	if err != nil {
		return nil, err
	}
	if tlsCfg == nil {
		logger.Warn("Temporal connection is not encrypted (fine for the local dev server only)", "hostPort", cfg.TemporalHostPort)
	}

	wait := 500 * time.Millisecond
	for {
		c, err := client.DialContext(ctx, client.Options{
			HostPort:          cfg.TemporalHostPort,
			Namespace:         cfg.TemporalNamespace,
			Logger:            tlog.NewStructuredLogger(logger),
			DataConverter:     dc,
			FailureConverter:  NewFailureConverter(dc),
			ConnectionOptions: client.ConnectionOptions{TLS: tlsCfg},
		})
		if err == nil {
			return c, nil
		}
		logger.Warn("waiting for Temporal", "hostPort", cfg.TemporalHostPort, "error", err)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("connect to Temporal at %s: %w", cfg.TemporalHostPort, err)
		case <-time.After(wait):
		}
		if wait < 5*time.Second {
			wait *= 2
		}
	}
}

// temporalTLS builds the TLS settings for the Temporal connection: nil (plain,
// local dev only), TLS with system or custom roots, or mTLS with a client
// certificate.
func temporalTLS(cfg config.Config) (*tls.Config, error) {
	if !cfg.TemporalTLS && cfg.TemporalTLSCertFile == "" && cfg.TemporalTLSCAFile == "" {
		return nil, nil
	}
	t := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.TemporalTLSServerName}
	if cfg.TemporalTLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TemporalTLSCertFile, cfg.TemporalTLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load Temporal client certificate: %w", err)
		}
		t.Certificates = []tls.Certificate{cert}
	}
	if cfg.TemporalTLSCAFile != "" {
		pem, err := os.ReadFile(cfg.TemporalTLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read Temporal CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("Temporal CA file has no PEM certificates")
		}
		t.RootCAs = pool
	}
	return t, nil
}
