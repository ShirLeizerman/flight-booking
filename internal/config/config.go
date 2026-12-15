package config

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"flightbooking/internal/domain"
)

// TaskQueue is the one task queue used by every workflow and activity.
const TaskQueue = "flight-booking"

// Config is the full process configuration.
type Config struct {
	TemporalHostPort  string
	TemporalNamespace string
	// EncryptionKeyFile holds the AES keys that encrypt every Temporal payload
	// (one "keyID:base64key" per line, first = active). Never commit it.
	EncryptionKeyFile string
	// AllowPlaintextPayloads lets the codec accept payloads that are not
	// encrypted. Off by default: anyone who can reach the Temporal frontend
	// could otherwise inject unencrypted workflow input or update arguments.
	// Only for migrating history written before encryption was turned on.
	AllowPlaintextPayloads bool

	// Optional TLS (or mTLS) to Temporal. With none set the connection is
	// plain gRPC, which is only acceptable for the local dev server.
	TemporalTLS           bool   // TLS with the system roots (e.g. Temporal Cloud)
	TemporalTLSCertFile   string // client certificate for mTLS
	TemporalTLSKeyFile    string
	TemporalTLSCAFile     string // CA that signed the Temporal server's certificate
	TemporalTLSServerName string

	HTTPAddr       string
	AllowedOrigins []string
	StaticDir      string
	RateLimitRPS   float64
	RateLimitBurst int
	// OrderCreatePerMinute limits new orders per client: each order is a
	// workflow and can hold seats, so creating orders is the expensive call.
	OrderCreatePerMinute float64
	OrderCreateBurst     int
	// TrustedProxies are the reverse proxies whose X-Forwarded-For is believed
	// when finding the client IP. Empty: only the TCP peer address counts.
	TrustedProxies []netip.Prefix
	// TLS for the HTTP server itself. When set, HSTS is sent as well.
	TLSCertFile string
	TLSKeyFile  string
	// APISecretFile holds the server-side HMAC secret that derives order IDs,
	// order access tokens and Update IDs. REST server only; never commit it.
	APISecretFile string

	// HoldDuration is the order's countdown: it starts at the first seat hold.
	HoldDuration time.Duration
	// HoldRefreshOnChange makes every seat change restart the countdown, as
	// the spec asks (on by default). Off: one countdown per order, from the
	// first hold.
	HoldRefreshOnChange bool
	// MaxHoldDuration caps how long one order can keep seats in total when
	// HoldRefreshOnChange is on: otherwise adding and removing a seat every
	// 14 minutes would hold seats forever.
	MaxHoldDuration time.Duration
	// MaxPaymentCycles is how many times the user may click Pay on one order.
	// Each click is up to Payment.MaxAttempts automatic attempts.
	MaxPaymentCycles int
	Payment          PaymentPolicy

	// Simulation knobs (worker only).
	PaymentFailureRate float64       // 0.15 = 15% of PAYMENTS fail (all attempts of a Pay click)
	PaymentSlowShare   float64       // share of failing attempts that hang until the timeout instead of erroring
	PaymentLatency     time.Duration // fixed extra latency per attempt (chaos demo)
	ChargeFailureRate  float64

	// Worker concurrency limits (protect the worker under load).
	MaxConcurrentActivities    int
	MaxConcurrentWorkflowTasks int

	// FlightHistoryLimit forces ContinueAsNew on a flight workflow.
	FlightHistoryLimit int

	Flights []domain.Flight
}

// Load reads the configuration from environment variables, with defaults.
func Load() (Config, error) {
	p := DefaultPaymentPolicy()
	l := &loader{}
	cfg := Config{
		TemporalHostPort:       l.str("TEMPORAL_HOSTPORT", "localhost:7233"),
		TemporalNamespace:      l.str("TEMPORAL_NAMESPACE", "default"),
		EncryptionKeyFile:      l.str("TEMPORAL_ENCRYPTION_KEY_FILE", ".secrets/temporal-encryption.keys"),
		AllowPlaintextPayloads: l.bool("ALLOW_PLAINTEXT_PAYLOADS", false),
		TemporalTLS:            l.bool("TEMPORAL_TLS", false),
		TemporalTLSCertFile:    l.str("TEMPORAL_TLS_CERT_FILE", ""),
		TemporalTLSKeyFile:     l.str("TEMPORAL_TLS_KEY_FILE", ""),
		TemporalTLSCAFile:      l.str("TEMPORAL_TLS_CA_FILE", ""),
		TemporalTLSServerName:  l.str("TEMPORAL_TLS_SERVER_NAME", ""),
		// Loopback by default: a development server is not reachable from the
		// network. In a container, set HTTP_ADDR=:8080 behind a TLS proxy.
		HTTPAddr:             l.str("HTTP_ADDR", "127.0.0.1:8080"),
		AllowedOrigins:       l.list("ALLOWED_ORIGINS", "http://localhost:5173"),
		StaticDir:            l.str("STATIC_DIR", ""),
		RateLimitRPS:         l.float("RATE_LIMIT_RPS", 10),
		RateLimitBurst:       l.int("RATE_LIMIT_BURST", 30),
		OrderCreatePerMinute: l.float("ORDER_CREATE_PER_MINUTE", 6),
		OrderCreateBurst:     l.int("ORDER_CREATE_BURST", 3),
		TrustedProxies:       l.prefixes("TRUSTED_PROXIES"),
		TLSCertFile:          l.str("TLS_CERT_FILE", ""),
		TLSKeyFile:           l.str("TLS_KEY_FILE", ""),
		APISecretFile:        l.str("API_SECRET_FILE", ".secrets/api-hmac.key"),
		HoldDuration:         l.dur("HOLD_DURATION", 15*time.Minute),
		HoldRefreshOnChange:  l.bool("HOLD_REFRESH_ON_CHANGE", true),
		MaxHoldDuration:      l.dur("MAX_HOLD_DURATION", time.Hour),
		MaxPaymentCycles:     l.int("MAX_PAYMENT_CYCLES", 3),
		Payment: PaymentPolicy{
			MaxAttempts:         l.int("PAYMENT_MAX_ATTEMPTS", p.MaxAttempts),
			AttemptTimeout:      l.dur("PAYMENT_ATTEMPT_TIMEOUT", p.AttemptTimeout),
			InitialInterval:     l.dur("PAYMENT_RETRY_INITIAL_INTERVAL", p.InitialInterval),
			BackoffCoefficient:  l.float("PAYMENT_RETRY_BACKOFF", p.BackoffCoefficient),
			MaxInterval:         l.dur("PAYMENT_RETRY_MAX_INTERVAL", p.MaxInterval),
			HeartbeatTimeout:    l.dur("PAYMENT_HEARTBEAT_TIMEOUT", p.HeartbeatTimeout),
			ConfirmBeforeCharge: l.bool("PAYMENT_CONFIRM_BEFORE_CHARGE", p.ConfirmBeforeCharge),
			ConfirmSeatsTimeout: l.dur("CONFIRM_SEATS_TIMEOUT", p.ConfirmSeatsTimeout),
			ChargeTimeout:       l.dur("CHARGE_TIMEOUT", p.ChargeTimeout),
			ChargeGiveUpAfter:   l.dur("PAYMENT_CHARGE_GIVE_UP_AFTER", p.ChargeGiveUpAfter),
			SchedulingBuffer:    l.dur("SCHEDULING_BUFFER", p.SchedulingBuffer),
			WorkflowTaskTimeout: l.dur("WORKFLOW_TASK_TIMEOUT", p.WorkflowTaskTimeout),
			WorkerRestartTime:   l.dur("WORKER_RESTART_TIME", p.WorkerRestartTime),
			ReplayAllowance:     l.dur("REPLAY_ALLOWANCE", p.ReplayAllowance),
		},
		PaymentFailureRate:         l.float("PAYMENT_FAILURE_RATE", 0.15),
		PaymentSlowShare:           l.float("PAYMENT_SLOW_SHARE", 0.1),
		PaymentLatency:             l.dur("PAYMENT_LATENCY", 0),
		ChargeFailureRate:          l.float("CHARGE_FAILURE_RATE", 0),
		MaxConcurrentActivities:    l.int("WORKER_MAX_CONCURRENT_ACTIVITIES", 200),
		MaxConcurrentWorkflowTasks: l.int("WORKER_MAX_CONCURRENT_WORKFLOW_TASKS", 100),
		FlightHistoryLimit:         l.int("FLIGHT_HISTORY_LIMIT", 5000),
		Flights:                    domain.SeedFlights(),
	}
	if l.err != nil {
		return Config{}, l.err
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	switch {
	case c.HoldDuration <= 0:
		return errors.New("HOLD_DURATION must be positive")
	case c.MaxHoldDuration < c.HoldDuration:
		return errors.New("MAX_HOLD_DURATION must be at least HOLD_DURATION")
	case c.MaxPaymentCycles < 1:
		return errors.New("MAX_PAYMENT_CYCLES must be at least 1")
	case (c.TLSCertFile == "") != (c.TLSKeyFile == ""):
		return errors.New("TLS_CERT_FILE and TLS_KEY_FILE must be set together")
	case (c.TemporalTLSCertFile == "") != (c.TemporalTLSKeyFile == ""):
		return errors.New("TEMPORAL_TLS_CERT_FILE and TEMPORAL_TLS_KEY_FILE must be set together")
	case c.Payment.MaxAttempts < 1:
		return errors.New("PAYMENT_MAX_ATTEMPTS must be at least 1")
	case c.Payment.AttemptTimeout <= 0:
		return errors.New("PAYMENT_ATTEMPT_TIMEOUT must be positive")
	case c.Payment.ChargeGiveUpAfter < c.Payment.ChargeTimeout:
		return errors.New("PAYMENT_CHARGE_GIVE_UP_AFTER must be at least CHARGE_TIMEOUT")
	case c.Payment.HeartbeatTimeout < 0 || c.Payment.HeartbeatTimeout >= c.Payment.AttemptTimeout:
		return errors.New("PAYMENT_HEARTBEAT_TIMEOUT must be between 0 and PAYMENT_ATTEMPT_TIMEOUT")
	case c.Payment.BackoffCoefficient < 1:
		return errors.New("PAYMENT_RETRY_BACKOFF must be >= 1")
	case c.PaymentFailureRate < 0 || c.PaymentFailureRate > 1:
		return errors.New("PAYMENT_FAILURE_RATE must be between 0 and 1")
	case c.PaymentSlowShare < 0 || c.PaymentSlowShare > 1:
		return errors.New("PAYMENT_SLOW_SHARE must be between 0 and 1")
	case c.ChargeFailureRate < 0 || c.ChargeFailureRate > 1:
		return errors.New("CHARGE_FAILURE_RATE must be between 0 and 1")
	// A limit of 0 would silently turn rate limiting off, and a burst of 0
	// would refuse every request; neither is a sensible production setting.
	case c.RateLimitRPS <= 0 || c.RateLimitBurst < 1:
		return errors.New("RATE_LIMIT_RPS must be positive and RATE_LIMIT_BURST at least 1")
	case c.OrderCreatePerMinute <= 0 || c.OrderCreateBurst < 1:
		return errors.New("ORDER_CREATE_PER_MINUTE must be positive and ORDER_CREATE_BURST at least 1")
	case c.MaxConcurrentActivities < 1 || c.MaxConcurrentWorkflowTasks < 1:
		return errors.New("WORKER_MAX_CONCURRENT_* must be at least 1")
	case c.FlightHistoryLimit < 100:
		return errors.New("FLIGHT_HISTORY_LIMIT must be at least 100")
	}
	for _, o := range c.AllowedOrigins {
		if o == "*" || !strings.Contains(o, "://") {
			return fmt.Errorf("ALLOWED_ORIGINS: %q is not an origin like https://app.example.com", o)
		}
	}
	for _, p := range c.TrustedProxies {
		if p.Bits() == 0 {
			// Every address would be "our proxy", so any client could forge X-Forwarded-For.
			return fmt.Errorf("TRUSTED_PROXIES: %s trusts every address; list your proxies' own addresses", p)
		}
	}
	return nil
}

type loader struct{ err error }

func (l *loader) str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func (l *loader) parse(key string, fn func(string) error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return
	}
	if err := fn(v); err != nil && l.err == nil {
		l.err = fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
}

func (l *loader) int(key string, def int) int {
	out := def
	l.parse(key, func(v string) (err error) { out, err = strconv.Atoi(v); return })
	return out
}

func (l *loader) float(key string, def float64) float64 {
	out := def
	l.parse(key, func(v string) (err error) { out, err = strconv.ParseFloat(v, 64); return })
	return out
}

func (l *loader) bool(key string, def bool) bool {
	out := def
	l.parse(key, func(v string) (err error) { out, err = strconv.ParseBool(v); return })
	return out
}

// list reads a comma-separated list, trimming spaces and dropping empty items
// ("a, b," is ["a" "b"]).
func (l *loader) list(key, def string) []string {
	var out []string
	for _, item := range strings.Split(l.str(key, def), ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// prefixes reads a comma-separated list of CIDRs or single IPs.
func (l *loader) prefixes(key string) []netip.Prefix {
	var out []netip.Prefix
	l.parse(key, func(v string) error {
		for _, s := range strings.Split(v, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if !strings.Contains(s, "/") {
				addr, err := netip.ParseAddr(s)
				if err != nil {
					return err
				}
				out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
				continue
			}
			p, err := netip.ParsePrefix(s)
			if err != nil {
				return err
			}
			out = append(out, p.Masked())
		}
		return nil
	})
	return out
}

func (l *loader) dur(key string, def time.Duration) time.Duration {
	out := def
	l.parse(key, func(v string) (err error) { out, err = time.ParseDuration(v); return })
	return out
}
