package config

import (
	"testing"
	"time"
)

func TestHeartbeatTimeoutDefaultAndLimits(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("defaults must load: %v", err)
	}
	if got := cfg.Payment.HeartbeatTimeout; got != 2*time.Second {
		t.Fatalf("default heartbeat timeout = %v, want 2s", got)
	}

	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"0", true},    // heartbeats off
		{"9s", true},   // still below the 10 s attempt timeout
		{"10s", false}, // an attempt could never time out on its heartbeat first
		{"30s", false},
		{"-1s", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("PAYMENT_HEARTBEAT_TIMEOUT", tc.value)
			_, err := Load()
			if tc.ok && err != nil {
				t.Fatalf("PAYMENT_HEARTBEAT_TIMEOUT=%s should load: %v", tc.value, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("PAYMENT_HEARTBEAT_TIMEOUT=%s should be refused", tc.value)
			}
		})
	}
}

func TestChargeGiveUpAfterDefaultAndLimits(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Payment.ChargeGiveUpAfter; got != time.Hour {
		t.Fatalf("default = %v, want 1h", got)
	}
	t.Setenv("PAYMENT_CHARGE_GIVE_UP_AFTER", "2s") // shorter than one 5 s charge attempt
	if _, err := Load(); err == nil {
		t.Fatal("a give-up limit below CHARGE_TIMEOUT must be refused")
	}
	t.Setenv("PAYMENT_CHARGE_GIVE_UP_AFTER", "10m")
	if _, err := Load(); err != nil {
		t.Fatalf("10m should load: %v", err)
	}
}

// After the seats are booked the order has no deadline, so the charge's
// give-up limit never shortens or lengthens the grace time.
func TestPaymentGraceIgnoresChargeGiveUpAfter(t *testing.T) {
	p := DefaultPaymentPolicy()
	base := PaymentGrace(p)
	p.ChargeGiveUpAfter = 24 * time.Hour
	if PaymentGrace(p) != base {
		t.Fatal("ChargeGiveUpAfter changed the grace time")
	}
}

// Settings that would silently switch a protection off, or break every
// request, are refused at startup.
func TestUnsafeSettingsAreRefused(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"RATE_LIMIT_RPS", "0"},           // would turn the API rate limit off
		{"RATE_LIMIT_BURST", "0"},         // would refuse every request (429)
		{"ORDER_CREATE_PER_MINUTE", "-1"}, // would turn the order limit off
		{"ORDER_CREATE_BURST", "0"},
		{"TRUSTED_PROXIES", "0.0.0.0/0"}, // every client could forge X-Forwarded-For
		{"TRUSTED_PROXIES", "::/0"},
		{"ALLOWED_ORIGINS", "*"},
		{"CHARGE_FAILURE_RATE", "1.5"},
		{"FLIGHT_HISTORY_LIMIT", "1"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := Load(); err == nil {
				t.Fatalf("%s=%s should be refused", tc.key, tc.value)
			}
		})
	}
}

func TestAllowedOriginsAreTrimmed(t *testing.T) {
	t.Setenv("ALLOWED_ORIGINS", "https://a.example, https://b.example ,")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.AllowedOrigins) != 2 || cfg.AllowedOrigins[1] != "https://b.example" {
		t.Fatalf("origins = %q", cfg.AllowedOrigins)
	}
}

func TestPlaintextPayloadsAreOffByDefault(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AllowPlaintextPayloads {
		t.Fatal("unencrypted payloads must be refused unless explicitly allowed")
	}
}

// The spec's "timer refreshes on seat changes" is the default, with the
// anti-hoarding cap.
func TestSeatChangesRefreshTheHoldByDefault(t *testing.T) {
	t.Setenv("HOLD_REFRESH_ON_CHANGE", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.HoldRefreshOnChange || cfg.MaxHoldDuration != time.Hour {
		t.Fatalf("refresh=%v cap=%v, want refresh on, capped at 1h", cfg.HoldRefreshOnChange, cfg.MaxHoldDuration)
	}
}
