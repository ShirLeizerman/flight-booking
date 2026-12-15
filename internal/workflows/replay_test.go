package workflows

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"flightbooking/internal/temporalx"
)

// TestReplayRecordedHistories replays real order histories through the
// CURRENT workflow code. A replay error means a deploy would break orders that
// are still running (non-determinism). It is skipped unless pointed at
// exported histories, because those come from a live system:
//
//	temporal workflow show -w order-<id> -o json > histories/order-<id>.json
//	REPLAY_HISTORY_DIR=histories TEMPORAL_ENCRYPTION_KEY_FILE=.secrets/temporal-encryption.keys \
//	  go test ./internal/workflows -run TestReplayRecordedHistories -v
func TestReplayRecordedHistories(t *testing.T) {
	dir := os.Getenv("REPLAY_HISTORY_DIR")
	if dir == "" {
		t.Skip("set REPLAY_HISTORY_DIR to a folder of exported order and flight histories")
	}
	keys, err := temporalx.LoadKeyring(os.Getenv("TEMPORAL_ENCRYPTION_KEY_FILE"))
	if err != nil {
		t.Fatalf("encryption keys: %v", err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) == 0 {
		t.Fatalf("no histories in %s", dir)
	}
	// History written before encryption was turned on needs the same
	// migration setting as the worker that runs it.
	dc := temporalx.NewDataConverter(keys, os.Getenv("ALLOW_PLAINTEXT_PAYLOADS") == "true")
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		DataConverter:    dc,
		FailureConverter: temporalx.NewFailureConverter(dc), // as the worker uses
	})
	if err != nil {
		t.Fatal(err)
	}
	replayer.RegisterWorkflow(OrderWorkflow)
	replayer.RegisterWorkflow(FlightWorkflow)
	failed := 0
	for _, f := range files {
		h, err := client.HistoryFromJSON(mustOpen(t, f), client.HistoryJSONOptions{})
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		if err := replayer.ReplayWorkflowHistory(nil, h); err != nil {
			failed++
			t.Errorf("%s: %v", strings.TrimSuffix(filepath.Base(f), ".json"), err)
		}
	}
	t.Logf("replayed %d histories, %d failed", len(files), failed)
}

func mustOpen(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}
