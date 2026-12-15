package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Like ssh: a key file that other users can read or write is refused.
func TestReadSecretFileRefusesSharedFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadSecretFile(path); err != nil || string(got) != "secret" {
		t.Fatalf("mode 600 must be accepted: %q, %v", got, err)
	}
	for _, mode := range []os.FileMode{0o640, 0o604, 0o660} {
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		_, err := ReadSecretFile(path)
		if err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Fatalf("mode %04o must be refused with a fix hint, got %v", mode, err)
		}
		if strings.Contains(err.Error(), "secret\n") {
			t.Fatal("the error must never echo the content")
		}
	}
}
