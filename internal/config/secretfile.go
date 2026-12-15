package config

import (
	"fmt"
	"os"
)

// ReadSecretFile reads a key file and refuses it, as ssh does, when other
// users could read or change it (any group or world permission bit): a key
// that others can read is no longer secret. Fix with chmod 600.
func ReadSecretFile(path string) ([]byte, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if perm := st.Mode().Perm(); perm&0o077 != 0 {
		return nil, fmt.Errorf("%s is accessible by other users (mode %04o); run: chmod 600 %s", path, perm, path)
	}
	return os.ReadFile(path)
}
