package main

import (
	"context"
	"errors"
	"fmt"
	"os"
)

// A Sealer encrypts a session's long-term keys before they are written, and
// opens them when the session starts (devices.go). Each sealed copy is bound to
// its session, `<owner>/<address>` (sealAAD): opened under another session's
// name, it does not open. The operator chooses one with SEALER, or none.
type Sealer interface {
	Seal(ctx context.Context, plaintext, aad []byte) ([]byte, error)
	Open(ctx context.Context, sealed, aad []byte) ([]byte, error)
}

// The sealers SEALER names.
const (
	sealerKMS  = "kms"
	sealerFile = "file"
)

// SealerConfig is SEALER and what the sealer it names needs.
type SealerConfig struct {
	// "kms", "file", or "" for none.
	Kind string
	// kms: the key's resource name,
	// projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>.
	KMSKey string
	// file: the file holding a 32-byte key.
	KeyFile string
}

// sealerConfigFromEnv reads SEALER, SEALER_KMS_KEY and SEALER_KEY_FILE. A sealer
// named without what it needs stops the bridge at start, as any other
// misconfiguration does; a key the sealer cannot reach once running (the file
// gone, the KMS refusing) locks the sessions it seals instead.
func sealerConfigFromEnv() (SealerConfig, error) {
	cfg := SealerConfig{
		Kind:    os.Getenv("SEALER"),
		KMSKey:  os.Getenv("SEALER_KMS_KEY"),
		KeyFile: os.Getenv("SEALER_KEY_FILE"),
	}
	switch cfg.Kind {
	case "":
	case sealerKMS:
		if cfg.KMSKey == "" {
			return cfg, fmt.Errorf("SEALER=kms needs SEALER_KMS_KEY, the key's resource name")
		}
	case sealerFile:
		if cfg.KeyFile == "" {
			return cfg, fmt.Errorf("SEALER=file needs SEALER_KEY_FILE, a file holding a 32-byte key")
		}
	default:
		return cfg, fmt.Errorf("SEALER must be kms, file or unset (got %q)", cfg.Kind)
	}
	return cfg, nil
}

// newSealer is the sealer cfg names, nil for none. Neither kind reaches its key
// here: the file is read, and the KMS client made, when a key is sealed or
// opened, so a key that is not there yet locks sessions rather than the bridge.
func newSealer(cfg SealerConfig) Sealer {
	switch cfg.Kind {
	case sealerKMS:
		return newKMSSealer(cfg.KMSKey)
	case sealerFile:
		return &fileSealer{path: cfg.KeyFile}
	}
	return nil
}

// sealAAD is what a session's sealed keys are bound to: its owner and its
// number, `<owner>/<address>`. An address is digits, so the last slash splits.
func sealAAD(owner, address string) []byte {
	return []byte(owner + "/" + address)
}

// errKeysUnavailable is a session whose keys the bridge cannot open: it is
// locked, never connected, never logged out (devices.go).
var errKeysUnavailable = errors.New("keys unavailable")
