package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/kms/apiv1/kmspb"
	"github.com/googleapis/gax-go/v2"
)

// writeKey writes a fresh 32-byte key to a file in dir, as SEALER_KEY_FILE names one.
func writeKey(t *testing.T, dir, name string) string {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, key, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A key written the ways operators make one (`openssl rand 32`, `-hex 32`,
// `-base64 32`, a Kubernetes secret mounted as a file) is the same key: a copy
// sealed under one spelling opens under another. Anything that is not 32 bytes
// is refused rather than stretched or cut into a key.
func TestAKeyFileIsReadRawHexOrBase64(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	spellings := map[string][]byte{
		"raw":    key,
		"hex":    []byte(hex.EncodeToString(key) + "\n"),
		"base64": []byte(base64.StdEncoding.EncodeToString(key) + "\n"),
	}
	aad := sealAAD("org", "5491100000000")
	sealed, err := (&fileSealer{path: writeKeyBytes(t, dir, "raw", spellings["raw"])}).Seal(context.Background(), []byte("keys"), aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for name, content := range spellings {
		opened, err := (&fileSealer{path: writeKeyBytes(t, dir, name, content)}).Open(context.Background(), sealed, aad)
		if err != nil || string(opened) != "keys" {
			t.Errorf("%s: %q %v", name, opened, err)
		}
	}
	for name, content := range map[string][]byte{
		"short":   key[:16],
		"long":    append(append([]byte{}, key...), key...),
		"hex/16":  []byte(hex.EncodeToString(key[:16]) + "\n"), // `openssl rand -hex 16`
		"garbage": []byte("not a key at all"),
	} {
		if _, err := (&fileSealer{path: writeKeyBytes(t, dir, name, content)}).Seal(context.Background(), []byte("keys"), aad); err == nil {
			t.Errorf("%s: a key file of no 32-byte key was used", name)
		}
	}
}

func writeKeyBytes(t *testing.T, dir, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(dir, filepath.Base(name)+".key")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A sealed copy is bound to its session: moved onto another owner's session of
// the same number, or another number's, it does not open, so a row copied
// between sessions cannot hand one tenant's device keys to another. Each seal
// draws its own nonce, so two seals of the same keys differ.
func TestASealedCopyOpensOnlyForItsSession(t *testing.T) {
	ctx := context.Background()
	for name, sealer := range map[string]Sealer{
		"file": &fileSealer{path: writeKey(t, t.TempDir(), "a")},
		"kms":  fakeKMSSealer(newFakeKMS()),
	} {
		t.Run(name, func(t *testing.T) {
			own := sealAAD("acme", "5491100000000")
			sealed, err := sealer.Seal(ctx, []byte("keys"), own)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if opened, err := sealer.Open(ctx, sealed, own); err != nil || string(opened) != "keys" {
				t.Fatalf("its own session: %q %v", opened, err)
			}
			for _, other := range [][]byte{sealAAD("other", "5491100000000"), sealAAD("acme", "5491100000001")} {
				if _, err := sealer.Open(ctx, sealed, other); err == nil {
					t.Errorf("the copy opened under %s", other)
				}
			}
			again, _ := sealer.Seal(ctx, []byte("keys"), own)
			if bytes.Equal(again, sealed) {
				t.Error("two seals of the same keys are the same bytes")
			}
		})
	}
}

// A file sealed under one key does not open under another, nor with the file
// gone: the two ways a session's keys go missing on a disk.
func TestAFileSealerOpensOnlyUnderItsKey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	aad := sealAAD("org", "5491100000000")
	sealed, err := (&fileSealer{path: writeKey(t, dir, "a")}).Seal(ctx, []byte("keys"), aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := (&fileSealer{path: writeKey(t, dir, "b")}).Open(ctx, sealed, aad); err == nil {
		t.Error("opened under another key")
	}
	if _, err := (&fileSealer{path: filepath.Join(dir, "missing")}).Open(ctx, sealed, aad); err == nil {
		t.Error("opened with the key file missing")
	}
}

// fakeKMS answers Encrypt and Decrypt as Cloud KMS does, with a key of its own
// and the request's additional authenticated data, and checks the checksums the
// sealer sends. refuse makes it answer as a KMS that will not use the key.
type fakeKMS struct {
	aead   cipher.AEAD
	refuse atomic.Bool
	// unverified answers an encrypt as if the plaintext's checksum did not match.
	unverified atomic.Bool

	mu    sync.Mutex
	names []string
}

func newFakeKMS() *fakeKMS {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	block, _ := aes.NewCipher(key)
	aead, _ := cipher.NewGCM(block)
	return &fakeKMS{aead: aead}
}

func fakeKMSSealer(api *fakeKMS) *kmsSealer {
	s := newKMSSealer("projects/p/locations/l/keyRings/r/cryptoKeys/k")
	s.dial = func(context.Context) (kmsAPI, error) { return api, nil }
	return s
}

func (f *fakeKMS) Encrypt(_ context.Context, req *kmspb.EncryptRequest, _ ...gax.CallOption) (*kmspb.EncryptResponse, error) {
	f.mu.Lock()
	f.names = append(f.names, req.GetName())
	f.mu.Unlock()
	if f.refuse.Load() {
		return nil, errors.New("rpc error: code = PermissionDenied desc = Permission 'cloudkms.cryptoKeyVersions.useToEncrypt' denied")
	}
	verified := req.GetPlaintextCrc32C().GetValue() == crc32c(req.GetPlaintext()).GetValue() && !f.unverified.Load()
	nonce := make([]byte, f.aead.NonceSize())
	_, _ = rand.Read(nonce)
	ciphertext := f.aead.Seal(nonce, nonce, req.GetPlaintext(), req.GetAdditionalAuthenticatedData())
	return &kmspb.EncryptResponse{
		Name:                    req.GetName(),
		Ciphertext:              ciphertext,
		CiphertextCrc32C:        crc32c(ciphertext),
		VerifiedPlaintextCrc32C: verified,
		VerifiedAdditionalAuthenticatedDataCrc32C: req.GetAdditionalAuthenticatedDataCrc32C().GetValue() ==
			crc32c(req.GetAdditionalAuthenticatedData()).GetValue(),
	}, nil
}

func (f *fakeKMS) Decrypt(_ context.Context, req *kmspb.DecryptRequest, _ ...gax.CallOption) (*kmspb.DecryptResponse, error) {
	if f.refuse.Load() {
		return nil, errors.New("rpc error: code = PermissionDenied desc = Permission 'cloudkms.cryptoKeyVersions.useToDecrypt' denied")
	}
	sealed := req.GetCiphertext()
	if len(sealed) < f.aead.NonceSize() {
		return nil, errors.New("rpc error: code = InvalidArgument")
	}
	plaintext, err := f.aead.Open(nil, sealed[:f.aead.NonceSize()], sealed[f.aead.NonceSize():], req.GetAdditionalAuthenticatedData())
	if err != nil {
		return nil, errors.New("rpc error: code = InvalidArgument desc = Decryption failed")
	}
	return &kmspb.DecryptResponse{Plaintext: plaintext, PlaintextCrc32C: crc32c(plaintext)}, nil
}

// A copy KMS says it did not verify is refused at sealing: kept, it would be
// found unopenable only at the session's next start, with the keys gone from
// memory. Every call names the configured key.
func TestTheKMSSealerRefusesACopyKMSDidNotVerify(t *testing.T) {
	api := newFakeKMS()
	sealer := fakeKMSSealer(api)
	api.unverified.Store(true)
	if _, err := sealer.Seal(context.Background(), []byte("keys"), sealAAD("org", "1")); err == nil {
		t.Error("an unverified copy was kept")
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.names) != 1 || api.names[0] != "projects/p/locations/l/keyRings/r/cryptoKeys/k" {
		t.Errorf("KMS was called for %v", api.names)
	}
}

// SEALER names a sealer and what it needs: one named without it, or one the
// bridge does not have, stops the bridge at start rather than run unsealed.
func TestSealerConfig(t *testing.T) {
	for _, tc := range []struct {
		env  map[string]string
		ok   bool
		kind string
	}{
		{map[string]string{}, true, ""},
		{map[string]string{"SEALER": "file", "SEALER_KEY_FILE": "/k"}, true, sealerFile},
		{map[string]string{"SEALER": "kms", "SEALER_KMS_KEY": "projects/p/locations/l/keyRings/r/cryptoKeys/k"}, true, sealerKMS},
		{map[string]string{"SEALER": "file"}, false, ""},
		{map[string]string{"SEALER": "kms"}, false, ""},
		{map[string]string{"SEALER": "vault"}, false, ""},
	} {
		for _, name := range []string{"SEALER", "SEALER_KEY_FILE", "SEALER_KMS_KEY"} {
			t.Setenv(name, tc.env[name])
		}
		cfg, err := sealerConfigFromEnv()
		if (err == nil) != tc.ok || (tc.ok && cfg.Kind != tc.kind) {
			t.Errorf("%v: %+v %v", tc.env, cfg, err)
		}
		if tc.ok && (newSealer(cfg) == nil) != (tc.kind == "") {
			t.Errorf("%v: sealer %v", tc.env, newSealer(cfg))
		}
	}
}
