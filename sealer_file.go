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
	"fmt"
	"os"
)

// fileSealer seals with AES-256-GCM under a key kept in a file (SEALER=file).
// The file is read at every seal and open, so one that goes missing locks the
// sessions it seals, and one put back unlocks them at the next try.
type fileSealer struct {
	path string
}

// fileKeySize is the key's size: AES-256.
const fileKeySize = 32

// readKeyFile reads a 32-byte key: the bytes themselves, or written as 64 hex
// digits (`openssl rand -hex 32`) or in base64 (`openssl rand -base64 32`),
// whitespace around it aside.
func readKeyFile(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read SEALER_KEY_FILE: %w", err)
	}
	if len(raw) == fileKeySize {
		return raw, nil
	}
	text := string(bytes.TrimSpace(raw))
	if key, err := hex.DecodeString(text); err == nil && len(key) == fileKeySize {
		return key, nil
	}
	if key, err := base64.StdEncoding.DecodeString(text); err == nil && len(key) == fileKeySize {
		return key, nil
	}
	return nil, fmt.Errorf("SEALER_KEY_FILE %s holds no 32-byte key (raw, hex or base64)", path)
}

func (s *fileSealer) aead() (cipher.AEAD, error) {
	key, err := readKeyFile(s.path)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Seal answers the nonce followed by the ciphertext and its tag.
func (s *fileSealer) Seal(_ context.Context, plaintext, aad []byte) ([]byte, error) {
	aead, err := s.aead()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return aead.Seal(nonce, nonce, plaintext, aad), nil
}

func (s *fileSealer) Open(_ context.Context, sealed, aad []byte) ([]byte, error) {
	aead, err := s.aead()
	if err != nil {
		return nil, err
	}
	if len(sealed) < aead.NonceSize()+aead.Overhead() {
		return nil, errors.New("sealed keys too short")
	}
	nonce, ciphertext := sealed[:aead.NonceSize()], sealed[aead.NonceSize():]
	plaintext, err := aead.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("the key in SEALER_KEY_FILE does not open them, or they are another session's: %w", err)
	}
	return plaintext, nil
}
