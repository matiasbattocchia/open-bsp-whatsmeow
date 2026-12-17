package main

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"time"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// kmsAPI is the part of Cloud KMS the sealer calls; tests answer it with a fake.
type kmsAPI interface {
	Encrypt(ctx context.Context, req *kmspb.EncryptRequest, opts ...gax.CallOption) (*kmspb.EncryptResponse, error)
	Decrypt(ctx context.Context, req *kmspb.DecryptRequest, opts ...gax.CallOption) (*kmspb.DecryptResponse, error)
}

// kmsSealer seals through Cloud KMS (SEALER=kms), with the session as the
// request's additional authenticated data. The process's application default
// credentials call it: on GKE, the pod's workload identity, which must be
// allowed to encrypt and decrypt with the key.
type kmsSealer struct {
	key string

	// The client, made at the first seal or open that needs it: credentials
	// that are not there yet lock sessions, and a later try makes it again.
	mu  sync.Mutex
	api kmsAPI
	// How the client is made; nil, kms.NewKeyManagementClient.
	dial func(context.Context) (kmsAPI, error)
}

// KMS_TIMEOUT bounds one call to Cloud KMS.
const KMS_TIMEOUT = 30 * time.Second

func newKMSSealer(key string) *kmsSealer {
	return &kmsSealer{key: key}
}

func (s *kmsSealer) client(ctx context.Context) (kmsAPI, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.api != nil {
		return s.api, nil
	}
	dial := s.dial
	if dial == nil {
		dial = func(ctx context.Context) (kmsAPI, error) { return kms.NewKeyManagementClient(ctx) }
	}
	api, err := dial(ctx)
	if err != nil {
		return nil, fmt.Errorf("cloud kms client: %w", err)
	}
	s.api = api
	return api, nil
}

// crc32c is the checksum KMS uses to tell a request or an answer corrupted on
// the way.
func crc32c(data []byte) *wrapperspb.Int64Value {
	return wrapperspb.Int64(int64(crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))))
}

func (s *kmsSealer) Seal(ctx context.Context, plaintext, aad []byte) ([]byte, error) {
	api, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, KMS_TIMEOUT)
	defer cancel()
	resp, err := api.Encrypt(ctx, &kmspb.EncryptRequest{
		Name:                              s.key,
		Plaintext:                         plaintext,
		PlaintextCrc32C:                   crc32c(plaintext),
		AdditionalAuthenticatedData:       aad,
		AdditionalAuthenticatedDataCrc32C: crc32c(aad),
	})
	if err != nil {
		return nil, fmt.Errorf("cloud kms encrypt: %w", err)
	}
	// A copy KMS did not verify, or that came back altered, would be kept and
	// fail only when the session next starts.
	if !resp.GetVerifiedPlaintextCrc32C() || !resp.GetVerifiedAdditionalAuthenticatedDataCrc32C() {
		return nil, errors.New("cloud kms encrypt: the request was corrupted in transit")
	}
	if resp.GetCiphertextCrc32C().GetValue() != crc32c(resp.GetCiphertext()).GetValue() {
		return nil, errors.New("cloud kms encrypt: the answer was corrupted in transit")
	}
	return resp.GetCiphertext(), nil
}

func (s *kmsSealer) Open(ctx context.Context, sealed, aad []byte) ([]byte, error) {
	api, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, KMS_TIMEOUT)
	defer cancel()
	resp, err := api.Decrypt(ctx, &kmspb.DecryptRequest{
		Name:                              s.key,
		Ciphertext:                        sealed,
		CiphertextCrc32C:                  crc32c(sealed),
		AdditionalAuthenticatedData:       aad,
		AdditionalAuthenticatedDataCrc32C: crc32c(aad),
	})
	if err != nil {
		return nil, fmt.Errorf("cloud kms decrypt: %w", err)
	}
	if resp.GetPlaintextCrc32C().GetValue() != crc32c(resp.GetPlaintext()).GetValue() {
		return nil, errors.New("cloud kms decrypt: the answer was corrupted in transit")
	}
	return resp.GetPlaintext(), nil
}
