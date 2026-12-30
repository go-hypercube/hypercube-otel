package otel

import (
	"context"
	"testing"

	"github.com/go-hypercube/go-hypercube/storage"
)

// objectOnly supplies an object-only store for capability checks.
type objectOnly struct{ storage.ObjectStore }

// Stat returns selected detached object information.
func (objectOnly) Stat(context.Context, string) (storage.ObjectInfo, error) {
	return storage.ObjectInfo{}, nil
}

// completeStore supplies all first-party optional capabilities.
type completeStore struct{ storage.Store }

// Stat returns selected detached object information.
func (completeStore) Stat(context.Context, string) (storage.ObjectInfo, error) {
	return storage.ObjectInfo{}, nil
}

// TestStorageCapabilities verifies wrappers neither invent nor hide optional interfaces.
func TestStorageCapabilities(t *testing.T) {
	i, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	basic := i.Storage(objectOnly{})
	if _, ok := basic.(storage.URLSigner); ok {
		t.Fatal("invented URL signing")
	}
	if _, ok := basic.(storage.MultipartStore); ok {
		t.Fatal("invented multipart")
	}
	full := i.Storage(completeStore{})
	if _, ok := full.(storage.Store); !ok {
		t.Fatal("lost storage capabilities")
	}
	if _, err := full.Stat(context.Background(), "secret-key"); err != nil {
		t.Fatal(err)
	}
}
