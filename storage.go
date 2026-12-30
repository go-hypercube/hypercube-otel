package otel

import (
	"context"
	"io"

	"github.com/go-hypercube/go-hypercube/storage"
)

// Storage preserves the object store's optional signing and multipart capabilities.
func (i *Instrumentation) Storage(next storage.ObjectStore) storage.ObjectStore {
	base := &objectWrapper{next: next, owner: i}
	sign, hasSign := next.(storage.URLSigner)
	multi, hasMulti := next.(storage.MultipartStore)
	if hasSign && hasMulti {
		return struct {
			storage.ObjectStore
			storage.URLSigner
			storage.MultipartStore
		}{base, &signWrapper{next: sign, owner: i}, &multipartWrapper{next: multi, owner: i}}
	}
	if hasSign {
		return struct {
			storage.ObjectStore
			storage.URLSigner
		}{base, &signWrapper{next: sign, owner: i}}
	}
	if hasMulti {
		return struct {
			storage.ObjectStore
			storage.MultipartStore
		}{base, &multipartWrapper{next: multi, owner: i}}
	}
	return base
}

// objectWrapper instruments storage operations without retaining object identifiers.
type objectWrapper struct {
	// next is the borrowed backend.
	next storage.ObjectStore
	// owner supplies operation telemetry.
	owner *Instrumentation
}

// Put delegates once and preserves stream and resource ownership.
func (w *objectWrapper) Put(ctx context.Context, key string, body io.Reader, options storage.PutOptions) (storage.ObjectInfo, error) {
	ctx, end := w.owner.begin(ctx, "storage", "put")
	v, err := w.next.Put(ctx, key, body, options)
	end(err)
	return v, err
}

// Open delegates once and preserves stream and resource ownership.
func (w *objectWrapper) Open(ctx context.Context, key string) (storage.Reader, error) {
	ctx, end := w.owner.begin(ctx, "storage", "open")
	v, err := w.next.Open(ctx, key)
	end(err)
	return v, err
}

// Stat delegates once and preserves stream and resource ownership.
func (w *objectWrapper) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	ctx, end := w.owner.begin(ctx, "storage", "stat")
	v, err := w.next.Stat(ctx, key)
	end(err)
	return v, err
}

// Delete delegates once and preserves stream and resource ownership.
func (w *objectWrapper) Delete(ctx context.Context, key string) error {
	ctx, end := w.owner.begin(ctx, "storage", "delete")
	err := w.next.Delete(ctx, key)
	end(err)
	return err
}

// List delegates once and preserves stream and resource ownership.
func (w *objectWrapper) List(ctx context.Context, options storage.ListOptions) (storage.ObjectPage, error) {
	ctx, end := w.owner.begin(ctx, "storage", "list")
	v, err := w.next.List(ctx, options)
	end(err)
	return v, err
}

// Copy delegates once and preserves stream and resource ownership.
func (w *objectWrapper) Copy(ctx context.Context, source, destination string) (storage.ObjectInfo, error) {
	ctx, end := w.owner.begin(ctx, "storage", "copy")
	v, err := w.next.Copy(ctx, source, destination)
	end(err)
	return v, err
}

// signWrapper instruments storage operations without retaining object identifiers.
type signWrapper struct {
	// next is the borrowed backend.
	next storage.URLSigner
	// owner supplies operation telemetry.
	owner *Instrumentation
}

// SignGet delegates once and preserves stream and resource ownership.
func (w *signWrapper) SignGet(ctx context.Context, key string, options storage.GetSignOptions) (storage.SignedRequest, error) {
	ctx, end := w.owner.begin(ctx, "storage", "signget")
	v, err := w.next.SignGet(ctx, key, options)
	end(err)
	return v, err
}

// SignPut delegates once and preserves stream and resource ownership.
func (w *signWrapper) SignPut(ctx context.Context, key string, options storage.PutSignOptions) (storage.SignedRequest, error) {
	ctx, end := w.owner.begin(ctx, "storage", "signput")
	v, err := w.next.SignPut(ctx, key, options)
	end(err)
	return v, err
}

// multipartWrapper instruments storage operations without retaining object identifiers.
type multipartWrapper struct {
	// next is the borrowed backend.
	next storage.MultipartStore
	// owner supplies operation telemetry.
	owner *Instrumentation
}

// BeginMultipart delegates once and preserves stream and resource ownership.
func (w *multipartWrapper) BeginMultipart(ctx context.Context, key string, options storage.PutOptions) (storage.Upload, error) {
	ctx, end := w.owner.begin(ctx, "storage", "beginmultipart")
	v, err := w.next.BeginMultipart(ctx, key, options)
	end(err)
	return v, err
}

// SignPart delegates once and preserves stream and resource ownership.
func (w *multipartWrapper) SignPart(ctx context.Context, upload storage.Upload, number int, options storage.PartSignOptions) (storage.SignedRequest, error) {
	ctx, end := w.owner.begin(ctx, "storage", "signpart")
	v, err := w.next.SignPart(ctx, upload, number, options)
	end(err)
	return v, err
}

// ListParts delegates once and preserves stream and resource ownership.
func (w *multipartWrapper) ListParts(ctx context.Context, upload storage.Upload, options storage.PartListOptions) (storage.PartPage, error) {
	ctx, end := w.owner.begin(ctx, "storage", "listparts")
	v, err := w.next.ListParts(ctx, upload, options)
	end(err)
	return v, err
}

// CompleteMultipart delegates once and preserves stream and resource ownership.
func (w *multipartWrapper) CompleteMultipart(ctx context.Context, upload storage.Upload, parts []storage.CompletedPart) (storage.ObjectInfo, error) {
	ctx, end := w.owner.begin(ctx, "storage", "completemultipart")
	v, err := w.next.CompleteMultipart(ctx, upload, parts)
	end(err)
	return v, err
}

// AbortMultipart delegates once and preserves stream and resource ownership.
func (w *multipartWrapper) AbortMultipart(ctx context.Context, upload storage.Upload) error {
	ctx, end := w.owner.begin(ctx, "storage", "abortmultipart")
	err := w.next.AbortMultipart(ctx, upload)
	end(err)
	return err
}
