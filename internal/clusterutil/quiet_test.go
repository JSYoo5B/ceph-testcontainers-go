package clusterutil

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
)

// Package ceph is not linked into this test, so no function is registered:
// the error names the operation and the cancellation, without the native
// error.
func TestOperationErrorWithoutPackageCeph(t *testing.T) {
	if hookreg.Quiet != nil {
		t.Fatal("package ceph is linked into this test")
	}
	native := errors.New("native output with a secret")
	err := OperationError(t.Context(), "create the key", errors.Join(native, context.DeadlineExceeded))
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, native) || err.Error() != "create the key\ncontext deadline exceeded" {
		t.Fatalf("OperationError = %q", err)
	}
}
