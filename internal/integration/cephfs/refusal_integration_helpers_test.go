package cephfs_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// requireInvalidRequest requires a refusal by the library for reason. An
// expired context, a lost connection or a failed command does not pass.
func requireInvalidRequest(t testing.TB, err error, reason string) {
	t.Helper()
	if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), reason) {
		t.Fatalf("expected an invalid request refused for %q, got %v", reason, err)
	}
}

// requireNativeErrno requires a refusal by the Ceph command with errno.
func requireNativeErrno(t testing.TB, err error, errno string) {
	t.Helper()
	var failure *ceph.NativeFailure
	if !errors.As(err, &failure) || failure.Errno != errno {
		t.Fatalf("expected the native command to fail with %s, got %v", errno, err)
	}
}
