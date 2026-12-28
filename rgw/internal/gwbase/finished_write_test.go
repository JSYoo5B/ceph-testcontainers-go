package gwbase

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The errno and the exit status each name a RADOS operation timeout, and a
// signal overrides an errno that the command printed before it died.
func TestFinishedWrite(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{nil, true},
		{&ceph.NativeFailure{ExitCode: 22, Errno: "EINVAL"}, true},
		{&ceph.NativeFailure{ExitCode: 5, Errno: "EIO"}, true},
		{&ceph.NativeFailure{ExitCode: 1}, true},
		{&ceph.NativeFailure{ExitCode: 251, Errno: "EIO"}, true},
		{&ceph.NativeFailure{ExitCode: 1, Errno: "ETIMEDOUT"}, false},
		{&ceph.NativeFailure{ExitCode: 110}, false},
		{&ceph.NativeFailure{ExitCode: 137, Errno: "EINVAL"}, false},
		{&ceph.NativeFailure{ExitCode: -9}, false},
		{&ceph.NativeCommandUnstoppedError{}, false},
		{&ceph.OperationError{Kind: ceph.ErrNativeFailure, Err: errors.New("stopped")}, false},
		{context.DeadlineExceeded, false},
	} {
		if got := finishedWrite(tc.err); got != tc.want {
			t.Errorf("finishedWrite(%#v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
