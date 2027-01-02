package rbd_test

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestInjectedFaultHasItsOwnExitCode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		failure *ceph.NativeFailure
		want    bool
	}{
		{&ceph.NativeFailure{Program: "fs-format", ExitCode: 70}, true},
		{&ceph.NativeFailure{Program: "fs-format", ExitCode: 1}, false},
		{&ceph.NativeFailure{Program: "fs-format", ExitCode: 64}, false},
		{&ceph.NativeFailure{Program: "fs-format", ExitCode: 127}, false},
		{&ceph.NativeFailure{Program: "mkfs.ext4", ExitCode: 70}, false},
	} {
		if got := injectedFault(fmt.Errorf("format: %w", tc.failure)); got != tc.want {
			t.Errorf("%s exit %d: injected=%t, want %t", tc.failure.Program, tc.failure.ExitCode, got, tc.want)
		}
	}
	if injectedFault(ceph.ErrNativeFailure) || injectedFault(nil) {
		t.Error("an error without the tool's exit code counts as injected")
	}
}
