package ceph

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNativeFailureReadsTheReportedErrno(t *testing.T) {
	for name, tc := range map[string]struct {
		program        string
		code           int
		stdout, stderr string
		errno, reason  string
		is             []error
	}{
		"ceph ENOTSUP":    {program: "ceph", code: 95, stderr: "Error ENOTSUP: unsupported", errno: "EOPNOTSUPP", reason: "Error ENOTSUP: unsupported"},
		"ceph EOPNOTSUPP": {program: "ceph", code: 95, stderr: "Error EOPNOTSUPP: unsupported", errno: "EOPNOTSUPP", reason: "Error EOPNOTSUPP: unsupported"},
		"ceph ENOSYS":     {program: "ceph", code: 38, stderr: "Error ENOSYS: Function not implemented", errno: "ENOSYS", reason: "Error ENOSYS: Function not implemented"},
		"ceph ENOENT": {program: "ceph", code: 2, stderr: "Error ENOENT: unrecognized pool 'missing'\n",
			errno: "ENOENT", reason: "Error ENOENT: unrecognized pool 'missing'", is: []error{fs.ErrNotExist}},
		"ceph EACCES": {program: "ceph", code: 13, stderr: "Error EACCES: access denied\n",
			errno: "EACCES", reason: "Error EACCES: access denied", is: []error{fs.ErrPermission}},
		"ceph EPERM": {program: "ceph", code: 1, stderr: "Error EPERM: pool deletion is disabled; you must first set the mon_allow_pool_delete config option to true before you can destroy a pool\n",
			errno: "EPERM", reason: "Error EPERM: pool deletion is disabled; you must first set the mon_allow_pool_delete config option to true before you can destroy a pool", is: []error{fs.ErrPermission}},
		"rbd after log lines": {program: "rbd", code: 2,
			stderr: "2026-10-12T22:03:28.125+0000 ffff9d0a3020 -1 librbd::image::OpenRequest: failed to retrieve image id: (2) No such file or directory\n" +
				"rbd: error opening image missing: (2) No such file or directory\n",
			errno: "ENOENT", reason: "rbd: error opening image missing: (2) No such file or directory", is: []error{fs.ErrNotExist}},
		"rados EEXIST": {program: "rados", code: 17, stderr: "error creating pool x: (17) File exists\n", errno: "EEXIST", reason: "error creating pool x: (17) File exists", is: []error{fs.ErrExist}},
		"exit code is not an errno": {program: "radosgw-admin", code: 17, stderr: "could not create user: unable to create user, user: alice exists\n",
			reason: "could not create user: unable to create user, user: alice exists"},
		"number without its text":  {program: "rbd", code: 1, stderr: "rbd: (2) Permission denied\n", reason: "rbd: (2) Permission denied"},
		"unknown errno name":       {program: "ceph", code: 22, stderr: "Error EFOO: something\n", reason: "Error EFOO: something"},
		"standard output fallback": {program: "sh", code: 1, stdout: "first\nlast line\n", reason: "last line"},
		"errno-shaped image name": {program: "rbd", code: 2, stderr: "rbd: error opening image (13) Permission denied: (2) No such file or directory\n",
			errno: "ENOENT", reason: "rbd: error opening image (13) Permission denied: (2) No such file or directory", is: []error{fs.ErrNotExist}},
		"errno-shaped pool name": {program: "ceph", code: 2, stderr: "Error ENOENT: unrecognized pool 'Error EACCES: x'\n",
			errno: "ENOENT", reason: "Error ENOENT: unrecognized pool 'Error EACCES: x'", is: []error{fs.ErrNotExist}},
		"Error not at the start": {program: "radosgw-admin", code: 1, stderr: "failed: Error EACCES: quoted\n", reason: "failed: Error EACCES: quoted"},
		"no output":              {program: "true", code: 1},
		"cause before summary": {program: "rbd", code: 22, stderr: "start snapshot 'baseline' does not exist in the image, aborting\nrbd: import-diff failed: (22) Invalid argument\n",
			errno: "EINVAL", reason: "start snapshot 'baseline' does not exist in the image, aborting; rbd: import-diff failed: (22) Invalid argument"},
		"only log lines": {program: "rbd", code: 2, stderr: "2026-10-12T22:03:28.125+0000 ffff9d0a3020 -1 can't open ceph.conf: (2) No such file or directory\n",
			errno: "ENOENT", reason: "2026-10-12T22:03:28.125+0000 ffff9d0a3020 -1 can't open ceph.conf: (2) No such file or directory", is: []error{fs.ErrNotExist}},
	} {
		t.Run(name, func(t *testing.T) {
			failure := nativeFailure(tc.program, tc.code, []byte(tc.stdout), []byte(tc.stderr))
			if failure.Program != tc.program || failure.ExitCode != tc.code || failure.Errno != tc.errno || failure.Reason != tc.reason {
				t.Fatalf("failure = %+v", *failure)
			}
			err := fmt.Errorf("operation: %w", failure)
			if !errors.Is(err, ErrNativeFailure) || errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrUnsupported) || errors.Is(err, ErrNotImplemented) {
				t.Fatalf("%v is not only a native failure", err)
			}
			for _, target := range []error{fs.ErrNotExist, fs.ErrPermission, fs.ErrExist} {
				want := false
				for _, expected := range tc.is {
					want = want || expected == target
				}
				if errors.Is(err, target) != want {
					t.Fatalf("errors.Is(%v, %v) = %v", err, target, !want)
				}
			}
			var found *NativeFailure
			if !errors.As(err, &found) || found != failure {
				t.Fatalf("errors.As did not return the failure of %v", err)
			}
		})
	}
}

func TestNativeFailureRedactsAndBoundsItsReason(t *testing.T) {
	const key = "AQBkjiRpAAAAABAAvMoJxkNMVvFCZQdlBfRhhw=="
	for name, tc := range map[string]struct{ stderr, leak string }{
		"keyring":       {stderr: "Error EINVAL: cannot import [client.x]\n\tkey = " + key + "\n", leak: key},
		"bare key":      {stderr: "Error EINVAL: key " + key + " was rejected\n", leak: key},
		"secret value":  {stderr: `error: {"secret_key": "s3cr3tvalue"}` + "\n", leak: "s3cr3tvalue"},
		"bearer token":  {stderr: "error: Authorization: Bearer abc.def.ghi\n", leak: "abc.def.ghi"},
		"malformed key": {stderr: "Error EINVAL: failed to decode key type=key val=AQBkjiRpAAAAABAAvMo\n", leak: "AQBkjiRpAAAAABAAvMo"},
		"truncated key": {stderr: "error: bad key AQBkjiRpAAAAABAAvMoJx in keyring\n", leak: "AQBkjiRpAAAAABAAvMoJx"},
		"control bytes": {stderr: "Error EINVAL: bad\x1b[31m value\x00\n", leak: "\x1b"},
	} {
		t.Run(name, func(t *testing.T) {
			failure := nativeFailure("ceph", 22, nil, []byte(tc.stderr))
			if strings.Contains(failure.Reason, tc.leak) || strings.Contains(failure.Error(), tc.leak) {
				t.Fatalf("reason %q leaks %q", failure.Reason, tc.leak)
			}
		})
	}
	long := nativeFailure("ceph", 22, nil, []byte("Error EINVAL: "+strings.Repeat("é", 2*MaxNativeFailureReason)))
	if len(long.Reason) > MaxNativeFailureReason || !utf8.ValidString(long.Reason) || !strings.HasSuffix(long.Reason, "...") || long.Errno != "EINVAL" {
		t.Fatalf("long reason of %d bytes: %q", len(long.Reason), long.Reason)
	}
}
