package cephfs_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestCephFSRemovalDispatchRequiresFreshCompleteIdlePolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states map[string]string
		accept bool
	}{
		{"no admission list", nil, false},
		{"missing target", map[string]string{"/other": "mapped"}, false},
		{"unobserved sibling state", map[string]string{"/new": "mapped", "/other": ""}, false},
		{"in-flight assignment", map[string]string{"/new": "mapped", "/other": "unmapping"}, false},
		{"previous path still listed", map[string]string{"/new": "mapped", "/old": "mapped"}, false},
		{"prior release complete", map[string]string{"/new": "mapped", "/other": "stalled"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkCephFSRemovalDispatch(tc.states, []string{"/old"}, "/new"); (err == nil) != tc.accept {
				t.Fatalf("accepted=%t, error=%v", tc.accept, err)
			}
		})
	}
}

func TestCephFSHeldReceiptRequiresNativeNonexistence(t *testing.T) {
	for _, tc := range []struct {
		code           int
		err            error
		present, valid bool
	}{
		{0, nil, true, true}, {1, nil, false, true}, {2, nil, false, false}, {1, context.Canceled, false, false},
	} {
		present, err := cephFSReceiptFilePresent(tc.code, tc.err)
		if present != tc.present || (err == nil) != tc.valid {
			t.Fatalf("code %d error %v: present %t, error %v", tc.code, tc.err, present, err)
		}
	}
}

func TestCephFSShortWindowRejectsTheOrdinaryReconnectTimeout(t *testing.T) {
	for _, tc := range []struct {
		held  time.Duration
		match bool
	}{{10 * time.Second, true}, {0, false}, {44 * time.Second, false}, {45 * time.Second, false}} {
		if cephFSShortReconnectWindow(tc.held, 10*time.Second, 45*time.Second) != tc.match {
			t.Fatal(tc)
		}
	}
}

// refusalFailure reports a failed requirement as a requirementFailed panic,
// so that a control can tell it from a crash of the requirement.
type refusalFailure struct{ testing.TB }

type requirementFailed string

func (refusalFailure) Helper() {}

func (refusalFailure) Fatalf(format string, args ...any) {
	panic(requirementFailed(fmt.Sprintf(format, args...)))
}

func TestRefusalRequirementsRejectOtherErrors(t *testing.T) {
	refused := func(text string) error {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Err: errors.New(text)}
	}
	native := func(errno string) error {
		return fmt.Errorf("remove: %w", &ceph.NativeFailure{Program: "ceph", ExitCode: 1, Errno: errno})
	}
	invalid := func(t testing.TB, err error) { requireInvalidRequest(t, err, "restore the pin") }
	errno := func(t testing.TB, err error) { requireNativeErrno(t, err, "EAGAIN") }
	invalid(t, refused("restore the pin first"))
	errno(t, native("EAGAIN"))
	for name, test := range map[string]struct {
		require func(testing.TB, error)
		err     error
	}{
		"request accepted":         {invalid, nil},
		"request canceled":         {invalid, fmt.Errorf("restore the pin: %w", context.Canceled)},
		"request deadline":         {invalid, fmt.Errorf("restore the pin: %w", context.DeadlineExceeded)},
		"request by another rule":  {invalid, refused("the subvolume was removed")},
		"request failed natively":  {invalid, native("EAGAIN")},
		"command accepted":         {errno, nil},
		"command deadline":         {errno, context.DeadlineExceeded},
		"command with other errno": {errno, native("ETIMEDOUT")},
		"command without errno":    {errno, native("")},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				switch failure := recover().(type) {
				case requirementFailed:
				case nil:
					t.Fatalf("accepted %v", test.err)
				default:
					panic(failure)
				}
			}()
			test.require(refusalFailure{}, test.err)
		})
	}
}
