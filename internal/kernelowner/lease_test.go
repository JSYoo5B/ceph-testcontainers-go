package kernelowner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

type leaseHelper struct {
	testcontainers.Container
	state container.State
}

func (h *leaseHelper) State(context.Context) (*container.State, error) { return &h.state, nil }

func (h *leaseHelper) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("PermissionError: cannot create lease")), nil
}

func TestLeaseFailurePrefersConfirmedExit(t *testing.T) {
	probe := errors.New("improper container state")
	helper := &leaseHelper{state: container.State{Status: "running"}}
	if got := leaseFailure(t.Context(), helper, probe); got != probe {
		t.Fatalf("live helper: %v", got)
	}
	helper.state = container.State{Status: "exited", ExitCode: 1}
	err := leaseFailure(t.Context(), helper, probe)
	if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || strings.Contains(err.Error(), probe.Error()) {
		t.Fatalf("exit: %v", err)
	}
	for _, want := range []string{"status 1", "PermissionError", "writable", "initial user namespace"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}

func TestHelperLaunchCancellationHasNoEnvironmentCategory(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, err := range []error{StartError(ctx, "launch", "helper", errors.New("connection closed")), StartError(t.Context(), "launch", "helper", context.DeadlineExceeded)} {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ceph.ErrEnvironmentUnavailable) {
			t.Fatalf("helper launch: %v", err)
		}
	}
}

func TestHelperOwnDeadlineKeepsDiagnosis(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, context.Canceled} {
		diagnostic := fmt.Errorf("wait until ready: %w", cause)
		for _, input := range []error{diagnostic, &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Err: diagnostic}} {
			err := StartError(t.Context(), "map image", "kernel helper", input)
			if !errors.Is(err, cause) || errors.Is(err, ceph.ErrEnvironmentUnavailable) {
				t.Fatalf("launch: %v", err)
			}
			for _, part := range []string{"map image", "kernel helper", "wait until ready"} {
				if !strings.Contains(err.Error(), part) {
					t.Fatalf("missing %q in %v", part, err)
				}
			}
		}
	}
}
