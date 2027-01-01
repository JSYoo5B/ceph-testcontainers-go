package clustertest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

// errReadyProbe ends a readiness wait after its first call to the container.
var errReadyProbe = errors.New("readiness probe recorded")

// readyTarget is a running container that records the time left in the
// context of the first call that a readiness wait makes, and fails that call.
type readyTarget struct {
	left *time.Duration
}

func (r readyTarget) record(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	if ok && *r.left == 0 {
		*r.left = time.Until(deadline)
	}
	return errReadyProbe
}

func (r readyTarget) Host(ctx context.Context) (string, error) { return "", r.record(ctx) }

func (r readyTarget) Inspect(ctx context.Context) (*container.InspectResponse, error) {
	return nil, r.record(ctx)
}

func (r readyTarget) Ports(ctx context.Context) (network.PortMap, error) { return nil, r.record(ctx) }

func (r readyTarget) MappedPort(ctx context.Context, _ string) (network.Port, error) {
	return network.Port{}, r.record(ctx)
}

func (r readyTarget) Logs(ctx context.Context) (io.ReadCloser, error) { return nil, r.record(ctx) }

func (r readyTarget) Exec(ctx context.Context, _ []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	return 0, nil, r.record(ctx)
}

func (r readyTarget) State(ctx context.Context) (*container.State, error) { return nil, r.record(ctx) }

func (r readyTarget) CopyFileFromContainer(ctx context.Context, _ string) (io.ReadCloser, error) {
	return nil, r.record(ctx)
}

// CheckReadyTimeout applies opts to an empty container request and runs each
// of its readiness waits, nested ones in the contexts of their parents,
// against a target that fails the first call. Each wait must reach the target
// with about timeout left, and there must be waits of them.
//
//testdouble:shared-assertion
func CheckReadyTimeout(t *testing.T, timeout time.Duration, waits int, opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	var req testcontainers.GenericContainerRequest
	for _, opt := range opts {
		if err := opt.Customize(&req); err != nil {
			t.Fatal(err)
		}
	}
	leaves := readyLeaves(req.WaitingFor)
	if len(leaves) != waits {
		t.Fatalf("the request has %d readiness waits, want %d", len(leaves), waits)
	}
	for i, leaf := range leaves {
		var left time.Duration
		err := leaf.WaitUntilReady(t.Context(), readyTarget{left: &left})
		if left == 0 {
			t.Fatalf("readiness wait %d reached the container without a deadline: %v", i, err)
		}
		if left > timeout || left < timeout-timeout/10 {
			t.Errorf("readiness wait %d has %v left, want %v", i, left.Round(time.Second), timeout)
		}
	}
}

// readyLeaves returns one strategy for each wait that is not a combination.
// Each keeps the deadlines of the combinations around it.
func readyLeaves(strategy wait.Strategy) []wait.Strategy {
	all, ok := strategy.(*wait.MultiStrategy)
	if !ok {
		if strategy == nil {
			return nil
		}
		return []wait.Strategy{strategy}
	}
	var leaves []wait.Strategy
	for _, inner := range all.Strategies {
		for _, leaf := range readyLeaves(inner) {
			alone := *all
			alone.Strategies = []wait.Strategy{leaf}
			leaves = append(leaves, &alone)
		}
	}
	return leaves
}
