package fault

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// failingNetem is a fakeNetem whose nth call of one kind runs fail instead.
type failingNetem struct {
	*fakeNetem
	call string
	nth  int
	fail func() error
}

func (n *failingNetem) due(call string) error {
	if call != n.call {
		return nil
	}
	if n.nth--; n.nth != 0 {
		return nil
	}
	return n.fail()
}

func (n *failingNetem) target(ctx context.Context, id, network string) (nshelper.Target, error) {
	if err := n.due("target"); err != nil {
		return nshelper.Target{}, err
	}
	return n.fakeNetem.target(ctx, id, network)
}

func (n *failingNetem) helper(ctx context.Context, ctr testcontainers.Container) (bool, string, error) {
	if err := n.due("helper"); err != nil {
		return false, "", err
	}
	return n.fakeNetem.helper(ctx, ctr)
}

func (n *failingNetem) removeHelper(ctx context.Context, ctr testcontainers.Container) error {
	if err := n.due("remove"); err != nil {
		return err
	}
	return n.fakeNetem.removeHelper(ctx, ctr)
}

// failingClock is a Docker client whose log or inspection call fails, or
// whose log stream does.
type failingClock struct {
	fail   func() error
	stream bool
}

func (c failingClock) ContainerLogs(context.Context, string, mobycl.ContainerLogsOptions) (mobycl.ContainerLogsResult, error) {
	if c.stream {
		return io.NopCloser(readerFunc(func([]byte) (int, error) { return 0, c.fail() })), nil
	}
	return nil, c.fail()
}

func (c failingClock) ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error) {
	return mobycl.ContainerInspectResult{}, c.fail()
}

func (failingClock) Close() error { return nil }

func (c failingClock) connect(context.Context) (clockDocker, error) { return c, nil }

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// failingCopy is a container that takes no file.
type failingCopy struct {
	testcontainers.Container
	fail func() error
}

func (c failingCopy) CopyToContainer(context.Context, []byte, string, int64) error { return c.fail() }

func TestFaultDockerFailuresAreClassified(t *testing.T) {
	apply := func(call string, nth int) func(context.Context, func() error) error {
		return func(ctx context.Context, fail func() error) error {
			cluster, osd := profileCluster(&failingNetem{newFakeNetem(), call, nth, fail})
			_, err := cluster.ApplyNetworkProfile(ctx, osd, testDelay)
			return err
		}
	}
	status := func(call string, gone bool) func(context.Context, func() error) error {
		return func(ctx context.Context, fail func() error) error {
			backend := &failingNetem{fakeNetem: newFakeNetem(), fail: fail}
			cluster, osd := profileCluster(backend)
			lease, err := cluster.ApplyNetworkProfile(context.Background(), osd, testDelay)
			if err != nil {
				return err
			}
			if gone {
				lease.helper.(*fakeNetemHelper).removed = true
			}
			backend.call, backend.nth = call, 1
			_, err = lease.Status(ctx)
			return err
		}
	}
	noClient := func(fail func() error) func(context.Context) (clockDocker, error) {
		return func(context.Context) (clockDocker, error) { return nil, fail() }
	}
	for _, tc := range []struct {
		name string
		call func(context.Context, func() error) error
	}{
		{"netem preflight helper inspection", apply("helper", 1)},
		{"netem helper inspection", apply("helper", 2)},
		{"netem target recheck", apply("target", 2)},
		{"netem helper removal", apply("remove", 1)},
		{"netem helper of a lease", status("helper", false)},
		{"netem target of a lease", status("target", true)},
		{"clock log client", func(ctx context.Context, fail func() error) error {
			_, err := clockLogs(ctx, noClient(fail), "mon", 0)
			return err
		}},
		{"clock log stream", func(ctx context.Context, fail func() error) error {
			_, err := clockLogs(ctx, failingClock{fail, true}.connect, "mon", 0)
			return err
		}},
		{"clock log call", func(ctx context.Context, fail func() error) error {
			_, err := clockLogs(ctx, failingClock{fail, false}.connect, "mon", 0)
			return err
		}},
		{"clock status client", func(ctx context.Context, fail func() error) error {
			_, err := clockStatus(ctx, noClient(fail), "mon")
			return err
		}},
		{"clock status call", func(ctx context.Context, fail func() error) error {
			_, err := clockStatus(ctx, failingClock{fail, false}.connect, "mon")
			return err
		}},
		{"clock file copy", func(ctx context.Context, fail func() error) error {
			return copyClockFile(ctx, failingCopy{fail: fail}, "/offset", nil)
		}},
	} {
		engine := errors.New("engine is gone")
		for _, canceled := range []bool{false, true} {
			name := tc.name
			if canceled {
				name += " canceled"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				failed := false
				err := tc.call(ctx, func() error {
					failed = true
					if canceled {
						cancel()
					}
					return engine
				})
				if !failed || !errors.Is(err, engine) || !strings.Contains(err.Error(), engine.Error()) {
					t.Fatalf("the Docker failure is lost: %v", err)
				}
				if errors.Is(err, context.Canceled) != canceled || classifiedError(err) == canceled || errors.Is(err, ceph.ErrEnvironmentUnavailable) == canceled {
					t.Fatalf("canceled %v: %v", canceled, err)
				}
			})
		}
	}
}
