package ceph

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/volume"
	"github.com/testcontainers/testcontainers-go"
)

// requireStartupTarget checks that err is a startup failure of target alone
// and keeps cause.
func requireStartupTarget(t *testing.T, err error, phase, target string, cause error) {
	t.Helper()
	failure := startupFailureOf(t, err)
	if len(failure.Targets) != 1 || failure.Targets[0].Target != target || failure.Phase != phase {
		t.Fatalf("startup failure in phase %q names %+v, want %q and %s", failure.Phase, failure.Targets, phase, target)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("the cause is lost: %v", err)
	}
}

func TestReopenedOSDReportsWhyItDidNotStart(t *testing.T) {
	detach := func(t *testing.T) (*retainedFixture, *DetachedOSD) {
		f := newRetainedFixture(t)
		d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return f, d
	}
	t.Run("start", func(t *testing.T) {
		f, d := detach(t)
		f.runErr = errors.New("container exited with code 1")
		osd, err := d.Reopen(t.Context())
		requireStartupTarget(t, err, "", "osd.3", f.runErr)
		if osd == nil {
			t.Fatal("the partial OSD is lost")
		}
	})
	t.Run("wait", func(t *testing.T) {
		f, d := detach(t)
		// The wait ends with its context, after the store was read and the
		// container started, however long that took.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := f.cluster.fleet.stores.runner
		f.cluster.fleet.stores.runner = func(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
			ctr, err := start(ctx, image, opts...)
			state := f.control.native[3]
			state.Up = false
			f.control.native[3] = state
			cancel()
			return ctr, err
		}
		_, err := d.Reopen(ctx)
		requireStartupTarget(t, err, "readiness", "osd.3", context.Canceled)
	})
}

func TestRejoiningMonitorReportsWhyItDidNotStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
		c := monitorLifecycleFixture(control)
		c.controlPlane.handle = control
		exited := errors.New("admin socket unavailable")
		control.localStatus = func(string) (string, error) { return "", exited }
		next := &MonitorContainer{DaemonName: "b", owner: c, Container: control}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		got, err := c.monitorTopology().finishMonitorRejoin(ctx, next, "did not rejoin the quorum")
		if got != next {
			t.Fatal("lost the new handle")
		}
		requireStartupTarget(t, err, "readiness", "mon.b", context.DeadlineExceeded)
	})
	cause := errors.New("container exited with code 1")
	started := &MonitorContainer{DaemonName: "b", Container: &monitorLifecycleDaemon{}}
	requireStartupTarget(t, monitorStartFailure(t.Context(), "", started, cause), "", "mon.b", cause)
	for _, none := range []*MonitorContainer{nil, {DaemonName: "b"}} {
		if err := monitorStartFailure(t.Context(), "", none, cause); err != cause {
			t.Fatalf("a MON without a container got %v", err)
		}
	}
}

// keeperStorage returns storage whose keeper start returns keeper and err.
func keeperStorage(size int64, keeper testcontainers.Container, err error) *osdMemoryStorage {
	s := newOSDMemoryStorage(size)
	docker := &osdMemoryDockerFake{stored: volume.Volume{Name: s.name, Driver: "local", Options: s.driverOptions(), Labels: map[string]string{osdMemoryOwnerLabel: s.owner}}}
	s.newClient = func(context.Context) (dockerVolumeClient, error) { return docker, nil }
	s.runKeeper = func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		return keeper, err
	}
	return s
}

// exitingKeeper runs at the first look and has exited at the next one.
type exitingKeeper struct{ osdMemoryContainerFake }

func (k *exitingKeeper) State(ctx context.Context) (*container.State, error) {
	state, err := k.osdMemoryContainerFake.State(ctx)
	k.running = false
	return state, err
}

func TestStoreKeeperIsTheTargetOfItsFailedStart(t *testing.T) {
	refused := errors.New("container exited with code 1")
	for _, tc := range []struct {
		name   string
		keeper testcontainers.Container
		phase  string
	}{
		{"exited", &osdMemoryContainerFake{}, ""},
		{"not created", nil, "create"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var made []*osdMemoryStorage
			c := monitorLifecycleFixture(&monitorLifecycleControl{})
			c.settings.monitorCapacity, c.settings.osdCapacity, c.settings.osdMemorySize = 1<<30, 1<<30, 1<<30
			c.boundedStores.newStorage = func(size int64) *osdMemoryStorage {
				s := keeperStorage(size, tc.keeper, refused)
				made = append(made, s)
				return s
			}
			requireStartupTarget(t, c.bootstrapFirstMonitor(t.Context(), nil), tc.phase, "mon.a store keeper", refused)
			mon := &MonitorContainer{DaemonName: "b", owner: c}
			err := c.startJoiningMonitor(t.Context(), mon, monitorJoin{name: "b"})
			requireStartupTarget(t, withStartupContext(t.Context(), "", err, startupTarget{"mon.b", nil}), tc.phase, "mon.b store keeper", refused)
			requireStartupTarget(t, c.prepareOSDCapacity(t.Context(), 1), tc.phase, "osd.1 store keeper", refused)
			memory := keeperStorage(1<<30, tc.keeper, refused)
			made = append(made, memory)
			requireStartupTarget(t, memory.startKeeper(t.Context(), "OSD memory keeper", "image"), tc.phase, "OSD memory keeper", refused)
			for _, s := range made {
				if s.keeper != tc.keeper || s.ready {
					t.Fatalf("keeper = %v ready = %t", s.keeper, s.ready)
				}
			}
		})
	}
	t.Run("exits before the last check", func(t *testing.T) {
		keeper := &exitingKeeper{osdMemoryContainerFake{running: true, startedAt: "start"}}
		s := keeperStorage(1<<30, keeper, nil)
		err := s.startKeeper(t.Context(), "OSD memory keeper", "image")
		requireStartupTarget(t, err, "readiness", "OSD memory keeper", ErrInvalidRequest)
		if s.ready || s.keeper != keeper {
			t.Fatalf("ready = %t keeper = %v", s.ready, s.keeper)
		}
	})
	t.Run("stopped again", func(t *testing.T) {
		s := keeperStorage(1<<30, &osdMemoryContainerFake{}, nil)
		failure := startupFailureOf(t, s.startKeeper(t.Context(), "OSD memory keeper", "image"))
		if failure.Targets[0].Target != "OSD memory keeper" || s.ready {
			t.Fatalf("failure = %+v", failure)
		}
	})
}
