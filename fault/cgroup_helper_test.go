package fault

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// orphanHelper is a helper container that may hold a command whose supervisor
// died. Its removal ends the command.
type orphanHelper struct {
	testcontainers.Container
	kernel  *orphanKernel
	removed bool
}

func (h *orphanHelper) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	if h.kernel.removeErr != nil {
		return h.kernel.removeErr
	}
	h.removed = true
	if h.kernel.orphan == h {
		h.kernel.orphan = nil
	}
	return nil
}

// orphanKernel models one cgroup whose limits an orphaned command still
// writes: after every other command, until its helper is removed.
type orphanKernel struct {
	limits, late map[string]string
	orphan       *orphanHelper
	helpers      []*orphanHelper
	commands     int
	cancels      int
	// applyErr is how the apply command ends, cancelErr how a cancellation
	// does; removeErr and startErr fail those steps.
	applyErr, cancelErr, removeErr, startErr error
	// startPartial returns a helper with startErr.
	startPartial bool
}

func (k *orphanKernel) start(context.Context, string) (testcontainers.Container, error) {
	if k.startErr != nil && !k.startPartial {
		return nil, k.startErr
	}
	k.helpers = append(k.helpers, &orphanHelper{kernel: k})
	return k.helpers[len(k.helpers)-1], k.startErr
}

func (k *orphanKernel) cancel(context.Context, testcontainers.Container, string, string) error {
	k.cancels++
	return k.cancelErr
}

// run carries out one command and returns the limits it read back.
func (k *orphanKernel) run(ctr testcontainers.Container, change map[string]string, restore bool) (map[string]string, error) {
	k.commands++
	if len(change) > 0 && !restore {
		k.orphan, k.late = ctr.(*orphanHelper), change
		return nil, k.applyErr
	}
	maps.Copy(k.limits, change)
	read := maps.Clone(k.limits)
	if k.orphan != nil {
		maps.Copy(k.limits, k.late)
	}
	return read, nil
}

// orphanLease is a memory or I/O limit lease on an orphanKernel.
type orphanLease struct {
	cgroup  *cgroupHelper
	restore func(context.Context) error
	status  func(context.Context) error
}

// orphanLeases applies each kind of limit on the kernel that newKernel makes
// and runs check on the lease that the failed apply returned.
func orphanLeases(t *testing.T, newKernel func() *orphanKernel, check func(*testing.T, *orphanKernel, orphanLease)) {
	t.Run("memory", func(t *testing.T) {
		k, e := newKernel(), newMemoryTestEngine()
		k.limits = memoryTestSnapshot().Limits
		engine := e.backend()
		engine.start, engine.cancel = k.start, k.cancel
		engine.run = func(_ context.Context, ctr testcontainers.Container, r memorylimit.Request) (memorylimit.Snapshot, error) {
			limits, err := k.run(ctr, r.Change, r.Restore)
			snapshot := memoryTestSnapshot()
			snapshot.Limits = limits
			return snapshot, err
		}
		lease, err := applyMemoryLimit(t.Context(), &e.helper, MemoryLimit{HighBytes: 16777216, MaxBytes: 33554432}, engine)
		if lease == nil || !errors.Is(err, k.applyErr) {
			t.Fatalf("lease %v, %v", lease, err)
		}
		check(t, k, orphanLease{&lease.cgroup, lease.Restore, func(ctx context.Context) error { _, err := lease.Status(ctx); return err }})
		if want := memoryTestSnapshot().Limits; !maps.Equal(k.limits, want) {
			t.Fatalf("limits %v after Restore, want %v", k.limits, want)
		}
	})
	t.Run("I/O", func(t *testing.T) {
		k, e := newKernel(), newIOTestEngine()
		k.limits = ioTestSnapshot().Limits
		engine := e.backend()
		engine.start, engine.cancel = k.start, k.cancel
		engine.run = func(_ context.Context, ctr testcontainers.Container, r iolimit.Request) (iolimit.Snapshot, error) {
			limits, err := k.run(ctr, r.Change, r.Restore)
			snapshot := ioTestSnapshot()
			snapshot.Limits = limits
			return snapshot, err
		}
		lease, err := applyIOLimit(t.Context(), &e.helper, "store", IOLimit{ReadBytesPerSecond: 1024, WriteBytesPerSecond: 4096}, engine)
		if lease == nil || !errors.Is(err, k.applyErr) {
			t.Fatalf("lease %v, %v", lease, err)
		}
		check(t, k, orphanLease{&lease.cgroup, lease.Restore, func(ctx context.Context) error { _, err := lease.Status(ctx); return err }})
		if want := ioTestSnapshot().Limits; !maps.Equal(k.limits, want) {
			t.Fatalf("limits %v after Restore, want %v", k.limits, want)
		}
	})
}

// requireReplaced requires a complete lease whose restoration ran in a second
// helper after the first was removed, and no helper left.
func requireReplaced(t *testing.T, k *orphanKernel, lease orphanLease) {
	t.Helper()
	if !lease.cgroup.complete || len(k.helpers) != 2 || !k.helpers[0].removed || !k.helpers[1].removed {
		t.Fatalf("complete %t with %d helpers", lease.cgroup.complete, len(k.helpers))
	}
}

// TestLimitRestoreReplacesAHelperWhoseSupervisorDied refuses Status after an
// apply command whose supervisor a signal killed or that could not clean up,
// and restores the limits in a new helper once the removal of the first one
// ended the command. Nothing cancels the command: its marker stays.
func TestLimitRestoreReplacesAHelperWhoseSupervisorDied(t *testing.T) {
	for name, code := range map[string]int{"killed": 137, "failed cleanup": supervised.CleanupFailedExit} {
		t.Run(name, func(t *testing.T) {
			orphanLeases(t, func() *orphanKernel {
				return &orphanKernel{applyErr: &supervised.ExitError{Code: code, Marker: "orphan"}}
			}, func(t *testing.T, k *orphanKernel, lease orphanLease) {
				commands := k.commands
				if err := lease.status(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || k.commands != commands {
					t.Fatalf("Status beside the unconfirmed command: %v", err)
				}
				if err := lease.restore(t.Context()); err != nil || k.cancels != 0 {
					t.Fatalf("Restore: %v after %d cancellations", err, k.cancels)
				}
				requireReplaced(t, k, lease)
			})
		})
	}
}

// TestLimitRestoreReplacesAHelperItCannotCancelIn removes the helper of a
// command whose cancellation fails, which every retry would repeat.
func TestLimitRestoreReplacesAHelperItCannotCancelIn(t *testing.T) {
	orphanLeases(t, func() *orphanKernel {
		return &orphanKernel{applyErr: &supervised.NotStoppedError{Marker: "orphan", Err: context.Canceled}, cancelErr: errors.New("still running")}
	}, func(t *testing.T, k *orphanKernel, lease orphanLease) {
		if err := lease.restore(t.Context()); err != nil || k.cancels != 1 {
			t.Fatalf("Restore: %v after %d cancellations", err, k.cancels)
		}
		requireReplaced(t, k, lease)
	})
}

// TestLimitRestoreResumesTheReplacement keeps the lease through a helper that
// cannot be removed and a new one that does not start, writes nothing
// meanwhile and finishes on a later call.
func TestLimitRestoreResumesTheReplacement(t *testing.T) {
	for name, partial := range map[string]bool{"no helper": false, "partial helper": true} {
		t.Run(name, func(t *testing.T) {
			removal, start := errors.New("removal unavailable"), errors.New("start unavailable")
			orphanLeases(t, func() *orphanKernel {
				return &orphanKernel{applyErr: &supervised.ExitError{Code: 137, Marker: "orphan"}}
			}, func(t *testing.T, k *orphanKernel, lease orphanLease) {
				commands := k.commands
				requirePending := func(want error) {
					t.Helper()
					if err := lease.restore(t.Context()); !errors.Is(err, want) || lease.cgroup.complete || k.commands != commands {
						t.Fatalf("Restore: %v, want %v; complete %t after %d commands", err, want, lease.cgroup.complete, k.commands-commands)
					}
					if err := lease.status(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || k.commands != commands {
						t.Fatalf("Status of the unsettled lease: %v", err)
					}
				}
				k.removeErr = removal
				requirePending(removal)
				k.removeErr, k.startErr, k.startPartial = nil, start, partial
				requirePending(start)
				k.startErr = nil
				if err := lease.restore(t.Context()); err != nil || !lease.cgroup.complete {
					t.Fatalf("Restore: %v", err)
				}
				for i, helper := range k.helpers {
					if !helper.removed {
						t.Errorf("helper %d of %d is left", i, len(k.helpers))
					}
				}
			})
		})
	}
}

// refusedLimit is one limit kind on a cluster whose helper is scripted. apply
// returns a typed nil lease as nil.
type refusedLimit struct {
	apply    func(good bool) (*cgroupHelper, func(context.Context) error, error)
	removed  *int
	remove   *error
	start    *error
	baseline *error
	changes  func() int
}

func refusedLimits(t *testing.T, check func(*testing.T, refusedLimit)) {
	t.Run("memory", func(t *testing.T) {
		c, e := cpuCluster(), newMemoryTestEngine()
		var start, baseline error
		e.run = func(memorylimit.Request) (memorylimit.Snapshot, error) { return memoryTestSnapshot(), baseline }
		engine := e.backend()
		engine.start = func(context.Context, string) (testcontainers.Container, error) { return &e.helper, start }
		check(t, refusedLimit{func(good bool) (*cgroupHelper, func(context.Context) error, error) {
			limit := MemoryLimit{MaxBytes: 134217728}
			if good {
				limit.MaxBytes = 33554432
			}
			lease, err := applyMemoryLimitInCluster(t.Context(), c, pauseTestContainer{id: "control"}, limit, engine)
			if lease == nil {
				return nil, nil, err
			}
			return &lease.cgroup, lease.Restore, err
		}, &e.helper.removed, &e.helper.err, &start, &baseline, func() (n int) {
			for _, request := range e.requests {
				n += len(request.Change)
			}
			return n
		}})
	})
	t.Run("I/O", func(t *testing.T) {
		c, osd := ioCluster(t)
		e := newIOTestEngine()
		var start, baseline error
		e.run = func(iolimit.Request) (iolimit.Snapshot, error) { return ioTestSnapshot(), baseline }
		engine := e.backend()
		engine.start = func(context.Context, string) (testcontainers.Container, error) { return &e.helper, start }
		check(t, refusedLimit{func(good bool) (*cgroupHelper, func(context.Context) error, error) {
			limit := IOLimit{WriteIOPS: 100}
			if good {
				limit.WriteIOPS = 10
			}
			lease, err := applyIOLimitInCluster(t.Context(), c, osd, limit, engine)
			if lease == nil {
				return nil, nil, err
			}
			return &lease.cgroup, lease.Restore, err
		}, &e.helper.removed, &e.helper.err, &start, &baseline, func() (n int) {
			for _, request := range e.requests {
				n += len(request.Change)
			}
			return n
		}})
	})
}

func TestRefusedLimitLeavesNoLeaseHelperOrRegistration(t *testing.T) {
	refusedLimits(t, func(t *testing.T, limit refusedLimit) {
		failed := errors.New("failed")
		for _, step := range []struct {
			name string
			fail *error
			want error
		}{{"limit not below the baseline", nil, ceph.ErrInvalidRequest}, {"baseline read", limit.baseline, failed}, {"helper start", limit.start, failed}} {
			*limit.removed = 0
			if step.fail != nil {
				*step.fail = failed
			}
			lease, _, err := limit.apply(step.fail != nil)
			if lease != nil || !errors.Is(err, step.want) || *limit.removed != 1 || limit.changes() != 0 {
				t.Fatalf("%s: lease %v, %d removals, %d changes: %v", step.name, lease, *limit.removed, limit.changes(), err)
			}
			if step.fail != nil {
				*step.fail = nil
			}
		}
		lease, restore, err := limit.apply(true)
		if err != nil || lease == nil {
			t.Fatalf("a correct limit after the refusals: %v", err)
		}
		if err := restore(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRefusedLimitKeepsAHelperThatCannotBeRemoved(t *testing.T) {
	refusedLimits(t, func(t *testing.T, limit refusedLimit) {
		stuck := errors.New("removal unavailable")
		*limit.remove = stuck
		lease, restore, err := limit.apply(false)
		if lease == nil || lease.helper == nil || !errors.Is(err, ceph.ErrInvalidRequest) || !errors.Is(err, stuck) || !errors.Is(err, ceph.ErrEnvironmentUnavailable) {
			t.Fatalf("lease %v: %v", lease, err)
		}
		if again, _, err := limit.apply(true); again != lease || !errors.Is(err, ErrPreviousFault) {
			t.Fatalf("the kept helper is not registered: %v", err)
		}
		*limit.remove = nil
		if err := restore(t.Context()); err != nil || !lease.complete || limit.changes() != 0 {
			t.Fatalf("Restore: %v after %d changes", err, limit.changes())
		}
	})
}

func TestRefusedLimitKeepsAnUnconfirmedCommand(t *testing.T) {
	refusedLimits(t, func(t *testing.T, limit refusedLimit) {
		*limit.baseline = &supervised.NotStoppedError{Marker: "owned", Err: context.Canceled}
		lease, _, err := limit.apply(true)
		if lease == nil || lease.pending != "owned" || *limit.removed != 0 || !errors.Is(err, context.Canceled) {
			t.Fatalf("lease %v, %d removals: %v", lease, *limit.removed, err)
		}
	})
}

func TestCgroupHelperRemovalErrorsAreClassified(t *testing.T) {
	failed := errors.New("engine is gone")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx      context.Context
		category error
	}{{t.Context(), ceph.ErrEnvironmentUnavailable}, {canceled, context.Canceled}} {
		h := cgroupHelper{helper: &memoryTestContainer{err: failed}}
		err := h.remove(tc.ctx)
		if h.helper == nil || !errors.Is(err, failed) || !errors.Is(err, tc.category) || errors.Is(err, ceph.ErrEnvironmentUnavailable) != (tc.category == ceph.ErrEnvironmentUnavailable) {
			t.Errorf("removal: %v, want %v", err, tc.category)
		}
	}
}
