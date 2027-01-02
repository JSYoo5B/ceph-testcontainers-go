package override

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// An apply and a Restore wait for the cluster mutex only until the caller's
// context ends: the apply returns a not-applied handle and the Restore keeps
// the override for a retry.
func TestOverridesWaitForTopologyOnlyUntilTheContextEnds(t *testing.T) {
	for _, kind := range overrideKinds {
		t.Run(kind.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _, apply := kind.setup(t)
				servicehook.Lock(c)
				short, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
				handle, err := apply(short)
				stop()
				servicehook.Unlock(c)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("apply ignored the caller deadline: %v", err)
				}
				if err := handle.Restore(t.Context()); err != nil {
					t.Fatalf("the not-applied handle owns something: %v", err)
				}

				if handle, err = apply(t.Context()); err != nil {
					t.Fatal(err)
				}
				servicehook.Lock(c)
				short, stop = context.WithTimeout(t.Context(), 20*time.Millisecond)
				err = handle.Restore(short)
				stop()
				servicehook.Unlock(c)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Restore ignored the caller deadline: %v", err)
				}
				if err := handle.Restore(t.Context()); err != nil {
					t.Fatalf("retry after the deadline: %v", err)
				}
			})
		})
	}
}

// An apply and a Restore queued behind the cluster mutex for longer than the
// startup timeout still succeed once the mutex is released: the startup
// timeout caps the operation, not the wait for the topology lock.
func TestOverridesStartTheirCapAfterTheTopologyLock(t *testing.T) {
	const timeout = 200 * time.Millisecond
	holdLonger := func(c *ceph.Container, run func() error) error {
		servicehook.Lock(c)
		release := time.AfterFunc(3*timeout, func() { servicehook.Unlock(c) })
		defer release.Stop()
		return run()
	}
	for _, kind := range overrideKinds {
		t.Run(kind.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _, apply := kind.setup(t)
				testhelper.TestSetStartupTimeout(c, timeout)
				var handle restorer
				if err := holdLonger(c, func() (err error) {
					handle, err = apply(t.Context())
					return err
				}); err != nil {
					t.Fatalf("apply queued behind the topology lock: %v", err)
				}
				if err := holdLonger(c, func() error { return handle.Restore(t.Context()) }); err != nil {
					t.Fatalf("Restore queued behind the topology lock: %v", err)
				}
			})
		})
	}
}
