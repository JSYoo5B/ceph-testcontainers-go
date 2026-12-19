package fault

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestZoneLeaseRetriesPartialRecovery(t *testing.T) {
	var first, second int
	lease := &ZoneLease{undo: []func(context.Context) error{
		func(context.Context) error { first++; return nil },
		func(ctx context.Context) error { second++; return ctx.Err() },
	}}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := lease.Restore(canceled); !errors.Is(err, context.Canceled) || first != 1 || second != 1 {
		t.Fatalf("partial restore %d/%d: %v", first, second, err)
	}
	if err := lease.Restore(t.Context()); err != nil || second != 2 {
		t.Fatalf("retry %d: %v", second, err)
	}
}

func TestZoneFaultRequiresCluster(t *testing.T) {
	for _, apply := range []func(context.Context, *ceph.Container, string) (*ZoneLease, error){IsolateZone, PauseZone, CrashZone} {
		if lease, err := apply(t.Context(), nil, "a"); err == nil || lease != nil {
			t.Fatalf("missing cluster: %v %v", lease, err)
		}
	}
}
