package harness

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

// Only a direct retention keeps the helper available for another attempt.
// An ambiguous release can stop it, making a second call return nil.
func onlyMountCopies(err error, kind kernelclient.Kind, record, point string) bool {
	u, ok := err.(*kernelclient.UnresolvedError)
	if !ok || len(u.Resources) != 1 || record == "" || point == "" {
		return false
	}
	r := u.Resources[0]
	return r.Kind == kind && r.ID == record &&
		r.Outcome == kernelclient.OutcomeRetained && len(r.Holders) > 0 &&
		len(WithoutInheritedCopies(r.Holders, point)) == 0
}

// RetryMountRelease retries a refused release only while the same record
// reports exclusively inherited mount copies. The caller captures the first
// refusal before retrying. Every retry must recheck the actual mount.
func RetryMountRelease(ctx context.Context, kind kernelclient.Kind, record, point string, err error, operation func(context.Context) error) error {
	retry, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for onlyMountCopies(err, kind, record, point) {
		select {
		case <-retry.Done():
			return errors.Join(err, retry.Err())
		case <-time.After(250 * time.Millisecond):
		}
		if retry.Err() != nil {
			return errors.Join(err, retry.Err())
		}
		err = operation(retry)
		if retry.Err() != nil {
			return errors.Join(err, retry.Err())
		}
	}
	return err
}

// TerminateKRBD releases a mapping after its consumers have exited.
func TerminateKRBD(t *testing.T, ctx context.Context, m *krbd.Container) error {
	t.Helper()
	return mountOperation(t, ctx, kernelclient.KindRBDMapping, m.RecordID, m.Mount.MountPoint, func(ctx context.Context) error { return m.Terminate(ctx) })
}

// TerminateCephFS releases a kernel mount after its consumers have exited.
func TerminateCephFS(t *testing.T, ctx context.Context, m *kernelmount.Container) error {
	t.Helper()
	return mountOperation(t, ctx, kernelclient.KindCephFSMount, m.RecordID, m.Mount.MountPoint, func(ctx context.Context) error { return m.Terminate(ctx) })
}

func mountOperation(t *testing.T, ctx context.Context, kind kernelclient.Kind, record, point string, op func(context.Context) error) error {
	t.Helper()
	err := op(ctx)
	if err != nil {
		t.Logf("KERNEL_MOUNT_ERROR %v", err)
	}
	return RetryMountRelease(ctx, kind, record, point, err, op)
}

// InspectAfterConsumers waits for inherited copies of the victim's mount
// using read-only inspections. Never replay a whole-engine Recover.
func InspectAfterConsumers(t *testing.T, ctx context.Context, img string, initial *kernelclient.Inventory, kind kernelclient.Kind, record, point string) (*kernelclient.Inventory, error) {
	t.Helper()
	inventory := initial
	inspect := func(ctx context.Context) error {
		next, err := kernelclient.Inspect(ctx, img)
		if err != nil {
			return err
		}
		inventory = next
		return mountRetention(inventory, kind, record)
	}
	var err error
	if initial == nil {
		err = inspect(ctx)
	} else {
		err = mountRetention(initial, kind, record)
	}
	if err != nil {
		t.Logf("KERNEL_MOUNT_INSPECT_ERROR %v", err)
		err = RetryMountRelease(ctx, kind, record, point, err, inspect)
	}
	return inventory, err
}

func mountRetention(inventory *kernelclient.Inventory, kind kernelclient.Kind, record string) error {
	for _, r := range inventory.Resources {
		if r.ID == record && r.Kind == kind && r.Outcome == kernelclient.OutcomeRetained {
			return &kernelclient.UnresolvedError{Op: "inspect mount after consumer exit", Resources: []kernelclient.Resource{r}}
		}
	}
	return nil
}
