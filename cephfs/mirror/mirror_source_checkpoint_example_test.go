package mirror_test

import (
	"context"
	"fmt"

	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// The checkpoint is captured while no receiver runs and outlives the outage.
// If the service replaces the snapshot under the same name, the wait ends
// with SourceNameReplaced instead of accepting the new one. The test supplies
// its running fixture, the service actions and the destination check. This
// example is compiled, not run.
func ExampleContainer_CaptureSourceSnapshot() {
	catchUp := func(ctx context.Context, mirror *cephfsmirror.Container, takeSnapshot, compareDestination func(name string) error) error {
		if err := mirror.Stop(ctx, nil); err != nil {
			return err
		}
		if err := takeSnapshot("nightly"); err != nil {
			return err
		}
		checkpoint, err := mirror.CaptureSourceSnapshot(ctx, "/data", "nightly")
		if err != nil {
			return err
		}
		if err := mirror.Start(ctx); err != nil {
			return err
		}
		status, err := checkpoint.WaitSynced(ctx)
		if err != nil {
			return fmt.Errorf("snapshot %+v (source name %q, last synced %+v): %w", checkpoint.Snapshot(), status.Source, status.Directory.LastSyncedSnapshot, err)
		}
		return compareDestination("nightly")
	}
	_ = catchUp
}
