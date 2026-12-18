package mirror_test

import (
	"context"
	"fmt"

	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// A slow checkpoint can leave the failure counter unchanged. Compare samples
// from a continuous replayer lifetime, then check the checkpoint and contents
// separately. The test supplies its running fixture and recovery step.
func ExampleDaemon_PeerCounters() {
	observe := func(ctx context.Context, d *cephfsmirror.Daemon, peerID string, recoverLink func()) error {
		before, err := d.PeerCounters(ctx, peerID)
		if err != nil {
			return err
		}
		recoverLink()
		after, err := d.PeerCounters(ctx, peerID)
		if err != nil {
			return err
		}
		if before.ContainerID != after.ContainerID || before.StartedAt != after.StartedAt ||
			before.SessionAddress != after.SessionAddress || before.PeerGeneration != after.PeerGeneration ||
			after.SyncFailures < before.SyncFailures || after.SnapshotsSynced < before.SnapshotsSynced {
			return fmt.Errorf("peer counters need a new baseline")
		}
		fmt.Printf("peer recorded %d failures and synchronized %d snapshots\n", after.SyncFailures-before.SyncFailures, after.SnapshotsSynced-before.SnapshotsSynced)
		return nil
	}
	_ = observe
}
