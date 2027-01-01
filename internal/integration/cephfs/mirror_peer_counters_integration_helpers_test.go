package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// Each fixture owns one peer and one directory. Compare the stable work
// totals at a checkpoint (or during a confirmed stall) to a separate dump.
func readCephFSPeerCounters(t *testing.T, ctx context.Context, d *cephfsmirror.Daemon, expected cephfsmirror.DirectoryStatus) cephfsmirror.PeerCounters {
	t.Helper()
	got, err := d.PeerCounters(ctx, expected.PeerID)
	if err != nil {
		t.Fatal(err)
	}
	if got.PeerID != expected.PeerID || got.SourceFilesystemID != expected.SourceFilesystemID || got.SourceFilesystem != expected.SourceFilesystem ||
		got.DestinationFilesystem != expected.DestinationFilesystem || got.DestinationSite != "destination" || got.ContainerID != d.GetContainerID() ||
		got.StartedAt == "" || got.SessionAddress == "" || got.PeerGeneration == 0 {
		t.Fatalf("wrong peer binding: %+v", got)
	}
	const group = "cephfs_mirror_peers"
	raw := harness.MultiClusterExecOutput(t, ctx, d, "ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "counter", "dump")
	var dump map[string][]struct {
		Labels   map[string]string `json:"labels"`
		Counters struct {
			Synced  *uint64 `json:"snaps_synced"`
			Renamed *uint64 `json:"snaps_renamed"`
			Deleted *uint64 `json:"snaps_deleted"`
			Failed  *uint64 `json:"sync_failures"`
			Bytes   *uint64 `json:"sync_bytes"`
			Average struct {
				Count *uint64     `json:"avgcount"`
				Sum   json.Number `json:"sum"`
			} `json:"avg_sync_time"`
		} `json:"counters"`
	}
	if err := json.Unmarshal(raw, &dump); err != nil || len(dump[group]) != 1 {
		t.Fatalf("native peer rows: %+v, %v", dump[group], err)
	}
	row := dump[group][0]
	l, c := row.Labels, row.Counters
	if l["source_fscid"] != strconv.Itoa(expected.SourceFilesystemID) || l["source_filesystem"] != expected.SourceFilesystem ||
		l["peer_cluster_name"] != got.DestinationSite || l["peer_cluster_filesystem"] != expected.DestinationFilesystem ||
		c.Synced == nil || *c.Synced != got.SnapshotsSynced || c.Renamed == nil || *c.Renamed != got.SnapshotsRenamed ||
		c.Deleted == nil || *c.Deleted != got.SnapshotsDeleted || c.Failed == nil || *c.Failed != got.SyncFailures ||
		c.Bytes == nil || *c.Bytes != got.SyncBytes ||
		got.AverageSyncTime == nil || c.Average.Count == nil || *c.Average.Count != got.AverageSyncTime.Count || c.Average.Sum != got.AverageSyncTime.Sum {
		t.Fatalf("native peer row %+v differs from %+v", row, got)
	}
	snapshot, err := d.Counters(ctx, group)
	if err != nil || snapshot.ContainerID != got.ContainerID ||
		snapshot.StartedAt != got.StartedAt || len(snapshot.Rows) != 1 || snapshot.Rows[0].Labels["source_fscid"] != l["source_fscid"] {
		t.Fatalf("peer snapshot %+v: %v", snapshot, err)
	}
	t.Logf("peer %s synced=%d failures=%d bytes=%d average=%+v", got.PeerID, got.SnapshotsSynced, got.SyncFailures, got.SyncBytes, *got.AverageSyncTime)
	return got
}

// requireNoCephFSPeerCounters proves that d keeps no per-peer counters, and
// that both reads say so. Without schema, d has no counter schema command and
// no mirror counters at all. With it, the schema lacks the peer group.
func requireNoCephFSPeerCounters(t *testing.T, ctx context.Context, d *cephfsmirror.Daemon, peerID string, schema bool) {
	t.Helper()
	socket := func(args ...string) string {
		return string(harness.MultiClusterExecOutput(t, ctx, d, append([]string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok"}, args...)...))
	}
	if schema {
		if groups := socket("counter", "schema"); !strings.HasPrefix(strings.TrimSpace(groups), "{") || strings.Contains(groups, "cephfs_mirror_peers") {
			t.Fatalf("counter schema of a daemon expected to lack peer counters: %s", groups)
		}
		if got, err := d.PeerCounters(ctx, peerID); !errors.Is(err, ceph.ErrCounterMissing) {
			t.Fatalf("peer counters without their group: %+v, %v; want ErrCounterMissing", got, err)
		}
		if got, err := d.Counters(ctx, "cephfs_mirror_peers"); !errors.Is(err, ceph.ErrCounterMissing) {
			t.Fatalf("peer counter group without a row: %+v, %v; want ErrCounterMissing", got, err)
		}
		t.Logf("peer %s: the daemon has a counter schema without peer counters", peerID)
		return
	}
	if commands := socket("help"); !strings.Contains(commands, `"perf dump"`) || strings.Contains(commands, `"counter schema"`) {
		t.Fatalf("commands of a daemon expected to lack counter schema: %s", commands)
	}
	if dump := socket("perf", "dump"); !strings.Contains(dump, `"cct"`) || strings.Contains(dump, "cephfs_mirror") {
		t.Fatalf("perf dump of a daemon expected to keep no mirror counters: %s", dump)
	}
	if got, err := d.PeerCounters(ctx, peerID); !errors.Is(err, ceph.ErrUnsupported) {
		t.Fatalf("peer counters without counter schema: %+v, %v; want ErrUnsupported", got, err)
	}
	if got, err := d.Counters(ctx, "cephfs_mirror_peers"); !errors.Is(err, ceph.ErrUnsupported) {
		t.Fatalf("peer counter group without counter schema: %+v, %v; want ErrUnsupported", got, err)
	}
	t.Logf("peer %s: the daemon keeps no mirror counters", peerID)
}

func checkCephFSPeerProgress(t *testing.T, before, after cephfsmirror.PeerCounters) {
	t.Helper()
	if before.StartedAt != after.StartedAt || before.ContainerID != after.ContainerID || before.SessionAddress != after.SessionAddress || before.PeerGeneration != after.PeerGeneration || after.SnapshotsSynced != before.SnapshotsSynced+1 || after.SyncBytes <= before.SyncBytes ||
		after.SyncFailures < before.SyncFailures || after.AverageSyncTime.Count != before.AverageSyncTime.Count+1 {
		t.Fatalf("expected one more snapshot in a continuous peer session: before %+v, after %+v", before, after)
	}
}
