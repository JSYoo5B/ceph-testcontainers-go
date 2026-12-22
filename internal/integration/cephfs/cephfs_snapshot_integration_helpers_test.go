//go:build all || (integration && features)

package cephfs_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

func testCephFSSubvolumeSnapshotsAndClones(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	const filesystem, extraPool = "snapshots", "snapshots-additional"
	delayed := harness.CloneTimelineIdentity{Filesystem: filesystem, Group: "restores", Name: "restored", Incarnation: 1}
	otherPool := harness.CloneTimelineIdentity{Filesystem: filesystem, Name: "other-pool", Incarnation: 1}
	timeline := harness.NewCloneTimeline("cephfs-snapshots-and-clones",
		harness.CloneTimelineClone{Identity: delayed, Expect: []string{harness.CloneTimelineSubmit, harness.CloneTimelinePending, harness.CloneTimelineDelayRestore, harness.CloneTimelineTerminal, harness.CloneTimelineDataCheck, harness.CloneTimelineFinalDataCheck, harness.CloneTimelineCleanup}},
		harness.CloneTimelineClone{Identity: otherPool, Expect: []string{harness.CloneTimelineSubmit, harness.CloneTimelineTerminal, harness.CloneTimelineDataCheck}})
	defer timeline.Emit(t)
	options := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{Name: filesystem,
		AdditionalDataPools: []ceph.PoolConfig{{Name: extraPool}},
	})}
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, options...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	group, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "restores"})
	if err != nil {
		t.Fatal(err)
	}
	source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "source", SizeBytes: 8 << 20, NamespaceIsolated: true})
	if err != nil {
		t.Fatal(err)
	}
	sourceInfo, err := subvolume.Info(ctx, fs, source.Name, source.GroupName)
	if err != nil {
		t.Fatal(err)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, source.Path, "", "seed", sourceInfo.DataPool, sourceInfo.PoolNamespace, 8<<20)
	if harness.CephFSSnapshotPathRefused(t, ctx, cluster, source) {
		return
	}
	snapshot, err := source.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	// List the same subvolume name in two groups. The default group's
	// fixture snapshot is a bystander to the two snapshots of the selected group.
	grouped, err := subvolume.Create(ctx, fs, subvolume.Config{Name: source.Name, GroupName: group.Name})
	if err != nil {
		t.Fatal(err)
	}
	groupedSnapshot, err := grouped.CreateSnapshot(ctx, "group-checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	harness.MustCeph(t, ctx, cluster, "fs", "subvolume", "snapshot", "create", filesystem, grouped.Name, "external", "--group_name", group.Name)
	names, err := grouped.Snapshots(ctx)
	if err != nil || !slices.Equal(slices.Sorted(slices.Values(names)), []string{"external", "group-checkpoint"}) {
		t.Fatalf("snapshots of %s/%s: %v, %v", group.Name, grouped.Name, names, err)
	}
	harness.MustCeph(t, ctx, cluster, "fs", "subvolume", "snapshot", "rm", filesystem, grouped.Name, "external", "--group_name", group.Name)
	if err := groupedSnapshot.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := grouped.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotInfo, err := subvolume.SnapshotInfo(ctx, fs, source.Name, source.GroupName, snapshot.Name)
	if err != nil || snapshotInfo.HasPendingClones || snapshotInfo.Path != snapshot.Path || snapshotInfo.DataPool != fs.DataPool {
		t.Fatalf("unexpected initial snapshot: %+v error=%v", snapshotInfo, err)
	}
	if duplicate, err := source.CreateSnapshot(ctx, snapshot.Name); err == nil || duplicate != nil {
		t.Fatal("duplicate snapshot accepted")
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, source.Path, snapshot.Path, "update-source", sourceInfo.DataPool, sourceInfo.PoolNamespace, 8<<20)
	if err := source.Remove(ctx); err == nil {
		t.Fatal("source subvolume removed while snapshot exists")
	}

	// Delay the native worker so even a small clone exposes source protection
	// and caller timeout behavior. The first job captures this delay before
	// the setting is restored for subsequent jobs.
	temporaryConfig := func(name, value string) *override.ConfigHandle {
		t.Helper()
		change, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: name, Value: value})
		t.Cleanup(func() {
			restoreCtx, restoreCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer restoreCancel()
			if err := change.Restore(restoreCtx); err != nil {
				t.Errorf("restore clone setting %s: %v", name, err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return change
	}
	noWait := temporaryConfig("mgr/volumes/snapshot_clone_no_wait", "false")
	delay := temporaryConfig("mgr/volumes/snapshot_clone_delay", "30")
	span := timeline.Begin(delayed, harness.CloneTimelineSubmit, "snapshot_clone_delay=30 snapshot_clone_no_wait=false")
	clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "restored", GroupName: group.Name})
	if err != nil {
		t.Fatal(err)
	}
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelinePending, "")
	status, err := clone.Status(ctx)
	if err != nil || status.State != "pending" || status.SourceSnapshot != snapshot.Name || status.SourceSubvolume != source.Name {
		t.Fatalf("native clone did not stay pending during delay: %+v error=%v", status, err)
	}
	snapshotInfo, err = subvolume.SnapshotInfo(ctx, fs, source.Name, source.GroupName, snapshot.Name)
	if err != nil || !snapshotInfo.HasPendingClones || !slices.Contains(snapshotInfo.PendingClones, subvolume.SnapshotPendingClone{Name: clone.Name, GroupName: clone.GroupName}) {
		latest, statusErr := clone.Status(ctx)
		t.Logf("latest clone status after missing source protection: %+v error=%v", latest, statusErr)
		t.Fatalf("source snapshot did not track pending clone: %+v error=%v", snapshotInfo, err)
	}
	if err := snapshot.Remove(ctx); err == nil {
		t.Fatal("owned snapshot removal accepted pending clone")
	}
	if _, err := cluster.Ceph(ctx, "fs", "subvolume", "snapshot", "rm", filesystem, source.Name, snapshot.Name); err == nil {
		t.Fatal("native snapshot removal accepted pending clone")
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	if target, err := clone.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) || target != nil {
		waitCancel()
		t.Fatalf("delayed clone was adopted or wait ignored caller deadline (want deadline, got %v)", err)
	}
	waitCancel()
	if duplicate, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: clone.Name, GroupName: clone.GroupName}); err == nil || duplicate != nil {
		t.Fatal("duplicate target accepted")
	}
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelineDelayRestore, "restores settings; the pending worker keeps its captured delay")
	if err := delay.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := noWait.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelineTerminal, "")
	restored, err := clone.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelineDataCheck, "")
	restoredInfo, err := subvolume.Info(ctx, fs, restored.Name, restored.GroupName)
	if err != nil || restoredInfo.Type != "clone" || restoredInfo.State != "complete" || restoredInfo.QuotaBytes != 8<<20 || restoredInfo.DataPool != sourceInfo.DataPool || restoredInfo.PoolNamespace != sourceInfo.PoolNamespace || restoredInfo.Path == source.Path {
		t.Fatalf("clone did not inherit snapshot quota/layout: %+v error=%v", restoredInfo, err)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, restored.Path, source.Path, "verify-clone", restoredInfo.DataPool, restoredInfo.PoolNamespace, 8<<20)
	cephFSSnapshotIO(t, ctx, client, filesystem, restored.Path, source.Path, "update-clone", restoredInfo.DataPool, restoredInfo.PoolNamespace, 8<<20)
	span.Ok()

	// A pool override selects a different filesystem data pool and native Ceph
	// intentionally clears the inherited pool namespace for the new copy.
	span = timeline.Begin(otherPool, harness.CloneTimelineSubmit, "settings restored")
	other, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "other-pool", DataPool: extraPool})
	if err != nil {
		t.Fatal(err)
	}
	span.Ok()
	span = timeline.Begin(otherPool, harness.CloneTimelineTerminal, "")
	otherVolume, err := other.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	span.Ok()
	span = timeline.Begin(otherPool, harness.CloneTimelineDataCheck, "")
	otherInfo, err := subvolume.Info(ctx, fs, otherVolume.Name, otherVolume.GroupName)
	if err != nil || otherInfo.QuotaBytes != 8<<20 || otherInfo.DataPool != extraPool || otherInfo.PoolNamespace != "" {
		t.Fatalf("pool override did not apply native quota/namespace semantics: %+v error=%v", otherInfo, err)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, otherVolume.Path, source.Path, "verify-clone", extraPool, "", 8<<20)
	snapshotInfo, err = subvolume.SnapshotInfo(ctx, fs, source.Name, source.GroupName, snapshot.Name)
	if err != nil || snapshotInfo.HasPendingClones {
		t.Fatalf("completed clones still protect source: %+v error=%v", snapshotInfo, err)
	}
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelineFinalDataCheck, "")
	copySnapshot := *snapshot
	if err := snapshot.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (&copySnapshot).Remove(ctx); err != nil {
		t.Fatal(err)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, source.Path, restored.Path, "verify-source", sourceInfo.DataPool, sourceInfo.PoolNamespace, 8<<20)
	cephFSSnapshotIO(t, ctx, client, filesystem, otherVolume.Path, source.Path, "verify-clone", extraPool, "", 8<<20)
	span.Ok()
	span = timeline.Begin(delayed, harness.CloneTimelineCleanup, "")
	for _, volume := range []*subvolume.Subvolume{restored, otherVolume, source} {
		if err := volume.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := group.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := clone.Wait(ctx); err == nil {
		t.Fatal("removed completed target was adopted again")
	}
	span.Ok()
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("native CephFS snapshot immutability, asynchronous clone/source protection, wait timeout retry, inherited quota/namespace, pool override, independent cloned writes and safe removal passed")
}

func cephFSSnapshotIO(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, root, other, phase, pool, namespace string, quota int64) {
	t.Helper()
	output := cephFSSubvolumeExec(t, ctx, client, "python3", "-c", cephFSSnapshotIOScript, filesystem, root, other, phase, pool, namespace)
	if !strings.Contains(string(output), `"phase"`) {
		t.Fatalf("missing native snapshot proof: %s", output)
	}
	t.Logf("native snapshot/clone session: %s (quota=%d)", strings.TrimSpace(string(output)), quota)
}

const cephFSSnapshotIOScript = `import cephfs, hashlib, json, os, sys, threading
filesystem, root, other, phase, pool, namespace = sys.argv[1:]
deadline = threading.Timer(45, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '25')
fs.conf_set('rados_osd_op_timeout', '15')
fs.mount(filesystem_name=filesystem.encode())
original = bytes(range(256)) * 2048
new_source = bytes(value ^ 0x5a for value in range(256)) * 2048
new_clone = bytes(value ^ 0xa5 for value in range(256)) * 2048
def read_at(directory, expected):
    fd = fs.open(directory + '/data', os.O_RDONLY)
    try:
        assert fs.read(fd, 0, len(expected) + 1) == expected, 'checkpoint/copy bytes differ'
    finally:
        fs.close(fd)
def write_at(directory, data, create=False):
    flags = os.O_WRONLY | os.O_TRUNC
    if create:
        flags |= os.O_CREAT | os.O_EXCL
    fd = fs.open(directory + '/data', flags, 0o600)
    try:
        assert fs.write(fd, data, 0) == len(data)
        fs.fsync(fd, 0)
    finally:
        fs.close(fd)
assert fs.getxattr(root, 'ceph.dir.layout.pool').decode() == pool
assert fs.getxattr(root, 'ceph.dir.layout.pool_namespace').decode() == namespace
if phase == 'seed':
    write_at(root, original, True)
    read_at(root, original)
elif phase == 'update-source':
    write_at(root, new_source)
    read_at(root, new_source)
    read_at(other, original)
elif phase == 'verify-clone':
    read_at(root, original)
    read_at(other, new_source)
elif phase == 'update-clone':
    write_at(root, new_clone)
    read_at(root, new_clone)
    read_at(other, new_source)
elif phase == 'verify-source':
    read_at(root, new_source)
    read_at(other, new_clone)
else:
    raise AssertionError('unknown phase')
fs.unmount()
fs.shutdown()
deadline.cancel()
print(json.dumps({'phase': phase, 'root': root, 'pool': pool, 'namespace': namespace, 'snapshot_sha256': hashlib.sha256(original).hexdigest()}))
`
