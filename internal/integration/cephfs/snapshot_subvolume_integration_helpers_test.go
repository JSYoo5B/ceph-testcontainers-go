package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func testCephFSSubvolumes(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	const filesystem, extraPool = "subvolumes", "subvolumes-additional"
	options := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{
		Name: filesystem, AdditionalDataPools: []ceph.PoolConfig{{Name: extraPool}},
	})}
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, options...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	countsDeletions := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityFSVolumeInfo)
	if !countsDeletions {
		_, err := fs.PendingSubvolumeDeletions(ctx)
		_ = harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityFSVolumeInfo, "read pending subvolume deletions")
	}
	group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "tenant", SizeBytes: 32 << 20, DataPool: extraPool})
	groupName := groupNameOf(group)
	config := subvolume.Config{Name: "data", GroupName: groupName, SizeBytes: 1 << 20, NamespaceIsolated: true}
	// The same name in the default group has a different path, layout and data.
	// Without a named group the neighbor needs its own name, and the subvolume
	// selects the additional pool that it otherwise inherits.
	neighborName, wantGroups := config.Name, []string{"tenant"}
	wantNames := map[string][]string{"": {"data"}, "tenant": {"data"}}
	if group == nil {
		config.DataPool = extraPool
		neighborName, wantGroups = "neighbor", nil
		wantNames = map[string][]string{"": {"data", "neighbor"}}
		t.Log("group layout inheritance, group quota and same-name isolation not checked: the release has no named groups")
	}
	volume, err := subvolume.Create(ctx, fs, config)
	if err != nil {
		t.Fatal(err)
	}
	info, err := subvolume.Info(ctx, fs, volume.Name, groupName)
	if err != nil || info.Path != volume.Path || info.DataPool != extraPool || info.PoolNamespace == "" || info.QuotaBytes != 1<<20 || info.State != "complete" {
		t.Fatalf("created subvolume has unexpected native metadata: %+v error=%v", info, err)
	}
	if group != nil {
		groupInfo, err := subvolume.GroupInfo(ctx, fs, group.Name)
		if err != nil || groupInfo.DataPool != extraPool || groupInfo.QuotaBytes != 32<<20 || groupInfo.Path != group.Path {
			t.Fatalf("unexpected native group metadata: %+v error=%v", groupInfo, err)
		}
		if duplicate, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: group.Name, SizeBytes: 1, DataPool: fs.DataPool}); err == nil || duplicate != nil {
			t.Fatal("duplicate group accepted and could have changed quota/layout")
		}
	}
	if duplicate, err := subvolume.Create(ctx, fs, subvolume.Config{Name: volume.Name, GroupName: groupName, SizeBytes: 1, DataPool: fs.DataPool}); err == nil || duplicate != nil {
		t.Fatal("duplicate subvolume accepted and could have changed quota/layout")
	}
	unchanged, err := subvolume.Info(ctx, fs, volume.Name, groupName)
	if err != nil || unchanged.Path != info.Path || unchanged.QuotaBytes != info.QuotaBytes || unchanged.PoolNamespace != info.PoolNamespace || unchanged.DataPool != info.DataPool {
		t.Fatalf("duplicate request altered subvolume: %+v error=%v", unchanged, err)
	}

	defaultSubvolume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: neighborName})
	if err != nil || defaultSubvolume.Path == volume.Path {
		t.Fatalf("default group did not isolate subvolume %q: %+v error=%v", neighborName, defaultSubvolume, err)
	}
	defaultInfo, err := subvolume.Info(ctx, fs, defaultSubvolume.Name, "")
	if err != nil || defaultInfo.DataPool != fs.DataPool || defaultInfo.QuotaBytes != 0 {
		t.Fatalf("default subvolume did not inherit default layout/unlimited quota: %+v error=%v", defaultInfo, err)
	}
	groups, err := subvolume.GroupNames(ctx, fs)
	if err != nil || !slices.Equal(groups, wantGroups) {
		t.Fatalf("unexpected groups: %v error=%v", groups, err)
	}
	for groupName, want := range wantNames {
		names, err := subvolume.Names(ctx, fs, groupName)
		if err != nil || !slices.Equal(names, want) {
			t.Fatalf("unexpected group %q subvolumes: %v error=%v, want %v", groupName, names, err, want)
		}
	}

	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "seed", "tenant", 1<<20)
	cephFSSubvolumeIO(t, ctx, client, filesystem, defaultInfo, "seed", "default", 0)
	objects := cephFSSubvolumeExec(t, ctx, client, "rados", "-p", extraPool, "-N", info.PoolNamespace, "ls")
	if len(strings.TrimSpace(string(objects))) == 0 {
		t.Fatal("namespace-isolated file has no objects in the selected additional data pool")
	}
	// Native libcephfs must reject an oversize write, rather than merely expose
	// the quota xattr. The same payload succeeds in the unlimited neighbor, and
	// existing bytes remain readable in fresh sessions throughout the denial.
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "quota-denied", "tenant", 1<<20)
	cephFSSubvolumeIO(t, ctx, client, filesystem, defaultInfo, "grow", "default", 0)
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "verify", "tenant", 1<<20)
	if err := volume.Resize(ctx, 8<<20); err != nil {
		t.Fatal(err)
	}
	if group != nil {
		// Once the subvolume limit is larger than the write, independently prove
		// that its enclosing group's smaller quota also constrains the native client.
		if err := group.Resize(ctx, 1<<20); err != nil {
			t.Fatal(err)
		}
		groupInfo, err := subvolume.GroupInfo(ctx, fs, group.Name)
		if err != nil || groupInfo.QuotaBytes != 1<<20 || groupInfo.Path != group.Path {
			t.Fatalf("group quota did not shrink above existing usage: %+v error=%v", groupInfo, err)
		}
		info, err = subvolume.Info(ctx, fs, volume.Name, group.Name)
		if err != nil || info.QuotaBytes != 8<<20 {
			t.Fatalf("subvolume quota did not grow: %+v error=%v", info, err)
		}
		cephFSSubvolumeIO(t, ctx, client, filesystem, info, "group-quota-denied", "tenant", 8<<20,
			groupInfo.Path, strconv.FormatInt(groupInfo.QuotaBytes, 10))
		cephFSSubvolumeIO(t, ctx, client, filesystem, defaultInfo, "verify-grown", "default", 0)
		if err := group.Resize(ctx, 64<<20); err != nil {
			t.Fatal(err)
		}
	}
	info, err = subvolume.Info(ctx, fs, volume.Name, groupName)
	if err != nil || info.QuotaBytes != 8<<20 {
		t.Fatalf("subvolume quota did not grow: %+v error=%v", info, err)
	}
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "grow", "tenant", 8<<20)
	cephFSSubvolumeIO(t, ctx, client, filesystem, defaultInfo, "verify-grown", "default", 0)
	// Quota accounting is asynchronous. Wait for native usage before checking
	// --no_shrink, then prove the rejected limit preserved every existing byte.
	usageCtx, usageCancel := context.WithTimeout(ctx, 30*time.Second)
	defer usageCancel()
	for {
		info, err = subvolume.Info(usageCtx, fs, volume.Name, groupName)
		if err == nil && info.BytesUsed >= (256<<10)+(2<<20) {
			break
		}
		select {
		case <-usageCtx.Done():
			t.Fatalf("native subvolume usage did not settle: %+v error=%v", info, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	var nativeFailure *ceph.NativeFailure
	if err := volume.Resize(ctx, 64); !errors.As(err, &nativeFailure) {
		t.Fatalf("subvolume quota shrank below used bytes (want native failure, got %v)", err)
	}
	if group != nil {
		if err := group.Resize(ctx, 64); !errors.As(err, &nativeFailure) {
			t.Fatalf("group quota shrank below used bytes (want native failure, got %v)", err)
		}
	}
	if err := volume.Resize(ctx, 0); err != nil {
		t.Fatal(err)
	}
	info, err = subvolume.Info(ctx, fs, volume.Name, groupName)
	if err != nil || info.QuotaBytes != 0 {
		t.Fatalf("subvolume quota did not become unlimited: %+v error=%v", info, err)
	}
	if group != nil {
		if err := group.Resize(ctx, 0); err != nil {
			t.Fatal(err)
		}
		groupInfo, err := subvolume.GroupInfo(ctx, fs, group.Name)
		if err != nil || groupInfo.QuotaBytes != 0 {
			t.Fatalf("group quota did not become unlimited: %+v error=%v", groupInfo, err)
		}
	}
	// Pause on this dedicated cluster before the final client checks. Verify
	// the actual backlog below, independently of the stored MGR setting.
	// A release without the option cannot hold the backlog: the release
	// table selects that, the write is left out, and only the drained counts
	// are checked. An older release has no count to read.
	if countsDeletions {
		requirePendingDeletions(t, ctx, cluster, fs, 0)
	}
	hold := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSPausePurging)
	var pause *override.ConfigHandle
	if hold {
		pause, err = override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/pause_purging", Value: "true"})
		if pause != nil {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if err := pause.Restore(cleanup); err != nil {
					t.Errorf("restore purge setting: %v", err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
	} else {
		t.Log("held deletion backlog not applicable: the release has no mgr/volumes/pause_purging")
	}
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "verify-grown", "tenant", 0)
	if group != nil {
		if err := group.Remove(ctx); err == nil {
			t.Fatal("nonempty group was removed")
		}
	}
	if err := (&subvolume.Subvolume{Name: volume.Name, GroupName: groupName, FilesystemName: filesystem, Path: volume.Path}).Remove(ctx); err == nil {
		t.Fatal("unowned public descriptor removed a native subvolume")
	}

	copyBeforeRemoval := *volume
	if err := volume.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (&copyBeforeRemoval).Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (&copyBeforeRemoval).Resize(ctx, 1<<20); err == nil {
		t.Fatal("copied removed handle accepted resize")
	}
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "absent", "tenant", 0)
	if err := defaultSubvolume.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if hold {
		requirePendingDeletions(t, ctx, cluster, fs, 2)
		if err := pause.Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if countsDeletions {
		requirePendingDeletions(t, ctx, cluster, fs, 0)
	}
	if group != nil {
		copyGroupBeforeRemoval := *group
		if err := group.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		// Recreating a name must not let a stale copied handle affect the new group.
		replacementGroup, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "tenant"})
		if err != nil {
			t.Fatal(err)
		}
		if err := (&copyGroupBeforeRemoval).Remove(ctx); err != nil {
			t.Fatal(err)
		}
		groups, err = subvolume.GroupNames(ctx, fs)
		if err != nil || !slices.Equal(groups, []string{"tenant"}) {
			t.Fatal("stale handle affected replacement group")
		}
		if err := replacementGroup.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	groups, err = subvolume.GroupNames(ctx, fs)
	if err != nil || len(groups) != 0 {
		t.Fatalf("named group remained after removal: %v error=%v", groups, err)
	}
	for _, groupName := range []string{""} {
		names, err := subvolume.Names(ctx, fs, groupName)
		if err != nil || len(names) != 0 {
			t.Fatalf("subvolume remained after removal: %v error=%v", names, err)
		}
	}
	if status, err := fs.MDSStatus(ctx); err != nil || len(status.Active) != 1 {
		t.Fatalf("subvolume removal damaged filesystem: %+v error=%v", status, err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("native CephFS volumes (named group %t, deletion counts %t): existing filesystem/MDS/pools, isolation from the default-group neighbor, selected additional pool and RADOS namespace, duplicate refusal, actual EDQUOT write denial with preexisting bytes and independent neighbor retained, quota extension recovered the same payload in a fresh session, unlimited/no-shrink, safe removal and copied-handle protection passed", group != nil, countsDeletions)
}

// Compare two sequential reads at a stable endpoint. While draining, a
// transient nonzero sample is expected and cannot identify either volume.
func requirePendingDeletions(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem, want uint64) {
	t.Helper()
	type counts struct{ Fixture, Native uint64 }
	seen, err := harness.Observe(ctx, 45*time.Second, 20*time.Second, time.Second, func(probe context.Context) (counts, bool, error) {
		got, err := fs.PendingSubvolumeDeletions(probe)
		if err != nil {
			return counts{}, false, err
		}
		data, err := cluster.Ceph(probe, "fs", "volume", "info", fs.FilesystemName, "--format", "json")
		if err != nil {
			return counts{}, false, err
		}
		var native map[string]json.RawMessage
		if err := json.Unmarshal(data, &native); err != nil {
			return counts{}, false, err
		}
		count, err := strconv.ParseUint(string(native["pending_subvolume_deletions"]), 10, 64)
		return counts{got, count}, got == want && count == want, err
	})
	if err != nil {
		t.Fatalf("pending subvolume deletions: %+v want=%d: %v", seen.Value, want, err)
	}
	t.Logf("pending subvolume deletions: %+v", seen.Value)
}

func cephFSSubvolumeIO(t *testing.T, parent context.Context, client testcontainers.Container, filesystem string, info *subvolume.Metadata, phase, token string, quota int64, ancestorQuota ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	args := []string{"python3", "-c", cephFSSubvolumeIOScript, filesystem, info.Path, info.DataPool, info.PoolNamespace, phase, token, strconv.FormatInt(quota, 10)}
	args = append(args, ancestorQuota...)
	code, reader, err := client.Exec(ctx, args, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || code != 0 {
		t.Fatalf("fresh native CephFS subvolume %s: exit=%d error=%v output=%s", phase, code, err, data)
	}
	var proof struct {
		Phase       string `json:"phase"`
		Path        string `json:"path"`
		DataPool    string `json:"data_pool"`
		Namespace   string `json:"namespace"`
		Quota       int64  `json:"quota"`
		DenialErrno int    `json:"denial_errno"`
		DenialType  string `json:"denial_type"`
		DeniedBytes int64  `json:"denied_bytes"`
		LimitPath   string `json:"limit_path"`
		LimitQuota  int64  `json:"limit_quota"`
	}
	if err := json.Unmarshal(data, &proof); err != nil {
		t.Fatalf("invalid native proof: %s error=%v", data, err)
	}
	if proof.Phase != phase || proof.Path != info.Path || proof.DataPool != info.DataPool || proof.Namespace != info.PoolNamespace || proof.Quota != quota {
		t.Fatalf("native subvolume proof differs from requested fixture: %s", data)
	}
	if phase == "quota-denied" || phase == "group-quota-denied" {
		if proof.DenialErrno != 122 || proof.DenialType != "DiskQuotaExceeded" || proof.DeniedBytes != 2<<20 {
			t.Fatalf("expected exact native EDQUOT write/fsync refusal: %s", data)
		}
		if phase == "quota-denied" && (proof.LimitPath != info.Path || proof.LimitQuota != quota) {
			t.Fatalf("subvolume denial did not confirm the limiting quota: %s", data)
		}
		if phase == "group-quota-denied" && (len(ancestorQuota) != 2 || proof.LimitPath != ancestorQuota[0] || strconv.FormatInt(proof.LimitQuota, 10) != ancestorQuota[1] || proof.LimitQuota >= quota) {
			t.Fatalf("group denial did not confirm the independent ancestor limit: %s", data)
		}
	}
	t.Logf("native subvolume session: %s", strings.TrimSpace(string(data)))
}

func cephFSSubvolumeExec(t *testing.T, parent context.Context, client testcontainers.Container, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	code, reader, err := client.Exec(ctx, args, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || code != 0 {
		t.Fatalf("native subvolume command %v: exit=%d error=%v output=%s", args, code, err, data)
	}
	return data
}

// Ceph v20.2.4 Client::_write checks is_quota_bytes_exceeded before submitting
// the write and returns EDQUOT; the Python binding maps it to DiskQuotaExceeded.
// ENOSPC would also describe a full OSD pool and is not quota evidence here.
// https://github.com/ceph/ceph/blob/v20.2.4/src/client/Client.cc#L11041-L11045
// https://github.com/ceph/ceph/blob/v20.2.4/src/pybind/cephfs/cephfs.pyx#L208-L223
const cephFSSubvolumeIOScript = `import cephfs, errno, hashlib, json, os, sys, threading
filesystem, root, pool, namespace, phase, token, quota = sys.argv[1:8]
ancestor = sys.argv[8:]
assert len(ancestor) in (0, 2), 'invalid ancestor quota arguments'
deadline = threading.Timer(45, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '25')
fs.conf_set('rados_osd_op_timeout', '15')
# Without this option (before 17.2.4) the client always enforces quotas.
# conf_get returns None for an unknown option.
if fs.conf_get('client_quota') is not None:
    fs.conf_set('client_quota', 'true')
fs.mount(filesystem_name=filesystem.encode())
seed = (token.encode() + bytes(range(256))) * 1024
seed = (seed * 2)[:256 << 10]
growth = bytes((value ^ 0x5a) for value in range(256)) * 8192
denial = {}
def read(name, expected):
    fd = fs.open(root + '/' + name, os.O_RDONLY)
    try:
        assert fs.read(fd, 0, len(expected) + 1) == expected, 'subvolume bytes changed'
    finally:
        fs.close(fd)
def write(name, data):
    fd = fs.open(root + '/' + name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        assert fs.write(fd, data, 0) == len(data), 'short write'
        fs.fsync(fd, False)
    finally:
        fs.close(fd)
try:
    if phase == 'absent':
        try:
            fs.stat(root)
        except cephfs.ObjectNotFound:
            pass
        else:
            raise AssertionError('removed subvolume path remains')
    else:
        if phase == 'seed':
            write('baseline', seed)
        read('baseline', seed)
        if phase in ('quota-denied', 'group-quota-denied'):
            assert int(fs.getxattr(root, 'ceph.quota.max_bytes')) == int(quota), 'subvolume quota is not active'
            limit_root, limit_quota = (root, int(quota))
            if phase == 'group-quota-denied':
                assert len(ancestor) == 2, 'missing group quota evidence'
                limit_root, limit_quota = ancestor[0], int(ancestor[1])
                assert root.startswith(limit_root + '/'), 'group quota is not an ancestor'
                assert int(quota) > len(growth), 'subvolume quota could explain group denial'
            assert 0 < limit_quota < len(growth), 'write does not exceed the intended quota'
            assert int(fs.getxattr(limit_root, 'ceph.quota.max_bytes')) == limit_quota, 'limiting quota is not active'
            # Open must succeed; permission, transport and full-pool failures
            # must never be accepted as the requested quota refusal.
            target = root + '/after-resize'
            fd = fs.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                try:
                    assert fs.write(fd, growth, 0) == len(growth), 'short quota probe write'
                    fs.fsync(fd, False)
                except cephfs.DiskQuotaExceeded as exc:
                    assert exc.errno == errno.EDQUOT, 'quota refusal has unexpected errno'
                    denial = {'denial_errno': exc.errno, 'denial_type': type(exc).__name__, 'denied_bytes': len(growth), 'limit_path': limit_root, 'limit_quota': limit_quota}
                else:
                    raise AssertionError('quota admitted an oversized durable write')
                assert fs.stat(target).st_size == 0, 'rejected quota write changed file size'
            finally:
                fs.close(fd)
            fs.unlink(target)
            read('baseline', seed)
        if phase == 'grow':
            write('after-resize', growth)
        if phase in ('grow', 'verify-grown'):
            read('after-resize', growth)
        try:
            actual_quota = int(fs.getxattr(root, 'ceph.quota.max_bytes'))
        except cephfs.NoData:
            actual_quota = 0
        assert actual_quota == int(quota), 'native quota xattr mismatch'
        assert fs.getxattr(root + '/baseline', 'ceph.file.layout.pool_name').decode() == pool, 'file data pool mismatch'
        try:
            actual_namespace = fs.getxattr(root + '/baseline', 'ceph.file.layout.pool_namespace').decode()
        except cephfs.NoData:
            actual_namespace = ''
        assert actual_namespace == namespace, 'file namespace mismatch'
    print(json.dumps({'phase': phase, 'path': root, 'data_pool': pool, 'namespace': namespace, 'quota': int(quota), 'baseline_sha256': hashlib.sha256(seed).hexdigest(), 'growth_bytes': len(growth), **denial}))
finally:
    fs.shutdown()
    deadline.cancel()
`
