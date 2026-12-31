package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func testCephFSRetainedSnapshotAndMetadataRecipe(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	const filesystem = "retained-recipe"
	options := []testcontainers.ContainerCustomizer{ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1 << 30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{Name: filesystem})}
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, options...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "tenants"})
	groupName := groupNameOf(group)
	grouped := func(args ...string) []string { return groupArgs("--group_name", groupName, args...) }
	customMetadata := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSCustomMetadata)
	if listed, err := mgrcommand.Listed(ctx, cluster, "fs", "subvolume", "metadata", "ls"); err != nil || listed != customMetadata {
		t.Fatalf("active MGR lists fs subvolume metadata ls = %t, %v, want %t", listed, err, customMetadata)
	}
	if !customMetadata {
		t.Log("custom metadata not checked: the release has no fs subvolume metadata")
	}
	source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "source", GroupName: groupName, SizeBytes: 8 << 20, NamespaceIsolated: true})
	if err != nil {
		t.Fatal(err)
	}
	sourceInfo, err := subvolume.Info(ctx, fs, source.Name, source.GroupName)
	if err != nil {
		t.Fatal(err)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, source.Path, "", "seed", sourceInfo.DataPool, sourceInfo.PoolNamespace, 8<<20)
	command := func(args ...string) []byte {
		t.Helper()
		data, err := cluster.Ceph(ctx, args...)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	metadata := func(name string) map[string]string {
		t.Helper()
		data := command(grouped("fs", "subvolume", "metadata", "ls", filesystem, name)...)
		var result map[string]string
		if err := json.Unmarshal(data, &result); err != nil || result == nil {
			t.Fatalf("native custom metadata=%s error=%v", data, err)
		}
		return result
	}
	if customMetadata {
		command(grouped("fs", "subvolume", "metadata", "set", filesystem, source.Name, "CaseKey", "original-value")...)
		if metadata(source.Name)["casekey"] != "original-value" {
			t.Fatal("native metadata keys were not normalized to lower case")
		}
	}
	// File quotas also work on releases without snapshot getpath.
	t.Run("file-quota", func(t *testing.T) {
		exerciseOwnedFileQuota(t, ctx, fs, client, source)
	})
	exerciseOwnedRetention(t, ctx, fs, client, groupName)
	snapshot, err := source.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	frozenPath := func() string {
		t.Helper()
		words := []string{"fs", "subvolume", "snapshot", "getpath"}
		listed, err := mgrcommand.Listed(ctx, cluster, words...)
		if err != nil {
			t.Fatal(err)
		}
		if listed {
			defer mgrcommand.Hide(cluster, words...)()
		}
		info, err := subvolume.SnapshotInfo(ctx, fs, source.Name, groupName, snapshot.Name)
		if err != nil {
			t.Fatal(err)
		}
		if listed {
			raw := command(grouped("fs", "subvolume", "snapshot", "getpath", filesystem, source.Name, snapshot.Name)...)
			if strings.TrimSpace(string(raw)) != info.Path {
				t.Fatalf("getpath %q differs from readdir %q", raw, info.Path)
			}
		}
		if info.Path != snapshot.Path {
			t.Fatalf("frozen path changed from %q to %q", snapshot.Path, info.Path)
		}
		return info.Path
	}
	frozenPath()
	if customMetadata {
		data := command(grouped("fs", "subvolume", "snapshot", "metadata", "ls", filesystem, source.Name, snapshot.Name)...)
		var initialSnapshotMetadata map[string]string
		if err := json.Unmarshal(data, &initialSnapshotMetadata); err != nil || len(initialSnapshotMetadata) != 0 {
			t.Fatal("source custom metadata was copied into a snapshot", string(data), err)
		}
		command(grouped("fs", "subvolume", "snapshot", "metadata", "set", filesystem, source.Name, snapshot.Name, "CheckpointLabel", "frozen-label")...)
		command(grouped("fs", "subvolume", "metadata", "set", filesystem, source.Name, "CaseKey", "new-source-value")...)
	}
	cephFSSnapshotIO(t, ctx, client, filesystem, source.Path, snapshot.Path, "update-source", sourceInfo.DataPool, sourceInfo.PoolNamespace, 8<<20)
	// Retention removes only the live incarnation and its custom metadata. Ceph
	// keeps a snapshot-retained descriptor, while no live getpath remains.
	command(grouped("fs", "subvolume", "rm", filesystem, source.Name, "--retain-snapshots")...)
	retained, err := subvolume.Info(ctx, fs, source.Name, groupName)
	if err != nil || retained.State != "snapshot-retained" || retained.Path != "" {
		t.Fatalf("native retained descriptor=%+v error=%v", retained, err)
	}
	var nativeFailure *ceph.NativeFailure
	if _, err := cluster.Ceph(ctx, grouped("fs", "subvolume", "getpath", filesystem, source.Name)...); !errors.As(err, &nativeFailure) {
		t.Fatalf("retained subvolume exposed a live incarnation path (want native failure, got %v)", err)
	}
	if customMetadata {
		// Native v2 does not allow custom metadata operations in retained state;
		// snapshot list/info/getpath and clone-source operations remain available.
		if _, err := cluster.Ceph(ctx, grouped("fs", "subvolume", "metadata", "ls", filesystem, source.Name)...); !errors.As(err, &nativeFailure) {
			t.Fatalf("retained native state unexpectedly allowed subvolume metadata (want native failure, got %v)", err)
		}
		if _, err := cluster.Ceph(ctx, grouped("fs", "subvolume", "snapshot", "metadata", "get", filesystem, source.Name, snapshot.Name, "checkpointlabel")...); !errors.As(err, &nativeFailure) {
			t.Fatalf("retained native state unexpectedly allowed snapshot metadata access (want native failure, got %v)", err)
		}
	}
	if err := source.Resize(ctx, 16<<20); err == nil {
		t.Fatal("typed old handle resized a retained incarnation")
	}
	if clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "unsafe-adoption", GroupName: groupName}); err == nil || clone != nil {
		t.Fatal("typed old snapshot handle adopted raw retained state")
	}
	retainedSnapshotPath := frozenPath()
	command(groupArgs("--target_group_name", groupName, grouped("fs", "subvolume", "snapshot", "clone", filesystem, source.Name, snapshot.Name, "restored")...)...)
	for {
		data := command(grouped("fs", "clone", "status", filesystem, "restored", "--format", "json")...)
		var status struct {
			Status struct {
				State string `json:"state"`
			} `json:"status"`
		}
		if err := json.Unmarshal(data, &status); err != nil {
			t.Fatal(err)
		}
		if status.Status.State == "complete" {
			break
		}
		if status.Status.State != "pending" && status.Status.State != "in-progress" {
			t.Fatalf("raw retained-snapshot clone did not complete: %s", data)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	restored, err := subvolume.Info(ctx, fs, "restored", groupName)
	if err != nil || restored.State != "complete" || restored.Path == source.Path || restored.QuotaBytes != 8<<20 || restored.DataPool != sourceInfo.DataPool || restored.PoolNamespace != sourceInfo.PoolNamespace {
		t.Fatalf("retained snapshot clone native layout=%+v error=%v", restored, err)
	}
	if customMetadata && len(metadata("restored")) != 0 {
		t.Fatal("source custom metadata was copied into the native clone")
	}
	cephFSSubvolumeExec(t, ctx, client, "python3", "-c", cephFSRetainedSnapshotBytes, filesystem, retainedSnapshotPath, restored.Path)
	// Recreating an owned raw retained name can wait for asynchronous trash
	// purging. Retry only that native EAGAIN; never force cleanup or adopt a
	// concurrently created complete descriptor.
	for {
		current, err := subvolume.Info(ctx, fs, source.Name, groupName)
		if err != nil || current.State != "snapshot-retained" {
			t.Fatalf("retained source changed before recreation: %+v error=%v", current, err)
		}
		_, err = cluster.Ceph(ctx, grouped("fs", "subvolume", "create", filesystem, source.Name, "--size", "8388608", "--namespace-isolated")...)
		if err == nil {
			break
		}
		var failure *ceph.NativeFailure
		if !errors.As(err, &failure) || failure.Errno != "EAGAIN" || !strings.Contains(failure.Reason, "asynchronous purge of subvolume in progress") {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	recreated, err := subvolume.Info(ctx, fs, source.Name, groupName)
	if err != nil || recreated.State != "complete" || recreated.Path == source.Path || recreated.CreatedAt == sourceInfo.CreatedAt {
		t.Fatalf("retained name did not receive a fresh native incarnation: %+v error=%v", recreated, err)
	}
	if customMetadata && len(metadata(source.Name)) != 0 {
		t.Fatal("old source custom metadata survived live-incarnation retention")
	}
	if path.Base(frozenPath()) == path.Base(recreated.Path) {
		t.Fatal("snapshot resolved to the new incarnation")
	}
	if customMetadata {
		label := command(grouped("fs", "subvolume", "snapshot", "metadata", "get", filesystem, source.Name, snapshot.Name, "CHECKPOINTLABEL")...)
		if strings.TrimSpace(string(label)) != "frozen-label" {
			t.Fatal("independent snapshot metadata was lost on source recreation", string(label))
		}
	}
	for _, mutate := range []func() error{
		func() error { return source.Resize(ctx, 16<<20) },
		func() error { return source.Remove(ctx) },
		func() error { return snapshot.Remove(ctx) },
	} {
		if err := mutate(); err == nil {
			t.Fatal("old typed descriptor changed a raw recreated incarnation")
		}
	}
	command(grouped("fs", "subvolume", "snapshot", "rm", filesystem, source.Name, snapshot.Name)...)
	if customMetadata {
		// Exercise explicit public metadata overwrite/remove on the new raw
		// incarnation. These operations never touch client POSIX metadata.
		command(grouped("fs", "subvolume", "metadata", "set", filesystem, source.Name, "CaseKey", "replacement-value")...)
		if metadata(source.Name)["casekey"] != "replacement-value" {
			t.Fatal("native metadata overwrite failed")
		}
		command(grouped("fs", "subvolume", "metadata", "rm", filesystem, source.Name, "CASEKEY")...)
		if len(metadata(source.Name)) != 0 {
			t.Fatal("native metadata remove failed")
		}
	}
	for _, name := range []string{source.Name, "restored"} {
		command(grouped("fs", "subvolume", "rm", filesystem, name)...)
	}
	names, err := subvolume.Names(ctx, fs, groupName)
	if err != nil || slices.Contains(names, source.Name) || slices.Contains(names, "restored") {
		t.Fatalf("raw retained recipe logical cleanup failed: %v error=%v", names, err)
	}
	if group != nil {
		if err := group.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("public native Ceph recipe: retained snapshot clone bytes/quota/namespace, source recreation UUID fencing and explicit logical cleanup passed; named group %t, independent custom metadata %t", group != nil, customMetadata)
}

const cephFSRetainedSnapshotBytes = `import cephfs, hashlib, json, os, sys, threading
filesystem, snapshot, clone = sys.argv[1:]
deadline = threading.Timer(45, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '15')
fs.conf_set('rados_osd_op_timeout', '10')
try:
    fs.mount(filesystem_name=filesystem.encode())
    original = bytes(range(256)) * 2048
    for root in (snapshot, clone):
        fd = fs.open(root + '/data', os.O_RDONLY)
        try:
            assert fs.read(fd, 0, len(original) + 1) == original
        finally:
            fs.close(fd)
    print(json.dumps({'retained_snapshot_and_clone_sha256': hashlib.sha256(original).hexdigest()}))
finally:
    fs.shutdown()
    deadline.cancel()
`
