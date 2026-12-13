//go:build all || (integration && features)

package cephfs_test

import (
	"context"
	"encoding/json"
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
)

func testCephFSDynamicDataPools(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	const filesystem, replicated, erasure, unused = "dynamic", "dynamic-replicated", "dynamic-erasure", "dynamic-unused"
	options := []testcontainers.ContainerCustomizer{ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1 << 30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)), cephfs.WithFilesystems(cephfs.Config{Name: filesystem})}
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, options...)
	fs := cephfs.Filesystems(cluster)[0]
	for _, config := range []ceph.PoolConfig{
		{Name: replicated, Application: "cephfs"}, {Name: unused, Application: "cephfs"},
		{Name: erasure, Application: "cephfs", ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true}},
	} {
		if _, err := cluster.CreatePool(ctx, config); err != nil {
			t.Fatal(err)
		}
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	replicatedHandle, err := fs.AddDataPool(ctx, replicated)
	if err != nil {
		t.Fatal(err)
	}
	erasureHandle, err := fs.AddDataPool(ctx, erasure)
	if err != nil {
		t.Fatal(err)
	}
	unusedHandle, err := fs.AddDataPool(ctx, unused)
	if err != nil {
		t.Fatal(err)
	}
	states, err := fs.DataPools(ctx)
	if err != nil || len(states) != 4 || !states[0].Default || states[0].Name != fs.DataPool {
		t.Fatalf("dynamic native registration=%+v error=%v", states, err)
	}
	for _, handle := range []*cephfs.DataPool{replicatedHandle, erasureHandle, unusedHandle} {
		pool, err := harness.PoolHandle(t, ctx, cluster, handle.Name).Status(ctx)
		if err != nil || pool.ID != handle.ID || !slices.Contains(states, cephfs.DataPoolState{Name: handle.Name, ID: handle.ID}) {
			t.Fatalf("pool identity was not registered: %+v state=%+v error=%v", handle, pool, err)
		}
	}
	for _, name := range []string{replicated, fs.MetadataPool, fs.DataPool} {
		if handle, err := fs.AddDataPool(ctx, name); err == nil || handle != nil {
			t.Fatalf("already registered/metadata pool %s accepted", name)
		}
	}
	// A namespace outside the default namespace also prevents removal. No
	// external clients or POSIX layouts use this dedicated fresh setup pool.
	cephFSSubvolumeExec(t, ctx, client, "rados", "-p", unused, "-N", "hidden", "put", "marker", "/etc/ceph/ceph.conf")
	if err := unusedHandle.RemoveUnused(ctx); err == nil {
		t.Fatal("non-default namespace objects were ignored")
	}
	cephFSSubvolumeExec(t, ctx, client, "rados", "-p", unused, "-N", "hidden", "rm", "marker")
	copy := *unusedHandle
	if err := (&copy).RemoveUnused(ctx); err != nil {
		t.Fatal(err)
	}
	if err := unusedHandle.RemoveUnused(ctx); err != nil {
		t.Fatal("copied removal state did not converge", err)
	}
	if pool, err := harness.PoolHandle(t, ctx, cluster, unused).Status(ctx); err != nil || pool.ID != unusedHandle.ID {
		t.Fatal("detachment deleted or replaced the pool", err)
	}
	data, err := cluster.Ceph(ctx, "osd", "pool", "application", "get", unused, "--format", "json")
	var apps map[string]map[string]string
	if err != nil || json.Unmarshal(data, &apps) != nil || apps["cephfs"]["data"] != filesystem {
		t.Fatalf("detachment changed native tag: %s error=%v", data, err)
	}
	if _, err := fs.AddDataPool(ctx, unused); err == nil {
		t.Fatal("native retained tag was silently cleared for reattachment")
	}
	if volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "detached", DataPool: unused}); err == nil || volume != nil {
		t.Fatal("detached pool accepted for volume creation")
	}
	// A pool attached after startup can serve namespace-isolated volume data.
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "live", DataPool: replicated, NamespaceIsolated: true})
	if err != nil {
		t.Fatal(err)
	}
	info, err := subvolume.Info(ctx, fs, volume.Name, volume.GroupName)
	if err != nil || info.DataPool != replicated || info.PoolNamespace == "" {
		t.Fatalf("dynamic volume layout=%+v error=%v", info, err)
	}
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "seed", "dynamic-data", 0)
	objects := cephFSSubvolumeExec(t, ctx, client, "rados", "-p", replicated, "-N", info.PoolNamespace, "ls")
	if strings.TrimSpace(string(objects)) == "" {
		t.Fatal("selected dynamic pool contains no actual file data")
	}
	if err := replicatedHandle.RemoveUnused(ctx); err == nil {
		t.Fatal("managed-use pool registration removed")
	}
	// Clone placement also consults the current FSMap instead of the startup
	// AdditionalDataPools list. Actual bytes reach the overwrite-enabled EC pool.
	if harness.CephFSSnapshotPathRefused(t, ctx, cluster, volume) {
		return
	}
	snapshot, err := volume.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "ec-copy", DataPool: erasure})
	if err != nil {
		t.Fatal(err)
	}
	cloned, err := clone.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clonedInfo, err := subvolume.Info(ctx, fs, cloned.Name, cloned.GroupName)
	if err != nil || clonedInfo.DataPool != erasure || clonedInfo.PoolNamespace != "" {
		t.Fatalf("dynamic clone layout=%+v error=%v", clonedInfo, err)
	}
	cephFSSubvolumeIO(t, ctx, client, filesystem, clonedInfo, "verify", "dynamic-data", 0)
	objects = cephFSSubvolumeExec(t, ctx, client, "rados", "-p", erasure, "--all", "ls")
	if strings.TrimSpace(string(objects)) == "" {
		t.Fatal("dynamic EC pool contains no cloned file data")
	}
	if err := erasureHandle.RemoveUnused(ctx); err == nil {
		t.Fatal("managed clone pool registration removed")
	}
	states, err = fs.DataPools(ctx)
	if err != nil || len(states) != 3 {
		t.Fatalf("unexpected final registered pools=%+v error=%v", states, err)
	}
	beforeReplacement := slices.Clone(states)
	// Only a newly attached, empty pool is replaced through native commands.
	// No external writers/layouts or managed provisioning have used this pool.
	// The live replicated/EC volume data must remain intact throughout the fault.
	const replaced = "dynamic-replaced"
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: replaced, Application: "cephfs", PGNum: 1}); err != nil {
		t.Fatal(err)
	}
	stale, err := fs.AddDataPool(ctx, replaced)
	if err != nil {
		t.Fatal(err)
	}
	if objects := cephFSSubvolumeExec(t, ctx, client, "rados", "-p", replaced, "--all", "ls"); strings.TrimSpace(string(objects)) != "" {
		t.Fatal("native replacement fault requires a wholly empty dedicated pool")
	}
	harness.CephCommand(t, ctx, cluster, "fs", "rm_data_pool", filesystem, strconv.FormatInt(stale.ID, 10))
	states, err = fs.DataPools(ctx)
	if err != nil || !slices.Equal(states, beforeReplacement) {
		t.Fatalf("empty replacement candidate detach changed native registrations: before=%+v after=%+v error=%v", beforeReplacement, states, err)
	}
	if original, err := harness.PoolHandle(t, ctx, cluster, replaced).Status(ctx); err != nil || original.ID != stale.ID {
		t.Fatal("empty candidate pool changed before the owned native replacement", err)
	}
	permission, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mon", Name: "mon_allow_pool_delete", Value: "true"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if err := permission.Restore(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "delete", replaced, replaced, "--yes-i-really-really-mean-it")
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "create", replaced, "1")
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "application", "enable", replaced, "cephfs")
	replacement, err := harness.PoolHandle(t, ctx, cluster, replaced).Status(ctx)
	if err != nil || replacement.ID <= 0 || replacement.ID == stale.ID {
		t.Fatalf("native FS-attached candidate replacement was not distinguished: %+v error=%v", replacement, err)
	}
	const sentinel = "same-name replacement is a different native pool\n"
	if err := client.CopyToContainer(ctx, []byte(sentinel), "/tmp/tc-dynamic-replacement", 0o600); err != nil {
		t.Fatal(err)
	}
	cephFSSubvolumeExec(t, ctx, client, "rados", "-p", replaced, "-N", "replacement", "put", "owned-marker", "/tmp/tc-dynamic-replacement")
	removeErr := stale.RemoveUnused(ctx)
	if removeErr == nil || !strings.Contains(removeErr.Error(), "attached pool was replaced or renamed") {
		t.Fatalf("stale FS attachment did not refuse the replacement's native identity: %v", removeErr)
	}
	_, addErr := fs.AddDataPool(ctx, replaced)
	if addErr == nil || !strings.Contains(addErr.Error(), "previously attempted data pool was replaced") {
		t.Fatalf("previously confirmed attachment did not refuse the replacement's native identity: %v", addErr)
	}
	if current, err := harness.PoolHandle(t, ctx, cluster, replaced).Status(ctx); err != nil || current.ID != replacement.ID {
		t.Fatal("stale attachment altered the replacement pool identity", err)
	}
	cephFSSubvolumeExec(t, ctx, client, "rados", "-p", replaced, "-N", "replacement", "get", "owned-marker", "/tmp/tc-dynamic-replacement-readback")
	if bytes := cephFSSubvolumeExec(t, ctx, client, "cat", "/tmp/tc-dynamic-replacement-readback"); string(bytes) != sentinel {
		t.Fatal("stale attachment changed the replacement's native RADOS payload")
	}
	states, err = fs.DataPools(ctx)
	if err != nil || !slices.Equal(states, beforeReplacement) {
		t.Fatalf("replacement fault altered live filesystem data registrations: before=%+v after=%+v error=%v", beforeReplacement, states, err)
	}
	if err := permission.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	cephFSSubvolumeExec(t, ctx, client, "rados", "-p", replaced, "-N", "replacement", "rm", "owned-marker")
	t.Logf("native formerly FS-attached empty pool ID %d → %d: remove=%v; add=%v; exact native registrations=%+v; replacement sentinel preserved and owned sentinel removed", stale.ID, replacement.ID, removeErr, addErr, states)
	cephFSSubvolumeIO(t, ctx, client, filesystem, info, "verify", "dynamic-data", 0)
	cephFSSubvolumeIO(t, ctx, client, filesystem, clonedInfo, "verify", "dynamic-data", 0)
	if err := cloned.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := volume.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := replicatedHandle.RemoveUnused(ctx); err == nil {
		t.Fatal("historically used pool became removable after logical volume removal")
	}
	t.Log("dynamic replicated/EC attachment; live native pool IDs; fresh libcephfs bytes and clone placement; namespace object and managed-use guards; unused registration removal preserves pool/tag; detached layout selection and implicit tag cleanup refused")
}
