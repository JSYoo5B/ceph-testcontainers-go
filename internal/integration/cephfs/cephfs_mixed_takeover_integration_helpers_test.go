//go:build integration && ci_optional && ci_batch_cephfs_mixed_takeover

package cephfs_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func testCephFSMixedClientMDSTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "mixed", StandbyMDS: 1})
	status, err := fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 || len(status.Standby) != 1 || !status.Active[0].Owned || !status.Standby[0].Owned {
		t.Fatalf("need one owned active and standby: %+v, %v", status, err)
	}
	m := &cephFSStandbyFailover{cephFSSingleMDS: &cephFSSingleMDS{Cluster: cluster, Client: admin, FS: fs, MDS: status.Active[0]}, standby: status.Standby[0]}
	volume, grants := kernelTenant(t, ctx, fs, "mixed", subvolume.AuthorizationConfig{ClientID: "kernel-peer", Access: "rw"}, subvolume.AuthorizationConfig{ClientID: "fuse-holder", Access: "rw"})
	km := startKernelMountWithCleanup(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: volume.Path}, func(clean context.Context, k *kernelmount.Container) error {
		if err := harness.TerminateCephFS(t, clean, k); err != nil {
			return err
		}
		if k.Mount.SessionID != 0 {
			waitSessionClosed(t, clean, fs, k.Mount.SessionID, time.Minute)
		}
		return nil
	})
	kernel := checkKernelMountIdentity(t, ctx, admin, fs, km, volume.Path, grants[0].AuthID)
	image, _ := fuseClientImage(t, ctx, m.cephFSSingleMDS)
	ctr, err := startFuseClient(t, ctx, m.cephFSSingleMDS, image, grants[1].Client, fuseMinimumSettings)
	if err != nil {
		t.Fatal(err)
	}
	if _, refused := admitFuse(t, ctx, ctr); refused != nil {
		t.Fatal(refused)
	}
	// Keep the foreground supervisor alive through actor cleanup and unmount.
	supervisor, stop := context.WithTimeout(context.Background(), 12*time.Minute)
	t.Cleanup(stop)
	mount := startFuseMount(t, supervisor, m.cephFSSingleMDS, ctr, grants[1].Client, volume.Path, "/mnt/cephfs")
	t.Cleanup(func() {
		clean, end := context.WithTimeout(context.Background(), 90*time.Second)
		defer end()
		if err := cleanFcntlTakeoverMount(clean, m.cephFSSingleMDS, mount); err != nil {
			t.Errorf("FUSE cleanup: %v", err)
		}
	})
	fuse := mount.ready(t, ctx, fs).session
	ticks := fuseTakeoverProcessStart(t, ctx, ctr, fuse.PID)
	if fuse.ID == 0 || fuse.ID == kernel.ID {
		t.Fatalf("expected distinct clients: kernel=%d FUSE=%d", kernel.ID, fuse.ID)
	}

	// Overwrite a full-size file. Extending an empty file would also test
	// when the kernel refreshes a cached EOF on the first read.
	path := mount.point + "/shared"
	var seed fuseRead
	fuseExec(t, ctx, ctr, &seed, fuseWriteScript, path, patternHex("seed", 8192))
	holder := startKernelActor(t, ctx, ctr, "fuse", path)
	peer := startKernelActor(t, ctx, startKernelActorSUT(t, ctx, km), "kernel", "/data/shared")
	requireActorOnMount(t, peer, km)
	if seed.Size != 8192 || holder.First.Identity.Inode != seed.Inode || peer.First.Identity.Inode != seed.Inode {
		t.Fatalf("different files: seed=%+v holder=%+v peer=%+v", seed, holder.First.Identity, peer.First.Identity)
	}
	op := func(a *kernelActor, name string, args map[string]any) kernelActorReceipt {
		t.Helper()
		r := a.do(t, ctx, 30*time.Second, name, args)
		if r.Errno != 0 {
			t.Fatalf("%s %s: %+v", a.name, name, r)
		}
		return r
	}
	transfer := func(writer, reader *kernelActor, readerPath, data string) {
		t.Helper()
		if r := op(writer, "pwrite", map[string]any{"offset": 0, "hex": patternHex(data, 8192)}); r.Written != 8192 {
			t.Fatalf("short write: %+v", r)
		}
		want := patternDigest(data, 8192)
		if r := op(reader, "pread", map[string]any{"offset": 0, "size": 8193}); r.Size != 8192 || r.SHA256 != want {
			t.Fatalf("%s first read: %+v, want %s", reader.name, r, want)
		}
		if r := op(reader, "stat", map[string]any{"path": readerPath}); r.Inode != seed.Inode || r.Size != 8192 {
			t.Fatalf("%s metadata: %+v", reader.name, r)
		}
		file := volume.Path + "/shared"
		independent := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", file)
		if got := independent.Files[file]; independent.Client == kernel.ID || independent.Client == fuse.ID || got.Inode != seed.Inode || got.Size != 8192 || got.SHA256 != want {
			t.Fatalf("libcephfs client.%d: %+v, want inode %d digest %s", independent.Client, got, seed.Inode, want)
		}
	}
	overlap := map[string]any{"start": 0, "len": 4096}
	disjoint := map[string]any{"start": 8192, "len": 4096}
	var initial *fcntlLockView
	conflict := func() {
		t.Helper()
		lock := op(peer, "getlk", overlap).Lock
		if initial == nil {
			initial = lock
		}
		if err := sameFcntlTakeoverLock(initial, lock); err != nil {
			t.Fatal(err)
		}
		if r := peer.do(t, ctx, 30*time.Second, "lock", overlap); !fcntlConflictResult(r.Errno) {
			t.Fatalf("expected overlapping lock refusal: %+v", r)
		}
		op(peer, "lock", disjoint)
		op(peer, "unlock", disjoint)
	}
	transfer(holder, peer, "/data/shared", "before")
	op(holder, "lock", overlap)
	conflict()
	t.Logf("rank 0 gid=%d, kernel=%d FUSE=%d inode=%d: initial conflict confirmed", m.MDS.GID, kernel.ID, fuse.ID, seed.Inode)
	restoreMixedMDSOnCleanup(t, m)
	m.failToStandby(t, ctx)
	m.noEviction(t, ctx, map[uint64]session.Session{kernel.ID: kernel, fuse.ID: fuse})
	observed, _, err := km.Observe(ctx)
	if err != nil || observed.MountID != km.Mount.MountID || observed.SuperblockDevice != km.Mount.SuperblockDevice {
		t.Fatalf("kernel mount changed: %+v, %v", observed, err)
	}
	if current := mount.ready(t, ctx, fs).session; current.ID != fuse.ID || current.PID != fuse.PID || fuseTakeoverProcessStart(t, ctx, ctr, current.PID) != ticks {
		t.Fatalf("FUSE daemon changed: %+v", current)
	}
	// No holder command between the initial lock and this second observation.
	conflict()
	op(holder, "unlock", overlap)
	op(peer, "lock", overlap)
	transfer(peer, holder, path, "after")
	op(peer, "unlock", overlap)
	holder.close(t, ctx)
	peer.close(t, ctx)
	t.Logf("rank 0 gid=%d: conflict survived, kernel acquired after unlock and both readers saw its write", m.MDS.GID)
}

// Arm before Stop, which can take effect even if its response is lost.
// Restore the MDS before either mount is released, including on failure.
func restoreMixedMDSOnCleanup(t *testing.T, m *cephFSStandbyFailover) {
	t.Helper()
	old := m.MDS
	for _, daemon := range m.FS.MDSs() {
		if daemon.DaemonName != old.Name {
			continue
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			state, err := daemon.State(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if state.Running {
				t.Error("stopped MDS already running before restoration")
				return
			}
			if err := daemon.Start(ctx); err != nil {
				t.Fatal(err)
			}
			seen, err := harness.Observe(ctx, 90*time.Second, 15*time.Second, time.Second, func(probe context.Context) (*cephfs.FilesystemStatus, bool, error) {
				s, err := m.FS.MDSStatus(probe)
				return s, err == nil && slices.ContainsFunc(s.Standby, func(d cephfs.MDSDaemonStatus) bool { return d.Owned && d.Name == old.Name && d.GID != old.GID }), err
			})
			if err != nil {
				t.Errorf("MDS did not rejoin as standby: %+v, %v", seen.Value, err)
			}
		})
		return
	}
	t.Fatalf("no owned daemon for %s", old.Name)
}
