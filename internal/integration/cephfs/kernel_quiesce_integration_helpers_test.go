package cephfs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// Two held kernel descriptors must still be in pwrite across an outside
// write and both snapshots. Timers bound the test, never establish a pause.
func testCephFSKernelMountQuiesce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "checkpoint"})
	facts := harness.StaticFacts(cluster)
	t.Logf("kernel=%s release=%s host=%t", harness.ExecOutput(t, ctx, admin, "uname", "-r"), facts.CephVersion, facts.UsesHostNetwork)
	const size = 4096
	var volumes []*subvolume.Subvolume
	var tenants []*subvolume.Authorization
	names := []string{"first", "second", "outside"}
	for _, name := range names {
		v, grants := kernelTenant(t, ctx, fs, name, subvolume.AuthorizationConfig{ClientID: name, Access: "rw"})
		volumes = append(volumes, v)
		tenants = append(tenants, grants[0])
	}
	if cephFSQuiesceRefused(t, ctx, cluster, fs, volumes) {
		return
	}
	var actors []*kernelActor
	for i, name := range names {
		v, grant := volumes[i], tenants[i]
		m := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: v.Path})
		session := checkKernelMountIdentity(t, ctx, admin, fs, m, v.Path, grant.AuthID)
		a := startKernelActor(t, ctx, startKernelActorSUT(t, ctx, m), name, "/data/file")
		requireActorOnMount(t, a, m)
		t.Logf("%s session=%d rank=%d inode=%d", name, session.ID, session.Rank, a.First.Identity.Inode)
		r := a.do(t, ctx, time.Minute, "pwrite", map[string]any{"offset": 0, "hex": patternHex("before-"+name, size)})
		if r.Errno != 0 || r.Written != size {
			t.Fatalf("seed %s: %+v", name, r)
		}
		actors = append(actors, a)
	}
	selected := volumes[:2]
	want := []string{"file:" + selected[0].Path, "file:" + selected[1].Path}
	slices.Sort(want)
	var snapshots []*subvolume.Snapshot
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for _, s := range snapshots {
			if err := s.Remove(cleanup); err != nil {
				t.Errorf("remove snapshot: %v", err)
			}
		}
	})
	q, err := quiesce.Start(ctx, fs, selected, quiesce.Config{Timeout: 20 * time.Second, Expiration: 90 * time.Second})
	if q != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := q.Release(cleanup); err != nil {
				t.Errorf("release set: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	state := func() uint64 {
		st, err := q.Status(ctx)
		if err != nil || st.State != "QUIESCED" || st.ID != q.ID() || !slices.Equal(st.Members, want) {
			t.Fatalf("quiesce status %+v: %v", st, err)
		}
		return st.Version
	}
	version := state()
	pending := func() {
		for _, a := range actors[:2] {
			if r := a.do(t, ctx, 10*time.Second, "pending-write", map[string]any{"size": size}); r.Errno != 0 || !r.Pending {
				t.Fatalf("%s not in pwrite: %+v", a.name, r)
			}
		}
	}
	for _, a := range actors[:2] {
		if r := a.do(t, ctx, 10*time.Second, "start-write", map[string]any{"hex": patternHex("after-"+a.name, size)}); r.Errno != 0 {
			t.Fatalf("%s start: %+v", a.name, r)
		}
	}
	pending()
	if r := actors[2].do(t, ctx, 15*time.Second, "pwrite", map[string]any{"offset": 0, "hex": patternHex("after-outside", size)}); r.Errno != 0 || r.Written != size {
		t.Fatalf("outside write: %+v", r)
	}
	pending()
	for _, v := range selected {
		s, err := v.CreateSnapshot(ctx, "frozen")
		if err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, s)
		pending()
	}
	if got := state(); got != version {
		t.Fatalf("version changed from %d to %d", version, got)
	}
	if err := q.Release(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("released set %s at version %d after both pwrite calls remained outstanding across the control and snapshots", q.ID(), version)
	var paths []string
	expected := map[string]string{}
	for i, a := range actors {
		if i < 2 {
			r := a.do(t, ctx, 40*time.Second, "finish-write", nil)
			if r.Errno != 0 || r.Written != size || !r.Synced {
				t.Fatalf("%s resume: %+v", a.name, r)
			}
			frozen := snapshots[i].Path + "/file"
			paths = append(paths, frozen)
			expected[frozen] = patternDigest("before-"+a.name, size)
		}
		live := volumes[i].Path + "/file"
		paths = append(paths, live)
		expected[live] = patternDigest("after-"+a.name, size)
		a.close(t, ctx)
	}
	files := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", paths...).Files
	for path, digest := range expected {
		if f := files[path]; f.Errno != 0 || f.Size != size || f.SHA256 != digest {
			t.Fatalf("%s: %+v, want %s", path, f, digest)
		}
	}
	expired, err := quiesce.Start(ctx, fs, selected, quiesce.Config{Timeout: 20 * time.Second, Expiration: 8 * time.Second})
	if expired != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			// Ceph refuses to release a set that has expired, as the test requires below.
			if err := expired.Release(cleanup); err != nil && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Errorf("release the expiring set: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	deadline, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	for {
		st, err := expired.Status(deadline)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == "EXPIRED" {
			break
		}
		select {
		case <-deadline.Done():
			t.Fatal(deadline.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	if err := expired.Release(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("expired checkpoint: want refusal, got %v", err)
	}
}
