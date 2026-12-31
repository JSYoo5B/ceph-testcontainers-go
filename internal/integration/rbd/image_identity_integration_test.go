package rbd_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// TestRBDImageIdentity follows a service-created clone through flatten,
// substitution, trash, name reuse, restore and deletion on one cluster.
func TestRBDImageIdentity(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) { testImageIdentity(t, mode.Host) })
	}
}

func testImageIdentity(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, opts...)
	const pool = "tc-image-identity"
	createPool := func() *ceph.Pool {
		t.Helper()
		p, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 8, Replicas: 1, MinSize: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := rbd.InitPool(ctx, cluster, pool); err != nil {
			t.Fatal(err)
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := createPool()
	source, err := rbd.CreateNamespace(ctx, cluster, pool, "source")
	if err != nil {
		t.Fatal(err)
	}
	target, err := rbd.CreateNamespace(ctx, cluster, pool, "target")
	if err != nil {
		t.Fatal(err)
	}
	run := func(phase string, args ...string) imageEvidence {
		t.Helper()
		var result imageEvidence
		cmd := append([]string{"python3", "-c", imageIdentityClient, pool, phase}, args...)
		harness.LayoutResult(t, harness.ExecOutput(t, ctx, client, cmd...), &result)
		return result
	}
	pin := func(ns, name string) *rbd.ImagePin {
		t.Helper()
		got, err := rbd.PinImage(ctx, cluster, pool, ns, name)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	base := run("seed")
	seed := pin("source", "seed")
	other := pin("", "disk")
	snap, err := seed.Snapshot(ctx, "base")
	if err != nil || snap.SnapshotID != base.Snap || snap.Image.ImageID != base.Seed || snap.Image.PoolID != base.Pool || snap.Image.FSID != base.FSID || snap.Image.Namespace != "source" || other.Identity().ImageID != base.Other {
		t.Fatalf("source or bystander: %+v %+v %v", snap, base, err)
	}
	clone := run("clone")
	child := pin("target", "disk")
	head, err := child.Head(ctx)
	if err != nil || head.Parent == nil || *head.Parent != *snap || head.Image.ImageID != clone.Active["disk"] || head.Image.Namespace != "target" || clone.Parent != snap.Image.ImageID || clone.ParentSnap != snap.SnapshotID {
		t.Fatalf("clone: %+v %+v %v", head, clone, err)
	}
	flat := run("flatten")
	head, err = child.Head(ctx)
	if err != nil || head.Parent != nil || head.Image != child.Identity() || head.Image.ImageID != flat.Active["disk"] {
		t.Fatalf("flatten: %+v %+v %v", head, flat, err)
	}
	reused := run("reuse")
	newHead, err := pin("target", "second").Head(ctx)
	if err != nil || newHead.Parent == nil || newHead.Parent.Image != snap.Image || newHead.Parent.Name != snap.Name || newHead.Parent.SnapshotID == snap.SnapshotID || newHead.Parent.SnapshotID != reused.Snap {
		t.Fatalf("snapshot name reuse: %+v %+v %v", newHead, reused, err)
	}
	state := run("substitute")
	if got, err := child.Head(ctx); got != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("substitution: %+v %v", got, err)
	}
	original := pin("target", "disk")
	id := original.Identity().ImageID
	if id == child.Identity().ImageID || id != state.Active["disk"] || len(state.Trash) != 1 {
		t.Fatalf("substitution evidence: %+v", state)
	}
	old := state.Trash
	check := func(before imageEvidence, want rbd.ImageMembership) {
		t.Helper()
		got, err := original.Membership(ctx)
		if err != nil || *got != want {
			t.Fatalf("membership: %+v, %v, want %+v", got, err, want)
		}
		after := run("inspect", id)
		if !reflect.DeepEqual(before, after) || after.Active["disk"] != want.OccupantID || after.Trash[id] != want.TrashName {
			t.Fatalf("unexpected client directories: before=%+v after=%+v", before, after)
		}
		for oldID, name := range old {
			if name != "disk" || after.Trash[oldID] != name {
				t.Fatalf("older trash entry changed: %+v", after)
			}
		}
		for name, activeID := range after.Active {
			if (activeID == id) != (name == want.ActiveName) {
				t.Fatalf("unexpected active image: %+v", after)
			}
		}
		if want.ActiveName != "" && after.Active[want.ActiveName] != id {
			t.Fatalf("missing active ID: %+v", after)
		}
		if m, err := other.Membership(ctx); err != nil || *m != (rbd.ImageMembership{ActiveName: "disk", OccupantID: base.Other}) || after.Other != base.Other {
			t.Fatalf("bystander: %+v %v", m, err)
		}
	}
	check(state, rbd.ImageMembership{ActiveName: "disk", OccupantID: id})
	check(run("trash"), rbd.ImageMembership{TrashName: "disk"})
	state = run("replace")
	replacement := state.Active["disk"]
	if replacement == "" || replacement == id {
		t.Fatalf("replacement: %+v", state)
	}
	check(state, rbd.ImageMembership{TrashName: "disk", OccupantID: replacement})
	check(run("restore", id), rbd.ImageMembership{ActiveName: "restored", OccupantID: replacement})
	check(run("remove"), rbd.ImageMembership{OccupantID: replacement})
	for oldID := range old {
		run("cleanup", oldID)
	}
	if err := target.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if m, err := original.Membership(ctx); err == nil || m != nil {
		t.Fatalf("missing namespace: %+v %v", m, err)
	}
	if err := source.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	next := createPool()
	if m, err := other.Membership(ctx); m != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("recreated pool: %+v %v", m, err)
	}
	if err := next.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}
