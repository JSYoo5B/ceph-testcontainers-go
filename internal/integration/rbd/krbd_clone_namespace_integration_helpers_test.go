//go:build integration && ci_optional && ci_batch_krbd_filesystem

package rbd_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// namespaceDigest checks the export itself as well as the hash. A failed
// export on both reads must not count as an unchanged image.
func namespaceDigest(t *testing.T, ctx context.Context, admin testcontainers.Container, spec string) string {
	t.Helper()
	return harness.ExecOutput(t, ctx, admin, "bash", "-eo", "pipefail", "-c",
		`rbd export "$1" - 2>/dev/null | sha256sum`, "bash", fsPool+"/"+spec)
}

// The default namespace contains a valid alternate parent and a live
// same-name destination. Only source/seed@base may seed target/child.
func testKRBDFilesystemCloneNamespace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	// Cross-namespace clones require format 2. The automatic choice can
	// select format 1 even when the cluster supports format 2.
	path := filepath.Join(t.TempDir(), "clone.conf")
	if err := os.WriteFile(path, []byte("[global]\nrbd_default_clone_format = 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cluster, admin, client := fsCluster(t, ctx, ceph.WithConfigFile(path))
	for _, name := range []string{"source", "target"} {
		if _, err := rbd.CreateNamespace(ctx, cluster, fsPool, name); err != nil {
			t.Fatal(err)
		}
	}

	seed := func(namespace, spec string) (krbd.SnapshotSource, string) {
		t.Helper()
		harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/"+spec, "--size", "64")
		payload, _ := seedNamespaceFilesystem(t, ctx, cluster, client, namespace, "seed")
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/"+spec+"@base")
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "protect", fsPool+"/"+spec+"@base")
		id, protected := rbdSnapID(t, ctx, admin, spec, "base")
		if !protected || id == 0 {
			t.Fatalf("invalid seed snapshot %s@base: id=%d protected=%t", spec, id, protected)
		}
		return krbd.SnapshotSource{Pool: fsPool, Namespace: namespace, Image: "seed", Snapshot: "base",
			ImageID: imageID(t, ctx, admin, fsPool, spec), SnapshotID: id}, payload
	}
	control, otherBytes := seed("", "seed")
	source, seedBytes := seed("source", "source/seed")
	if source.ImageID == control.ImageID || otherBytes == seedBytes {
		t.Fatal("default and named seed images must have distinct identities and contents")
	}
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/child", "--size", "64")
	bystanderID := imageID(t, ctx, admin, fsPool, "child")
	bystander := requireKRBD(t, ctx, cluster, fsConfig(cluster, client, "child", nil))
	if bystander.Device.ImageID != bystanderID || bystander.Device.Namespace != "" {
		t.Fatalf("wrong bystander: %+v", bystander.Device)
	}
	original := make(map[string]string)
	for _, spec := range []string{"seed", "seed@base", "source/seed", "source/seed@base", "child"} {
		original[spec] = namespaceDigest(t, ctx, admin, spec)
	}

	// Do not pin the IDs in the request. Compare Run's resolution with
	// the native source and snapshot we saw before cloning.
	f := cloneFilesystem("seed", "base")
	f.Source.Namespace = "source"
	config := fsConfig(cluster, client, "child", f)
	config.Namespace = "target"
	m := requireKRBD(t, ctx, cluster, config)
	info, ok := rbdInfo(t, ctx, admin, "target/child", "")
	parent, _ := info["parent"].(map[string]any)
	snap, protected := rbdSnapID(t, ctx, admin, "source/seed", "base")
	switch {
	case !ok || m.Prepared.ID == "" || m.Prepared.ID == bystanderID || info["id"] != m.Prepared.ID ||
		m.Prepared.Pool != fsPool || m.Prepared.Namespace != "target" || m.Prepared.Name != "child":
		t.Fatalf("unexpected clone identity: native=%v prepared=%+v", info, m.Prepared)
	case m.Device.Namespace != "target" || m.Device.ImageID != m.Prepared.ID || m.Device.Image != "child" || m.Device.Pool != fsPool:
		t.Fatalf("wrong child mapped: %+v", m.Device)
	case parent["pool"] != fsPool || parent["pool_namespace"] != "source" || parent["image"] != "seed" ||
		parent["id"] != source.ImageID || parent["snapshot"] != "base" || snap != source.SnapshotID || !protected ||
		m.Prepared.Parent == nil || *m.Prepared.Parent != source:
		t.Fatalf("unexpected parent: native=%v snapshot=%d prepared=%+v want=%+v", parent, snap, m.Prepared.Parent, source)
	case m.Mount.Type != "ext4" || m.Mount.Device != fmt.Sprintf("%d:%d", m.Device.Major, m.Device.Minor):
		t.Fatalf("unexpected clone mount: %+v for %+v", m.Mount, m.Device)
	}
	sut := startSUT(t, ctx, m, fsUser)
	before := readEngineKernel(t, ctx, cluster)
	if before.Devices[m.Device.Device] != m.Device.ClientID || len(before.Mounts[m.Mount.Device]) == 0 ||
		before.Devices[bystander.Device.Device] != bystander.Device.ClientID {
		t.Fatalf("kernel inventory failed to identify the live mappings and mount: %+v", before)
	}
	requireNamespaceImages(t, ctx, admin, fsPool, "target", map[string]string{"child": m.Prepared.ID})
	if got := sutMountOf(t, ctx, sut); got.Device != m.Mount.Device || got.Source != m.Device.Path {
		t.Fatalf("unexpected SUT mount %+v", got)
	}
	if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != seedBytes {
		t.Fatalf("clone read %s, want %s (default %s)", got, seedBytes, otherBytes)
	}
	edited := fsMust(t, ctx, sut, writePayloadScript("edit", "/data/payload"))
	if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != edited || got == seedBytes {
		t.Fatalf("clone read %s after writing %s", got, edited)
	}
	if err := sut.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.TerminateKRBD(t, ctx, m); err != nil {
		t.Fatal(err)
	}
	requireKernelReleased(t, ctx, cluster, m)
	requireNamespaceImages(t, ctx, admin, fsPool, "target", nil)
	requireNamespaceImages(t, ctx, admin, fsPool, "source", map[string]string{"seed": source.ImageID})
	requireNamespaceImages(t, ctx, admin, fsPool, "", map[string]string{"seed": control.ImageID, "child": bystanderID})
	if got, err := bystander.Observe(ctx); err != nil || *got != bystander.Device {
		t.Fatalf("bystander changed: %+v, %v", got, err)
	}
	for spec, digest := range original {
		if after := namespaceDigest(t, ctx, admin, spec); after != digest {
			t.Fatalf("%s changed from %s to %s", spec, digest, after)
		}
	}
	for spec, want := range map[string]uint64{"seed": control.SnapshotID, "source/seed": source.SnapshotID} {
		if id, protected := rbdSnapID(t, ctx, admin, spec, "base"); id != want || !protected {
			t.Fatalf("%s@base: id=%d protected=%t, want protected snapshot %d", spec, id, protected, want)
		}
	}
	t.Logf("KRBD_NAMESPACE_CLONE parent=%s@%d clone=%s unchanged=%s seed=%s edit=%s", source.ImageID, snap, m.Prepared.ID, bystanderID, seedBytes, edited)
}
