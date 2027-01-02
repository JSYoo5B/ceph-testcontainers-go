package rbd_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// checkTreeClones snapshots a seed of kind (xfs or btrfs) and mounts two
// writable clones of it, a and b, side by side. The prototype populates the
// seed offline. No writer has the device open when we snapshot it, and no
// journal replay is needed to obtain the file.
//
// reverse maps and mounts b before a. For Btrfs the order decides which
// clone mounts first with the shared on-disk UUID and which is mounted
// while its sibling is, where the kernel can give it a temporary
// RuntimeFSID, and a is the clone whose owner is lost and recovered.
// TestKRBDFilesystemBtrfs reverses in host-network mode only, so its two
// network modes start the recovered clone both ways. XFS mounts every clone
// with nouuid, so the order does not change how a clone mounts, and
// TestKRBDFilesystemXFS keeps one order.
func checkTreeClones(t *testing.T, tools, kind string, reverse bool, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, admin, client := fsCluster(t, ctx, opts...)
	if _, err := rbd.CreateNamespace(ctx, cluster, fsPool, "trees"); err != nil {
		t.Fatal(err)
	}
	config := func(name string, f krbd.Filesystem) krbd.Config {
		cfg := fsConfig(cluster, client, name, f)
		cfg.Namespace = "trees"
		return cfg
	}
	const seed = "trees/seed"
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/"+seed, "--size", "512")
	raw := requireKRBD(t, ctx, cluster, config("seed", nil))
	writer := startContainer(t, ctx, tools, raw.WithDevice("/dev/xvdb"))
	baseline := fsMust(t, ctx, writer, writePayloadScript("seed", "/tmp/seed"))
	if kind == "btrfs" {
		fsMust(t, ctx, writer, `set -e
mkdir /tmp/tree
mv /tmp/seed /tmp/tree/payload
chmod 755 /tmp/tree
chmod 640 /tmp/tree/payload
chown 1000:1000 /tmp/tree/payload
mkfs.btrfs -q -K -r /tmp/tree /dev/xvdb </dev/null
sync`)
	} else {
		fsMust(t, ctx, writer, `set -e
cat >/tmp/proto <<'PROTO'
ignored
0 0
d--750 1000 1000
payload ---640 1000 1000 /tmp/seed
$
PROTO
mkfs.xfs -q -K -p /tmp/proto -d file=1,name=/tmp/xfs-seed,size=512m
dd if=/tmp/xfs-seed of=/dev/xvdb bs=1M conv=sparse,fsync
sync`)
	}
	id := fsMust(t, ctx, writer, "blkid -s UUID -o value /dev/xvdb")
	if err := writer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := raw.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"create", "protect"} {
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", op, fsPool+"/"+seed+"@base")
	}
	snap, protected := rbdSnapID(t, ctx, admin, seed, "base")
	if !protected || snap == 0 || id == "" {
		t.Fatalf("the seed has the snapshot ID %d (protected=%t) and filesystem UUID %q", snap, protected, id)
	}
	src := krbd.SnapshotSource{Pool: fsPool, Namespace: "trees", Image: "seed", Snapshot: "base", ImageID: imageID(t, ctx, admin, fsPool, seed), SnapshotID: snap}
	digest := namespaceDigest(t, ctx, admin, seed+"@base")
	from := func(source *krbd.SnapshotSource) krbd.Filesystem {
		if kind == "btrfs" {
			return krbd.Btrfs{Source: source}
		}
		return krbd.XFS{Source: source}
	}
	clone := from(&src)
	checkFilesystemPreflight(t, ctx, cluster, clone, "")
	first, second := "a", "b"
	if reverse {
		first, second = second, first
	}
	var recovered *krbd.Container
	start := func(name string) *krbd.Container {
		t.Helper()
		m, err := runKRBDWithCleanup(t, ctx, cluster, config(name, clone), func(cleanup context.Context, m *krbd.Container) error {
			// The lost helper cannot run Terminate. Only skip its fallback
			// after independent kernel and image inventories confirm release.
			if recovered == m {
				return nil
			}
			return harness.TerminateKRBD(t, cleanup, m)
		})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	a, b := start(first), start(second)
	if reverse {
		a, b = b, a
	}
	if kind == "btrfs" && (a.Mount.RuntimeFSID == b.Mount.RuntimeFSID || a.Mount.Device == b.Mount.Device) {
		t.Fatalf("the Btrfs clones share a runtime FSID or device: %+v and %+v", a.Mount, b.Mount)
	}
	if a.Device.Device == b.Device.Device || a.Prepared.ID == b.Prepared.ID || a.Mount.MountPoint == b.Mount.MountPoint {
		t.Fatalf("the clones share a device, image or mount: %+v %+v %+v and %+v %+v %+v", a.Device, a.Prepared, a.Mount, b.Device, b.Prepared, b.Mount)
	}
	verify := func(m *krbd.Container, want string) testcontainers.Container {
		t.Helper()
		info, ok := rbdInfo(t, ctx, admin, "trees/"+m.Prepared.Name, "")
		parent, _ := info["parent"].(map[string]any)
		mount, _, err := m.ObserveMount(ctx)
		state := readEngineKernel(t, ctx, cluster)
		if !slices.Contains(state.Mounts[m.Mount.Device], m.Mount.MountPoint) || state.Devices[m.Device.Device] != m.Device.ClientID {
			t.Fatalf("live clone absent: %+v", state)
		}
		if !ok || info["id"] != m.Prepared.ID || m.Device.ImageID != m.Prepared.ID || parent["id"] != src.ImageID || parent["pool_namespace"] != "trees" || parent["snapshot"] != "base" || m.Prepared.Parent == nil || *m.Prepared.Parent != src {
			t.Fatalf("child %+v parent %v", m.Prepared, parent)
		}
		if err != nil {
			t.Fatal(err)
		}
		member := mount.Device
		if kind == "btrfs" {
			member = mount.MemberDevice
			t.Logf("Btrfs clone %s %+v", m.Prepared.ID, mount)
			verifyBtrfsMember(t, ctx, cluster, m)
			if mount.RuntimeFSID == "" || !slices.Contains(strings.Split(mount.Options, ","), "subvolid=5") {
				t.Fatalf("the Btrfs clone mount is %+v, want a runtime FSID and subvolid=5", mount)
			}
		}
		if mount.UUID != id || mount.Type != kind || member != fmt.Sprintf("%d:%d", m.Device.Major, m.Device.Minor) || (kind == "xfs") != slices.Contains(strings.Split(mount.Options, ","), "nouuid") {
			t.Fatalf("the clone mount is %+v, want UUID %s, type %s, device %d:%d and nouuid only on XFS", mount, id, kind, m.Device.Major, m.Device.Minor)
		}
		sut := startSUT(t, ctx, m, fsUser)
		wantMount := sutMount{Device: mount.Device, Root: "/", Type: kind, Source: m.Device.Path}
		if got := sutMountOf(t, ctx, sut); got != wantMount {
			t.Fatalf("the consumer's mount is %+v, want %+v", got, wantMount)
		}
		rootMode := "1000:1000 750"
		if kind == "btrfs" {
			// mkfs.btrfs -r imports the file, leaving the top-level tree
			// owned by root. The consumer can update only its own file.
			rootMode = "0:0 755"
		}
		if got := fsMust(t, ctx, sut, "stat -c '%u:%g %a' /data /data/payload"); got != rootMode+"\n1000:1000 640" {
			t.Fatalf("the owners and modes of /data and its payload are %q, want %q", got, rootMode+"\n1000:1000 640")
		}
		if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != want {
			t.Fatalf("read %s, want %s", got, want)
		}
		return sut
	}
	sa, sb := verify(a, baseline), verify(b, baseline)
	change := func(m *krbd.Container, sut testcontainers.Container) (testcontainers.Container, string) {
		t.Helper()
		got := fsMust(t, ctx, sut, writePayloadScript(m.Prepared.Name, "/data/payload"))
		if err := sut.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := remountKRBD(t, ctx, m); err != nil {
			t.Fatal(err)
		}
		return verify(m, got), got
	}
	sa, da := change(a, sa)
	if got := fsMust(t, ctx, sb, digestScript("/data/payload")); got != baseline {
		t.Fatalf("after the write to a, b holds %s, want %s", got, baseline)
	}
	sb, db := change(b, sb)
	if got := fsMust(t, ctx, sa, digestScript("/data/payload")); da == db || da == baseline || db == baseline || got != da {
		t.Fatalf("the clones did not diverge from %s: a wrote %s and holds %s, b wrote %s", baseline, da, got, db)
	}
	stale := src
	stale.SnapshotID++
	for name, f := range map[string]krbd.Filesystem{"stale": from(&stale), "wrong-type": krbd.Ext4{Source: &src}} {
		partial, err := runKRBD(t, ctx, cluster, config(name, f))
		if !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("%s: %v", name, err)
		}
		if partial != nil {
			if err := partial.Terminate(ctx); err != nil {
				t.Fatal(err)
			}
			requireKernelReleased(t, ctx, cluster, partial)
		}
	}
	for i, m := range []*krbd.Container{a, b} {
		if i == 1 {
			if got := fsMust(t, ctx, sb, digestScript("/data/payload")); got != db {
				t.Fatalf("after a was released, b holds %s, want %s", got, db)
			}
		}
		if err := []testcontainers.Container{sa, sb}[i].Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		if kind == "btrfs" && i == 1 {
			if err := remountKRBD(t, ctx, m); err != nil {
				t.Fatal(err)
			}
			last := verify(m, db)
			if err := last.Terminate(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if kind == "btrfs" && i == 0 {
			checkOrphanMount(t, ctx, cluster, m)
			if imageID(t, ctx, admin, fsPool, "trees/"+m.Prepared.Name) != m.Prepared.ID {
				t.Fatal("orphan image replaced")
			}
			harness.ExecOutput(t, ctx, admin, "rbd", "rm", fsPool+"/trees/"+m.Prepared.Name)
		} else if err := harness.TerminateKRBD(t, ctx, m); err != nil {
			t.Fatal(err)
		}
		requireKernelReleased(t, ctx, cluster, m)
		if kind == "btrfs" && i == 0 {
			requireNamespaceImages(t, ctx, admin, fsPool, "trees", map[string]string{"seed": src.ImageID, b.Prepared.Name: b.Prepared.ID})
			recovered = m
		}
	}
	requireNamespaceImages(t, ctx, admin, fsPool, "trees", map[string]string{"seed": src.ImageID})
	if sid, protected := rbdSnapID(t, ctx, admin, seed, "base"); !protected || sid != snap || namespaceDigest(t, ctx, admin, seed+"@base") != digest || namespaceDigest(t, ctx, admin, seed) != digest {
		t.Fatal("seed changed")
	}
}

// xfs_info reports data geometry including the internal log. The observer's
// usable block count need not equal the number of blocks in that geometry.
func xfsGeometry(t *testing.T, ctx context.Context, manager testcontainers.Container) int64 {
	t.Helper()
	report := fsMust(t, ctx, manager, "xfs_info /data")
	for line := range strings.SplitSeq(report, "\n") {
		var size, blocks int64
		if n, err := fmt.Sscanf(line, "data = bsize=%d blocks=%d,", &size, &blocks); err == nil && n == 2 && size > 0 && blocks > 0 {
			return size * blocks
		}
	}
	t.Fatalf("no XFS data geometry in %q", report)
	return 0
}

// Read the member geometry known to the mounted filesystem. The block
// device may already be larger at the intermediate checkpoint.
func btrfsGeometry(t *testing.T, ctx context.Context, manager testcontainers.Container, device string) int64 {
	t.Helper()
	// Device usage includes slack beyond the current filesystem. Read
	// dev_item.total_bytes from the flushed superblock instead.
	report := fsMust(t, ctx, manager, "sync -f /data && btrfs inspect-internal dump-super "+device)
	var bytes int64
	for line := range strings.SplitSeq(report, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "dev_item.total_bytes"); ok {
			if n, err := fmt.Sscan(v, &bytes); err != nil || n != 1 || bytes <= 0 {
				t.Fatal(report)
			}
		}
	}
	if bytes == 0 {
		t.Fatal(report)
	}
	return bytes
}

func checkTreeGrowth(t *testing.T, f krbd.Filesystem, tools string, sizeMiB int, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)
	volume := requireKRBD(t, ctx, cluster, fsConfig(cluster, identity, "grow", f))
	device, mount := volume.Device, volume.Mount
	const spec = fsPool + "/grow"
	geometry, resize, kind := xfsGeometry, "xfs_growfs -d /data", "xfs"
	if _, ok := f.(krbd.Btrfs); ok {
		geometry = func(t *testing.T, ctx context.Context, manager testcontainers.Container) int64 {
			return btrfsGeometry(t, ctx, manager, device.Path)
		}
		resize, kind = "btrfs filesystem resize max /data", "btrfs"
	}
	manager := startContainer(t, ctx, tools, volume.WithMount("/data"), testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: device.Path, PathInContainer: device.Path, CgroupPermissions: "rw"})
		h.CapAdd = append(h.CapAdd, "SYS_ADMIN")
	}))
	observer := startSUT(t, ctx, volume, fsUser)
	expected := sutMount{Device: mount.Device, Root: "/", Type: kind, Source: device.Path}
	for _, actor := range []testcontainers.Container{manager, observer} {
		if got := sutMountOf(t, ctx, actor); got != expected {
			t.Fatalf("unexpected /data before growth: %+v", got)
		}
	}
	if !strings.Contains(blkidOf(t, ctx, device.Path), `UUID="`+mount.UUID+`"`) {
		t.Fatal("unexpected UUID before growth")
	}
	old, newSize := int64(sizeMiB)<<20, int64(sizeMiB)<<21
	before := geometry(t, ctx, manager)
	if before != old || imageSize(t, ctx, admin, spec) != old || deviceCapacity(t, ctx, manager, device.Path) != old {
		t.Fatalf("unexpected initial geometry %d", before)
	}
	baseline := fsMust(t, ctx, observer, writePayloadScript("old", "/data/base"))
	small := capacityOf(t, ctx, observer)
	harness.StartBackground(t, ctx, observer, "live", fmt.Sprintf(`(
 set -e
 exec 3</data/base
 echo 1 >/tmp/rounds.tmp && mv /tmp/rounds.tmp /tmp/rounds
 end=$(( $(date +%%s) + 600 ))
 while [ ! -e /tmp/stop ]; do [ "$(date +%%s)" -lt "$end" ] || exit 124; sleep 1; done
 [ "$(sha256sum <&3 | cut -d' ' -f1)" = "%s" ]
 )`, baseline))
	waitLiveRounds(t, ctx, observer, 0)
	harness.ExecOutput(t, ctx, admin, "rbd", "resize", spec, "--size", fmt.Sprint(2*sizeMiB))
	waitMappingSize(t, ctx, volume, newSize)
	waitDeviceCapacity(t, ctx, manager, device.Path, newSize)
	intermediate, member, space := imageSize(t, ctx, admin, spec), geometry(t, ctx, manager), capacityOf(t, ctx, observer)
	t.Logf("device-only image=%d member=%d capacity=%+v", intermediate, member, space)
	if intermediate != newSize || member != before || space.Blocks != small.Blocks {
		t.Fatalf("device-only growth checkpoint failed: expected image=%d member=%d capacity=%+v", newSize, before, small)
	}
	fsMust(t, ctx, manager, resize)
	after, large := geometry(t, ctx, manager), capacityOf(t, ctx, observer)
	grew := func(geometry int64, space capacity, bind sutMount) bool {
		return geometry == newSize && space.BlockSize == small.BlockSize && space.Blocks > small.Blocks && space.Available > small.Available && bind == expected
	}
	other := expected
	other.Device = "other"
	if grew(before, large, expected) || grew(after, small, expected) || grew(after, large, other) {
		t.Fatal("accepted missing geometry, unchanged capacity or a different mount")
	}
	if !grew(after, large, sutMountOf(t, ctx, observer)) {
		t.Fatalf("geometry %d -> %d, capacity %+v -> %+v", before, after, small, large)
	}
	stopLive(t, ctx, observer)
	written := fsMust(t, ctx, observer, writePayloadScript("new", "/data/new"))
	if written == baseline || fsMust(t, ctx, manager, digestScript("/data/new")) != written {
		t.Fatal("new data mismatch")
	}
	current, _, err := volume.ObserveMount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(blkidOf(t, ctx, device.Path), `UUID="`+mount.UUID+`"`) {
		t.Fatal("unexpected UUID after growth")
	}
	current.Options = mount.Options
	grown := waitMappingSize(t, ctx, volume, newSize)
	if *current != mount || grown.ImageID != imageID(t, ctx, admin, fsPool, "grow") || mount.Type != kind {
		t.Fatalf("unexpected mount %+v, mapping %+v", current, grown)
	}
	t.Logf("member geometry %d -> %d capacity %+v -> %+v mount %+v image %s", before, after, small, large, mount, grown.ImageID)
	for _, ctr := range []testcontainers.Container{observer, manager} {
		if err := ctr.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if kind == "btrfs" {
		waitGrowthCopies(t, ctx, volume)
	}
	if err := harness.TerminateKRBD(t, ctx, volume); err != nil {
		t.Fatal(err)
	}
	requireReleased(t, ctx, cluster, admin, volume)
}

// Find the runtime tree by its backing member, independently of the
// mount descriptor used by the owner. A duplicate association is unsafe.
func verifyBtrfsMember(t *testing.T, ctx context.Context, cluster *ceph.Container, m *krbd.Container) {
	t.Helper()
	probe := startContainer(t, ctx, harness.StaticFacts(cluster).Images.Client)
	got := harness.ExecOutput(t, ctx, probe, "python3", "-c", `from pathlib import Path
import sys
trees = [p.parent.parent for p in Path("/sys/fs/btrfs").glob("*/devices/*") if (p / "dev").read_text().strip() == sys.argv[1]]
assert len(trees) == 1 and len(list((trees[0] / "devices").iterdir())) == 1, trees
print(trees[0].name)`, fmt.Sprintf("%d:%d", m.Device.Major, m.Device.Minor))
	if strings.TrimSpace(got) != m.Mount.RuntimeFSID {
		t.Fatalf("sysfs %s, mounted %+v", got, m.Mount)
	}
	if err := probe.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}

// A host service starting during growth can inherit the engine mount
// for its entire idle interval (five minutes observed). Keep the cluster
// alive while waiting for that copy to disappear. Never ignore a holder
// or replay a release with an uncertain outcome.
func waitGrowthCopies(t *testing.T, ctx context.Context, volume *krbd.Container) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	for attempt := 0; ; attempt++ {
		current, holders, err := volume.ObserveMount(wait)
		if err != nil {
			t.Fatal(err)
		}
		if current.MountID != volume.Mount.MountID || current.RuntimeFSID != volume.Mount.RuntimeFSID {
			t.Fatalf("growth mount changed before release: %+v", current)
		}
		if len(holders) == 0 {
			return
		}
		if len(harness.WithoutInheritedCopies(holders, current.MountPoint)) != 0 {
			t.Fatalf("unexpected holders after growth: %+v", holders)
		}
		if attempt == 0 {
			t.Logf("waiting for inherited copies after growth: %+v", holders)
		}
		select {
		case <-wait.Done():
			t.Fatalf("growth mount still held: %+v: %v", holders, wait.Err())
		case <-time.After(2 * time.Second):
		}
	}
}
