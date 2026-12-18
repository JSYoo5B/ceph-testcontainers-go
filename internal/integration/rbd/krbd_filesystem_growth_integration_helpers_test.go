//go:build integration && ci_optional && ci_batch_krbd_filesystem

package rbd_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// superblock is what an ext4 superblock records about a filesystem.
type superblock struct {
	UUID              string
	Blocks, BlockSize int64
}

func (s superblock) bytes() int64 { return s.Blocks * s.BlockSize }

// superblockOf reads the ext4 superblock of the device at path with dumpe2fs
// from a reader that gets the device read-only and has no other access.
func superblockOf(t *testing.T, ctx context.Context, path string) superblock {
	t.Helper()
	reader := startContainer(t, ctx, fsToolImage, testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: path, PathInContainer: "/dev/xvdc", CgroupPermissions: "r"})
	}))
	defer func() {
		if err := removeProbe(ctx, reader); err != nil {
			t.Errorf("remove the superblock reader: %v", err)
		}
	}()
	// dumpe2fs must succeed on its own: a failed or partial read is not a
	// superblock.
	out := fsMust(t, ctx, reader, `dumpe2fs -h /dev/xvdc > /tmp/sb 2> /tmp/sb.err || { cat /tmp/sb.err; exit 1; }; awk -F: '/^Filesystem UUID:|^Block count:|^Block size:/ {gsub(/ /, "", $2); print $2}' /tmp/sb`)
	f := strings.Fields(out)
	if len(f) != 3 {
		t.Fatalf("dumpe2fs of %s printed %q", path, out)
	}
	s := superblock{UUID: f[0]}
	var err error
	if s.Blocks, err = strconv.ParseInt(f[1], 10, 64); err != nil {
		t.Fatal(err)
	}
	if s.BlockSize, err = strconv.ParseInt(f[2], 10, 64); err != nil {
		t.Fatal(err)
	}
	return s
}

// capacity is the statfs answer for a mounted filesystem: total and
// available blocks of BlockSize bytes.
type capacity struct{ Blocks, Available, BlockSize int64 }

// capacityOf reads statfs of /data in ctr.
func capacityOf(t *testing.T, ctx context.Context, ctr testcontainers.Container) capacity {
	t.Helper()
	out := fsMust(t, ctx, ctr, `stat -f -c '%b %a %S' /data`)
	var c capacity
	if _, err := fmt.Sscan(out, &c.Blocks, &c.Available, &c.BlockSize); err != nil {
		t.Fatalf("stat -f /data printed %q: %v", out, err)
	}
	return c
}

// testKRBDFilesystemLiveGrowth grows a mounted ext4 filesystem of the
// filesystem fixture while its SUT works on it. The SUT plays the volume
// manager: it is root, has the fixture's mount at /data, the mapping's
// device at its own path, where resize2fs finds the mount, with read and
// write access, which resize2fs opens it with, and CAP_SYS_RESOURCE, which
// the kernel requires for an online ext4 resize.
// The test grows the image through librbd, observes the image size, the
// mapping's size and the SUT's device capacity, checks that the filesystem
// has not grown with them, and then has the SUT run resize2fs. An observer
// with a bind of the same mount reads the filesystem capacity, and a
// read-only reader of the device reads the superblock. The SUT then writes
// more than the filesystem had free before, and the observer reads that
// file and the baseline back. The image, mapping, kernel client, mount and
// filesystem UUID stay the same: nothing is remapped, remounted or
// reformatted.
func testKRBDFilesystemLiveGrowth(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx)
	f := freshFilesystem()
	oldBytes, newBytes := int64(f.SizeMiB)<<20, int64(2*f.SizeMiB)<<20
	volume := requireKRBD(t, ctx, cluster, fsConfig(cluster, identity, "volume", f))
	d, mount := volume.Device, volume.Mount
	spec := fsPool + "/volume"

	sut := startContainer(t, ctx, fsToolImage, volume.WithMount("/data"), testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: d.Path, PathInContainer: d.Path, CgroupPermissions: "rw"})
		h.CapAdd = append(h.CapAdd, "SYS_RESOURCE")
	}))
	observer := startContainer(t, ctx, fsConsumerImage, volume.WithMount("/data"))
	baseline := fsMust(t, ctx, sut, writePayloadScript("fs-baseline", "/data/baseline"))

	if got := imageSize(t, ctx, admin, spec); got != oldBytes {
		t.Fatalf("the image has %d bytes, want %d", got, oldBytes)
	}
	if got := deviceCapacity(t, ctx, sut, d.Path); got != oldBytes {
		t.Fatalf("the SUT's device has %d bytes, want %d", got, oldBytes)
	}
	before := superblockOf(t, ctx, d.Path)
	if before.UUID != mount.UUID || before.bytes() != oldBytes {
		t.Fatalf("the superblock %+v is not the fixture's %d-byte filesystem %s", before, oldBytes, mount.UUID)
	}
	small := capacityOf(t, ctx, observer)

	// The SUT's bounded workload: until it is stopped, each round checks
	// the baseline file and rewrites and flushes a file of its own. It
	// gives up after ten minutes.
	harness.StartBackground(t, ctx, sut, "live", fmt.Sprintf(`end=$(( $(date +%%s) + 600 )); n=0
while [ ! -e /tmp/stop ]; do
  [ "$(date +%%s)" -lt "$end" ] || exit 124
  [ "$(sha256sum /data/baseline | cut -d" " -f1)" = %s ] || exit 3
  head -c 1048576 /dev/urandom > /data/live.tmp && dd if=/data/live.tmp of=/data/live bs=1048576 conv=fsync 2>/dev/null || exit 4
  n=$((n + 1)); echo $n > /tmp/rounds.tmp && mv /tmp/rounds.tmp /tmp/rounds
done`, baseline))
	first := waitLiveRounds(t, ctx, sut, 0)

	// The image grows: the cluster, the kernel mapping and the SUT's device
	// see the new size, and the filesystem does not.
	harness.ExecOutput(t, ctx, admin, "rbd", "resize", spec, "--size", strconv.Itoa(2*f.SizeMiB))
	if got := imageSize(t, ctx, admin, spec); got != newBytes {
		t.Fatalf("after the resize the image has %d bytes, want %d", got, newBytes)
	}
	grown := waitMappingSize(t, ctx, volume, newBytes)
	waitDeviceCapacity(t, ctx, sut, d.Path, newBytes)
	if got := superblockOf(t, ctx, d.Path); got != before {
		t.Fatalf("the filesystem changed with the device: %+v, before %+v", got, before)
	}
	if got := capacityOf(t, ctx, observer); got.Blocks != small.Blocks {
		t.Fatalf("the filesystem has %d blocks after the device grew, before %d", got.Blocks, small.Blocks)
	}
	second := waitLiveRounds(t, ctx, sut, first)

	// The SUT's volume-management action: an online ext4 resize to the
	// device's new size.
	resized := fsMust(t, ctx, sut, "resize2fs "+d.Path+" 2>&1")
	t.Logf("KRBD_FS_GROWTH_RESIZE2FS %q", resized)
	after := superblockOf(t, ctx, d.Path)
	if after.UUID != before.UUID || after.BlockSize != before.BlockSize || after.bytes() != newBytes {
		t.Fatalf("after resize2fs the superblock is %+v, want filesystem %s with %d bytes", after, before.UUID, newBytes)
	}
	large := capacityOf(t, ctx, observer)
	if large.Blocks <= small.Blocks || large.BlockSize != small.BlockSize {
		t.Fatalf("the observer sees %+v after resize2fs, before %+v", large, small)
	}
	third := waitLiveRounds(t, ctx, sut, second)
	last := stopLive(t, ctx, sut)

	// The new capacity holds data: more than the filesystem had available
	// before it grew.
	size := small.Available*small.BlockSize + 16<<20
	written := fsMust(t, ctx, sut, fmt.Sprintf(`set -e; head -c %d /dev/urandom > /data/grown; sync /data/grown; sha256sum /data/grown | cut -d' ' -f1`, size))
	if got := fsMust(t, ctx, observer, digestScript("/data/grown")); got != written {
		t.Fatalf("the observer reads %s from the file written into the new capacity, the SUT wrote %s", got, written)
	}
	if got := fsMust(t, ctx, observer, digestScript("/data/baseline")); got != baseline {
		t.Fatalf("the observer reads %s from the baseline, the SUT wrote %s", got, baseline)
	}
	mounted, _, err := volume.ObserveMount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// ext4 may change its superblock options when it grows, so they do not
	// name the mount.
	same := *mounted
	same.Options = mount.Options
	if same != mount {
		t.Fatalf("the mount is %+v after the growth, Run confirmed %+v", *mounted, mount)
	}
	if grown.ImageID != imageID(t, ctx, admin, fsPool, "volume") || grown.ImageID != volume.Prepared.ID {
		t.Fatalf("the image was replaced: the mapping has image ID %s, the fixture created %s", grown.ImageID, volume.Prepared.ID)
	}
	t.Logf("KRBD_FS_GROWTH record=%s image=%s device=%s %d:%d client=%s uuid=%s mount=%s options=%q->%q size=%d->%d superblock=%d->%d statfs=%+v->%+v rounds=%d/%d/%d/%d baseline=%s grown=%d:%s",
		volume.RecordID, grown.ImageID, grown.Path, grown.Major, grown.Minor, grown.ClientID, after.UUID, mount.MountID, mount.Options, mounted.Options, oldBytes, newBytes,
		before.bytes(), after.bytes(), small, large, first, second, third, last, baseline, size, written)

	for _, c := range []testcontainers.Container{sut, observer} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := harness.TerminateKRBD(t, ctx, volume); err != nil {
		t.Fatal(err)
	}
	requireReleased(t, ctx, cluster, admin, volume)
}
