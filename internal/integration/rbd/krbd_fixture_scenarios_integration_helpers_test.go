//go:build integration && ci_optional && ci_batch_krbd_fixture

package rbd_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// extentWriteScript writes lengthMiB of seed at offsetMiB of /dev/xvdb with
// direct I/O, flushes the device and prints the sha256 of what it wrote.
func extentWriteScript(seed string, offsetMiB, lengthMiB int) string {
	return fmt.Sprintf(`set -e; yes %s | head -c %d > /tmp/extent; timeout 150 dd if=/tmp/extent of=/dev/xvdb bs=1048576 seek=%d oflag=direct conv=fsync 2>/dev/null; sha256sum /tmp/extent | cut -d' ' -f1`,
		seed, lengthMiB<<20, offsetMiB)
}

// extentReadScript prints the sha256 of lengthMiB at offsetMiB of /dev/xvdb,
// read with direct I/O past the device's page cache.
func extentReadScript(offsetMiB, lengthMiB int) string {
	return fmt.Sprintf(`set -o pipefail; timeout 150 dd if=/dev/xvdb bs=1048576 skip=%d count=%d iflag=direct 2>/dev/null | sha256sum | cut -d' ' -f1`, offsetMiB, lengthMiB)
}

// librbdExtent reads lengthMiB at offsetMiB of the image through librbd, an
// independent client, and prints its sha256.
func librbdExtent(t *testing.T, ctx context.Context, admin testcontainers.Container, spec string, offsetMiB, lengthMiB int) string {
	t.Helper()
	return harness.ExecOutput(t, ctx, admin, "sh", "-c", fmt.Sprintf(`set -e; f=/tmp/export.$$; rbd export --no-progress %s $f >/dev/null 2>&1; dd if=$f bs=1048576 skip=%d count=%d 2>/dev/null | sha256sum | cut -d' ' -f1; rm -f $f`,
		spec, offsetMiB, lengthMiB))
}

// mustConsumer runs script in the consumer and fails the test on a nonzero
// exit.
func mustConsumer(t *testing.T, ctx context.Context, consumer testcontainers.Container, what, script string) string {
	t.Helper()
	code, out := consumerRun(t, ctx, consumer, script)
	if code != 0 {
		t.Fatalf("%s exited %d: %s", what, code, out)
	}
	return out
}

// testKRBDLiveGrowth grows the image of a live raw mapping. The consumer
// keeps a bounded workload running on the handed-off device while the test
// grows the image through librbd, the cluster's native access path. It
// observes the image size, the size the same kernel mapping reports and the
// capacity of the consumer's open device as three separate values, writes
// and reads a marker in the new region, and requires the baseline extent
// and the extent at the old end of the device to be unchanged. The mapping,
// its kernel client and the consumer stay the same throughout: nothing is
// remapped, recreated or reformatted.
func testKRBDLiveGrowth(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	const (
		oldMiB, newMiB = krbdImageMiB, 2 * krbdImageMiB
		tailMiB        = oldMiB - krbdLengthMiB
		grownMiB       = oldMiB + 3*krbdLengthMiB
		liveMiB        = 20
	)
	cluster, admin, identity := krbdCluster(t, ctx, []string{"growing"})
	spec := krbdPool + "/growing"
	m := startKRBD(t, ctx, cluster, krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "growing"})
	checkKRBDIdentity(t, ctx, cluster, admin, m, "growing", "", false)
	consumer := startKRBDConsumer(t, ctx, m)

	baseline := mustConsumer(t, ctx, consumer, "the baseline write", extentWriteScript("ctg-krbd-baseline", krbdOffsetMiB, krbdLengthMiB))
	tail := mustConsumer(t, ctx, consumer, "the write at the old end", extentWriteScript("ctg-krbd-tail", tailMiB, krbdLengthMiB))
	if got := imageSize(t, ctx, admin, spec); got != oldMiB<<20 {
		t.Fatalf("the image has %d bytes, want %d", got, oldMiB<<20)
	}
	if got := deviceCapacity(t, ctx, consumer, "/dev/xvdb"); got != oldMiB<<20 {
		t.Fatalf("the consumer's device has %d bytes, want %d", got, oldMiB<<20)
	}
	if code, out := consumerRun(t, ctx, consumer, fmt.Sprintf(`dd if=/dev/zero of=/dev/xvdb bs=1048576 seek=%d count=1 oflag=direct 2>&1`, grownMiB)); code == 0 {
		t.Fatalf("a write past the end of the device succeeded before the growth: %s", out)
	}

	// The consumer's bounded workload: until it is stopped, each round reads
	// the baseline extent past the page cache and requires its digest, and
	// writes and flushes a block of its own. It gives up after ten minutes.
	harness.StartBackground(t, ctx, consumer, "live", fmt.Sprintf(`end=$(( $(date +%%s) + 600 )); n=0; yes ctg-krbd-live | head -c 1048576 > /tmp/live
while [ ! -e /tmp/stop ]; do
  [ "$(date +%%s)" -lt "$end" ] || exit 124
  got=$(dd if=/dev/xvdb bs=1048576 skip=%d count=%d iflag=direct 2>/dev/null | sha256sum | cut -d" " -f1)
  [ "$got" = %s ] || exit 3
  dd if=/tmp/live of=/dev/xvdb bs=1048576 seek=%d oflag=direct conv=fsync 2>/dev/null || exit 4
  n=$((n + 1)); echo $n > /tmp/rounds.tmp && mv /tmp/rounds.tmp /tmp/rounds
done`, krbdOffsetMiB, krbdLengthMiB, baseline, liveMiB))
	before := waitLiveRounds(t, ctx, consumer, 0)

	// The trigger: librbd grows the image. The kernel client holds the
	// image's exclusive lock for the workload's writes and hands it over on
	// request, as a mapping without the exclusive option does.
	harness.ExecOutput(t, ctx, admin, "rbd", "resize", spec, "--size", strconv.Itoa(newMiB))
	if got := imageSize(t, ctx, admin, spec); got != newMiB<<20 {
		t.Fatalf("after the resize the image has %d bytes, want %d", got, newMiB<<20)
	}
	grown := waitMappingSize(t, ctx, m, newMiB<<20)
	waitDeviceCapacity(t, ctx, consumer, "/dev/xvdb", newMiB<<20)
	during := waitLiveRounds(t, ctx, consumer, before)

	marker := mustConsumer(t, ctx, consumer, "the write in the new region", extentWriteScript("ctg-krbd-grown", grownMiB, krbdLengthMiB))
	after := stopLive(t, ctx, consumer)

	for _, check := range []struct {
		name   string
		offset int
		want   string
	}{
		{"baseline", krbdOffsetMiB, baseline},
		{"old end", tailMiB, tail},
		{"new region", grownMiB, marker},
	} {
		if got := mustConsumer(t, ctx, consumer, "read the "+check.name, extentReadScript(check.offset, krbdLengthMiB)); got != check.want {
			t.Fatalf("the consumer reads %s from the %s extent, want %s", got, check.name, check.want)
		}
		if got := librbdExtent(t, ctx, admin, spec, check.offset, krbdLengthMiB); got != check.want {
			t.Fatalf("librbd reads %s from the %s extent, want %s", got, check.name, check.want)
		}
	}
	if m.Device.ImageID != imageID(t, ctx, admin, "growing") {
		t.Fatalf("the image was replaced: the mapping has image ID %s", m.Device.ImageID)
	}
	if !krbdWatched(t, ctx, cluster, "growing", m.Device.ClientID) {
		t.Fatalf("the kernel client %s no longer watches the image", m.Device.ClientID)
	}
	t.Logf("KRBD_GROWTH record=%s device=%s %d:%d client=%s image=%s size=%d->%d mapping=%d rounds=%d/%d/%d baseline=%s tail=%s new=%s",
		m.RecordID, grown.Path, grown.Major, grown.Minor, grown.ClientID, grown.ImageID, oldMiB<<20, newMiB<<20, grown.SizeBytes,
		before, during, after, baseline, tail, marker)

	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}
