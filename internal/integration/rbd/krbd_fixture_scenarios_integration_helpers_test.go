//go:build integration && ci_optional && ci_batch_krbd_fixture

package rbd_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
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
	// The device was just read; a block device refuses a seek past its end
	// with EINVAL, so dd cannot reach the offset. Any other outcome fails
	// the test.
	if code, out := consumerRun(t, ctx, consumer, fmt.Sprintf(`dd if=/dev/zero of=/dev/xvdb bs=1048576 seek=%d count=1 oflag=direct 2>&1`, grownMiB)); code != 1 ||
		out != "dd: /dev/xvdb: Invalid argument" {
		t.Fatalf("a write past the end of the device before the growth exited %d, want 1 with the seek refused: %s", code, out)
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

// krbdOwner waits until the image's clients satisfy want and returns the
// observation. A handover moves the lock and the watches in separate native
// reads, so one read can show it half done.
func krbdOwner(t *testing.T, ctx context.Context, cluster *ceph.Container, image string, want expect.ImageClients) *rbd.ImageClientStatus {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		status, err := rbd.ImageClients(ctx, cluster, krbdPool, "", image)
		if err != nil {
			t.Fatal(err)
		}
		result, err := want.Evaluate(*status)
		if err != nil {
			t.Fatal(err)
		}
		if result.Matched {
			return status
		}
		if time.Now().After(deadline) {
			t.Fatal(result)
		}
		time.Sleep(time.Second)
	}
}

// krbdWatcherAddress returns the address of the image's watcher with
// clientID.
func krbdWatcherAddress(t *testing.T, ctx context.Context, cluster *ceph.Container, image, clientID string) string {
	t.Helper()
	status, err := rbd.ImageClients(ctx, cluster, krbdPool, "", image)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range status.Watchers {
		if fmt.Sprintf("client%d", w.ClientID) == clientID {
			return w.Address
		}
	}
	t.Fatalf("no watcher of %s has the kernel client ID %s: %+v", image, clientID, status.Watchers)
	return ""
}

// entity is the entity name of a kernel client ID: client.4235 for
// client4235.
func entity(clientID string) string { return "client." + strings.TrimPrefix(clientID, "client") }

// distinct reports whether values has no repeated element.
func distinct(values ...string) bool {
	return len(slices.Compact(slices.Sorted(slices.Values(values)))) == len(values)
}

func blocklisted(t *testing.T, ctx context.Context, cluster *ceph.Container) map[string]time.Time {
	t.Helper()
	entries, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]time.Time{}
	for _, e := range entries {
		out[e.Address] = e.Until
	}
	return out
}

// engineRBDClient returns the kernel client ID that the engine kernel's RBD
// bus reports for device id, or "" when the device does not exist, read
// from a container that is neither fixture's. A bus it cannot read, an
// answer it did not read whole and a probe whose removal is not confirmed
// are errors, never an absent device.
func engineRBDClient(ctx context.Context, id string) (client string, err error) {
	probe, err := testcontainers.Run(ctx, krbdConsumerImage, testcontainers.WithEntrypoint("sleep", "infinity"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.Privileged = true }))
	if probe != nil {
		defer func() {
			if rerr := removeProbe(ctx, probe); rerr != nil {
				err = errors.Join(err, fmt.Errorf("remove the RBD bus probe: %w", rerr))
			}
		}()
	}
	if err != nil {
		return "", err
	}
	return readEngineClient(ctx, probe, id)
}

// readEngineClient reads the kernel client ID of device id from the engine
// kernel's RBD bus through probe, a privileged container.
func readEngineClient(ctx context.Context, probe testcontainers.Container, id string) (string, error) {
	code, r, err := probe.Exec(ctx, []string{"sh", "-c", `set -e
bus=/sys/bus/rbd/devices
devices=$(ls -1 "$bus")
for device in $devices; do
    if [ "$device" = "$1" ]; then
        exec cat "$bus/$device/client_id"
    fi
done
echo absent`, "sh", id},
		tcexec.Multiplexed())
	if err != nil {
		return "", err
	}
	out, err := io.ReadAll(r)
	if err != nil {
		return "", fmt.Errorf("read the engine kernel's RBD bus: %w", err)
	}
	if code != 0 {
		return "", fmt.Errorf("read the engine kernel's RBD bus: exit %d: %s", code, out)
	}
	return engineClientID(out)
}

// engineClientLine is a whole answer of the RBD bus probe for a mapped
// device: its kernel client ID and the line end.
var engineClientLine = regexp.MustCompile(`^client[0-9]+\n$`)

// engineClientID parses the RBD bus probe's answer: "absent" for no device,
// or the device's kernel client ID, each as one whole line. Anything else,
// a truncated answer included, is an error.
func engineClientID(out []byte) (string, error) {
	switch s := string(out); {
	case s == "absent\n":
		return "", nil
	case engineClientLine.MatchString(s):
		return strings.TrimSuffix(s, "\n"), nil
	}
	return "", fmt.Errorf("the engine kernel's RBD bus probe answered %q, neither one kernel client ID nor absent", out)
}

// releaseFencedWriter terminates the fenced writer's consumer and mapping
// and confirms that the engine kernel no longer maps the device for its
// kernel client, that its helper is removed and that no owner record of it
// is left, which kernelclient.Inspect reads with img. It reports instead of
// failing the test, so that the success path and the cleanup share it.
func releaseFencedWriter(ctx context.Context, img string, consumer testcontainers.Container, m *krbd.Container) error {
	if err := consumer.Terminate(ctx); err != nil {
		return fmt.Errorf("terminate the fenced writer's consumer: %w", err)
	}
	if err := m.Terminate(ctx); err != nil {
		return fmt.Errorf("unmap the fenced writer: %w", err)
	}
	client, err := engineRBDClient(ctx, m.Device.Device)
	if err != nil {
		return err
	}
	if client == m.Device.ClientID {
		return fmt.Errorf("the engine kernel still maps device %s for the fenced client %s", m.Device.Device, client)
	}
	docker, err := mobycl.New(mobycl.FromEnv)
	if err != nil {
		return err
	}
	defer func() { _ = docker.Close() }()
	helper := m.GetContainerID()
	if _, err := docker.ContainerInspect(ctx, helper, mobycl.ContainerInspectOptions{}); err == nil {
		return fmt.Errorf("the fenced writer's helper %s still exists after its removal", helper)
	} else if !errdefs.IsNotFound(err) {
		return fmt.Errorf("the fenced writer's helper %s removal was not confirmed: %w", helper, err)
	}
	inventory, err := kernelclient.Inspect(ctx, img)
	if err != nil {
		return err
	}
	for _, r := range inventory.Resources {
		if r.ID == m.RecordID {
			return fmt.Errorf("the fenced writer's record is left: %+v", r)
		}
	}
	return nil
}

// testKRBDFencedWriterHandover hands the writes to one image from a kernel
// client to a healthy replacement by fencing the original writer.
//
// Feature and mapping policy: the image has the default features, with
// exclusive-lock, and both writers map it without the exclusive option. The
// lock is then cooperative: a writer that needs it asks the holder, which
// hands it over, so the lock serializes writers but excludes none. The test
// shows that first, by moving the lock back and forth with plain writes. A
// mapping with the exclusive option (Config.Exclusive) never hands the lock
// over, which also keeps a replacement out; fencing is what stops a writer
// that the test, as a volume manager, has given up on: override.AddBlocklist
// blocklists its exact session, which the OSDs then refuse.
//
// The writers are two mappings of the image, each its own kernel client
// instance (noshare): different global IDs, watches and session nonces from
// the engine's one address. A bystander mapping of another image from the
// same address keeps its session and I/O through the fence, which shows the
// fence selected the writer alone. Writes use raw extents with direct I/O;
// nothing mounts a filesystem through two mappings.
//
// After the fence, the old writer's watch goes and its lock stays behind.
// The test breaks that stale lock as the volume manager would, without
// blocklisting again, so the fence stays the only entry for the address and
// its Restore applies. The replacement then writes and flushes a marker over
// the old writer's extent, the old writer tries a conflicting write that the
// OSDs refuse, and librbd reads the replacement's marker. The old writer is
// unmapped while the fence still holds, and only then is the fence lifted.
func testKRBDFencedWriterHandover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	const (
		sharedMiB   = krbdOffsetMiB     // the extent both writers write
		ownMiB      = 3 * krbdOffsetMiB // the replacement's own extent
		bystandMiB  = krbdOffsetMiB     // the bystander's extent of its own image
		fenceLength = 10 * time.Minute
	)
	cluster, admin, identity := krbdCluster(t, ctx, []string{"shared", "bystander"})
	spec := krbdPool + "/shared"
	var info struct {
		Features []string `json:"features"`
	}
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, admin, "rbd", "info", "--format", "json", spec)), &info); err != nil {
		t.Fatal(err)
	}
	features := strings.Join(info.Features, ",")
	if !slices.Contains(info.Features, "exclusive-lock") {
		t.Fatalf("the image has features %s, without exclusive-lock", features)
	}
	config := krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "shared", Timeout: time.Minute}
	old := startKRBD(t, ctx, cluster, config)
	replacement := startKRBD(t, ctx, cluster, config)
	byConfig := config
	byConfig.Image = "bystander"
	bystander := startKRBD(t, ctx, cluster, byConfig)
	checkKRBDIdentity(t, ctx, cluster, admin, old, "shared", "", false)
	checkKRBDIdentity(t, ctx, cluster, admin, replacement, "shared", "", false)
	checkKRBDIdentity(t, ctx, cluster, admin, bystander, "bystander", "", false)

	// Three kernel client instances, not three containers: each mapping has
	// its own global ID and device, and each writer its own watch with its
	// own session nonce.
	if !distinct(old.Device.ClientID, replacement.Device.ClientID, bystander.Device.ClientID) ||
		!distinct(old.Device.Device, replacement.Device.Device, bystander.Device.Device) {
		t.Fatalf("the mappings share a kernel client or device: %+v %+v %+v", old.Device, replacement.Device, bystander.Device)
	}
	oldAddr := krbdWatcherAddress(t, ctx, cluster, "shared", old.Device.ClientID)
	newAddr := krbdWatcherAddress(t, ctx, cluster, "shared", replacement.Device.ClientID)
	byAddr := krbdWatcherAddress(t, ctx, cluster, "bystander", bystander.Device.ClientID)
	if !distinct(oldAddr, newAddr, byAddr) {
		t.Fatalf("the kernel clients share a session address: old %s, replacement %s, bystander %s", oldAddr, newAddr, byAddr)
	}
	t.Logf("KRBD_HANDOVER_CLIENTS features=%s old=%s/%s/%s replacement=%s/%s/%s bystander=%s/%s/%s", features,
		old.Device.Path, old.Device.ClientID, oldAddr, replacement.Device.Path, replacement.Device.ClientID, newAddr,
		bystander.Device.Path, bystander.Device.ClientID, byAddr)

	oldC := startKRBDConsumer(t, ctx, old)
	newC := startKRBDConsumer(t, ctx, replacement)
	byC := startKRBDConsumer(t, ctx, bystander)
	held := func(m *krbd.Container, departed ...string) *rbd.ImageClientStatus {
		t.Helper()
		return krbdOwner(t, ctx, cluster, "shared", expect.ImageClients{
			Lock: expect.ExclusiveLockHeld, Owner: entity(m.Device.ClientID), OwnerWatches: true, Departed: departed})
	}

	// Cooperative transfer: each plain write takes the lock from the other
	// writer, which hands it over.
	mustConsumer(t, ctx, oldC, "the old writer's first write", extentWriteScript("ctg-krbd-old-1", sharedMiB, krbdLengthMiB))
	held(old)
	own := mustConsumer(t, ctx, newC, "the replacement's cooperative write", extentWriteScript("ctg-krbd-own", ownMiB, krbdLengthMiB))
	held(replacement)
	oldMarker := mustConsumer(t, ctx, oldC, "the old writer's second write", extentWriteScript("ctg-krbd-old-2", sharedMiB, krbdLengthMiB))
	status := held(old)
	if got := librbdExtent(t, ctx, admin, spec, sharedMiB, krbdLengthMiB); got != oldMarker {
		t.Fatalf("librbd reads %s from the shared extent, the old writer wrote %s", got, oldMarker)
	}
	lock := status.ExclusiveOwner()
	if lock.Address != oldAddr {
		t.Fatalf("the lock owner's address %s is not the old writer's watch %s", lock.Address, oldAddr)
	}
	t.Logf("KRBD_HANDOVER_COOPERATIVE lock=%q owner=%s address=%s", lock.ID, lock.Locker, lock.Address)

	// The fence: the old writer's exact session.
	prior := blocklisted(t, ctx, cluster)
	fence, err := override.AddBlocklist(ctx, cluster, lock.Address, fenceLength)
	// One teardown order on every path: the old writer's consumer and
	// mapping go while the fence holds, and the fence is lifted only after
	// they are confirmed gone. When they cannot be released the fence
	// stays, and the cluster's teardown removes it with the cluster.
	lifted := false
	liftFence := func(ctx context.Context) error {
		if lifted || fence == nil {
			return nil
		}
		if err := releaseFencedWriter(ctx, harness.StaticFacts(cluster).Images.Client, oldC, old); err != nil {
			return fmt.Errorf("the fence of %s stays: %w", fence.Address(), err)
		}
		if err := fence.Restore(ctx); err != nil {
			return fmt.Errorf("lift the fence of %s: %w", fence.Address(), err)
		}
		lifted = true
		return nil
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if err := liftFence(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	fenced := blocklisted(t, ctx, cluster)
	until, ok := fenced[fence.Address()]
	if !ok || len(fenced) != len(prior)+1 {
		t.Fatalf("the blocklist %v does not add exactly %s to %v", fenced, fence.Address(), prior)
	}
	for _, other := range []string{newAddr, byAddr} {
		if _, ok := fenced[other]; ok {
			t.Fatalf("the fence of %s also blocklists %s", fence.Address(), other)
		}
	}
	// The OSD drops the fenced session's watch; its lock stays behind.
	stale := krbdOwner(t, ctx, cluster, "shared", expect.ImageClients{
		Lock: expect.ExclusiveLockHeld, Owner: lock.Locker, Departed: []string{oldAddr}}).ExclusiveOwner()
	if stale.ID != lock.ID || stale.Address != lock.Address {
		t.Fatalf("the stale lock %+v is not the fenced writer's %+v", *stale, *lock)
	}
	if !krbdWatched(t, ctx, cluster, "shared", replacement.Device.ClientID) {
		t.Fatal("the replacement's watch went with the fence")
	}
	harness.ExecOutput(t, ctx, admin, "rbd", "lock", "rm", "--rbd_blocklist_on_break_lock=false", spec, stale.ID, stale.Locker)
	krbdOwner(t, ctx, cluster, "shared", expect.ImageClients{Lock: expect.ExclusiveLockFree, Departed: []string{oldAddr}})
	if now := blocklisted(t, ctx, cluster); len(now) != len(fenced) || !now[fence.Address()].Equal(until) {
		t.Fatalf("breaking the stale lock changed the blocklist from %v to %v", fenced, now)
	}

	// The replacement takes over and overwrites the old writer's extent.
	newMarker := mustConsumer(t, ctx, newC, "the replacement's write", extentWriteScript("ctg-krbd-new", sharedMiB, krbdLengthMiB))
	held(replacement, oldAddr)

	// The old writer's conflicting write: the OSDs refuse the fenced
	// session, which the kernel client reports as an I/O error. The device
	// and the payload are checked first, so that only the write itself can
	// fail; a timeout, a kill or another error fails the test.
	mustConsumer(t, ctx, oldC, "stage the conflicting payload", fmt.Sprintf(`set -e; [ -b /dev/xvdb ]; yes ctg-krbd-conflict | head -c %[1]d > /tmp/conflict; [ "$(wc -c < /tmp/conflict)" -eq %[1]d ]`,
		krbdLengthMiB<<20))
	code, refusal := consumerRun(t, ctx, oldC, fmt.Sprintf(`timeout 150 dd if=/tmp/conflict of=/dev/xvdb bs=1048576 seek=%d oflag=direct conv=fsync`, sharedMiB))
	if code != 1 || !strings.Contains(refusal, "dd: error writing '/dev/xvdb': Input/output error") {
		t.Fatalf("the fenced writer's conflicting write exited %d, want 1 with an I/O error: %s", code, refusal)
	}
	t.Logf("KRBD_HANDOVER_REFUSED exit=%d %q", code, refusal)
	if got := librbdExtent(t, ctx, admin, spec, sharedMiB, krbdLengthMiB); got != newMarker {
		t.Fatalf("librbd reads %s from the shared extent after the conflicting write, the replacement wrote %s", got, newMarker)
	}
	if got := mustConsumer(t, ctx, newC, "the replacement's read", extentReadScript(sharedMiB, krbdLengthMiB)); got != newMarker {
		t.Fatalf("the replacement reads %s from the shared extent, it wrote %s", got, newMarker)
	}
	held(replacement, oldAddr)

	// The bystander shares the engine's address and keeps its session.
	byMarker := mustConsumer(t, ctx, byC, "the bystander's write", extentWriteScript("ctg-krbd-bystander", bystandMiB, krbdLengthMiB))
	if got := librbdExtent(t, ctx, admin, krbdPool+"/bystander", bystandMiB, krbdLengthMiB); got != byMarker {
		t.Fatalf("librbd reads %s from the bystander, it wrote %s", got, byMarker)
	}
	if got := krbdWatcherAddress(t, ctx, cluster, "bystander", bystander.Device.ClientID); got != byAddr {
		t.Fatalf("the bystander's watch moved from %s to %s", byAddr, got)
	}

	// The old writer goes while the fence still holds, so it never gets the
	// lock back; then the fence is lifted.
	if err := liftFence(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := blocklisted(t, ctx, cluster)[fence.Address()]; ok {
		t.Fatalf("the fence of %s is still in the blocklist after its Restore", fence.Address())
	}
	held(replacement, oldAddr)
	for name, m := range map[string]*krbd.Container{"replacement": replacement, "bystander": bystander} {
		if observed, err := m.Observe(ctx); err != nil || *observed != m.Device {
			t.Fatalf("the %s's mapping changed: %+v, %v", name, observed, err)
		}
	}
	if got := librbdExtent(t, ctx, admin, spec, sharedMiB, krbdLengthMiB); got != newMarker {
		t.Fatalf("librbd reads %s from the shared extent after the fence was lifted, want %s", got, newMarker)
	}
	if got := librbdExtent(t, ctx, admin, spec, ownMiB, krbdLengthMiB); got != own {
		t.Fatalf("librbd reads %s from the replacement's own extent, want %s", got, own)
	}
	after := mustConsumer(t, ctx, newC, "the replacement's write after the fence", extentWriteScript("ctg-krbd-after", ownMiB, krbdLengthMiB))
	if got := librbdExtent(t, ctx, admin, spec, ownMiB, krbdLengthMiB); got != after {
		t.Fatalf("librbd reads %s from the replacement's own extent, it wrote %s", got, after)
	}
	t.Logf("KRBD_HANDOVER_RESULT fence=%s until=%s old=%s replacement=%s marker=%s refused_exit=%d",
		fence.Address(), until.Format(time.RFC3339), old.Device.ClientID, replacement.Device.ClientID, newMarker, code)

	for _, c := range []testcontainers.Container{newC, byC} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := replacement.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := bystander.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}
