package rbd_test

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// krbdConsumerImage is the ordinary consumer: it has no Ceph tool,
// configuration or credential.
const krbdConsumerImage = harness.BusyboxImage

const (
	krbdPool      = "krbd"
	krbdImageMiB  = 64
	krbdOffsetMiB = 8
	krbdLengthMiB = 4
)

// krbdCluster starts a cluster whose keys and tickets are AES, which every
// kernel RBD client supports, with an RBD pool, the images and a mapping
// identity.
func krbdCluster(t *testing.T, ctx context.Context, images []string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container, *ceph.ClientConfig) {
	t.Helper()
	cluster, admin := harness.NewServiceCluster(t, append([]testcontainers.ContainerCustomizer{ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})}, opts...)...)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: krbdPool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, krbdPool); err != nil {
		t.Fatal(err)
	}
	for _, image := range images {
		harness.ExecOutput(t, ctx, admin, "rbd", "create", krbdPool+"/"+image, "--size", fmt.Sprint(krbdImageMiB))
	}
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=" + krbdPool})
	if err != nil {
		t.Fatal(err)
	}
	return cluster, admin, identity
}

// testKRBDKeyType maps with the release's default key type. A kernel client
// that lacks its cipher refuses the map, which the fixture classifies; one
// that has it maps.
func testKRBDKeyType(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, admin := harness.NewServiceCluster(t)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: krbdPool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, krbdPool); err != nil {
		t.Fatal(err)
	}
	harness.ExecOutput(t, ctx, admin, "rbd", "create", krbdPool+"/disk", "--size", fmt.Sprint(krbdImageMiB))
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=" + krbdPool})
	if err != nil {
		t.Fatal(err)
	}
	mapping, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "disk"}))
	if mapping != nil {
		defer func() {
			if err := mapping.Terminate(ctx); err != nil {
				t.Errorf("terminate: %v", err)
			}
		}()
	}
	var classified *ceph.OperationError
	switch {
	case err == nil:
		t.Logf("KRBD_KEY_TYPE the engine kernel mapped with the default key type: %+v", mapping.Device)
	case harness.KernelGateUnavailable(err, kernelclient.GateRBDDriver):
		t.Skip("the engine kernel has no RBD driver registered:", err)
	case errors.Is(err, ceph.ErrEnvironmentUnavailable) && errors.As(err, &classified) && classified.Capability == "Cephx key type":
		t.Logf("KRBD_KEY_TYPE refused and classified: %v", err)
	default:
		t.Fatalf("a map with the default key type returned %v", err)
	}
}

// startKRBD maps image and registers its Terminate. It skips the test on an
// engine whose kernel has no RBD driver registered: nothing was mapped and no
// module was requested.
func startKRBD(t *testing.T, ctx context.Context, cluster *ceph.Container, config krbd.Config) *krbd.Container {
	t.Helper()
	mapping, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(config))
	if mapping != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := mapping.Terminate(cleanup); err != nil {
				t.Errorf("terminate the mapping of %s: %v", config.Image, err)
			}
		})
	}
	if harness.KernelGateUnavailable(err, kernelclient.GateRBDDriver) {
		t.Skip("the engine kernel has no RBD driver registered; nothing was mapped or loaded:", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("KRBD_MAPPING record=%s %+v", mapping.RecordID, mapping.Device)
	return mapping
}

// startKRBDConsumer starts an ordinary consumer with the mapped device at
// /dev/xvdb and registers its Terminate, which runs before the mapping's.
func startKRBDConsumer(t *testing.T, ctx context.Context, mapping *krbd.Container) testcontainers.Container {
	t.Helper()
	consumer, err := testcontainers.Run(ctx, krbdConsumerImage, ceph.WithIdleEntrypoint(), mapping.WithDevice("/dev/xvdb"))
	testcontainers.CleanupContainer(t, consumer)
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

// krbdPayloadScript writes the bounded known payload of seed at the payload
// offset of /dev/xvdb, flushes the device and prints the payload's sha256.
func krbdPayloadScript(seed string) string {
	return fmt.Sprintf(`set -e; yes %s | head -c %d > /tmp/payload; dd if=/tmp/payload of=/dev/xvdb bs=1048576 seek=%d conv=fsync 2>/dev/null; sha256sum /tmp/payload | cut -d' ' -f1`,
		seed, krbdLengthMiB<<20, krbdOffsetMiB)
}

// krbdReadScript prints the sha256 of the payload range read from /dev/xvdb.
const krbdReadScript = `dd if=/dev/xvdb bs=1048576 skip=8 count=4 2>/dev/null | sha256sum | cut -d' ' -f1`

// librbdDigest reads the payload range of image through librbd.
func librbdDigest(t *testing.T, ctx context.Context, admin testcontainers.Container, spec string) string {
	t.Helper()
	return harness.ExecOutput(t, ctx, admin, "sh", "-c", fmt.Sprintf(`rbd export %s - 2>/dev/null | tail -c +%d | head -c %d | sha256sum | cut -d' ' -f1`,
		spec, (krbdOffsetMiB<<20)+1, krbdLengthMiB<<20))
}

// checkKRBDIdentity requires the native identity of a fresh mapping of image.
func checkKRBDIdentity(t *testing.T, ctx context.Context, admin testcontainers.Container, m *krbd.Container, image, snapshot string, readOnly bool) {
	t.Helper()
	namespace, name, named := strings.Cut(image, "/")
	if !named {
		namespace, name = "", image
	}
	fsid := strings.Trim(harness.ExecOutput(t, ctx, admin, "ceph", "fsid"), "\" \n")
	d := m.Device
	wantSnap := "-"
	if snapshot != "" {
		wantSnap = snapshot
	}
	switch {
	case d.ClusterFSID != fsid || d.Pool != krbdPool || d.Namespace != namespace || d.Image != name || d.Snapshot != wantSnap:
		t.Fatalf("mapping %+v does not name cluster %s, %s/%s@%s", d, fsid, krbdPool, image, wantSnap)
	case d.ImageID != imageID(t, ctx, admin, krbdPool, image):
		t.Fatalf("mapping %+v has another image ID", d)
	case !strings.HasPrefix(d.ClientID, "client") || d.Major <= 0 || d.Path != "/dev/rbd"+d.Device:
		t.Fatalf("mapping %+v has no client ID, block device or path", d)
	case d.SizeBytes != krbdImageMiB<<20:
		t.Fatalf("mapping %+v has %d bytes, want %d", d, d.SizeBytes, krbdImageMiB<<20)
	case d.ReadOnly != readOnly:
		t.Fatalf("mapping %+v read-only %t, want %t", d, d.ReadOnly, readOnly)
	}
	observed, err := m.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if *observed != d {
		t.Fatalf("observed %+v, Run confirmed %+v", *observed, d)
	}
}

// krbdWatched reports whether the image's watchers include clientID.
func krbdWatched(t *testing.T, ctx context.Context, cluster *ceph.Container, image, clientID string) bool {
	t.Helper()
	w, _ := harness.KernelClientWatcher(t, ctx, cluster, krbdPool, image, clientID)
	return w != nil
}

// testKRBDFixture maps two images independently, hands the subject to an
// ordinary consumer that writes and flushes a payload, reads it back through
// librbd, maps a snapshot read-only and checks denied writes, refuses the
// unmap while the consumer holds the device, and removes the subject while
// the bystander keeps its identity, watcher and I/O.
func testKRBDFixture(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, identity := krbdCluster(t, ctx, []string{"subject", "bystander"}, opts...)
	config := krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool}
	if harness.StaticFacts(cluster).UsesHostNetwork {
		helperNetwork := config
		helperNetwork.Image, helperNetwork.HelperNetwork = "subject", true
		m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(helperNetwork))
		if m != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("HelperNetwork on a host-network cluster returned %v, %v; want ceph.ErrInvalidRequest and no fixture", m, err)
		}
	}

	subjectConfig, bystanderConfig := config, config
	subjectConfig.Image, bystanderConfig.Image = "subject", "bystander"
	bystander := startKRBD(t, ctx, cluster, bystanderConfig)
	subject := startKRBD(t, ctx, cluster, subjectConfig)
	checkKRBDIdentity(t, ctx, admin, subject, "subject", "", false)
	checkKRBDIdentity(t, ctx, admin, bystander, "bystander", "", false)
	if subject.Device.ClientID == bystander.Device.ClientID || subject.Device.Device == bystander.Device.Device {
		t.Fatalf("independent mappings share a client or device: %+v %+v", subject.Device, bystander.Device)
	}
	for name, m := range map[string]*krbd.Container{"subject": subject, "bystander": bystander} {
		if !krbdWatched(t, ctx, cluster, name, m.Device.ClientID) {
			t.Fatalf("no watcher of %s has the kernel client ID %s", name, m.Device.ClientID)
		}
	}

	consumer := startKRBDConsumer(t, ctx, subject)
	code, written := runScript(t, ctx, consumer, krbdPayloadScript("ctg-krbd-subject"))
	if code != 0 {
		t.Fatalf("the consumer's write exited %d: %s", code, written)
	}
	if read := librbdDigest(t, ctx, admin, krbdPool+"/subject"); read != written {
		t.Fatalf("librbd read %s, the consumer wrote %s", read, written)
	}

	harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", krbdPool+"/subject@frozen")
	snapConfig := subjectConfig
	snapConfig.Snapshot, snapConfig.ReadOnly = "frozen", true
	frozen := startKRBD(t, ctx, cluster, snapConfig)
	checkKRBDIdentity(t, ctx, admin, frozen, "subject", "frozen", true)
	reader := startKRBDConsumer(t, ctx, frozen)
	if code, read := runScript(t, ctx, reader, krbdReadScript); code != 0 || read != written {
		t.Fatalf("the snapshot reads %s (exit %d), want %s", read, code, written)
	}
	if code, out := runScript(t, ctx, reader, `dd if=/dev/zero of=/dev/xvdb bs=4096 count=1 conv=fsync`); code == 0 {
		t.Fatalf("a write to the read-only snapshot mapping succeeded: %s", out)
	}
	if err := reader.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := frozen.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	// A consumer that holds the device open keeps the mapping. Its PID 1
	// holds descriptor 3 and exits on the stop signal; init stays off even
	// where the daemon enables it by default, so that PID 1 is the shell. The
	// wait confirms the open device before the other consumer goes and the
	// unmap is tried.
	noInit := false
	holder, err := testcontainers.Run(ctx, krbdConsumerImage,
		testcontainers.WithEntrypoint("sh", "-c", "trap 'exit 0' TERM; exec 3</dev/xvdb && { sleep infinity & wait; }"), subject.WithDevice("/dev/xvdb"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.Init = &noInit }),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"sh", "-c", "[ /proc/1/fd/3 -ef /dev/xvdb ]"}).WithStartupTimeout(30*time.Second)))
	testcontainers.CleanupContainer(t, holder)
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	err = subject.Terminate(ctx)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("the unmap of a device held open returned %v, want ErrUnresolved", err)
	}
	t.Logf("KRBD_BUSY %v", err)
	if _, err := subject.Observe(ctx); err != nil {
		t.Fatalf("the busy mapping is gone: %v", err)
	}
	if err := holder.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := subject.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	waitForUnwatch(t, ctx, cluster, subject.Device.ClientID)

	observed, err := bystander.Observe(ctx)
	if err != nil || *observed != bystander.Device {
		t.Fatalf("the bystander changed with the subject's removal: %+v, %v", observed, err)
	}
	if !krbdWatched(t, ctx, cluster, "bystander", bystander.Device.ClientID) {
		t.Fatal("the bystander's watcher went with the subject")
	}
	other := startKRBDConsumer(t, ctx, bystander)
	code, kept := runScript(t, ctx, other, krbdPayloadScript("ctg-krbd-bystander"))
	if code != 0 || librbdDigest(t, ctx, admin, krbdPool+"/bystander") != kept {
		t.Fatalf("the bystander's I/O after the subject's removal: exit %d, %s", code, kept)
	}
	t.Logf("KRBD_RESULT subject=%s client=%s bystander=%s client=%s payload=%s", subject.Device.Device, subject.Device.ClientID,
		bystander.Device.Device, bystander.Device.ClientID, written)
}

// Both image names resolve. Dropping Namespace must hit a real device with
// the wrong ID and bytes, rather than fail because the image is missing.
func testKRBDNamespace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, identity := krbdCluster(t, ctx, nil)
	if _, err := rbd.CreateNamespace(ctx, cluster, krbdPool, "blue"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"disk", "blue/disk"} {
		harness.ExecOutput(t, ctx, admin, "sh", "-ec", `
dd if=/dev/zero of=/tmp/seed bs=1048576 count="$1" 2>/dev/null
printf '%s' "$2" | dd of=/tmp/seed bs=1048576 seek="$3" conv=notrunc 2>/dev/null
rbd import /tmp/seed "$2"`, "sh", strconv.Itoa(krbdImageMiB), krbdPool+"/"+name, strconv.Itoa(krbdOffsetMiB))
	}
	controlID, namedID := imageID(t, ctx, admin, krbdPool, "disk"), imageID(t, ctx, admin, krbdPool, "blue/disk")
	controlBytes := librbdDigest(t, ctx, admin, krbdPool+"/disk")
	namedBytes := librbdDigest(t, ctx, admin, krbdPool+"/blue/disk")
	if controlID == namedID || controlBytes == namedBytes {
		t.Fatalf("same-name controls must differ: %s %s / %s %s", controlID, controlBytes, namedID, namedBytes)
	}
	config := krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "disk"}
	control := startKRBD(t, ctx, cluster, config)
	checkKRBDIdentity(t, ctx, admin, control, "disk", "", false)
	reader := startKRBDConsumer(t, ctx, control)
	if code, got := runScript(t, ctx, reader, krbdReadScript); code != 0 || got != controlBytes || got == namedBytes || control.Device.ImageID == namedID {
		t.Fatalf("default mapping did not distinguish the named image: %+v, read %q (exit %d)", control.Device, got, code)
	}
	config.Namespace = "blue"
	named := startKRBD(t, ctx, cluster, config)
	checkKRBDIdentity(t, ctx, admin, named, "blue/disk", "", false)
	if client, err := engineRBDClient(ctx, named.Device.Device); err != nil || client != named.Device.ClientID {
		t.Fatalf("live named mapping: client=%q, err=%v", client, err)
	}
	consumer := startKRBDConsumer(t, ctx, named)
	if code, got := runScript(t, ctx, consumer, krbdReadScript); code != 0 || got != namedBytes || named.Device.ImageID != namedID {
		t.Fatalf("named mapping %+v read %q (exit %d), want %s", named.Device, got, code, namedBytes)
	}
	code, written := runScript(t, ctx, consumer, krbdPayloadScript("blue"))
	if code != 0 || written == namedBytes || written == controlBytes {
		t.Fatalf("write to blue/disk exited %d: %s", code, written)
	}
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := named.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if client, err := engineRBDClient(ctx, named.Device.Device); err != nil || client == named.Device.ClientID {
		t.Fatalf("named mapping release: client=%q, err=%v", client, err)
	}
	checkKRBDIdentity(t, ctx, admin, control, "disk", "", false)
	if code, got := runScript(t, ctx, reader, krbdReadScript); code != 0 || got != controlBytes {
		t.Fatalf("default device after release: exit %d, read %q, want %s", code, got, controlBytes)
	}
	if librbdDigest(t, ctx, admin, krbdPool+"/blue/disk") != written || librbdDigest(t, ctx, admin, krbdPool+"/disk") != controlBytes {
		t.Fatal("librbd did not observe the changed named image and unchanged default image")
	}
	requireNamespaceImages(t, ctx, admin, krbdPool, "", map[string]string{"disk": controlID})
	requireNamespaceImages(t, ctx, admin, krbdPool, "blue", map[string]string{"disk": namedID})
	t.Logf("KRBD_NAMESPACE default=%s blue=%s control=%s written=%s", controlID, namedID, controlBytes, written)
}

// testKRBDRefusals checks the refusals that leave no mapping behind: an
// identity without access to the pool, an image whose features the kernel
// client does not support, a snapshot mapped writable and a missing image.
func testKRBDRefusals(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, admin, identity := krbdCluster(t, ctx, []string{"plain"}, opts...)
	harness.ExecOutput(t, ctx, admin, "rbd", "create", krbdPool+"/journaled", "--size", "64", "--image-feature", "exclusive-lock,journaling")
	outsider, err := cluster.CreateClient(ctx, "kernel-rbd-outsider", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=elsewhere"})
	if err != nil {
		t.Fatal(err)
	}
	// One fixture first, so that a missing driver skips before the refusals.
	probe := startKRBD(t, ctx, cluster, krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "plain"})
	before, err := probe.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		config krbd.Config
		kind   error
	}{
		"unsupported features": {krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "journaled"}, ceph.ErrUnsupported},
		"denied identity":      {krbd.Config{Cluster: cluster, Client: outsider, Pool: krbdPool, Image: "plain"}, ceph.ErrNativeFailure},
		"writable snapshot":    {krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "plain", Snapshot: "none"}, ceph.ErrInvalidRequest},
		"missing image":        {krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "missing"}, ceph.ErrNativeFailure},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(tc.config))
			if m != nil {
				if terminateErr := m.Terminate(ctx); terminateErr != nil {
					t.Errorf("terminate a refused mapping: %v", terminateErr)
				}
			}
			if !errors.Is(err, tc.kind) {
				t.Fatalf("got %v, want %v", err, tc.kind)
			}
			t.Logf("KRBD_REFUSAL %s: %v", name, err)
			// The missing image was never created, so it has no watchers to
			// read.
			if krbdWatchedAny(t, ctx, cluster, "journaled") {
				t.Fatal("a refused mapping left a watcher on journaled")
			}
		})
	}
	after, err := probe.Observe(ctx)
	if err != nil || *after != *before {
		t.Fatalf("the refusals changed an unrelated mapping: %+v, %v", after, err)
	}
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inventory.Resources {
		if r.ID != probe.RecordID && r.Outcome != kernelclient.OutcomeOwned {
			t.Fatalf("a refused mapping left the record %+v", r)
		}
	}
}

// krbdWatchedAny reports whether the existing image has any watcher. It
// fails the test when the watchers cannot be read, because a failed read
// shows nothing about them.
func krbdWatchedAny(t *testing.T, ctx context.Context, cluster *ceph.Container, image string) bool {
	t.Helper()
	status, err := rbd.ImageClients(ctx, cluster, krbdPool, "", image)
	if err != nil {
		t.Fatalf("read the watchers of %s: %v", image, err)
	}
	return len(status.Watchers) > 0
}

// testKRBDDeviceReuse unmaps the subject's device behind its fixture, through
// the kernel's RBD bus, and maps the same image again with the same identity:
// the kernel hands the replacement the subject's device ID, /dev/rbdN name and
// block numbers, and only the kernel client ID differs. The subject's
// Observe and Terminate must tell the replacement apart: Terminate reports
// the subject's mapping released without unmapping the replacement, which
// keeps its identity, watcher and I/O.
func testKRBDDeviceReuse(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, identity := krbdCluster(t, ctx, []string{"subject"}, opts...)
	config := krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "subject"}
	subject := startKRBD(t, ctx, cluster, config)
	checkKRBDIdentity(t, ctx, admin, subject, "subject", "", false)

	harness.RemoveKernelRBDDevice(t, ctx, subject.Device.Device)
	if _, err := subject.Observe(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Observe of a mapping unmapped behind the fixture returned %v, want ErrInvalidRequest", err)
	}

	replacement := startKRBD(t, ctx, cluster, config)
	checkKRBDIdentity(t, ctx, admin, replacement, "subject", "", false)
	reused, old := replacement.Device, subject.Device
	if reused.Device != old.Device || reused.Path != old.Path || reused.Major != old.Major || reused.Minor != old.Minor {
		t.Fatalf("the kernel did not reuse the device: replacement %+v, subject %+v", reused, old)
	}
	if reused.ClientID == old.ClientID {
		t.Fatalf("the replacement has the subject's kernel client ID %s", old.ClientID)
	}
	t.Logf("KRBD_REUSE device=%s path=%s %d:%d subject client=%s replacement client=%s", reused.Device, reused.Path, reused.Major, reused.Minor,
		old.ClientID, reused.ClientID)
	observed, err := subject.Observe(ctx)
	if !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Observe of the subject returned %+v, %v, after its device number was reused", observed, err)
	}
	t.Logf("KRBD_REUSE_OBSERVE %v", err)

	if err := subject.Terminate(ctx); err != nil {
		t.Fatalf("Terminate of the subject whose device number was reused: %v", err)
	}
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inventory.Resources {
		if r.ID == subject.RecordID {
			t.Fatalf("the subject's record is left: %+v", r)
		}
	}
	after, err := replacement.Observe(ctx)
	if err != nil || *after != reused {
		t.Fatalf("the replacement changed with the subject's Terminate: %+v, %v", after, err)
	}
	if !krbdWatched(t, ctx, cluster, "subject", reused.ClientID) {
		t.Fatalf("the replacement's watcher %s went with the subject's Terminate", reused.ClientID)
	}
	consumer := startKRBDConsumer(t, ctx, replacement)
	code, written := runScript(t, ctx, consumer, krbdPayloadScript("ctg-krbd-replacement"))
	if code != 0 {
		t.Fatalf("the consumer's write to the replacement exited %d: %s", code, written)
	}
	if read := librbdDigest(t, ctx, admin, krbdPool+"/subject"); read != written {
		t.Fatalf("librbd read %s, the consumer wrote %s through the replacement", read, written)
	}
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := replacement.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}

// krbdWatcherHost returns the address host of the image's watcher with
// clientID.
func krbdWatcherHost(t *testing.T, ctx context.Context, cluster *ceph.Container, image, clientID string) netip.Addr {
	t.Helper()
	addr, err := harness.EntityAddressHost(krbdWatcherAddress(t, ctx, cluster, image, clientID))
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

// testKRBDHelperNetwork maps the subject from its helper's network
// namespace and a bystander from the engine daemon's, interrupts the subject
// helper's endpoint through a call whose handle it then drops, and waits
// until the kernel log shows MON reconnect attempts failing without a
// route while the subject's own MON connection in that namespace leaves the
// established state. It checks that only the subject's fresh write and
// direct read stall while the bystander's I/O completes, restores the
// endpoint through the handle that the cluster retained, and checks that the
// stalled write completes and is read through librbd, and that the subject
// reconnects through a new MON connection in that namespace, from the
// helper's address with its global ID and watcher.
func testKRBDHelperNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, admin, identity := krbdCluster(t, ctx, []string{"subject", "bystander"})
	config := krbd.Config{Cluster: cluster, Client: identity, Pool: krbdPool, Image: "bystander", Timeout: 3 * time.Minute}
	bystander := startKRBD(t, ctx, cluster, config)
	config.Image, config.HelperNetwork = "subject", true
	subject := startKRBD(t, ctx, cluster, config)

	helperAddr := harness.PublicEndpoint(t, ctx, cluster, subject.Container)
	if got := krbdWatcherHost(t, ctx, cluster, "subject", subject.Device.ClientID); got != helperAddr {
		t.Fatalf("the subject's watcher reports address %s, want its helper's endpoint %s", got, helperAddr)
	}
	bystanderAddr := krbdWatcherHost(t, ctx, cluster, "bystander", bystander.Device.ClientID)
	if bystanderAddr == helperAddr {
		t.Fatalf("the bystander's watcher reports the subject helper's address %s", helperAddr)
	}
	t.Logf("KRBD_NETWORK helper=%s subject=%s bystander=%s", helperAddr, subject.Device.ClientID, bystanderAddr)

	target := startKRBDConsumer(t, ctx, subject)
	other := startKRBDConsumer(t, ctx, bystander)
	if code, out := runScript(t, ctx, target, krbdPayloadScript("ctg-krbd-baseline")); code != 0 {
		t.Fatalf("the subject's baseline write exited %d: %s", code, out)
	}
	if code, out := runScript(t, ctx, other, krbdPayloadScript("ctg-krbd-bystander")); code != 0 {
		t.Fatalf("the bystander's baseline write exited %d: %s", code, out)
	}
	code, expected := runScript(t, ctx, target, fmt.Sprintf(`yes ctg-krbd-stalled | head -c %d > /tmp/stalled; sha256sum /tmp/stalled | cut -d' ' -f1`, krbdLengthMiB<<20))
	if code != 0 {
		t.Fatalf("prepare the stalled payload: %s", expected)
	}

	// The caller loses the interruption: its context ends and it drops the
	// handle. The cluster retains it, and a second call with a fresh context
	// returns it with its refusal; the restore below goes through that
	// retained handle.
	// The subject's MON connection is the one established connection to
	// port 3300 in its helper's namespace; the bystander's helper namespace
	// holds none, because the bystander's sockets are in the engine's.
	monAddr := harness.MonV2Address(t, ctx, cluster)
	monBefore := harness.EstablishedMonPorts(t, ctx, subject.Container)
	if len(monBefore) != 1 {
		t.Fatalf("the subject helper's namespace has established MON connections from ports %v, want one", monBefore)
	}
	if ports := harness.EstablishedMonPorts(t, ctx, bystander.Container); len(ports) != 0 {
		t.Fatalf("the bystander helper's namespace has established MON connections from ports %v, want none", ports)
	}
	logMark := harness.KernelLogMark(t, ctx, subject.Container)
	callCtx, callCancel := context.WithCancel(ctx)
	lost, err := fault.InterruptNetwork(callCtx, cluster, subject.Container, ceph.PublicNetworkPlane)
	callCancel()
	if lost != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := lost.Restore(cleanup); err != nil {
				t.Errorf("restore the subject helper's endpoint: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	harness.StartBackground(t, ctx, target, "write", fmt.Sprintf(`dd if=/tmp/stalled of=/dev/xvdb bs=1048576 seek=%d oflag=direct conv=fsync 2>/dev/null`, krbdOffsetMiB))
	// Both reads cover the written payload range: with the object-map
	// feature the kernel client answers a read of an object that does not
	// exist with zeros and sends no request.
	harness.StartBackground(t, ctx, target, "read", fmt.Sprintf(`dd if=/dev/xvdb of=/dev/null bs=1048576 skip=%d count=%d iflag=direct 2>/dev/null`, krbdOffsetMiB, krbdLengthMiB))
	// The kernel client notices the lost MON session after its keepalive
	// timeout and hunts for a MON. Every reconnect attempt fails with
	// ENETUNREACH (-101): it is made from the helper's namespace, which has
	// no route while the endpoint is cut. The subject's own connection in
	// that namespace leaves the established state with the hunt, and no
	// connection to the MON is established there during the cut.
	hunt := harness.WaitKernelLog(t, ctx, subject.Container, logMark, monAddr, 90*time.Second, "session lost, hunting", "error -101")
	harness.WaitMonPorts(t, ctx, subject.Container, 30*time.Second, "none during the cut", func(ports []uint16) bool { return len(ports) == 0 })
	t.Logf("KRBD_NETWORK_RECONNECT_UNDER_CUT mon_port_before=%d %q", monBefore[0], hunt)
	started := time.Now()
	code, during := runScript(t, ctx, other, krbdPayloadScript("ctg-krbd-during")+fmt.Sprintf(` && dd if=/dev/xvdb of=/dev/null bs=1048576 skip=%d count=%d iflag=direct 2>/dev/null`, krbdOffsetMiB, krbdLengthMiB))
	if code != 0 {
		t.Fatalf("the bystander's I/O during the interruption exited %d: %s", code, during)
	}
	bystanderIO := time.Since(started)
	for _, job := range []string{"write", "read"} {
		if rc, done := harness.BackgroundExit(t, ctx, target, job); done {
			t.Fatalf("the subject's fresh %s ended with %s while its helper's endpoint was interrupted", job, rc)
		}
	}
	t.Logf("KRBD_NETWORK_STALLED bystander_io=%s", bystanderIO)

	retained := harness.RetainedInterruption(t, cluster, subject.Container)
	restoreCtx, restoreCancel := context.WithTimeout(context.Background(), time.Minute)
	err = retained.Restore(restoreCtx)
	restoreCancel()
	if err != nil {
		t.Fatal(err)
	}
	if got := harness.PublicEndpoint(t, ctx, cluster, subject.Container); got != helperAddr {
		t.Fatalf("the restored endpoint has address %s, want %s", got, helperAddr)
	}
	for _, job := range []string{"write", "read"} {
		if rc := harness.WaitBackground(t, ctx, target, job, config.Timeout); rc != "0" {
			t.Fatalf("the subject's %s exited %s after the restore", job, rc)
		}
	}
	if read := librbdDigest(t, ctx, admin, krbdPool+"/subject"); read != expected {
		t.Fatalf("librbd reads %s of the write acknowledged after the restore, want %s", read, expected)
	}
	if read := librbdDigest(t, ctx, admin, krbdPool+"/bystander"); read != during {
		t.Fatalf("librbd reads %s of the bystander's write during the interruption, want %s", read, during)
	}
	if code, out := runScript(t, ctx, target, krbdPayloadScript("ctg-krbd-after")); code != 0 {
		t.Fatalf("the subject's write after the restore exited %d: %s", code, out)
	}
	observed, err := subject.Observe(ctx)
	if err != nil || *observed != subject.Device {
		t.Fatalf("the subject's mapping changed: %+v, %v", observed, err)
	}
	if got := krbdWatcherHost(t, ctx, cluster, "subject", subject.Device.ClientID); got != helperAddr {
		t.Fatalf("after the reconnect the subject's watcher reports %s, want its helper's endpoint %s", got, helperAddr)
	}
	if got := krbdWatcherHost(t, ctx, cluster, "bystander", bystander.Device.ClientID); got != bystanderAddr {
		t.Fatalf("the bystander's watcher moved from %s to %s", bystanderAddr, got)
	}
	// The reconnect that succeeded after the restore came from the same
	// namespace and reclaimed the client's global ID.
	globalID, err := strconv.ParseUint(strings.TrimPrefix(subject.Device.ClientID, "client"), 10, 64)
	if err != nil {
		t.Fatalf("kernel client ID %q: %v", subject.Device.ClientID, err)
	}
	resumed := harness.WaitKernelLog(t, ctx, subject.Container, logMark, monAddr, 2*time.Minute, "session lost, hunting", "session established")
	monAfter := harness.WaitMonPorts(t, ctx, subject.Container, 30*time.Second, fmt.Sprintf("one new connection, not from port %d", monBefore[0]), func(ports []uint16) bool {
		return len(ports) == 1 && ports[0] != monBefore[0]
	})
	reclaimed := harness.RequireReclaimedSession(t, ctx, cluster, globalID, helperAddr)
	t.Logf("KRBD_NETWORK_RESUMED mon_port_after=%d %q mon=%+v", monAfter[0], resumed, reclaimed)
	t.Logf("KRBD_NETWORK_RESULT client=%s payload=%s", subject.Device.ClientID, expected)

	for _, c := range []testcontainers.Container{target, other} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := subject.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	waitForUnwatch(t, ctx, cluster, subject.Device.ClientID)
	if observed, err := bystander.Observe(ctx); err != nil || *observed != bystander.Device {
		t.Fatalf("the bystander changed with the subject's removal: %+v, %v", observed, err)
	}
}

func waitForUnwatch(t *testing.T, ctx context.Context, cluster *ceph.Container, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		if ctx.Err() != nil {
			t.Fatalf("kernel client %s still watches the subject after unmap: %v", id, ctx.Err())
		}
		if !krbdWatched(t, ctx, cluster, "subject", id) && ctx.Err() == nil {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}
