package rbd_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const (
	fsPool = "krbdfs"
	// fsToolImage is the published fs helper: the formatter of the
	// fixtures, the seed writer and the independent debugfs reader.
	fsToolImage = harness.FilesystemImage
	// fsConsumerImage is the ordinary SUT: no Ceph or filesystem tool,
	// configuration, credential or privilege.
	fsConsumerImage = harness.BusyboxImage
	fsUser          = "1000:1000"
	fsPayloadBytes  = 4 << 20
)

// fsCluster starts a cluster with AES keys, the pool and an identity that
// may create, clone, map and remove images in it.
func fsCluster(t *testing.T, ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container, *ceph.ClientConfig) {
	t.Helper()
	cluster, admin := harness.NewServiceCluster(t, append([]testcontainers.ContainerCustomizer{ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})}, opts...)...)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: fsPool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, fsPool); err != nil {
		t.Fatal(err)
	}
	identity, err := cluster.CreateClient(ctx, "kernel-rbdfs", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=" + fsPool})
	if err != nil {
		t.Fatal(err)
	}
	return cluster, admin, identity
}

// runKRBD runs krbd.Run and registers the Terminate of a non-nil result. It
// skips the test on an engine without the RBD driver: nothing was mapped
// and no module was requested.
func runKRBD(t *testing.T, ctx context.Context, cluster *ceph.Container, config krbd.Config) (*krbd.Container, error) {
	t.Helper()
	return runKRBDWithCleanup(t, ctx, cluster, config, func(ctx context.Context, m *krbd.Container) error {
		return harness.TerminateKRBD(t, ctx, m)
	})
}

func runKRBDWithCleanup(t *testing.T, ctx context.Context, cluster *ceph.Container, config krbd.Config, release func(context.Context, *krbd.Container) error) (*krbd.Container, error) {
	t.Helper()
	m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(config))
	if m != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			if err := release(cleanup, m); err != nil {
				t.Errorf("terminate the fixture of %s: %v", config.Image, err)
			}
		})
	}
	if rbdBusMissing(err) {
		t.Skip("the engine kernel has no RBD driver registered; nothing was mapped or loaded:", err)
	}
	if err == nil && config.Filesystem != nil {
		t.Logf("KRBD_FS record=%s prepared=%+v device=%+v mount=%+v", m.RecordID, m.Prepared, m.Device, m.Mount)
	}
	return m, err
}

// rbdBusMissing reports whether Run refused because the engine kernel has
// no RBD driver registered. A test that calls krbd.Run itself checks it
// before its own expectations and skips, as runKRBD does.
func rbdBusMissing(err error) bool {
	return harness.KernelGateUnavailable(err, kernelclient.GateRBDDriver)
}

func requireKRBD(t *testing.T, ctx context.Context, cluster *ceph.Container, config krbd.Config) *krbd.Container {
	t.Helper()
	m, err := runKRBD(t, ctx, cluster, config)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func fsConfig(cluster *ceph.Container, client *ceph.ClientConfig, image string, f krbd.Filesystem) krbd.Config {
	return krbd.Config{Cluster: cluster, Client: client, Pool: fsPool, Image: image, Filesystem: f, Timeout: time.Minute}
}

func freshFilesystem() *krbd.Ext4 {
	return &krbd.Ext4{SizeMiB: 64, FormatImage: fsToolImage, UID: 1000, GID: 1000, Mode: 0o750}
}

// tryRun is runScript for a goroutine: it reports an exec failure instead
// of failing the test.
func tryRun(ctx context.Context, ctr testcontainers.Container, script string) (int, string, error) {
	code, out, err := harness.SessionExec(ctx, ctr, "sh", "-c", script)
	return code, strings.TrimSpace(out), err
}

func fsMust(t *testing.T, ctx context.Context, ctr testcontainers.Container, script string) string {
	t.Helper()
	code, out := runScript(t, ctx, ctr, script)
	if code != 0 {
		t.Fatalf("%s exited %d: %s", script, code, out)
	}
	return out
}

// startContainer starts an idle container of img with opts and registers
// its Terminate. Its main process runs under Docker's init, so Terminate
// does not wait for the stop timeout. An option that replaces the
// entrypoint keeps init and must replace the command as well.
func startContainer(t *testing.T, ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) testcontainers.Container {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, img, append([]testcontainers.ContainerCustomizer{ceph.WithIdleEntrypoint()}, opts...)...)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	return ctr
}

func asUser(user string) testcontainers.ContainerCustomizer {
	return testcontainers.WithConfigModifier(func(c *container.Config) { c.User = user })
}

// startSUT starts the ordinary SUT as fsUser with the fixture's filesystem
// at /data.
func startSUT(t *testing.T, ctx context.Context, m *krbd.Container, user string) testcontainers.Container {
	t.Helper()
	return startContainer(t, ctx, fsConsumerImage, asUser(user), m.WithMount("/data"))
}

// writePayloadScript writes a bounded known payload of seed into path,
// flushes it and prints its sha256.
func writePayloadScript(seed, path string) string {
	return fmt.Sprintf(`set -e; yes %s | head -c %d > /tmp/payload; dd if=/tmp/payload of=%s bs=1048576 conv=fsync 2>/dev/null; sha256sum /tmp/payload | cut -d' ' -f1`,
		seed, fsPayloadBytes, path)
}

func digestScript(path string) string { return "sha256sum " + path + " | cut -d' ' -f1" }

// sutMount is the line of /data in the SUT's own mountinfo: what the SUT
// actually has mounted there.
type sutMount struct{ Device, Root, Type, Source string }

func sutMountOf(t *testing.T, ctx context.Context, sut testcontainers.Container) sutMount {
	t.Helper()
	line := fsMust(t, ctx, sut, `awk '$5 == "/data"' /proc/self/mountinfo`)
	left, right, ok := strings.Cut(line, " - ")
	f, r := strings.Fields(left), strings.Fields(right)
	if !ok || len(f) < 5 || len(r) < 2 {
		t.Fatalf("the SUT has no single mount at /data: %q", line)
	}
	return sutMount{Device: f[2], Root: f[3], Type: r[0], Source: r[1]}
}

// rbdInfo reads an image through the admin client by name, or by ID.
func rbdInfo(t *testing.T, ctx context.Context, admin testcontainers.Container, name, id string) (map[string]any, bool) {
	t.Helper()
	script := "rbd info --format json " + fsPool + "/" + name
	if id != "" {
		script = "rbd info --format json --pool " + fsPool + " --image-id " + id
	}
	code, out := runScript(t, ctx, admin, script+" 2>&1")
	if code != 0 {
		if code != 2 || !strings.Contains(out, "(2) No such file or directory") {
			t.Fatalf("%s exited %d: %s", script, code, out)
		}
		return nil, false
	}
	var info map[string]any
	if err := json.Unmarshal([]byte(out), &info); err != nil {
		t.Fatalf("rbd info %s: %v", out, err)
	}
	return info, true
}

func rbdSnapID(t *testing.T, ctx context.Context, admin testcontainers.Container, image, snap string) (uint64, bool) {
	t.Helper()
	var list []struct {
		ID        uint64 `json:"id"`
		Name      string `json:"name"`
		Protected string `json:"protected"`
	}
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, admin, "rbd", "snap", "ls", "--format", "json", fsPool+"/"+image)), &list); err != nil {
		t.Fatal(err)
	}
	for _, s := range list {
		if s.Name == snap {
			return s.ID, s.Protected == "true"
		}
	}
	return 0, false
}

// requireNoReserved requires that no image of the pool has a fixture's
// reserved name: no create left an image behind.
func requireNoReserved(t *testing.T, ctx context.Context, admin testcontainers.Container) {
	t.Helper()
	for _, name := range strings.Fields(harness.ExecOutput(t, ctx, admin, "rbd", "ls", fsPool)) {
		if strings.HasPrefix(name, "ctg-fs-") {
			t.Fatalf("image %s under a reserved name is left in the pool", name)
		}
	}
	if trash := harness.ExecOutput(t, ctx, admin, "rbd", "trash", "ls", fsPool); trash != "" {
		t.Fatalf("images are left in the trash: %s", trash)
	}
}

// exportDigest is the sha256 of the whole image or snapshot through librbd.
func exportDigest(t *testing.T, ctx context.Context, admin testcontainers.Container, spec string) string {
	t.Helper()
	return harness.ExecOutput(t, ctx, admin, "bash", "-o", "pipefail", "-c", `rbd export --no-progress "$1" - | sha256sum | cut -d' ' -f1`, "bash", fsPool+"/"+spec)
}

// engineKernel is the engine kernel's own view, read from the host PID
// namespace without the owner records: the client ID of each RBD device and
// the ext4, Btrfs and XFS mounts of every mount namespace by device.
type engineKernel struct {
	Devices map[string]string
	Mounts  map[string][]string
}

const kernelInventory = `import errno, json, os, re
from pathlib import Path

devices, mounts = {}, {}
for device in Path("/sys/bus/rbd/devices").iterdir():
    client = (device / "client_id").read_text()
    if not re.fullmatch(r"client[0-9]+\n", client):
        raise ValueError(f"invalid {device}/client_id: {client!r}")
    devices[device.name] = client.strip()

pids = os.listdir("/proc")
if str(os.getpid()) not in pids:
    raise RuntimeError("incomplete /proc listing")
for pid in pids:
    if not pid.isdigit():
        continue
    proc = Path("/proc") / pid
    try:
        lines = (proc / "mountinfo").read_bytes().splitlines()
    except OSError as err:
        if err.errno not in (errno.ENOENT, errno.ESRCH, errno.EINVAL):
            raise
        try:
            try:
                (proc / "ns/mnt").stat()
                # exit_fs clears the root before exit_task_namespaces runs.
                # Read the link so a missing root is distinguished from an
                # error following the link into the task's filesystem.
                os.readlink(proc / "root")
            except PermissionError:
                # Procfs can deny link access when the task has just vanished.
                # Require the PID itself to be gone before accepting that error.
                proc.stat()
                raise
        except (FileNotFoundError, ProcessLookupError):
            continue
        raise
    if not lines:
        raise ValueError(f"empty {proc}/mountinfo")
    for line in lines:
        fields, fs = line.split(b" - ", 1)
        kind, source, _ = fs.split(None, 2)
        if kind in (b"ext4", b"xfs", b"btrfs") and source.startswith(b"/dev/rbd"):
            parts = fields.split()
            mounts.setdefault(parts[2].decode(), set()).add(os.fsdecode(parts[4]))

print(json.dumps({"devices": devices, "mounts": {k: sorted(v) for k, v in mounts.items()}}))`

func readEngineKernel(t *testing.T, ctx context.Context, cluster *ceph.Container) engineKernel {
	t.Helper()
	probe := startContainer(t, ctx, harness.StaticFacts(cluster).Images.Client,
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.PidMode = "host"; h.Privileged = true }))
	defer func() { _ = probe.Terminate(ctx) }()
	out := harness.ExecOutput(t, ctx, probe, "python3", "-c", kernelInventory)
	var state engineKernel
	if err := json.Unmarshal([]byte(out), &state); err != nil || state.Devices == nil || state.Mounts == nil {
		t.Fatalf("incomplete engine kernel inventory: %q, %v", out, err)
	}
	return state
}

// requireReleased requires that the fixture's image, mapping and mount are
// gone, by native identity, and that no record of it is left.
func requireReleased(t *testing.T, ctx context.Context, cluster *ceph.Container, admin testcontainers.Container, m *krbd.Container) {
	t.Helper()
	if m.Prepared.ID != "" {
		if _, ok := rbdInfo(t, ctx, admin, "", m.Prepared.ID); ok {
			t.Fatalf("the fixture's image %s still exists", m.Prepared.ID)
		}
	}
	requireNoReserved(t, ctx, admin)
	requireKernelReleased(t, ctx, cluster, m)
}

func requireKernelReleased(t *testing.T, ctx context.Context, cluster *ceph.Container, m *krbd.Container) {
	t.Helper()
	state := readEngineKernel(t, ctx, cluster)
	if m.Device.ClientID != "" && state.Devices[m.Device.Device] == m.Device.ClientID {
		t.Fatalf("the fixture's device %s of %s is still mapped", m.Device.Path, m.Device.ClientID)
	}
	if m.Mount.Device != "" {
		if points := state.Mounts[m.Mount.Device]; len(points) > 0 {
			t.Fatalf("the fixture's filesystem %s is still mounted at %v", m.Mount.Device, points)
		}
	}
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inventory.Resources {
		if r.ID == m.RecordID {
			t.Fatalf("the fixture's record is left: %+v", r)
		}
	}
	t.Logf("KRBD_FS_RELEASED record=%s image=%s device=%s mount=%s", m.RecordID, m.Prepared.ID, m.Device.Path, m.Mount.Device)
}

// blkidOf reads the UUID and type of the device at path with an
// unprivileged reader that gets the device read-only.
func blkidOf(t *testing.T, ctx context.Context, path string) string {
	t.Helper()
	reader := startContainer(t, ctx, fsConsumerImage, testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: path, PathInContainer: "/dev/xvdc", CgroupPermissions: "r"})
	}))
	defer func() { _ = reader.Terminate(ctx) }()
	return fsMust(t, ctx, reader, "blkid /dev/xvdc")
}

// seedFilesystem writes an ext4 filesystem with a known payload owned by
// fsUser onto an existing image through a raw kernel mapping handed to a
// tool container, which needs no privilege or mount. It returns the
// payload's digest and the filesystem UUID.
func seedFilesystem(t *testing.T, ctx context.Context, cluster *ceph.Container, client *ceph.ClientConfig, image string) (string, string) {
	t.Helper()
	return seedNamespaceFilesystem(t, ctx, cluster, client, "", image)
}

func seedNamespaceFilesystem(t *testing.T, ctx context.Context, cluster *ceph.Container, client *ceph.ClientConfig, namespace, image string) (string, string) {
	t.Helper()
	m := requireKRBD(t, ctx, cluster, krbd.Config{Cluster: cluster, Client: client, Pool: fsPool, Namespace: namespace, Image: image})
	writer := startContainer(t, ctx, fsToolImage, m.WithDevice("/dev/xvdb"))
	digest := harness.ExecOutput(t, ctx, writer, "sh", "-ec", `mkdir -p /seed; yes "$1" | head -c 4194304 > /seed/payload; chown 1000:1000 /seed/payload
mke2fs -q -t ext4 -d /seed -E root_owner=1000:1000 /dev/xvdb </dev/null; sync; sha256sum /seed/payload | cut -d' ' -f1`, "sh", "seed"+namespace)
	id := fsMust(t, ctx, writer, `dumpe2fs -h /dev/xvdb 2>/dev/null | awk '/^Filesystem UUID:/ {print $3}'`)
	if err := writer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	return digest, id
}

// holdEngineLock holds the kernel client engine lock from a privileged
// container until the returned function releases it: every map, mount and
// release then waits for it. The function may be called more than once;
// defer it, so that a skip or a failure releases the lock before the
// registered Terminate of the fixture runs. Init forwards the stop signal to
// flock, and the kernel drops the lock with the container's last process.
func holdEngineLock(t *testing.T, ctx context.Context) func() {
	t.Helper()
	holder := startContainer(t, ctx, fsConsumerImage,
		testcontainers.WithEntrypoint("flock", "/state/lock", "sleep", "infinity"), testcontainers.WithCmd(),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Privileged = true
			h.Binds = append(h.Binds, "/run/ctg-kernel-clients/state:/state")
		}))
	deadline := time.Now().Add(30 * time.Second)
	for {
		code, _ := runScript(t, ctx, holder, "flock -n /state/lock true")
		if code != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lock holder did not take the engine lock")
		}
		time.Sleep(200 * time.Millisecond)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if err := holder.Terminate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
}

// trashIDs maps the IDs of the pool's trash entries to their names.
func trashIDs(t *testing.T, ctx context.Context, admin testcontainers.Container) map[string]string {
	t.Helper()
	var entries []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, admin, "rbd", "trash", "ls", "--format", "json", fsPool)), &entries); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, e := range entries {
		ids[e.ID] = e.Name
	}
	return ids
}

// checkFilesystemPreflight checks the same configuration the scenario
// passes to Run. Only a fresh volume should need a formatter.
func checkFilesystemPreflight(t *testing.T, ctx context.Context, cluster *ceph.Container, fs krbd.Filesystem, formatter preflight.State) {
	t.Helper()
	report, err := preflight.Observe(ctx, preflight.Request{
		Capabilities: []preflight.Capability{preflight.CapabilityKernelRBD},
		Level:        preflight.LevelHelper, Images: preflight.Images{Ceph: harness.StaticFacts(cluster).Images.Client},
		Filesystem: fs,
	})
	if err != nil {
		t.Fatalf("filesystem preflight: %v, %v", err, report)
	}
	want := preflight.StateObserved
	if formatter == preflight.StateUnavailable {
		want = formatter
	}
	tool, ok := report.Lookup(preflight.CheckKeyKernelRBDFormatter)
	registration, _ := report.Lookup(preflight.CheckKeyKernelRBDFilesystem)
	if registration.State != preflight.StateObserved || ok != (formatter != "") || tool.State != formatter || report.Verdict(preflight.CapabilityKernelRBD) != want {
		t.Fatalf("unexpected filesystem checks, want formatter %q: %v", formatter, report)
	}
	for _, helper := range report.Helpers {
		if !helper.Released {
			t.Fatalf("unreleased preflight helper: %+v", helper)
		}
	}
}

// testKRBDFilesystem prepares a fresh ext4 filesystem, hands it to an
// ordinary SUT that writes and flushes a payload, checks the bounded
// permissions, refuses the release and a remount while the SUT holds it,
// remounts it without formatting, reads the payload independently with
// debugfs from a snapshot and through a second SUT, and releases the mount,
// mapping and image while a bystander mapping keeps its identity and bytes.
func testKRBDFilesystem(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	checkFreshFilesystem(t, "ext4", freshFilesystem(), opts...)
}

func checkFreshFilesystem(t *testing.T, kind string, fresh krbd.Filesystem, opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)

	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/bystander", "--size", "64")
	bystander := requireKRBD(t, ctx, cluster, krbd.Config{Cluster: cluster, Client: identity, Pool: fsPool, Image: "bystander"})
	byWriter := startContainer(t, ctx, fsConsumerImage, bystander.WithDevice("/dev/xvdb"))
	byDigest := fsMust(t, ctx, byWriter, writePayloadScript("bystander", "/dev/xvdb"))
	if err := byWriter.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	release := func(ctx context.Context, m *krbd.Container) error {
		t.Helper()
		return releaseKRBDMount(t, ctx, cluster, m, m.Terminate(ctx))
	}

	if b, ok := fresh.(krbd.Btrfs); ok {
		missing := b
		missing.FormatImage = fsConsumerImage
		checkFilesystemPreflight(t, ctx, cluster, missing, preflight.StateUnavailable)
		partial, err := runKRBD(t, ctx, cluster, fsConfig(cluster, identity, "missing", missing))
		if !errors.Is(err, ceph.ErrImageCapability) {
			t.Fatalf("missing mkfs.btrfs: %v", err)
		}
		if partial != nil {
			if err := partial.Terminate(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if _, exists := rbdInfo(t, ctx, admin, "missing", ""); exists {
			t.Fatal("image created before formatter admission")
		}
	}
	checkFormatterFaults(t, ctx, cluster, admin, identity, kind, fresh)
	checkFilesystemPreflight(t, ctx, cluster, fresh, preflight.StateObserved)
	fixture, err := runKRBDWithCleanup(t, ctx, cluster, fsConfig(cluster, identity, "volume", fresh), release)
	if err != nil {
		t.Fatal(err)
	}
	p, d := fixture.Prepared, fixture.Device
	if p.Name != "volume" || p.Pool != fsPool || p.Parent != nil || p.ID == "" || p.ID != imageID(t, ctx, admin, fsPool, "volume") || d.ImageID != p.ID {
		t.Fatalf("prepared %+v, device %+v, native ID %s", p, d, imageID(t, ctx, admin, fsPool, "volume"))
	}
	mounted, holders, err := fixture.ObserveMount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if *mounted != fixture.Mount || len(harness.WithoutInheritedCopies(holders, fixture.Mount.MountPoint)) != 0 {
		t.Fatalf("observed %+v with holders %+v, Run confirmed %+v", *mounted, holders, fixture.Mount)
	}
	member := mounted.Device
	if kind == "btrfs" {
		member = mounted.MemberDevice
		if mounted.RuntimeFSID == "" || !slices.Contains(strings.Split(mounted.Options, ","), "subvolid=5") {
			t.Fatal(mounted)
		}
	}
	if mounted.Type != kind || member != fmt.Sprintf("%d:%d", d.Major, d.Minor) || mounted.Source != d.Path {
		t.Fatalf("the mount %+v is not the selected filesystem on the mapping %+v", *mounted, d)
	}
	if got := blkidOf(t, ctx, d.Path); !strings.Contains(got, `UUID="`+mounted.UUID+`"`) || !strings.Contains(got, `TYPE="`+kind+`"`) {
		t.Fatalf("blkid reads %s, the fixture reports UUID %s", got, mounted.UUID)
	}

	state := readEngineKernel(t, ctx, cluster)
	if !slices.Contains(state.Mounts[mounted.Device], mounted.MountPoint) || state.Devices[d.Device] != d.ClientID {
		t.Fatalf("live filesystem missing: %+v", state)
	}
	if kind == "xfs" && slices.Contains(strings.Split(mounted.Options, ","), "nouuid") {
		t.Fatal("fresh mount bypasses UUID check")
	}
	sut := startSUT(t, ctx, fixture, fsUser)
	if got := sutMountOf(t, ctx, sut); got != (sutMount{Device: mounted.Device, Root: "/", Type: kind, Source: d.Path}) {
		t.Fatalf("the SUT has %+v at /data, want the fixture's %+v", got, *mounted)
	}
	if got := fsMust(t, ctx, sut, "stat -c '%u:%g %a' /data"); got != "1000:1000 750" {
		t.Fatalf("the root directory is %s, want 1000:1000 750", got)
	}
	if code, out := runScript(t, ctx, sut, "command -v mkfs.ext4 rbd mount; grep CapEff /proc/self/status"); !strings.HasSuffix(out, "0000000000000000") {
		t.Fatalf("the SUT has tools or capabilities (exit %d): %s", code, out)
	}
	written := fsMust(t, ctx, sut, writePayloadScript("fs-payload", "/data/payload"))
	stranger := startSUT(t, ctx, fixture, "2000:2000")
	if code, out := runScript(t, ctx, stranger, "touch /data/stranger"); code == 0 {
		t.Fatalf("another user wrote to the root directory: %s", out)
	}
	_, holders, err = fixture.ObserveMount(ctx)
	if err != nil || !slices.Equal(harness.HolderContainers(harness.WithoutInheritedCopies(holders, fixture.Mount.MountPoint)), harness.ContainerIDs(sut, stranger)) {
		t.Fatalf("the two consumers %s and %s are not the mount's holders: %+v, %v", sut.GetContainerID(), stranger.GetContainerID(), holders, err)
	}
	if err := stranger.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	// The SUT's bind holds the mount, so the release and a remount are
	// refused and change nothing.
	err = fixture.Terminate(ctx)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("Terminate with a SUT holding the mount returned %v", err)
	}
	t.Logf("KRBD_FS_BUSY consumer=%s %v", sut.GetContainerID(), err)
	if err := fixture.Remount(ctx); !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("Remount with a SUT holding the mount returned %v", err)
	}
	if observed, err := fixture.Observe(ctx); err != nil || *observed != d {
		t.Fatalf("the held mapping changed: %+v, %v", observed, err)
	}
	if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != written {
		t.Fatalf("the SUT reads %s after the refusals, wrote %s", got, written)
	}
	if err := sut.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	before := fixture.Mount
	if err := remountKRBD(t, ctx, fixture); err != nil {
		t.Fatal(err)
	}
	after := fixture.Mount
	if after.UUID != before.UUID || (kind != "btrfs" && after.Device != before.Device) || after.MemberDevice != before.MemberDevice || after.Type != kind || after.MountPoint != before.MountPoint {
		t.Fatalf("the remount %+v is not the filesystem %+v", after, before)
	}
	t.Logf("KRBD_FS_REMOUNT before=%+v after=%+v", before, after)

	if kind == "ext4" {
		// An independent reader: debugfs reads the payload from a read-only
		// mapping of a snapshot taken after the clean unmount, without the
		// kernel's ext4.
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/volume@check")
		snapshot := requireKRBD(t, ctx, cluster, krbd.Config{Cluster: cluster, Client: identity, Pool: fsPool, Image: "volume", Snapshot: "check", ReadOnly: true})
		reader := startContainer(t, ctx, fsToolImage, snapshot.WithDevice("/dev/xvdb"))
		if got := fsMust(t, ctx, reader, `debugfs -R "cat /payload" /dev/xvdb 2>/dev/null | sha256sum | cut -d' ' -f1`); got != written {
			t.Fatalf("debugfs reads %s from the snapshot, the SUT wrote %s", got, written)
		}
		if got := fsMust(t, ctx, reader, `dumpe2fs -h /dev/xvdb 2>/dev/null | awk '/^Filesystem UUID:/ {print $3}'`); got != before.UUID {
			t.Fatalf("the snapshot's filesystem UUID is %s, want %s", got, before.UUID)
		}
		if err := reader.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := snapshot.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "rm", fsPool+"/volume@check")

	}
	again := startSUT(t, ctx, fixture, fsUser)
	if got := fsMust(t, ctx, again, digestScript("/data/payload")); got != written {
		t.Fatalf("the SUT reads %s after the remount, wrote %s", got, written)
	}
	consumerID := again.GetContainerID()
	if err := again.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	removed := time.Now()
	err = fixture.Terminate(ctx)
	t.Logf("KRBD_FS_RELEASE consumer=%s removed=%s elapsed=%s helper=%s", consumerID, removed.UTC().Format(time.RFC3339Nano), time.Since(removed), fixture.GetContainerID())
	if err := releaseKRBDMount(t, ctx, cluster, fixture, err); err != nil {
		t.Fatal(err)
	}
	requireReleased(t, ctx, cluster, admin, fixture)
	if observed, err := bystander.Observe(ctx); err != nil || *observed != bystander.Device {
		t.Fatalf("the bystander changed with the fixture's release: %+v, %v", observed, err)
	}
	if got := fsMust(t, ctx, admin, fmt.Sprintf("rbd export %s/bystander - 2>/dev/null | head -c %d | sha256sum | cut -d' ' -f1", fsPool, fsPayloadBytes)); got != byDigest {
		t.Fatalf("the bystander's bytes changed: %s, want %s", got, byDigest)
	}
	t.Logf("KRBD_FS_RESULT image=%s device=%s %d:%d client=%s uuid=%s payload=%s", p.ID, d.Path, d.Major, d.Minor, d.ClientID, before.UUID, written)
}

func remountKRBD(t *testing.T, ctx context.Context, m *krbd.Container) error {
	t.Helper()
	err := m.Remount(ctx)
	if err != nil {
		t.Logf("KRBD_FS_REMOUNT_ERROR %v", err)
	}
	return harness.RetryMountRelease(ctx, kernelclient.KindRBDMapping, m.RecordID, m.Mount.MountPoint, err, m.Remount)
}

// Capture the first refusal before either a retry or registered cleanup
// can change the holder set or remove the helper endpoint.
func releaseKRBDMount(t *testing.T, ctx context.Context, cluster *ceph.Container, m *krbd.Container, err error) error {
	t.Helper()
	if err == nil {
		return nil
	}
	t.Logf("KRBD_FS_RELEASE_ERROR %v", err)
	logFSBridgeEndpoints(t, cluster)
	return harness.RetryMountRelease(ctx, kernelclient.KindRBDMapping, m.RecordID, m.Mount.MountPoint, err, func(attempt context.Context) error {
		return m.Terminate(attempt)
	})
}

// logFSBridgeEndpoints snapshots the cluster bridge before registered
// cleanup retries the release. A retained helper can itself keep an
// endpoint, independently of the process holding the mount.
func logFSBridgeEndpoints(t *testing.T, cluster *ceph.Container) {
	t.Helper()
	facts := harness.StaticFacts(cluster)
	if facts.UsesHostNetwork {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Logf("open Docker client for bridge inspection: %v", err)
		return
	}
	defer func() { _ = docker.Close() }()
	bridge, err := docker.NetworkInspect(ctx, facts.NetworkName, mobycl.NetworkInspectOptions{})
	if err != nil {
		t.Logf("inspect cluster bridge: %v", err)
		return
	}
	endpoints := make(map[string]string, len(bridge.Network.Containers))
	for id, endpoint := range bridge.Network.Containers {
		endpoints[id] = endpoint.EndpointID
	}
	t.Logf("KRBD_FS_BRIDGE network=%s endpoints_by_container=%v", bridge.Network.ID, endpoints)
}

// testKRBDFilesystemRefusals checks the refusals that create and format
// nothing: an existing image with a filesystem, a formatter without
// mkfs.ext4, invalid combinations and a cancelled context.
func testKRBDFilesystemRefusals(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/existing", "--size", "64")
	_, existingUUID := seedFilesystem(t, ctx, cluster, identity, "existing")
	existingID, existingDigest := imageID(t, ctx, admin, fsPool, "existing"), exportDigest(t, ctx, admin, "existing")

	cancelled, stop := context.WithCancel(ctx)
	stop()
	for name, tc := range map[string]struct {
		ctx    context.Context
		config krbd.Config
		kind   error
	}{
		"missing pool": {ctx, func() krbd.Config {
			c := fsConfig(cluster, identity, "fresh", freshFilesystem())
			c.Pool = "missing-pool"
			return c
		}(), ceph.ErrInvalidRequest},
		"missing namespace": {ctx, func() krbd.Config {
			c := fsConfig(cluster, identity, "fresh", freshFilesystem())
			c.Namespace = "missing-namespace"
			return c
		}(), ceph.ErrInvalidRequest},
		"existing image": {ctx, fsConfig(cluster, identity, "existing", freshFilesystem()), ceph.ErrInvalidRequest},
		"formatter without fault modes": {ctx, fsConfig(cluster, identity, "fresh", &krbd.Ext4{SizeMiB: 64, FormatImage: fsConsumerImage, FormatterMode: krbd.FormatterFailAfter}),
			ceph.ErrImageCapability},
		"unknown formatter mode": {ctx, fsConfig(cluster, identity, "fresh", &krbd.Ext4{SizeMiB: 64, FormatImage: fsToolImage, FormatterMode: "fail"}), ceph.ErrInvalidRequest},
		"formatter without mkfs": {ctx, fsConfig(cluster, identity, "fresh", &krbd.Ext4{SizeMiB: 64, FormatImage: fsConsumerImage}),
			ceph.ErrImageCapability},
		"snapshot": {ctx, func() krbd.Config {
			c := fsConfig(cluster, identity, "fresh", freshFilesystem())
			c.Snapshot = "s"
			return c
		}(), ceph.ErrInvalidRequest},
		"read-only": {ctx, func() krbd.Config {
			c := fsConfig(cluster, identity, "fresh", freshFilesystem())
			c.ReadOnly = true
			return c
		}(), ceph.ErrInvalidRequest},
		"cancelled": {cancelled, fsConfig(cluster, identity, "fresh", freshFilesystem()), context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.kind == ceph.ErrImageCapability {
				checkFilesystemPreflight(t, ctx, cluster, tc.config.Filesystem, preflight.StateUnavailable)
			}
			m, err := krbd.Run(tc.ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(tc.config))
			if m != nil {
				if terminateErr := m.Terminate(ctx); terminateErr != nil {
					t.Errorf("terminate a refused fixture: %v", terminateErr)
				}
			}
			if !errors.Is(err, tc.kind) {
				t.Fatalf("got %v, want %v", err, tc.kind)
			}
			t.Logf("KRBD_FS_REFUSAL %s: %v", name, err)
			if _, ok := rbdInfo(t, ctx, admin, "fresh", ""); ok {
				t.Fatal("a refused fixture created its image")
			}
			requireNoReserved(t, ctx, admin)
		})
	}
	if id, digest := imageID(t, ctx, admin, fsPool, "existing"), exportDigest(t, ctx, admin, "existing"); id != existingID || digest != existingDigest {
		t.Fatalf("the existing image changed: ID %s digest %s, want %s %s", id, digest, existingID, existingDigest)
	}
	t.Logf("KRBD_FS_EXISTING id=%s uuid=%s digest=%s", existingID, existingUUID, existingDigest)
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Unresolved()) != 0 {
		t.Fatalf("the refusals left records: %+v", inventory.Unresolved())
	}
}

// testKRBDFilesystemFailures fails the preparation after each of its steps
// and requires Terminate to release exactly what the fixture made: a lost
// create reply, a map refused after the image was created, a cancellation
// beside another formatter, and a refused release after the mount.
// checkFormatterFaults covers the formatter's own failures.
func testKRBDFilesystemFailures(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/bystander", "--size", "64")
	bystanderID, bystanderDigest := imageID(t, ctx, admin, fsPool, "bystander"), exportDigest(t, ctx, admin, "bystander")
	terminate := func(t *testing.T, m *krbd.Container) {
		t.Helper()
		if m == nil {
			return
		}
		if err := m.Terminate(ctx); err != nil {
			t.Fatalf("terminate after the failure: %v", err)
		}
		requireReleased(t, ctx, cluster, admin, m)
	}

	t.Run("lost create reply", func(t *testing.T) {
		lift := harness.FillPool(t, ctx, admin, fsPool)
		short, stop := context.WithTimeout(ctx, 45*time.Second)
		m, err := krbd.Run(short, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(fsConfig(cluster, identity, "lost", freshFilesystem())))
		stop()
		lift()
		if rbdBusMissing(err) {
			if m != nil {
				if err := m.Terminate(ctx); err != nil {
					t.Errorf("terminate the refused fixture: %v", err)
				}
			}
			t.Skip("the engine kernel has no RBD driver registered; nothing was mapped or loaded:", err)
		}
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run with a full pool returned %v", err)
		}
		t.Logf("KRBD_FS_FAILURE lost create: %v", err)
		terminate(t, m)
		if _, ok := rbdInfo(t, ctx, admin, "lost", ""); ok {
			t.Fatal("the destination name was taken by the lost create")
		}
	})

	t.Run("map refused after creation", func(t *testing.T) {
		release := holdEngineLock(t, ctx)
		defer release()
		m, err := runKRBD(t, ctx, cluster, fsConfig(cluster, identity, "unmapped", freshFilesystem()))
		release()
		if !errors.Is(err, kernelclient.ErrBusy) || m == nil || m.Prepared.ID == "" {
			t.Fatalf("Run with the engine lock held returned %v, prepared %+v", err, m)
		}
		t.Logf("KRBD_FS_FAILURE map: %v", err)
		terminate(t, m)
	})

	// Two formatters of one image stall at once. Cancelling the first must
	// leave the second stalled on its own device.
	t.Run("cancellation beside another formatter", func(t *testing.T) {
		first := stallFormatter(t, ctx, cluster, identity, "first", freshFilesystem())
		second := stallFormatter(t, ctx, cluster, identity, "second", freshFilesystem())
		// Both stall here. check looks the second formatter up after the
		// first one was cancelled, so finding the same container again
		// shows that it stayed.
		both := stalledFormatters(t, ctx)
		firstID, firstDevice := first.check(t, ctx, cluster, admin)
		secondID, secondDevice := second.check(t, ctx, cluster, admin)
		if firstID == secondID || both[firstDevice] != firstID || both[secondDevice] != secondID {
			t.Fatalf("the formatters were %s on %s and %s on %s, both stalled as %v", firstID, firstDevice, secondID, secondDevice, both)
		}
	})

	// Terminate unmounts and unmaps, moves the image to the trash and then
	// cannot remove it, because the test gave it a snapshot. The next
	// Terminate removes it from the trash by its ID, and an older trash
	// entry with the same name stays in the trash.
	t.Run("release failure after mounting", func(t *testing.T) {
		fsMust(t, ctx, admin, "rbd create "+fsPool+"/mounted --size 8 && rbd trash mv "+fsPool+"/mounted")
		older := trashIDs(t, ctx, admin)
		m, err := runKRBD(t, ctx, cluster, fsConfig(cluster, identity, "mounted", freshFilesystem()))
		if err != nil {
			t.Fatal(err)
		}
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/mounted@pin")
		err = harness.TerminateKRBD(t, ctx, m)
		if !errors.Is(err, ceph.ErrNativeFailure) || !strings.Contains(err.Error(), "trash rm") {
			t.Fatalf("Terminate of an image with a snapshot returned %v", err)
		}
		t.Logf("KRBD_FS_FAILURE release after mounting: %v", err)
		state := readEngineKernel(t, ctx, cluster)
		trashed := trashIDs(t, ctx, admin)
		if state.Devices[m.Device.Device] == m.Device.ClientID || len(state.Mounts[m.Mount.Device]) != 0 || trashed[m.Prepared.ID] != "mounted" {
			t.Fatalf("the partial state is not the released mount and mapping with the image in the trash: %+v, trash %v", state, trashed)
		}
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "purge", "--pool", fsPool, "--image-id", m.Prepared.ID)
		if err := m.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		trashed = trashIDs(t, ctx, admin)
		for id := range older {
			if trashed[id] != "mounted" {
				t.Fatalf("the older trash entry %s was not kept: %v", id, trashed)
			}
			harness.ExecOutput(t, ctx, admin, "rbd", "trash", "rm", "--pool", fsPool, id)
		}
		if names := harness.ExecOutput(t, ctx, admin, "rbd", "ls", fsPool); strings.Contains(names, "mounted") {
			t.Fatalf("an image was restored: %s", names)
		}
		requireReleased(t, ctx, cluster, admin, m)
	})

	if id, digest := imageID(t, ctx, admin, fsPool, "bystander"), exportDigest(t, ctx, admin, "bystander"); id != bystanderID || digest != bystanderDigest {
		t.Fatalf("the bystander image changed: %s %s", id, digest)
	}
}

// testKRBDFilesystemOwnerLoss removes a filesystem fixture's helper while
// a SUT holds its mount, as Ryuk does after the owner process died, and
// requires kernelclient.Recover to keep the mount and the mapping while the
// SUT holds them, and then to unmount the filesystem before it unmaps the
// device, through the same owner record.
func testKRBDFilesystemOwnerLoss(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	checkFilesystemOwnerLoss(t, freshFilesystem(), opts...)
}

func checkFilesystemOwnerLoss(t *testing.T, fresh krbd.Filesystem, opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, _, identity := fsCluster(t, ctx, opts...)
	recovered := false
	m, err := runKRBDWithCleanup(t, ctx, cluster, fsConfig(cluster, identity, "orphan", fresh), func(ctx context.Context, m *krbd.Container) error {
		// The lost helper cannot run Terminate. Skip it only after
		// checkOrphanMount confirmed the release.
		if recovered {
			return nil
		}
		return harness.TerminateKRBD(t, ctx, m)
	})
	if err != nil {
		t.Fatal(err)
	}
	checkOrphanMount(t, ctx, cluster, m)
	recovered = true
}

func checkOrphanMount(t *testing.T, ctx context.Context, cluster *ceph.Container, m *krbd.Container) {
	t.Helper()
	helperImage := harness.StaticFacts(cluster).Images.Client
	sut := startSUT(t, ctx, m, fsUser)
	written := fsMust(t, ctx, sut, writePayloadScript("orphan", "/data/payload"))
	if err := m.Container.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	resource := func(inventory *kernelclient.Inventory) *kernelclient.Resource {
		for i := range inventory.Resources {
			if inventory.Resources[i].ID == m.RecordID {
				return &inventory.Resources[i]
			}
		}
		return nil
	}
	inventory, err := kernelclient.Inspect(ctx, helperImage)
	if err != nil {
		t.Fatal(err)
	}
	r := resource(inventory)
	if r == nil || r.Outcome != kernelclient.OutcomeRetained || r.RBDMount == nil || r.RBDMount.Type != m.Mount.Type || r.RBDMount.UUID != m.Mount.UUID || len(r.Holders) == 0 {
		t.Fatalf("the orphaned filesystem held by the SUT is %+v", r)
	}
	inventory, err = kernelclient.Recover(ctx, helperImage)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("Recover while the SUT holds the mount returned %v", err)
	}
	if r := resource(inventory); r == nil || r.Outcome != kernelclient.OutcomeRetained || r.Action != "none" {
		t.Fatalf("Recover acted on a held filesystem: %+v", r)
	}
	state := readEngineKernel(t, ctx, cluster)
	if state.Devices[m.Device.Device] != m.Device.ClientID || len(state.Mounts[m.Mount.Device]) == 0 {
		t.Fatalf("Recover released a held filesystem or its device: %+v", state)
	}
	if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != written {
		t.Fatalf("the SUT reads %s, wrote %s", got, written)
	}
	if err := sut.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	inventory, err = harness.InspectAfterConsumers(t, ctx, helperImage, nil, kernelclient.KindRBDMapping, m.RecordID, m.Mount.MountPoint)
	if err != nil {
		t.Fatal(err)
	}
	if r := resource(inventory); r == nil || r.Outcome != kernelclient.OutcomeOrphaned {
		t.Fatalf("the orphaned filesystem without consumers is %+v", r)
	}
	inventory, err = kernelclient.Recover(ctx, helperImage)
	if err != nil {
		t.Fatal(err)
	}
	if r := resource(inventory); r == nil || r.Outcome != kernelclient.OutcomeReleased || r.Action != "release" || r.RBDMount == nil {
		t.Fatalf("Recover did not release the orphaned filesystem: %+v", r)
	}
	report, _ := json.Marshal(inventory.Resources)
	t.Logf("KRBD_FS_OWNER_LOSS %s", report)
	state = readEngineKernel(t, ctx, cluster)
	if state.Devices[m.Device.Device] == m.Device.ClientID || len(state.Mounts[m.Mount.Device]) > 0 {
		t.Fatalf("Recover left the filesystem or its device: %+v", state)
	}
	inventory, err = kernelclient.Inspect(ctx, helperImage)
	if err != nil {
		t.Fatal(err)
	}
	if r := resource(inventory); r != nil {
		t.Fatalf("the recovered record is left: %+v", r)
	}
}

// cloneFilesystem is the filesystem mode of a clone of image@snap.
func cloneFilesystem(image, snap string) *krbd.Ext4 {
	return &krbd.Ext4{Source: &krbd.SnapshotSource{Pool: fsPool, Image: image, Snapshot: snap}}
}

// testKRBDFilesystemClones seeds an ext4 image through a raw mapping,
// snapshots and protects it, starts two fixtures from the snapshot and
// hands them to ordinary SUTs, and checks their native parent and own
// identities, the seed bytes in both, the isolation of a write to one, the
// unchanged source, a refused release while a SUT holds a clone, and the
// release of both children while the source stays.
func testKRBDFilesystemClones(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/seed", "--size", "64")
	seedDigest, seedUUID := seedFilesystem(t, ctx, cluster, identity, "seed")
	harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/seed@base")
	harness.ExecOutput(t, ctx, admin, "rbd", "snap", "protect", fsPool+"/seed@base")
	seedID := imageID(t, ctx, admin, fsPool, "seed")
	snapID, _ := rbdSnapID(t, ctx, admin, "seed", "base")
	sourceDigest, headDigest := exportDigest(t, ctx, admin, "seed@base"), exportDigest(t, ctx, admin, "seed")

	clone := cloneFilesystem("seed", "base")
	checkFilesystemPreflight(t, ctx, cluster, clone, "")
	a := requireKRBD(t, ctx, cluster, fsConfig(cluster, identity, "child-a", clone))
	pinned := cloneFilesystem("seed", "base")
	pinned.Source.ImageID, pinned.Source.SnapshotID = seedID, snapID
	b := requireKRBD(t, ctx, cluster, fsConfig(cluster, identity, "child-b", pinned))
	for _, m := range []*krbd.Container{a, b} {
		info, ok := rbdInfo(t, ctx, admin, m.Prepared.Name, "")
		if !ok {
			t.Fatalf("clone %s does not exist", m.Prepared.Name)
		}
		parent, _ := info["parent"].(map[string]any)
		want := krbd.SnapshotSource{Pool: fsPool, Image: "seed", Snapshot: "base", ImageID: seedID, SnapshotID: snapID}
		switch {
		case info["id"] != m.Prepared.ID || m.Device.ImageID != m.Prepared.ID:
			t.Fatalf("clone %s has ID %v, prepared %+v, mapped %s", m.Prepared.Name, info["id"], m.Prepared, m.Device.ImageID)
		case parent == nil || parent["id"] != seedID || parent["snapshot"] != "base" || parent["image"] != "seed":
			t.Fatalf("clone %s has parent %v, want seed (%s) @base", m.Prepared.Name, parent, seedID)
		case m.Prepared.Parent == nil || *m.Prepared.Parent != want:
			t.Fatalf("prepared parent %+v, want %+v", m.Prepared.Parent, want)
		case m.Mount.UUID != seedUUID || m.Mount.Type != "ext4" || m.Mount.Device != fmt.Sprintf("%d:%d", m.Device.Major, m.Device.Minor):
			t.Fatalf("clone mount %+v of mapping %+v, want the seed's filesystem %s", m.Mount, m.Device, seedUUID)
		}
	}
	if a.Prepared.ID == b.Prepared.ID || a.Device.Device == b.Device.Device || a.Mount.Device == b.Mount.Device || a.Mount.MountPoint == b.Mount.MountPoint {
		t.Fatalf("the clones share an identity: %+v %+v / %+v %+v", a.Prepared, a.Mount, b.Prepared, b.Mount)
	}
	children := harness.ExecOutput(t, ctx, admin, "rbd", "children", fsPool+"/seed@base")
	if !strings.Contains(children, "child-a") || !strings.Contains(children, "child-b") {
		t.Fatalf("the source's children are %q", children)
	}

	sutA, sutB := startSUT(t, ctx, a, fsUser), startSUT(t, ctx, b, fsUser)
	for name, sut := range map[string]testcontainers.Container{"a": sutA, "b": sutB} {
		if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != seedDigest {
			t.Fatalf("SUT %s reads %s, the seed is %s", name, got, seedDigest)
		}
	}
	if got := sutMountOf(t, ctx, sutA); got.Device != a.Mount.Device || got.Type != "ext4" || got.Source != a.Device.Path {
		t.Fatalf("SUT a has %+v at /data, want %+v", got, a.Mount)
	}
	changed := fsMust(t, ctx, sutA, writePayloadScript("child-a", "/data/payload"))
	if got := fsMust(t, ctx, sutA, digestScript("/data/payload")); got != changed || changed == seedDigest {
		t.Fatalf("SUT a reads %s after it wrote %s", got, changed)
	}
	if got := fsMust(t, ctx, sutB, digestScript("/data/payload")); got != seedDigest {
		t.Fatalf("SUT b reads %s after a's write, want the seed %s", got, seedDigest)
	}
	if got := exportDigest(t, ctx, admin, "seed@base"); got != sourceDigest {
		t.Fatalf("the source snapshot changed with a's write: %s", got)
	}

	err := a.Terminate(ctx)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("Terminate with a SUT holding the clone returned %v", err)
	}
	t.Logf("KRBD_FS_CLONE_BUSY %v", err)
	for _, sut := range []testcontainers.Container{sutA, sutB} {
		if err := sut.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []*krbd.Container{a, b} {
		if err := harness.TerminateKRBD(t, ctx, m); err != nil {
			t.Fatal(err)
		}
		requireReleased(t, ctx, cluster, admin, m)
	}
	if children := harness.ExecOutput(t, ctx, admin, "rbd", "children", fsPool+"/seed@base"); children != "" {
		t.Fatalf("the source still has children %q", children)
	}
	id, protected := rbdSnapID(t, ctx, admin, "seed", "base")
	if id != snapID || !protected || imageID(t, ctx, admin, fsPool, "seed") != seedID {
		t.Fatalf("the source changed: snapshot %d protected %t", id, protected)
	}
	if exportDigest(t, ctx, admin, "seed@base") != sourceDigest || exportDigest(t, ctx, admin, "seed") != headDigest {
		t.Fatal("the source's bytes changed")
	}
	t.Logf("KRBD_FS_CLONE_RESULT seed=%s snap=%d a=%s b=%s uuid=%s seed_payload=%s a_payload=%s", seedID, snapID, a.Prepared.ID, b.Prepared.ID, seedUUID, seedDigest, changed)
}

// testKRBDFilesystemCloneRefusals checks the clone mode's refusals and
// failures: an unprotected snapshot under the cluster's clone format, a
// missing or replaced source, a taken destination, image features the
// kernel does not support, a source without ext4, a lost clone reply and
// the loss of the source snapshot while a clone depends on it. Each leaves
// the source's bytes, protection and existence and creates or formats
// nothing that stays.
func testKRBDFilesystemCloneRefusals(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	cluster, admin, identity := fsCluster(t, ctx, opts...)
	harness.ExecOutput(t, ctx, admin, "rbd", "create", fsPool+"/seed", "--size", "64")
	seedDigest, _ := seedFilesystem(t, ctx, cluster, identity, "seed")
	harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/seed@base")
	for _, script := range []string{
		"rbd create " + fsPool + "/blank --size 64 && rbd snap create " + fsPool + "/blank@empty && rbd snap protect " + fsPool + "/blank@empty",
		"rbd create " + fsPool + "/journaled --size 64 --image-feature layering,exclusive-lock,journaling && rbd snap create " + fsPool +
			"/journaled@s && rbd snap protect " + fsPool + "/journaled@s",
		"rbd create " + fsPool + "/taken --size 64",
	} {
		fsMust(t, ctx, admin, script)
	}
	seedID, takenID := imageID(t, ctx, admin, fsPool, "seed"), imageID(t, ctx, admin, fsPool, "taken")
	snapID, _ := rbdSnapID(t, ctx, admin, "seed", "base")
	sourceDigest, blankDigest := exportDigest(t, ctx, admin, "seed@base"), exportDigest(t, ctx, admin, "blank@empty")

	check := func(t *testing.T, name, destination string, m *krbd.Container, err, kind error) {
		t.Helper()
		if !errors.Is(err, kind) {
			t.Fatalf("got %v, want %v", err, kind)
		}
		t.Logf("KRBD_FS_CLONE_REFUSAL %s: %v", name, err)
		if m != nil {
			if err := m.Terminate(ctx); err != nil {
				t.Fatalf("terminate: %v", err)
			}
			requireReleased(t, ctx, cluster, admin, m)
		}
		if _, ok := rbdInfo(t, ctx, admin, destination, ""); ok && destination != "taken" {
			t.Fatal("a refused clone kept the destination name")
		}
		requireNoReserved(t, ctx, admin)
	}
	run := func(t *testing.T, ctx context.Context, image string, f krbd.Filesystem) (*krbd.Container, error) {
		t.Helper()
		return runKRBD(t, ctx, cluster, fsConfig(cluster, identity, image, f))
	}

	t.Run("unprotected source", func(t *testing.T) {
		m, err := run(t, ctx, "child", cloneFilesystem("seed", "base"))
		check(t, "unprotected source", "child", m, err, ceph.ErrInvalidRequest)
		if _, protected := rbdSnapID(t, ctx, admin, "seed", "base"); protected {
			t.Fatal("Run protected the source snapshot")
		}
	})
	harness.ExecOutput(t, ctx, admin, "rbd", "snap", "protect", fsPool+"/seed@base")

	for name, tc := range map[string]struct {
		image string
		f     krbd.Filesystem
		kind  error
	}{
		"missing snapshot": {"child", cloneFilesystem("seed", "missing"), ceph.ErrInvalidRequest},
		"missing image":    {"child", cloneFilesystem("missing", "base"), ceph.ErrInvalidRequest},
		"replaced image": {"child", func() *krbd.Ext4 {
			f := cloneFilesystem("seed", "base")
			f.Source.ImageID = "0123456789ab"
			return f
		}(), ceph.ErrInvalidRequest},
		"replaced snapshot": {"child", func() *krbd.Ext4 {
			f := cloneFilesystem("seed", "base")
			f.Source.SnapshotID = snapID + 1000
			return f
		}(), ceph.ErrInvalidRequest},
		"destination collision": {"taken", cloneFilesystem("seed", "base"), ceph.ErrInvalidRequest},
		"unsupported features":  {"child", cloneFilesystem("journaled", "s"), ceph.ErrUnsupported},
		"source without ext4":   {"child", cloneFilesystem("blank", "empty"), ceph.ErrInvalidRequest},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := run(t, ctx, tc.image, tc.f)
			check(t, name, tc.image, m, err, tc.kind)
		})
	}
	if imageID(t, ctx, admin, fsPool, "taken") != takenID || exportDigest(t, ctx, admin, "blank@empty") != blankDigest {
		t.Fatal("a refusal changed the taken image or the blank source")
	}
	if children := harness.ExecOutput(t, ctx, admin, "rbd", "children", fsPool+"/journaled@s"); children != "" {
		t.Fatalf("the journaled source keeps children %q", children)
	}

	// Every OSD op is delayed, so the clone's steps take about a second each.
	// The clone adds its name to the pool's directory after about 17 of them
	// and has about 25 left, and all of them fit in the fixture's one-minute
	// limit for an rbd command. As soon as an OSD reports that write, the
	// cluster is paused: the clone cannot finish, and the limit kills it
	// before its reply. No reply ties what is under the reserved name to the
	// fixture, so Terminate reports it, leaves it as it is and releases the
	// rest; the test removes it.
	t.Run("lost clone reply", func(t *testing.T) {
		osds := clusteraccess.OSDs(t, cluster)
		before, err := historicOps(ctx, osds)
		if err != nil {
			t.Fatal(err)
		}
		// A full history drops the op with the shortest duration, which can be
		// the newest one. The default of 20 ops would lose the clone's.
		fsMust(t, ctx, admin, "ceph config set osd osd_op_history_size 1000 && ceph config set osd osd_debug_inject_dispatch_delay_duration 0.3 && ceph config set osd osd_debug_inject_dispatch_delay_probability 1")
		unpause := func() {
			fsMust(t, ctx, admin, "ceph osd unpause >/dev/null 2>&1; ceph config rm osd osd_debug_inject_dispatch_delay_probability && ceph config rm osd osd_debug_inject_dispatch_delay_duration && ceph config rm osd osd_op_history_size")
		}
		defer unpause()
		short, stop := context.WithTimeout(ctx, 3*time.Minute)
		defer stop()
		watched := make(chan cloneWatch, 1)
		go func() {
			watched <- pauseAfterCloneName(short, osds, before, func() error {
				code, out, err := tryRun(ctx, admin, "ceph osd pause 2>&1")
				if err == nil && code != 0 {
					err = fmt.Errorf("ceph osd pause exited %d: %s", code, out)
				}
				return err
			})
		}()
		retained := false
		m, err := runKRBDWithCleanup(t, short, cluster, fsConfig(cluster, identity, "child", cloneFilesystem("seed", "base")), func(ctx context.Context, m *krbd.Container) error {
			// Terminate keeps reporting the retained image, as checked below.
			if retained {
				return nil
			}
			return harness.TerminateKRBD(t, ctx, m)
		})
		ended := time.Now()
		stop()
		watch := <-watched
		unpause()
		t.Logf("KRBD_FS_CLONE_WATCH %s", watch.describe(ended))
		if watch.named.IsZero() {
			t.Fatalf("no OSD reported the clone's name before Run returned %v; %s", err, watch.describe(ended))
		}
		if watch.err != nil || m == nil || m.Prepared.ID != "" || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run with a paused cluster returned %v, prepared %+v; %s", err, m, watch.describe(ended))
		}
		reserved := "ctg-fs-" + m.RecordID
		if names := harness.ExecOutput(t, ctx, admin, "rbd", "ls", fsPool); !slices.Contains(strings.Fields(names), reserved) {
			t.Fatalf("the clone %s that Run created is not listed after the failure: %s", reserved, names)
		}
		listed, readable := rbdInfo(t, ctx, admin, reserved, "")
		t.Logf("KRBD_FS_CLONE_LOST created=%s readable=%t id=%v parent=%v err=%v", reserved, readable, listed["id"], listed["parent"], err)
		terminated := m.Terminate(ctx)
		if !errors.Is(terminated, kernelclient.ErrUnresolved) || !strings.Contains(terminated.Error(), reserved) {
			t.Fatalf("Terminate after the lost clone reply returned %v", terminated)
		}
		retained = true
		t.Logf("KRBD_FS_CLONE_RETAINED %v", terminated)
		if again := m.Terminate(ctx); !errors.Is(again, kernelclient.ErrUnresolved) || again.Error() != terminated.Error() {
			t.Fatalf("a later Terminate returned %v, not the retained report", again)
		}
		after, stillReadable := rbdInfo(t, ctx, admin, reserved, "")
		if names := harness.ExecOutput(t, ctx, admin, "rbd", "ls", fsPool); !slices.Contains(strings.Fields(names), reserved) ||
			stillReadable != readable || (readable && after["id"] != listed["id"]) {
			t.Fatalf("Terminate changed the retained %s: %s", reserved, names)
		}
		fsMust(t, ctx, admin, "rbd rm --no-progress "+fsPool+"/"+reserved)
		requireReleased(t, ctx, cluster, admin, m)
		if children := harness.ExecOutput(t, ctx, admin, "rbd", "children", "--all", fsPool+"/seed@base"); children != "" {
			t.Fatalf("the lost clone is left as a child %q", children)
		}
	})

	// With clone format 2 a snapshot with clones can be removed: it moves to
	// the trash while the clone depends on it.
	t.Run("source dependency loss", func(t *testing.T) {
		harness.ExecOutput(t, ctx, admin, "ceph", "osd", "set-require-min-compat-client", "mimic")
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "create", fsPool+"/seed@v2")
		m, err := run(t, ctx, "child", cloneFilesystem("seed", "v2"))
		if err != nil {
			t.Fatal(err)
		}
		harness.ExecOutput(t, ctx, admin, "rbd", "snap", "rm", fsPool+"/seed@v2")
		again, err := run(t, ctx, "child-2", cloneFilesystem("seed", "v2"))
		check(t, "removed source snapshot", "child-2", again, err, ceph.ErrInvalidRequest)
		info, _ := rbdInfo(t, ctx, admin, "child", "")
		t.Logf("KRBD_FS_CLONE_DEPENDENCY parent=%v", info["parent"])
		sut := startSUT(t, ctx, m, fsUser)
		if got := fsMust(t, ctx, sut, digestScript("/data/payload")); got != seedDigest {
			t.Fatalf("the clone reads %s after its source snapshot was removed, want %s", got, seedDigest)
		}
		if err := sut.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := harness.TerminateKRBD(t, ctx, m); err != nil {
			t.Fatal(err)
		}
		requireReleased(t, ctx, cluster, admin, m)
		if imageID(t, ctx, admin, fsPool, "seed") != seedID {
			t.Fatal("the source image changed")
		}
	})

	id, protected := rbdSnapID(t, ctx, admin, "seed", "base")
	if id != snapID || !protected || exportDigest(t, ctx, admin, "seed@base") != sourceDigest {
		t.Fatalf("the source snapshot changed: %d protected %t", id, protected)
	}
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	if left := inventory.Unresolved(); len(left) != 0 {
		t.Fatalf("the refusals left records: %+v", left)
	}
}

// cloneWatch is what pauseAfterCloneName saw.
type cloneWatch struct {
	// checked is when an OSD first reported the fixture's check of the
	// reserved name, which Run makes right before the clone. named is when
	// one reported the clone's write to the pool's directory, and paused is
	// when the pause after it returned.
	checked, named, paused time.Time
	// reads counts the reads of the OSDs' ops, and slowest is the longest.
	reads   int
	slowest time.Duration
	err     error
}

// describe reports the times of w up to ended, when Run returned.
func (w cloneWatch) describe(ended time.Time) string {
	clone := "no OSD reported the check of the clone's name"
	if !w.checked.IsZero() {
		clone = fmt.Sprintf("the clone ended %s after the check of its name", ended.Sub(w.checked).Round(time.Millisecond))
		if !w.named.IsZero() {
			clone += fmt.Sprintf(", with the name seen after %s and the pause after %s", w.named.Sub(w.checked).Round(time.Millisecond), w.paused.Sub(w.checked).Round(time.Millisecond))
		}
	}
	return fmt.Sprintf("%s; %d reads of the OSDs' ops took up to %s each, error %v", clone, w.reads, w.slowest.Round(time.Millisecond), w.err)
}

// pauseAfterCloneName calls pause once an OSD reports a finished write to the
// RBD directory of fsPool that is not in before, and returns when ctx ends
// otherwise. The admin socket answers without an OSD op, so a delay of the ops
// does not slow these reads as it slows rbd ls.
func pauseAfterCloneName(ctx context.Context, osds []*ceph.OSDContainer, before []string, pause func() error) cloneWatch {
	var w cloneWatch
	for {
		start := time.Now()
		ops, err := historicOps(ctx, osds)
		if ctx.Err() != nil {
			return w
		}
		w.reads, w.slowest = w.reads+1, max(w.slowest, time.Since(start))
		if err != nil {
			w.err = err
			return w
		}
		for _, op := range ops {
			if slices.Contains(before, op) {
				continue
			}
			if w.checked.IsZero() && strings.Contains(op, ":::rbd_id.ctg-fs-") {
				w.checked = time.Now()
			}
			if strings.Contains(op, ":::rbd_directory:head ") && strings.Contains(op, "+write+") {
				w.named = time.Now()
				w.err = pause()
				w.paused = time.Now()
				return w
			}
		}
	}
}

// historicOps returns the descriptions of the finished ops that osds still
// keep in their history.
// Each names its client and request, so no two ops share one.
func historicOps(ctx context.Context, osds []*ceph.OSDContainer) ([]string, error) {
	var descriptions []string
	for _, osd := range osds {
		out, err := osd.AdminSocket(ctx, "dump_historic_ops")
		if err != nil {
			return nil, fmt.Errorf("osd.%d dump_historic_ops: %w", osd.ID, err)
		}
		var dump struct {
			Ops []struct {
				Description string `json:"description"`
			} `json:"ops"`
		}
		if err := json.Unmarshal(out, &dump); err != nil {
			return nil, fmt.Errorf("osd.%d dump_historic_ops: %w", osd.ID, err)
		}
		for _, op := range dump.Ops {
			descriptions = append(descriptions, op.Description)
		}
	}
	return descriptions, nil
}

// withFormatterMode returns a copy of f that uses the fs helper in mode.
func withFormatterMode(t *testing.T, f krbd.Filesystem, mode krbd.FormatterMode) krbd.Filesystem {
	t.Helper()
	switch f := f.(type) {
	case *krbd.Ext4:
		changed := *f
		changed.FormatterMode = mode
		return changed
	case krbd.XFS:
		f.FormatterMode = mode
		return f
	case krbd.Btrfs:
		f.FormatterMode = mode
		return f
	}
	t.Fatalf("unexpected filesystem %T", f)
	return nil
}

// injectedFault reports whether err is the failure that fs-format injects. Any
// other exit code means that the request or the format itself failed.
func injectedFault(err error) bool {
	var failure *ceph.NativeFailure
	return errors.As(err, &failure) && failure.Program == "fs-format" && failure.ExitCode == 70
}

// checkFormatterFaults runs every fault mode for one filesystem. It reads the
// mapped device independently of the fixture before Terminate, because the
// error alone cannot tell a blank device from a formatted one, and requires
// Terminate to release what Run left.
func checkFormatterFaults(t *testing.T, ctx context.Context, cluster *ceph.Container, admin testcontainers.Container, identity *ceph.ClientConfig, kind string, fresh krbd.Filesystem) {
	t.Helper()
	for _, mode := range []krbd.FormatterMode{krbd.FormatterFailBefore, krbd.FormatterFailAfter} {
		faulty := withFormatterMode(t, fresh, mode)
		checkFilesystemPreflight(t, ctx, cluster, faulty, preflight.StateObserved)
		m, err := runKRBD(t, ctx, cluster, fsConfig(cluster, identity, "faulted", faulty))
		if !injectedFault(err) || m == nil || m.Device.ClientID == "" {
			t.Fatalf("Run with the formatter mode %s returned %v", mode, err)
		}
		t.Logf("KRBD_FS_FAULT %s %s: %v", kind, mode, err)
		requireUnmounted(t, ctx, cluster, admin, m)
		if mode == krbd.FormatterFailAfter {
			if got := blkidOf(t, ctx, m.Device.Path); !strings.Contains(got, `TYPE="`+kind+`"`) {
				t.Fatalf("after %s blkid reads %q, want %s", mode, got, kind)
			}
		} else {
			requireBlank(t, ctx, m.Device.Path)
		}
		if err := m.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		requireReleased(t, ctx, cluster, admin, m)
	}
	stallFormatter(t, ctx, cluster, identity, "stalled", fresh).check(t, ctx, cluster, admin)
}

// requireUnmounted checks that the image of m exists and is mapped, and that
// nothing mounts it.
func requireUnmounted(t *testing.T, ctx context.Context, cluster *ceph.Container, admin testcontainers.Container, m *krbd.Container) {
	t.Helper()
	state := readEngineKernel(t, ctx, cluster)
	if _, ok := rbdInfo(t, ctx, admin, "", m.Prepared.ID); !ok || state.Devices[m.Device.Device] != m.Device.ClientID || len(state.Mounts[fmt.Sprintf("%d:%d", m.Device.Major, m.Device.Minor)]) != 0 {
		t.Fatalf("the partial state is not the created, mapped and unmounted image: %+v", state)
	}
}

// requireBlank reads the whole device at path and requires zeros.
func requireBlank(t *testing.T, ctx context.Context, path string) {
	t.Helper()
	reader := startContainer(t, ctx, fsToolImage, testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: path, PathInContainer: "/dev/xvdc", CgroupPermissions: "r"})
	}))
	defer func() { _ = reader.Terminate(ctx) }()
	fsMust(t, ctx, reader, `size=$(blockdev --getsize64 /dev/xvdc) && test "$size" -gt 0 && cmp -n "$size" /dev/xvdc /dev/zero`)
}

// stalledFormatters maps the engine path of the device that each stalled
// formatter holds to the ID of its container. Every mapping has its own
// device, so other users of the fs helper cannot be mistaken for a formatter
// of this test.
func stalledFormatters(t *testing.T, ctx context.Context) map[string]string {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{Filters: mobycl.Filters{}.Add("ancestor", fsToolImage)})
	if err != nil {
		t.Fatal(err)
	}
	formatters := map[string]string{}
	for _, ctr := range list.Items {
		inspected, err := docker.ContainerInspect(ctx, ctr.ID, mobycl.ContainerInspectOptions{})
		if errdefs.IsNotFound(err) {
			continue // Removed since the list.
		}
		if err != nil {
			t.Fatal(err)
		}
		if host := inspected.Container.HostConfig; host == nil || len(host.Devices) != 1 {
			continue
		}
		top, err := docker.ContainerTop(ctx, ctr.ID, mobycl.ContainerTopOptions{})
		if err != nil {
			continue // It ended since the inspection.
		}
		for _, process := range top.Processes {
			if strings.Contains(strings.Join(process, " "), "fs-format --mode stall") {
				formatters[inspected.Container.HostConfig.Devices[0].PathOnHost] = ctr.ID
				break
			}
		}
	}
	return formatters
}

// requireContainerGone requires the engine to know no container id, running
// or stopped.
func requireContainerGone(t *testing.T, ctx context.Context, id string) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	if _, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("the formatter %s is still there, or that is unknown: %v", id, err)
	}
}

// stalledRun is a Run whose formatter reported its stall.
type stalledRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	// fixture and err are set when done is closed.
	fixture *krbd.Container
	err     error
}

// stallFormatter starts Run with a stalling formatter and returns once that
// Run itself reported the stall.
func stallFormatter(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig, image string, fresh krbd.Filesystem) *stalledRun {
	t.Helper()
	short, cancel := context.WithCancel(ctx)
	run := &stalledRun{cancel: cancel, done: make(chan struct{})}
	stalled := make(chan struct{})
	config := fsConfig(cluster, identity, image, withFormatterMode(t, fresh, krbd.FormatterStall))
	config.FormatterStalled = stalled
	client := harness.StaticFacts(cluster).Images.Client
	go func() {
		defer close(run.done)
		run.fixture, run.err = krbd.Run(short, client, krbd.WithConfig(config))
	}()
	t.Cleanup(func() {
		cancel()
		<-run.done
		harness.Terminate(t, "the mapping", run.fixture)
	})
	select {
	case <-stalled:
	case <-run.done:
		if rbdBusMissing(run.err) {
			t.Skip("the engine kernel has no RBD driver registered; nothing was mapped or loaded:", run.err)
		}
		t.Fatalf("Run ended before its formatter stalled: %v", run.err)
	}
	return run
}

// check cancels the stalled Run and requires its formatter to be gone, its
// device to be blank and Terminate to release the partial fixture. It returns
// the ID of that formatter and the path of its device.
func (run *stalledRun) check(t *testing.T, ctx context.Context, cluster *ceph.Container, admin testcontainers.Container) (string, string) {
	t.Helper()
	before := stalledFormatters(t, ctx)
	run.cancel()
	<-run.done
	m, err := run.fixture, run.err
	if !errors.Is(err, context.Canceled) || m == nil || m.Prepared.ID == "" || m.Device.ClientID == "" {
		t.Fatalf("Run cancelled during the stall returned %v", err)
	}
	t.Logf("KRBD_FS_FAULT stall: %v", err)
	formatter := before[m.Device.Path]
	if formatter == "" {
		t.Fatalf("no formatter stalled on %s before the cancellation: %v", m.Device.Path, before)
	}
	requireContainerGone(t, ctx, formatter)
	requireUnmounted(t, ctx, cluster, admin, m)
	requireBlank(t, ctx, m.Device.Path)
	if err := m.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	requireReleased(t, ctx, cluster, admin, m)
	return formatter, m.Device.Path
}
