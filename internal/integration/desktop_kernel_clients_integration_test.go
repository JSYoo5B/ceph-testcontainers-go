//go:build integration && ci_optional && ci_batch_desktop_kernel_clients

//ci: timeout=25m job-timeout=35 image-roles=essential,client,cephfs

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// The tests of this batch use the engine kernel's RBD and CephFS clients from
// a privileged client container. Neither test loads a module: an engine
// whose kernel has no RBD bus or no ceph filesystem type registered is
// reported and skipped. On Docker Desktop, load operator-supplied modules
// first with scripts/desktop/module_setup.py (docs/guides/desktop-modules.md).

// desktopKernelProbe runs in a privileged client container of a kernel
// client test. It never loads a module: it maps or mounts only after state
// showed the kernel already has the client registered, because a mount(2) of
// an unregistered filesystem type, or rbd map without /sys/bus/rbd, asks the
// kernel or the rbd CLI to load one. Every command prints one JSON object.
const desktopKernelProbe = `import base64, ctypes, hashlib, json, mmap, os, re, stat, subprocess, sys
BUS = "/sys/bus/rbd/devices"
CLIENT_MODULES = ("krb5", "krb5enc", "libceph", "rbd", "ceph")
def emit(**result):
    print(json.dumps(result))
    sys.exit(0)
def run(*argv):
    r = subprocess.run(argv, capture_output=True, timeout=120)
    return r.returncode, r.stdout, r.stderr.decode(errors="replace")[-600:]
def attr(device, name):
    try:
        with open(os.path.join(BUS, device, name)) as f:
            return f.read().strip()
    except OSError:
        return ""
def mappings():
    if not os.path.isdir(BUS):
        return []
    return [dict(id=device, **{name: attr(device, name) for name in ("cluster_fsid", "pool", "pool_ns", "name", "image_id", "current_snap", "client_id", "size", "major", "minor")})
            for device in sorted(os.listdir(BUS), key=int)]
def ceph_registered():
    with open("/proc/filesystems") as f:
        return any(line.split()[-1] == "ceph" for line in f if line.strip())
def node(device):
    # The container binds the engine's /dev, where the kernel creates the node.
    path = "/dev/rbd" + device
    st = os.stat(path)
    if not stat.S_ISBLK(st.st_mode) or st.st_rdev != os.makedev(int(attr(device, "major")), int(attr(device, "minor"))):
        raise SystemExit("%s is not the block device of mapping %s" % (path, device))
    return path
def pattern(seed, size):
    block = hashlib.sha256(seed.encode()).digest()
    return block * (size // len(block))
def digest(data):
    return hashlib.sha256(data).hexdigest()
def direct_read(path, offset, size):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECT)
    try:
        back = mmap.mmap(-1, size)
        got = os.preadv(fd, [back], offset)
        return bytes(back[:got])
    finally:
        os.close(fd)
command, args = sys.argv[1], sys.argv[2:]
if command == "state":
    with open("/proc/modules") as f:
        modules = sorted(line.split()[0] for line in f if line.split()[0] in CLIENT_MODULES)
    emit(release=os.uname().release, machine=os.uname().machine, rbd_bus=os.path.isdir("/sys/bus/rbd"),
         ceph_filesystem=ceph_registered(), modules=modules, mappings=mappings())
if command == "map":
    user, spec = args
    if not os.path.isdir("/sys/bus/rbd"):
        emit(rc=-1, error="/sys/bus/rbd is absent; not mapping, so nothing loads the rbd module", new=[])
    before = {m["id"] for m in mappings()}
    rc, out, err = run("rbd", "device", "map", "--id", user, "-o", "noudev,ms_mode=prefer-crc", spec)
    emit(rc=rc, output=out.decode(errors="replace").strip(), error=err if rc else "", new=[m for m in mappings() if m["id"] not in before])
if command == "write":
    device, seed = args
    data, offset = pattern(seed, 4 << 20), 8 << 20
    path = node(device)
    fd = os.open(path, os.O_RDWR | os.O_DIRECT)
    try:
        buf = mmap.mmap(-1, len(data))
        buf.write(data)
        os.pwrite(fd, buf, offset)
        os.fsync(fd)
    finally:
        os.close(fd)
    with open("/sys/block/rbd%s/size" % device) as f:
        device_bytes = int(f.read()) * 512
    emit(written=digest(data), read=digest(direct_read(path, offset, len(data))), offset=offset, length=len(data), device_bytes=device_bytes)
if command == "unmap":
    device, = args
    rc, _, err = run("rbd", "device", "unmap", "-o", "noudev", node(device))
    emit(rc=rc, error=err if rc else "", mappings=mappings())
if command == "export":
    user, spec, offset, length = args[0], args[1], int(args[2]), int(args[3])
    rc, out, err = run("rbd", "export", "--id", user, spec, "-")
    emit(rc=rc, error=err if rc else "", read=digest(out[offset:offset + length]), bytes=len(out))
if command == "release-mappings":
    # Removes only mappings of the given cluster FSID: the test's own.
    fsid, removed, failed = args[0], [], []
    target = "/sys/bus/rbd/remove_single_major" if os.path.exists("/sys/bus/rbd/remove_single_major") else "/sys/bus/rbd/remove"
    for m in mappings():
        if m["cluster_fsid"] != fsid:
            continue
        try:
            with open(target, "w") as f:
                f.write(m["id"] + " force")
            removed.append(m["id"])
        except OSError as error:
            failed.append("%s: %s" % (m["id"], os.strerror(error.errno)))
    emit(removed=removed, failed=failed, mappings=mappings())
if command == "mount":
    user, filesystem, fsid, root, target = args
    if not ceph_registered():
        emit(errno=-1, error="the ceph filesystem type is not registered; not mounting, so nothing loads the ceph module")
    with open("/etc/ceph/ceph.conf") as conf:
        hosts = re.search(r"^\s*mon[ _]host\s*=\s*(.+)$", conf.read(), re.M).group(1)
    addresses = re.findall(r"v2:([0-9.]+:[0-9]+)", hosts)
    if not addresses:
        emit(errno=-1, error="no IPv4 Messenger v2 MON address in mon_host")
    with open("/etc/ceph/ceph.client.%s.keyring" % user) as keyring:
        secret = re.search(r"key\s*=\s*(\S+)", keyring.read()).group(1)
    key_type = int.from_bytes(base64.b64decode(secret)[:2], "little")
    options = "name=%s,secret=%s,mds_namespace=%s,fsid=%s,ms_mode=prefer-crc,noshare" % (user, secret, filesystem, fsid)
    os.makedirs(target, exist_ok=True)
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    if libc.mount((",".join(addresses) + ":" + root).encode(), target.encode(), b"ceph", 0, options.encode()) != 0:
        emit(errno=ctypes.get_errno(), key_type=key_type)
    emit(errno=0, key_type=key_type, monitors=len(addresses))
if command == "mounts":
    # Mount point, type, source and superblock options of every mount below
    # the prefix; a secret option is dropped.
    found = []
    with open("/proc/self/mountinfo") as f:
        for line in f:
            left, right = line.split(" - ", 1)
            point = left.split()[4]
            if point.startswith(args[0]):
                fstype, source, options = right.split()[:3]
                found.append([point, fstype, source, ",".join(o for o in options.split(",") if not o.startswith("secret="))])
    emit(mounts=found)
if command == "fswrite":
    path, seed = args
    data = pattern(seed, 1 << 20)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    emit(written=digest(data), read=digest(direct_read(path, 0, len(data))), length=len(data), inode=os.stat(path).st_ino)
if command == "umount":
    target, flags = args
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    if libc.umount2(target.encode(), int(flags)) != 0:
        emit(errno=ctypes.get_errno())
    emit(errno=0)
emit(error="unknown command " + command)`

// kernelClientState is the probe's view of the engine kernel: which client
// modules are resident, whether the RBD bus and the ceph filesystem type are
// registered, and every kernel RBD mapping, the test's or not.
type kernelClientState struct {
	Release        string        `json:"release"`
	Machine        string        `json:"machine"`
	RBDBus         bool          `json:"rbd_bus"`
	CephFilesystem bool          `json:"ceph_filesystem"`
	Modules        []string      `json:"modules"`
	Mappings       []krbdMapping `json:"mappings"`
}

type krbdUnmapResult struct {
	RC       int           `json:"rc"`
	Error    string        `json:"error"`
	Mappings []krbdMapping `json:"mappings"`
}

type krbdReleaseResult struct {
	Removed  []string      `json:"removed"`
	Failed   []string      `json:"failed"`
	Mappings []krbdMapping `json:"mappings"`
}

type kernelMountResult struct {
	Errno    int    `json:"errno"`
	Error    string `json:"error"`
	KeyType  int    `json:"key_type"`
	Monitors int    `json:"monitors"`
}

// kernelProbe runs one desktopKernelProbe command in ctr and decodes its
// JSON result into out.
func kernelProbe(t *testing.T, ctx context.Context, ctr testcontainers.Container, out any, args ...string) {
	t.Helper()
	raw := harness.ExecOutput(t, ctx, ctr, append([]string{"python3", "-I", "-c", desktopKernelProbe}, args...)...)
	if err := json.Unmarshal([]byte(harness.LastJSONLine(raw)), out); err != nil {
		t.Fatalf("probe %s: %v: %s", args[0], err, raw)
	}
}

// startKernelClient starts an idle, privileged container of the cluster's
// client image with identity's configuration and key. With engineDev it
// binds the engine's /dev: the container has no udev, and rbd device map
// requires the /dev/rbdN node that the kernel creates there.
func startKernelClient(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig, engineDev bool) testcontainers.Container {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, harness.StaticFacts(cluster).Images.Client, identity.WithIdentity(), ceph.WithIdleEntrypoint(),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Privileged = true
			if engineDev {
				host.Binds = append(host.Binds, "/dev:/dev")
			}
		}))
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	return ctr
}

// requireKernelClient reports the engine kernel's client state and skips
// when eligible says the client is not registered.
func requireKernelClient(t *testing.T, ctx context.Context, ctr testcontainers.Container, cluster *ceph.Container, eligible func(kernelClientState) bool) kernelClientState {
	t.Helper()
	var state kernelClientState
	kernelProbe(t, ctx, ctr, &state, "state")
	facts := harness.StaticFacts(cluster)
	t.Logf("DESKTOP_KERNEL_CLIENT kernel=%s machine=%s modules=%v rbd_bus=%t ceph_filesystem=%t mappings=%d ceph=%s images=%+v network=%s host_network=%t messenger_mode=%d",
		state.Release, state.Machine, state.Modules, state.RBDBus, state.CephFilesystem, len(state.Mappings),
		facts.CephVersion, facts.Images, facts.NetworkName, facts.UsesHostNetwork, facts.MessengerMode)
	if !eligible(state) {
		t.Skip("the engine kernel has no registered kernel client; nothing is loaded (see docs/guides/desktop-modules.md)")
	}
	return state
}

func clusterFSID(t *testing.T, ctx context.Context, cluster *ceph.Container) string {
	t.Helper()
	data, err := cluster.Ceph(ctx, "fsid", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		FSID string `json:"fsid"`
	}
	if err := json.Unmarshal(data, &out); err != nil || out.FSID == "" {
		t.Fatalf("fsid: %v: %s", err, data)
	}
	return out.FSID
}

// TestDesktopRBDKernelClient maps a fixture RBD image through the engine
// kernel's RBD client (krbd), checks the mapping's identity, writes a pattern
// through the block device with direct I/O and reads it back, unmaps it and
// reads the same bytes through librbd. A second mapping made before stays
// mapped until the end and shows that the unmap removed only its own device.
// Mappings of the fixture's cluster that are left after a failure are
// removed before the cluster stops; mappings of other clusters are only
// observed.
func TestDesktopRBDKernelClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	cluster, admin := harness.NewServiceCluster(t)
	const pool = "desktop-krbd"
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	identity, err := cluster.CreateClient(ctx, "desktop-krbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=" + pool})
	if err != nil {
		t.Fatal(err)
	}
	client := startKernelClient(t, ctx, cluster, identity, true)
	baseline := requireKernelClient(t, ctx, client, cluster, func(s kernelClientState) bool { return s.RBDBus })
	fsid := clusterFSID(t, ctx, cluster)
	// Registered after the container's cleanup, so it runs first, while the
	// container and the cluster still exist: a kernel mapping outlives the
	// container that made it.
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		var released krbdReleaseResult
		kernelProbe(t, cleanupCtx, client, &released, "release-mappings", fsid)
		if len(released.Removed) > 0 || len(released.Failed) > 0 {
			t.Errorf("kernel mappings of the fixture left at cleanup: removed %v, failed %v", released.Removed, released.Failed)
		}
		if problem := judgeKRBDRelease(released.Mappings, nil, baseline.Mappings); problem != "" {
			t.Error(problem)
		}
	})

	const size = 64 << 20
	imageIDs := map[string]string{}
	for _, image := range []string{"subject", "bystander"} {
		harness.ExecOutput(t, ctx, admin, "rbd", "create", pool+"/"+image, "--size", "64")
		info := harness.ExecOutput(t, ctx, admin, "rbd", "info", pool+"/"+image, "--format", "json")
		var parsed struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(info), &parsed); err != nil || parsed.ID == "" {
			t.Fatalf("rbd info %s: %v: %s", image, err, info)
		}
		imageIDs[image] = parsed.ID
	}
	mapImage := func(image string) krbdMapping {
		var mapped krbdMapResult
		kernelProbe(t, ctx, client, &mapped, "map", identity.User(), pool+"/"+image)
		t.Logf("KRBD_MAP %s: %+v", image, mapped)
		if problem := judgeKRBDMapping(mapped, fsid, pool, image, imageIDs[image]); problem != "" {
			t.Fatal(problem)
		}
		return mapped.New[0]
	}
	bystander := mapImage("bystander")
	subject := mapImage("subject")

	// The kernel client watches the image header under the device's client ID.
	watcher := func() bool {
		status, err := rbd.ImageClients(ctx, cluster, pool, "", "subject")
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(status.Watchers, func(w rbd.ImageWatcher) bool {
			return fmt.Sprintf("client%d", w.ClientID) == subject.ClientID
		})
	}
	if !watcher() {
		t.Fatalf("no watcher of pool %s image subject has the device's client ID %s", pool, subject.ClientID)
	}

	var written payloadResult
	kernelProbe(t, ctx, client, &written, "write", subject.ID, "desktop-krbd")
	t.Logf("KRBD_IO %+v", written)
	if problem := judgePayload(written, size); problem != "" {
		t.Fatal(problem)
	}

	var unmapped krbdUnmapResult
	kernelProbe(t, ctx, client, &unmapped, "unmap", subject.ID)
	if unmapped.RC != 0 {
		t.Fatalf("rbd device unmap of %s: exit %d: %s", subject.ID, unmapped.RC, unmapped.Error)
	}
	if problem := judgeKRBDRelease(unmapped.Mappings, &subject, append([]krbdMapping{bystander}, baseline.Mappings...)); problem != "" {
		t.Fatal(problem)
	}
	deadline := time.Now().Add(time.Minute)
	for watcher() {
		if time.Now().After(deadline) {
			t.Fatalf("the kernel client %s still watches the subject image after unmap", subject.ClientID)
		}
		time.Sleep(2 * time.Second)
	}

	var exported payloadResult
	kernelProbe(t, ctx, client, &exported, "export", identity.User(), pool+"/subject", fmt.Sprint(written.Offset), fmt.Sprint(written.Length))
	if problem := judgePayload(payloadResult{Written: written.Written, Read: exported.Read, RC: exported.RC, Error: exported.Error}, 0); problem != "" {
		t.Fatal("librbd read of the pattern written through the kernel device: " + problem)
	}

	kernelProbe(t, ctx, client, &unmapped, "unmap", bystander.ID)
	if unmapped.RC != 0 {
		t.Fatalf("rbd device unmap of %s: exit %d: %s", bystander.ID, unmapped.RC, unmapped.Error)
	}
	if problem := judgeKRBDRelease(unmapped.Mappings, &bystander, baseline.Mappings); problem != "" {
		t.Fatal(problem)
	}
	t.Logf("KRBD_RESULT device=%s client=%s image_id=%s bytes=%d unmapped, bystander %s unmapped, %d unrelated mappings kept",
		subject.ID, subject.ClientID, subject.ImageID, written.DeviceBytes, bystander.ID, len(baseline.Mappings))
}

// TestDesktopCephFSKernelMount mounts a fixture filesystem through the engine
// kernel's CephFS client, checks the mount type and the filesystem, cluster
// and client identity on both sides, writes a file and reads it back with
// direct I/O and through RADOS, and unmounts it. A second kernel mount of a
// subdirectory stays mounted until the end and shows that the unmount removed
// only its own mount and MDS session. Mounts left after a failure are
// detached before the container stops.
func TestDesktopCephFSKernelMount(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, admin := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, opts...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 {
		t.Fatalf("want one active MDS: %+v, %v", status, err)
	}
	identity, err := cluster.CreateClient(ctx, "desktop-kmount", ceph.ClientCaps{
		Mon: "allow r", MDS: "allow rw", OSD: "allow rw tag cephfs data=" + fs.FilesystemName,
	})
	if err != nil {
		t.Fatal(err)
	}
	client := startKernelClient(t, ctx, cluster, identity, false)
	state := requireKernelClient(t, ctx, client, cluster, func(s kernelClientState) bool { return s.CephFilesystem })
	fsid := clusterFSID(t, ctx, cluster)
	const prefix, subject, bystander = "/mnt/ctg-", "/mnt/ctg-subject", "/mnt/ctg-bystander"
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		var listing struct {
			Mounts []kernelMount `json:"mounts"`
		}
		kernelProbe(t, cleanupCtx, client, &listing, "mounts", prefix)
		for i := len(listing.Mounts) - 1; i >= 0; i-- {
			var detached kernelMountResult
			kernelProbe(t, cleanupCtx, client, &detached, "umount", listing.Mounts[i][0], "2")
			t.Errorf("mount %s left at cleanup, detached with errno %d", listing.Mounts[i][0], detached.Errno)
		}
	})
	mounts := func() []kernelMount {
		var listing struct {
			Mounts []kernelMount `json:"mounts"`
		}
		kernelProbe(t, ctx, client, &listing, "mounts", prefix)
		return listing.Mounts
	}
	sessions := func() []mdsSession {
		data, err := cluster.Ceph(ctx, "tell", "mds."+status.Active[0].Name, "session", "ls", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var out []mdsSession
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatalf("session ls: %v: %s", err, data)
		}
		return out
	}
	mount := func(root, target string) mdsSession {
		var mounted kernelMountResult
		kernelProbe(t, ctx, client, &mounted, "mount", identity.User(), fs.FilesystemName, fsid, root, target)
		t.Logf("CEPHFS_KERNEL_MOUNT %s at %s: %+v", root, target, mounted)
		if mounted.Errno != 0 {
			t.Fatalf("kernel mount of %s%s at %s: errno %d %s", fs.FilesystemName, root, target, mounted.Errno, mounted.Error)
		}
		if problem := judgeKernelMount(mounts(), target, identity.User(), fs.FilesystemName, fsid, root); problem != "" {
			t.Fatal(problem)
		}
		session, problem := kernelSession(sessions(), identity.User(), root, state.Release)
		if problem != "" {
			t.Fatal(problem)
		}
		return session
	}

	subjectSession := mount("/", subject)
	harness.ExecOutput(t, ctx, client, "mkdir", subject+"/bystander")
	bystanderSession := mount("/bystander", bystander)

	var written payloadResult
	kernelProbe(t, ctx, client, &written, "fswrite", subject+"/payload", "desktop-kmount")
	t.Logf("CEPHFS_KERNEL_IO %+v", written)
	if problem := judgePayload(written, 0); problem != "" {
		t.Fatal(problem)
	}
	object := fmt.Sprintf("%x.00000000", written.Inode)
	stored := harness.ExecOutput(t, ctx, admin, "sh", "-c", `rados -p "$1" get "$2" - | sha256sum`, "sh", fs.DataPool, object)
	if got := strings.Fields(stored); len(got) == 0 || got[0] != written.Written {
		t.Fatalf("RADOS object %s in %s has sha256 %q, want the written %s", object, fs.DataPool, stored, written.Written)
	}

	var unmounted kernelMountResult
	kernelProbe(t, ctx, client, &unmounted, "umount", subject, "0")
	if unmounted.Errno != 0 {
		t.Fatalf("umount %s: errno %d", subject, unmounted.Errno)
	}
	if left := mounts(); slices.ContainsFunc(left, func(m kernelMount) bool { return m[0] == subject }) {
		t.Fatalf("%s is still mounted: %v", subject, left)
	}
	if problem := judgeKernelMount(mounts(), bystander, identity.User(), fs.FilesystemName, fsid, "/bystander"); problem != "" {
		t.Fatal("the unrelated mount: " + problem)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		current := sessions()
		gone := !slices.ContainsFunc(current, func(s mdsSession) bool { return s.ID == subjectSession.ID })
		if gone {
			if !slices.ContainsFunc(current, func(s mdsSession) bool { return s.ID == bystanderSession.ID && s.State == "open" }) {
				t.Fatalf("the unrelated session %d closed with the subject's: %+v", bystanderSession.ID, current)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("MDS session %d of the unmounted client is still listed: %+v", subjectSession.ID, current)
		}
		time.Sleep(2 * time.Second)
	}
	var kept payloadResult
	kernelProbe(t, ctx, client, &kept, "fswrite", bystander+"/payload", "desktop-kmount-bystander")
	if problem := judgePayload(kept, 0); problem != "" {
		t.Fatal("the unrelated mount after the unmount: " + problem)
	}

	kernelProbe(t, ctx, client, &unmounted, "umount", bystander, "0")
	if unmounted.Errno != 0 {
		t.Fatalf("umount %s: errno %d", bystander, unmounted.Errno)
	}
	if left := mounts(); len(left) != 0 {
		t.Fatalf("mounts left: %v", left)
	}
	t.Logf("CEPHFS_KERNEL_RESULT filesystem=%s session=%d inode=%x bytes=%d unmounted, bystander session %d unmounted",
		fs.FilesystemName, subjectSession.ID, written.Inode, written.Length, bystanderSession.ID)
}
