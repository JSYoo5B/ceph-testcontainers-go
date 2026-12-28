//go:build integration && ci_optional && (ci_batch_cephfs_kernel_mount || ci_batch_cephfs_mixed_takeover)

package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	cephfssession "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// kernelMountConsumerImage is the ordinary consumer: it has no Ceph tool,
// configuration or credential.
const kernelMountConsumerImage = "busybox:1.37.0"

// kernelFilesystemCluster starts a single-OSD CephFS cluster with the given
// auth and one filesystem of config, and waits until it is ready.
func kernelFilesystemCluster(t *testing.T, ctx context.Context, auth ceph.AuthConfig, config cephfs.Config, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container, *cephfs.Filesystem) {
	t.Helper()
	image, base := harness.IntegrationImages(t)
	options := append(base, ceph.WithAuthConfig(auth), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(config))
	cluster, admin := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, append(options, opts...)...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	return cluster, admin, fs
}

// kernelMountCluster starts a CephFS cluster with the given auth, a
// namespace-isolated subvolume and its read-write authorization.
func kernelMountCluster(t *testing.T, ctx context.Context, auth ceph.AuthConfig, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container, *cephfs.Filesystem, *subvolume.Subvolume, *subvolume.Authorization) {
	t.Helper()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, auth, cephfs.Config{Name: "kmount"}, opts...)
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant", SizeBytes: 64 << 20, NamespaceIsolated: true})
	if err != nil {
		t.Fatal(err)
	}
	grant, err := volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "kmount-writer", Access: "rw"})
	if err != nil {
		t.Fatal(err)
	}
	return cluster, admin, fs, volume, grant
}

// startKernelMount mounts config and registers its Terminate. It skips the
// test on an engine whose kernel has no ceph filesystem type registered:
// nothing was mounted or loaded.
func startKernelMount(t *testing.T, ctx context.Context, cluster *ceph.Container, config kernelmount.Config) *kernelmount.Container {
	t.Helper()
	return startKernelMountWithCleanup(t, ctx, cluster, config, func(ctx context.Context, m *kernelmount.Container) error {
		return harness.TerminateCephFS(t, ctx, m)
	})
}

func startKernelMountWithCleanup(t *testing.T, ctx context.Context, cluster *ceph.Container, config kernelmount.Config, release func(context.Context, *kernelmount.Container) error) *kernelmount.Container {
	t.Helper()
	m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(config))
	if m != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := release(cleanup, m); err != nil {
				t.Errorf("terminate the mount of %s: %v", config.Root, err)
			}
		})
	}
	if harness.KernelGateUnavailable(err, kernelclient.GateCephFSFilesystem) {
		t.Skip("the engine kernel has no ceph filesystem type registered; nothing was mounted or loaded:", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_KERNEL_MOUNT record=%s %+v", m.RecordID, m.Mount)
	return m
}

func startMountConsumer(t *testing.T, ctx context.Context, m *kernelmount.Container, entry ...string) testcontainers.Container {
	t.Helper()
	if len(entry) == 0 {
		entry = []string{"sleep", "infinity"}
	}
	consumer, err := testcontainers.Run(ctx, kernelMountConsumerImage, testcontainers.WithEntrypoint(entry...), m.WithMount("/data"))
	testcontainers.CleanupContainer(t, consumer)
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func mountConsumerRun(t *testing.T, ctx context.Context, consumer testcontainers.Container, script string) (int, string) {
	t.Helper()
	code, r, err := consumer.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(r)
	return code, strings.TrimSpace(string(out))
}

// mountPayloadScript writes 1 MiB of seed to /data/name with fsync and
// prints its sha256 and the file's inode in hex.
func mountPayloadScript(name, seed string) string {
	return fmt.Sprintf(`set -e; yes %s | head -c 1048576 > /tmp/p; dd if=/tmp/p of=/data/%s bs=1048576 conv=fsync 2>/dev/null; echo "$(sha256sum /tmp/p | cut -d' ' -f1) $(printf %%x $(stat -c %%i /data/%s))"`, seed, name, name)
}

// checkKernelMountIdentity requires a kernel ceph mount of the filesystem's
// cluster, filesystem, root and client, and its one MDS session.
func checkKernelMountIdentity(t *testing.T, ctx context.Context, admin testcontainers.Container, fs *cephfs.Filesystem, m *kernelmount.Container, root, user string) cephfssession.Session {
	t.Helper()
	fsid := strings.Trim(harness.ExecOutput(t, ctx, admin, "ceph", "fsid"), "\" \n")
	mount := m.Mount
	options := strings.Split(mount.Options, ",")
	switch {
	case mount.Type != "ceph":
		t.Fatalf("mount type %q, want the kernel client's ceph: %+v", mount.Type, mount)
	case !strings.HasSuffix(mount.Source, ":"+root):
		t.Fatalf("mount source %q, want root %s", mount.Source, root)
	case !slices.Contains(options, "name="+user) || !slices.Contains(options, "fsid="+fsid):
		t.Fatalf("mount options %q do not name client %s of cluster %s", mount.Options, user, fsid)
	case !slices.Contains(options, "mds_namespace="+fs.FilesystemName) && !slices.Contains(options, "fs="+fs.FilesystemName):
		t.Fatalf("mount options %q do not name filesystem %s", mount.Options, fs.FilesystemName)
	case strings.Contains(mount.Options, "secret="):
		t.Fatalf("the mount description carries the secret")
	}
	observed, holders, err := m.Observe(ctx)
	if err != nil || observed.MountID != mount.MountID || observed.SuperblockDevice != mount.SuperblockDevice {
		t.Fatalf("observed %+v (%v), Run confirmed %+v", observed, err, mount)
	}
	if len(harness.WithoutInheritedCopies(holders, mount.MountPoint)) != 0 {
		t.Fatalf("a fresh mount has holders: %+v", holders)
	}
	session := sessionOfHost(t, ctx, fs, mount.Hostname)
	if session.ID != mount.SessionID || session.EntityID != user || session.Root != root || session.State != "open" {
		t.Fatalf("the session of host name %s is %+v, want the open session %d of %s at %s", mount.Hostname, session, mount.SessionID, user, root)
	}
	return session
}

func sessionOpen(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, id uint64) bool {
	t.Helper()
	sessions, err := cephfssession.List(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(sessions, func(s cephfssession.Session) bool { return s.ID == id })
}

// testCephFSKernelMount mounts a restricted subvolume, hands it to an
// ordinary consumer that writes and flushes a payload, reads it from RADOS,
// mounts it read-only and checks denied writes, refuses the unmount while the
// consumer holds the mount, and removes the subject while an independent
// bystander mount keeps its session and I/O.
func testCephFSKernelMount(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs, volume, grant := kernelMountCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, opts...)
	config := kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}
	if harness.StaticFacts(cluster).UsesHostNetwork {
		helperNetwork := config
		helperNetwork.HelperNetwork = true
		m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(helperNetwork))
		if m != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("HelperNetwork on a host-network cluster returned %v, %v; want ceph.ErrInvalidRequest and no fixture", m, err)
		}
	}
	bystander := startKernelMount(t, ctx, cluster, config)
	subject := startKernelMount(t, ctx, cluster, config)
	subjectSession := checkKernelMountIdentity(t, ctx, admin, fs, subject, volume.Path, grant.AuthID)
	bystanderSession := checkKernelMountIdentity(t, ctx, admin, fs, bystander, volume.Path, grant.AuthID)
	if subjectSession.ID == bystanderSession.ID || subject.Mount.SuperblockDevice == bystander.Mount.SuperblockDevice {
		t.Fatalf("independent mounts share a client instance: %+v %+v", subject.Mount, bystander.Mount)
	}

	consumer := startMountConsumer(t, ctx, subject)
	code, out := mountConsumerRun(t, ctx, consumer, mountPayloadScript("payload", "ctg-kmount-subject"))
	fields := strings.Fields(out)
	if code != 0 || len(fields) != 2 {
		t.Fatalf("the consumer's write exited %d: %s", code, out)
	}
	written, inode := fields[0], fields[1]
	if code, read := mountConsumerRun(t, ctx, consumer, `sha256sum /data/payload | cut -d' ' -f1`); code != 0 || read != written {
		t.Fatalf("the consumer read %s (exit %d), wrote %s", read, code, written)
	}
	stored := harness.ExecOutput(t, ctx, admin, "sh", "-c", `rados -p "$1" -N "$2" get "$3" - | sha256sum | cut -d' ' -f1`, "sh", grant.DataPool, grant.PoolNamespace, inode+".00000000")
	if stored != written {
		t.Fatalf("RADOS object %s.00000000 in %s/%s has %s, the consumer wrote %s", inode, grant.DataPool, grant.PoolNamespace, stored, written)
	}

	readOnlyConfig := config
	readOnlyConfig.ReadOnly = true
	frozen := startKernelMount(t, ctx, cluster, readOnlyConfig)
	if !slices.Contains(strings.Split(frozen.Mount.Options, ","), "ro") && !strings.HasPrefix(frozen.Mount.Options, "ro") {
		t.Logf("superblock options of the read-only mount: %s", frozen.Mount.Options)
	}
	reader := startMountConsumer(t, ctx, frozen)
	if code, read := mountConsumerRun(t, ctx, reader, `sha256sum /data/payload | cut -d' ' -f1`); code != 0 || read != written {
		t.Fatalf("the read-only mount reads %s (exit %d), want %s", read, code, written)
	}
	if code, out := mountConsumerRun(t, ctx, reader, `echo denied > /data/denied`); code == 0 {
		t.Fatalf("a write through the read-only mount succeeded: %s", out)
	}
	if err := reader.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.TerminateCephFS(t, ctx, frozen); err != nil {
		t.Fatal(err)
	}

	// The consumer's bind keeps the superblock: the unmount is refused and
	// names it.
	err := subject.Terminate(ctx)
	var unresolved *kernelclient.UnresolvedError
	if !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || !slices.ContainsFunc(unresolved.Resources[0].Holders, func(h kernelclient.Holder) bool {
		return h.ContainerID == consumer.GetContainerID()
	}) {
		t.Fatalf("the unmount of a held mount returned %v, want ErrUnresolved naming consumer %s", err, consumer.GetContainerID())
	}
	t.Logf("CEPHFS_KERNEL_BUSY %v", err)
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.TerminateCephFS(t, ctx, subject); err != nil {
		t.Fatal(err)
	}
	waitSessionClosed(t, ctx, fs, subjectSession.ID, time.Minute)
	if !sessionOpen(t, ctx, fs, bystanderSession.ID) {
		t.Fatalf("the bystander's session %d closed with the subject's", bystanderSession.ID)
	}
	other := startMountConsumer(t, ctx, bystander)
	if code, out := mountConsumerRun(t, ctx, other, mountPayloadScript("kept", "ctg-kmount-bystander")+` && sha256sum /data/payload | cut -d' ' -f1`); code != 0 || !strings.HasSuffix(out, written) {
		t.Fatalf("the bystander's I/O after the subject's removal: exit %d: %s", code, out)
	}
	t.Logf("CEPHFS_KERNEL_RESULT subject session=%d dev=%s bystander session=%d dev=%s payload=%s inode=%s", subjectSession.ID,
		subject.Mount.SuperblockDevice, bystanderSession.ID, bystander.Mount.SuperblockDevice, written, inode)
}

// testCephFSKernelMountRefusals checks the refusals that leave no mount
// behind: a missing root and an identity without MDS access, and, on the
// release's default keys, an engine kernel without the key type's cipher.
func testCephFSKernelMountRefusals(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, _, fs, volume, grant := kernelMountCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES})
	original := fs.FilesystemName
	fs.FilesystemName = "edited"
	fixture, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}))
	fs.FilesystemName = original
	if fixture != nil {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
		terminateErr := harness.TerminateCephFS(t, cleanup, fixture)
		stop()
		t.Fatalf("edited descriptor started a helper: run error %v, cleanup error %v", err, terminateErr)
	}
	if !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("edited descriptor: got %v, want ceph.ErrInvalidRequest", err)
	}
	probe := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path})
	outsider, err := cluster.CreateClient(ctx, "kmount-outsider", ceph.ClientCaps{Mon: "allow r"})
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		config kernelmount.Config
		kind   error
	}{
		"missing root": {kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path + "/missing"}, ceph.ErrInvalidRequest},
		// The kernel waits for the MDS session that the identity is denied
		// until the mount timeout and then closes it: a short Timeout keeps
		// the refusal within the test's deadline.
		"denied identity": {kernelmount.Config{Filesystem: fs, Client: outsider, Root: "/", Timeout: 20 * time.Second}, ceph.ErrNativeFailure},
		"relative root":   {kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: "relative"}, ceph.ErrInvalidRequest},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(tc.config))
			if m != nil {
				if terminateErr := m.Terminate(ctx); terminateErr != nil {
					t.Errorf("terminate a refused mount: %v", terminateErr)
				}
			}
			if !errors.Is(err, tc.kind) {
				t.Fatalf("got %v, want %v", err, tc.kind)
			}
			t.Logf("CEPHFS_KERNEL_REFUSAL %s: %v", name, err)
		})
	}
	inventory, err := kernelclient.Inspect(ctx, harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inventory.Resources {
		if r.ID != probe.RecordID && r.Outcome != kernelclient.OutcomeOwned {
			t.Fatalf("a refused mount left the record %+v", r)
		}
	}
	if _, _, err := probe.Observe(ctx); err != nil {
		t.Fatalf("the refusals changed an unrelated mount: %v", err)
	}
}

// testCephFSKernelMountKeyType mounts with the release's default key type.
// A kernel client that lacks its cipher refuses the mount, which the fixture
// classifies; one that has it mounts.
func testCephFSKernelMountKeyType(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, _, fs, volume, grant := kernelMountCluster(t, ctx, ceph.AuthConfig{})
	m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}))
	if m != nil {
		defer func() {
			if err := harness.TerminateCephFS(t, ctx, m); err != nil {
				t.Errorf("terminate: %v", err)
			}
		}()
	}
	var classified *ceph.OperationError
	switch {
	case err == nil:
		t.Logf("CEPHFS_KERNEL_KEY_TYPE the engine kernel mounted with the default key type: %+v", m.Mount)
	case harness.KernelGateUnavailable(err, kernelclient.GateCephFSFilesystem):
		t.Skip("the engine kernel has no ceph filesystem type registered:", err)
	case errors.Is(err, ceph.ErrEnvironmentUnavailable) && errors.As(err, &classified) && classified.Capability == "Cephx key type":
		t.Logf("CEPHFS_KERNEL_KEY_TYPE refused and classified: %v", err)
	default:
		t.Fatalf("a mount with the default key type returned %v", err)
	}
}

// engineMountScript runs in a privileged helper in the host PID namespace
// and acts on the mount table of the engine daemon that holds the kernel
// client mount points, as an operator or another program on the engine host
// would. state prints the mounts at a point, the marker file of a cover there
// the superblock devices of every ceph mount in any mount namespace and
// whether the point directory exists;
// cover mounts a tmpfs with a marker over a point; umount unmounts the top
// mount at a point; uncover unmounts a cover that this script made and
// removes the point when it is then empty.
const engineMountScript = `
import ctypes, json, os, sys
libc = ctypes.CDLL(None, use_errno=True)
op, point = sys.argv[1], sys.argv[2]
parent = os.path.dirname(point)

def table(pid):
    out = []
    with open("/proc/%s/mountinfo" % pid) as f:
        for line in f:
            v = line.split()
            sep = v.index("-")
            out.append({"mount_id": v[0], "dev": v[2], "point": v[4], "fstype": v[sep + 1], "source": v[sep + 2]})
    return out

engines = []
for p in os.listdir("/proc"):
    try:
        if p.isdigit() and open("/proc/%s/comm" % p).read().strip() == "dockerd" and os.path.isdir("/proc/%s/root%s" % (p, parent)):
            engines.append(p)
    except OSError:
        pass
if len(engines) != 1:
    sys.exit("want the one engine daemon that has %s, found %s" % (parent, engines))
engine = engines[0]
here = [e for e in table(engine) if e["point"] == point]
if op == "state":
    devs = set()
    for p in os.listdir("/proc"):
        if p.isdigit():
            try:
                devs.update(e["dev"] for e in table(p) if e["fstype"] == "ceph")
            except (OSError, ValueError):
                pass
    marker = ""
    try:
        with open("/proc/%s/root%s/ctg-cover" % (engine, point)) as f:
            marker = f.read()
    except OSError:
        pass
    exists = os.path.isdir("/proc/%s/root%s" % (engine, point))
    print(json.dumps({"here": here, "ceph": sorted(devs), "marker": marker, "exists": exists}))
    sys.exit(0)
if op == "uncover" and not (here and here[-1]["fstype"] == "tmpfs" and here[-1]["source"] == "ctg-cover"):
    sys.exit(0)
fd = os.open("/proc/%s/ns/mnt" % engine, os.O_RDONLY)
if libc.setns(fd, 0x00020000) != 0:
    sys.exit("setns: " + os.strerror(ctypes.get_errno()))
if op == "cover":
    if libc.mount(b"ctg-cover", point.encode(), b"tmpfs", 0, b"size=1m,mode=0755") != 0:
        sys.exit("mount the cover: " + os.strerror(ctypes.get_errno()))
    with open(point + "/ctg-cover", "w") as f:
        f.write(sys.argv[3])
elif op in ("umount", "uncover"):
    if libc.umount2(point.encode(), 0) != 0:
        sys.exit("umount: " + os.strerror(ctypes.get_errno()))
    if op == "uncover":
        try:
            os.rmdir(point)
        except OSError:
            pass
else:
    sys.exit("unknown op " + op)
`

// engineMountState is what engineMountScript's state reports.
type engineMountState struct {
	Here []struct {
		MountID string `json:"mount_id"`
		Dev     string `json:"dev"`
		FSType  string `json:"fstype"`
		Source  string `json:"source"`
	} `json:"here"`
	Ceph   []string `json:"ceph"`
	Marker string   `json:"marker"`
	Exists bool     `json:"exists"`
}

func (s engineMountState) top() string {
	if len(s.Here) == 0 {
		return ""
	}
	return s.Here[len(s.Here)-1].FSType
}

// engineMounts is a privileged helper of the cluster's client image, which
// has python3, in the host PID namespace.
type engineMounts struct{ testcontainers.Container }

func startEngineMounts(t *testing.T, ctx context.Context, img string) engineMounts {
	t.Helper()
	c, err := testcontainers.Run(ctx, img, testcontainers.WithEntrypoint("sleep", "infinity"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.Privileged, h.PidMode = true, "host" }))
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	return engineMounts{c}
}

// exec runs engineMountScript with args and returns its output, or an
// error, so that a cleanup can go on after one failure.
func (e engineMounts) exec(ctx context.Context, args ...string) (string, error) {
	code, r, err := e.Exec(ctx, append([]string{"python3", "-I", "-c", engineMountScript}, args...), tcexec.Multiplexed())
	if err != nil {
		return "", fmt.Errorf("engine mounts %v: %w", args, err)
	}
	out, _ := io.ReadAll(r)
	if code != 0 {
		return "", fmt.Errorf("engine mounts %v: exit %d: %s", args, code, out)
	}
	return strings.TrimSpace(string(out)), nil
}

func (e engineMounts) run(t *testing.T, ctx context.Context, args ...string) string {
	t.Helper()
	out, err := e.exec(ctx, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (e engineMounts) state(t *testing.T, ctx context.Context, point string) engineMountState {
	t.Helper()
	var s engineMountState
	if out := e.run(t, ctx, "state", point); json.Unmarshal([]byte(out), &s) != nil {
		t.Fatalf("engine mount state: %s", out)
	}
	return s
}

// testCephFSKernelMountDisplaced displaces two mounts under their own points
// behind their fixtures, as another program on the engine host could. A
// mount that was unmounted and whose point another mount took is reported
// released by Terminate, which leaves the replacement alone. A mount that
// another mount covers is not unmounted: Terminate reports it ambiguous and
// keeps the cover, the unresolved record refuses a new mount and Recover
// leaves it too; once the cover is gone, Recover releases the orphan. A
// bystander mount of the same filesystem keeps its identity, session and I/O
// throughout.
func testCephFSKernelMountDisplaced(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs, volume, grant := kernelMountCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES})
	helperImage := harness.StaticFacts(cluster).Images.Client
	config := kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}
	bystander := startKernelMount(t, ctx, cluster, config)
	// Terminate keeps the ambiguous outcome of the covered mount after
	// Recover released it; only that saved error is accepted afterwards.
	var coveredRecovered error
	covered := startKernelMountWithCleanup(t, ctx, cluster, config, func(ctx context.Context, m *kernelmount.Container) error {
		err := harness.TerminateCephFS(t, ctx, m)
		if err != nil && err == coveredRecovered {
			return nil
		}
		return err
	})
	replaced := startKernelMount(t, ctx, cluster, config)
	engine := startEngineMounts(t, ctx, helperImage)
	bystanderSession := checkKernelMountIdentity(t, ctx, admin, fs, bystander, volume.Path, grant.AuthID)
	// Runs before the fixtures' Terminate: a cover left by a failure goes
	// first, and the records it made unresolved are recovered.
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		for _, m := range []*kernelmount.Container{covered, replaced} {
			if _, err := engine.exec(cleanup, "uncover", m.Mount.MountPoint); err != nil {
				t.Errorf("remove a cover left behind: %v", err)
			}
		}
		if _, err := kernelclient.Recover(cleanup, helperImage); err != nil {
			t.Errorf("recover after the displacements: %v", err)
		}
	})

	// Replaced: the mount is gone and another mount sits at its point.
	point := replaced.Mount.MountPoint
	engine.run(t, ctx, "umount", point)
	engine.run(t, ctx, "cover", point, "replacement")
	state := engine.state(t, ctx, point)
	if len(state.Here) != 1 || state.top() != "tmpfs" || slices.Contains(state.Ceph, replaced.Mount.SuperblockDevice) {
		t.Fatalf("the replaced point: %+v", state)
	}
	if _, _, err := replaced.Observe(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "replaced") {
		t.Fatalf("Observe of a replaced mount returned %v", err)
	}
	if err := harness.TerminateCephFS(t, ctx, replaced); err != nil {
		t.Fatalf("Terminate of a replaced mount: %v", err)
	}
	if state := engine.state(t, ctx, point); len(state.Here) != 1 || state.top() != "tmpfs" || state.Marker != "replacement" || !state.Exists {
		t.Fatalf("Terminate of the replaced mount touched the replacement: %+v", state)
	}
	engine.run(t, ctx, "uncover", point)
	t.Logf("CEPHFS_KERNEL_REPLACED point=%s dev=%s", point, replaced.Mount.SuperblockDevice)

	// Covered: another mount sits over the fixture's mount at its point.
	point = covered.Mount.MountPoint
	engine.run(t, ctx, "cover", point, "cover")
	state = engine.state(t, ctx, point)
	if len(state.Here) != 2 || state.Here[0].Dev != covered.Mount.SuperblockDevice || state.top() != "tmpfs" {
		t.Fatalf("the covered point: %+v", state)
	}
	if _, _, err := covered.Observe(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "covered") {
		t.Fatalf("Observe of a covered mount returned %v", err)
	}
	err := covered.Terminate(ctx)
	unresolvedCovered := err
	var unresolved *kernelclient.UnresolvedError
	if !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || unresolved.Resources[0].Outcome != kernelclient.OutcomeAmbiguous {
		t.Fatalf("Terminate of a covered mount returned %v, want an ambiguous outcome", err)
	}
	t.Logf("CEPHFS_KERNEL_COVERED %v", err)
	requireCovered := func(stage string) {
		t.Helper()
		state := engine.state(t, ctx, point)
		if len(state.Here) != 2 || state.Here[0].Dev != covered.Mount.SuperblockDevice || state.top() != "tmpfs" || state.Marker != "cover" {
			t.Fatalf("%s changed the covered point: %+v", stage, state)
		}
	}
	requireCovered("Terminate")
	m, err := kernelmount.Run(ctx, helperImage, kernelmount.WithConfig(config))
	if m != nil {
		if terminateErr := m.Terminate(ctx); terminateErr != nil {
			t.Fatalf("terminate the refused mount: %v", terminateErr)
		}
	}
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("a new mount beside the covered record returned %v, want ErrUnresolved", err)
	}
	inventory, err := kernelclient.Recover(ctx, helperImage)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("Recover with a covered mount returned %v, want ErrUnresolved", err)
	}
	if r := kernelMountResource(inventory, covered.RecordID); r == nil || r.Outcome != kernelclient.OutcomeAmbiguous || r.Action != "none" {
		t.Fatalf("Recover judged the covered mount %+v", r)
	}
	requireCovered("Recover")

	// Without the cover, the mount of the gone owner is an orphan.
	engine.run(t, ctx, "uncover", point)
	if _, err := harness.InspectAfterConsumers(t, ctx, helperImage, nil, kernelclient.KindCephFSMount, covered.RecordID, point); err != nil {
		t.Fatal(err)
	}
	inventory, err = kernelclient.Recover(ctx, helperImage)
	if err != nil {
		t.Fatalf("Recover after the cover is gone: %v", err)
	}
	if r := kernelMountResource(inventory, covered.RecordID); r == nil || r.Outcome != kernelclient.OutcomeReleased || r.Action != "release" {
		t.Fatalf("Recover did not release the uncovered orphan: %+v", r)
	}
	if again := covered.Terminate(ctx); again != unresolvedCovered {
		t.Fatalf("Terminate after Recover returned %v, want the saved ambiguous outcome %v", again, unresolvedCovered)
	}
	coveredRecovered = unresolvedCovered
	if state := engine.state(t, ctx, point); len(state.Here) != 0 || slices.Contains(state.Ceph, covered.Mount.SuperblockDevice) || state.Exists {
		t.Fatalf("the recovered mount or its empty point is left: %+v", state)
	}

	observed, _, err := bystander.Observe(ctx)
	if err != nil || observed.MountID != bystander.Mount.MountID || observed.SuperblockDevice != bystander.Mount.SuperblockDevice {
		t.Fatalf("the bystander changed: %+v, %v", observed, err)
	}
	if !sessionOpen(t, ctx, fs, bystanderSession.ID) {
		t.Fatalf("the bystander's session %d closed", bystanderSession.ID)
	}
	consumer := startMountConsumer(t, ctx, bystander)
	if code, out := mountConsumerRun(t, ctx, consumer, mountPayloadScript("kept", "ctg-kmount-bystander")); code != 0 {
		t.Fatalf("the bystander's I/O: exit %d: %s", code, out)
	}
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}

func kernelMountResource(inventory *kernelclient.Inventory, id string) *kernelclient.Resource {
	if inventory == nil {
		return nil
	}
	for i := range inventory.Resources {
		if inventory.Resources[i].ID == id {
			return &inventory.Resources[i]
		}
	}
	return nil
}

// sessionOfHost returns the one MDS session that reports host name.
func sessionOfHost(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, host string) cephfssession.Session {
	t.Helper()
	sessions, err := cephfssession.List(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	var found []cephfssession.Session
	for _, s := range sessions {
		if s.Hostname == host {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("sessions of host name %s: %+v, want one", host, found)
	}
	return found[0]
}

// testCephFSKernelMountTwoRanks mounts the root of a filesystem with two
// active MDS ranks, writes below a directory of each rank until the client has
// a session with both, and requires CurrentSession to return the session of
// rank 0. It then makes the owner record unreadable: Terminate reports the
// mount inaccessible and leaves the record, the mount and its I/O alone, and
// releases the mount once the record is back.
func testCephFSKernelMountTwoRanks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, _, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount", ActiveMDS: 2})
	var paths []string
	for rank := range 2 {
		volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: fmt.Sprintf("rank%d", rank)})
		if err != nil {
			t.Fatal(err)
		}
		pin, err := volume.OverridePin(ctx, subvolume.PinSetting{Type: subvolume.PinExport, Value: float64(rank)})
		if pin != nil {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := pin.Restore(cleanup); err != nil {
					t.Errorf("restore the pin to rank %d: %v", rank, err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, volume.Path)
	}
	client, err := cluster.CreateClient(ctx, "kmount-ranks", ceph.ClientCaps{Mon: "allow r", MDS: "allow rw", OSD: "allow rw tag cephfs data=" + fs.FilesystemName})
	if err != nil {
		t.Fatal(err)
	}
	m := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: client, Root: "/"})
	consumer := startMountConsumer(t, ctx, m)

	var rows []cephfssession.Session
	for attempt := 0; len(rows) != 2; attempt++ {
		for _, path := range paths {
			if code, out := mountConsumerRun(t, ctx, consumer, fmt.Sprintf("mkdir /data%s/d%d && echo x > /data%s/d%d/f", path, attempt, path, attempt)); code != 0 {
				t.Fatalf("write below %s: exit %d: %s", path, code, out)
			}
		}
		sessions, err := cephfssession.List(ctx, fs)
		if err != nil {
			t.Fatal(err)
		}
		rows = slices.DeleteFunc(sessions, func(s cephfssession.Session) bool { return s.Hostname != m.Mount.Hostname })
		if len(rows) != 2 {
			select {
			case <-ctx.Done():
				t.Fatalf("the client's sessions never reached both ranks: %+v", rows)
			case <-time.After(time.Second):
			}
		}
	}
	if rows[0].Rank == rows[1].Rank || rows[0].ID != rows[1].ID || rows[0].Address != rows[1].Address {
		t.Fatalf("the sessions of one client: %+v", rows)
	}
	current, err := m.CurrentSession(ctx)
	if err != nil || current.Rank != 0 || current.ID != m.Mount.SessionID || current.Address != m.Mount.SessionAddress {
		t.Fatalf("CurrentSession returned %+v, %v; want rank 0 of session %d at %s", current, err, m.Mount.SessionID, m.Mount.SessionAddress)
	}
	t.Logf("CEPHFS_KERNEL_RANKS rows=%+v current=%+v", rows, current)

	record := "/ctg/state/records/" + m.RecordID + ".json"
	restoreRecord := func(ctx context.Context) error {
		code, _, err := m.Exec(ctx, []string{"sh", "-c", `test ! -e /tmp/record || { cat /tmp/record > "$1" && rm /tmp/record; }`, "sh", record})
		if err == nil && code != 0 {
			err = fmt.Errorf("restore the owner record: exit %d", code)
		}
		return err
	}
	t.Cleanup(func() {
		if t.Failed() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := restoreRecord(cleanup); err != nil {
				t.Errorf("before the cleanup: %v", err)
			}
		}
	})
	harness.ExecOutput(t, ctx, m, "sh", "-c", `cp "$1" /tmp/record && printf '{"id"' > "$1"`, "sh", record)
	var unresolved *kernelclient.UnresolvedError
	if err := m.Terminate(ctx); !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || unresolved.Resources[0].Outcome != kernelclient.OutcomeInaccessible {
		t.Fatalf("Terminate with an unreadable record returned %v, want an inaccessible outcome", err)
	}
	if kept := harness.ExecOutput(t, ctx, m, "cat", record); kept != `{"id"` {
		t.Fatalf("Terminate changed the unreadable record to %q", kept)
	}
	if code, out := mountConsumerRun(t, ctx, consumer, "echo y > /data"+paths[1]+"/kept && cat /data"+paths[1]+"/kept"); code != 0 || out != "y" {
		t.Fatalf("I/O after Terminate with an unreadable record: exit %d: %s", code, out)
	}
	if err := restoreRecord(ctx); err != nil {
		t.Fatal(err)
	}
	if observed, _, err := m.Observe(ctx); err != nil || observed.MountID != m.Mount.MountID || observed.SuperblockDevice != m.Mount.SuperblockDevice {
		t.Fatalf("the mount changed: %+v, %v", observed, err)
	}
	if err := consumer.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.TerminateCephFS(t, ctx, m); err != nil {
		t.Fatal(err)
	}
	waitSessionClosed(t, ctx, fs, current.ID, time.Minute)
}

func sessionHost(t *testing.T, s cephfssession.Session) netip.Addr {
	t.Helper()
	addr, err := harness.EntityAddressHost(s.Address)
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

// testCephFSKernelMountHelperNetwork mounts the subject from its helper's
// network namespace and a bystander from the engine daemon's, interrupts the
// subject helper's endpoint through a call whose handle it then drops, and
// waits until the kernel log shows MON reconnect attempts failing without a
// route while the subject's own MON connection in that namespace leaves the
// established state. It checks that only the subject's fresh write and
// direct read stall while the bystander's I/O completes, restores the
// endpoint through the handle that the cluster retained, and checks that the
// stalled write completes and is read independently, and that the subject
// reconnects through a new MON connection in that namespace, from the
// helper's address with its global ID and MDS session.
func testCephFSKernelMountHelperNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, _, fs, volume, grant := kernelMountCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES})
	config := kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path, Timeout: 3 * time.Minute}
	bystander := startKernelMount(t, ctx, cluster, config)
	config.HelperNetwork = true
	subject := startKernelMount(t, ctx, cluster, config)

	helperAddr := harness.PublicEndpoint(t, ctx, cluster, subject.Container)
	subjectSession := sessionOfHost(t, ctx, fs, subject.Mount.Hostname)
	bystanderSession := sessionOfHost(t, ctx, fs, bystander.Mount.Hostname)
	if got := sessionHost(t, subjectSession); got != helperAddr {
		t.Fatalf("the subject's MDS session reports address %s, want its helper's endpoint %s", subjectSession.Address, helperAddr)
	}
	if got := sessionHost(t, bystanderSession); got == helperAddr {
		t.Fatalf("the bystander's MDS session reports the subject helper's address %s", subjectSession.Address)
	}
	t.Logf("CEPHFS_KERNEL_NETWORK helper=%s subject=%s bystander=%s", helperAddr, subjectSession.Address, bystanderSession.Address)

	target := startMountConsumer(t, ctx, subject)
	other := startMountConsumer(t, ctx, bystander)
	if code, out := mountConsumerRun(t, ctx, target, mountPayloadScript("baseline", "ctg-kmount-baseline")); code != 0 {
		t.Fatalf("the subject's baseline write exited %d: %s", code, out)
	}
	// The bystander works in its own directory: a file or directory whose
	// caps the subject holds would make the bystander wait for the MDS to
	// revoke them from the unreachable subject, which couples the two
	// through the MDS, not through the network.
	if code, out := mountConsumerRun(t, ctx, other, "mkdir /data/bystander && "+mountPayloadScript("bystander/baseline", "ctg-kmount-bystander")); code != 0 {
		t.Fatalf("the bystander's baseline write exited %d: %s", code, out)
	}
	code, expected := mountConsumerRun(t, ctx, target, `yes ctg-kmount-stalled | head -c 1048576 > /tmp/stalled; sha256sum /tmp/stalled | cut -d' ' -f1`)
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
	harness.StartBackground(t, ctx, target, "write", `dd if=/tmp/stalled of=/data/stalled bs=1048576 conv=fsync 2>/dev/null`)
	harness.StartBackground(t, ctx, target, "read", `dd if=/data/baseline of=/dev/null bs=1048576 iflag=direct 2>/dev/null`)
	// The kernel client notices the lost MON session after its keepalive
	// timeout and hunts for a MON. Every reconnect attempt fails with
	// ENETUNREACH (-101): it is made from the helper's namespace, which has
	// no route while the endpoint is cut. The subject's own connection in
	// that namespace leaves the established state with the hunt, and no
	// connection to the MON is established there during the cut.
	hunt := harness.WaitKernelLog(t, ctx, subject.Container, logMark, monAddr, 90*time.Second, "session lost, hunting", "error -101")
	harness.WaitMonPorts(t, ctx, subject.Container, 30*time.Second, "none during the cut", func(ports []uint16) bool { return len(ports) == 0 })
	t.Logf("CEPHFS_KERNEL_NETWORK_RECONNECT_UNDER_CUT mon_port_before=%d %q", monBefore[0], hunt)
	started := time.Now()
	if code, out := mountConsumerRun(t, ctx, other, mountPayloadScript("bystander/during", "ctg-kmount-during")+` && dd if=/data/bystander/baseline of=/dev/null bs=1048576 iflag=direct 2>/dev/null`); code != 0 {
		t.Fatalf("the bystander's I/O during the interruption exited %d: %s", code, out)
	}
	bystanderIO := time.Since(started)
	for _, job := range []string{"write", "read"} {
		if rc, done := harness.BackgroundExit(t, ctx, target, job); done {
			t.Fatalf("the subject's fresh %s ended with %s while its helper's endpoint was interrupted", job, rc)
		}
	}
	t.Logf("CEPHFS_KERNEL_NETWORK_STALLED bystander_io=%s", bystanderIO)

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
	if code, read := mountConsumerRun(t, ctx, other, `sha256sum /data/stalled | cut -d' ' -f1`); code != 0 || read != expected {
		t.Fatalf("the bystander reads %s (exit %d) of the write acknowledged after the restore, want %s", read, code, expected)
	}
	if code, out := mountConsumerRun(t, ctx, target, mountPayloadScript("after", "ctg-kmount-after")); code != 0 {
		t.Fatalf("the subject's write after the restore exited %d: %s", code, out)
	}
	after := sessionOfHost(t, ctx, fs, subject.Mount.Hostname)
	if got := sessionHost(t, after); got != helperAddr {
		t.Fatalf("after the reconnect the subject's MDS session reports %s, want its helper's endpoint %s", after.Address, helperAddr)
	}
	if !sessionOpen(t, ctx, fs, bystanderSession.ID) {
		t.Fatalf("the bystander's session %d closed", bystanderSession.ID)
	}
	// The reconnect that succeeded after the restore came from the same
	// namespace and reclaimed the client's global ID.
	resumed := harness.WaitKernelLog(t, ctx, subject.Container, logMark, monAddr, 2*time.Minute, "session lost, hunting", "session established")
	monAfter := harness.WaitMonPorts(t, ctx, subject.Container, 30*time.Second, fmt.Sprintf("one new connection, not from port %d", monBefore[0]), func(ports []uint16) bool {
		return len(ports) == 1 && ports[0] != monBefore[0]
	})
	reclaimed := harness.RequireReclaimedSession(t, ctx, cluster, subjectSession.ID, helperAddr)
	t.Logf("CEPHFS_KERNEL_NETWORK_RESUMED mon_port_after=%d %q mon=%+v", monAfter[0], resumed, reclaimed)
	t.Logf("CEPHFS_KERNEL_NETWORK_RESULT session_before=%d session_after=%d address_after=%s", subjectSession.ID, after.ID, after.Address)

	for _, c := range []testcontainers.Container{target, other} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := harness.TerminateCephFS(t, ctx, subject); err != nil {
		t.Fatal(err)
	}
	waitSessionClosed(t, ctx, fs, after.ID, time.Minute)
	if _, _, err := bystander.Observe(ctx); err != nil {
		t.Fatalf("the bystander's mount after the subject's removal: %v", err)
	}
}
