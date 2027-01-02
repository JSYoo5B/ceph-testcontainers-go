package integration_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// serviceIO writes one file, one RBD range and one RADOS object for the last of
// the tags, and then reads those of every tag back through the same new
// clients. Arguments: filesystem, RADOS pool, tags. The range of a tag follows
// from its position.
const serviceIO = `import cephfs, hashlib, rados, rbd, sys
filesystem, pool, tags = sys.argv[1], sys.argv[2], sys.argv[3:]
SIZE, STRIDE = 16 << 10, 1 << 20
def payload(kind, tag):
    return hashlib.sha256((kind + "/" + tag).encode()).digest() * (SIZE // 32)
def same(kind, tag, data):
    if data != payload(kind, tag):
        raise RuntimeError("wrong bytes of %s %s: %d bytes" % (kind, tag, len(data)))
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=filesystem.encode())
try:
    fd = fs.open("/" + tags[-1], "w", 0o600)
    if fs.write(fd, payload("file", tags[-1]), 0) != SIZE:
        raise RuntimeError("short write")
    fs.fsync(fd, 0)
    fs.close(fd)
    for tag in tags:
        fd = fs.open("/" + tag, "r", 0o600)
        same("file", tag, fs.read(fd, 0, SIZE + 1))
        fs.close(fd)
finally:
    fs.shutdown()
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_mon_op_timeout": "30", "rados_osd_op_timeout": "60"}) as cluster:
    with cluster.open_ioctx(pool) as io:
        io.write_full("service-" + tags[-1], payload("object", tags[-1]))
        for tag in tags:
            same("object", tag, io.read("service-" + tag, SIZE + 1))
    with cluster.open_ioctx("rbd") as io, rbd.Image(io, "upgrade") as image:
        if image.write(payload("range", tags[-1]), (len(tags) - 1) * STRIDE) != SIZE:
            raise RuntimeError("short RBD write")
        image.flush()
        for i, tag in enumerate(tags):
            same("range", tag, image.read(i * STRIDE, SIZE))`

// upgradeServices are the services of a cluster under upgrade and what their
// clients have written.
type upgradeServices struct {
	*pairUpgrade
	fs      *cephfs.Filesystem
	gateway *rgw.Gateway
	s3      harness.S3HTTPClient
	// newer is a client of the destination release. The cluster's own toolkit
	// keeps the source release.
	newer testcontainers.Container
	tags  []string
	keys  []string
}

func upgradeWithServices(t *testing.T, from, to harness.PairRelease) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	u := startUpgradeCluster(t, ctx, from, to, false, nil,
		ceph.WithImageOptions(ceph.ImageOptions{}.WithCephFSImage(from.Images.CephFS).WithRGWImage(from.Images.RGW)))
	defer u.logReceipt(t, false)
	s := startUpgradeServices(t, ctx, u)
	u.step(t, ctx, "services-started", u.layout([2]int{3, 0}, [2]int{1, 0}, [2]int{3, 0}))

	u.upgrade(t, ctx)

	moved := func(step string) {
		t.Helper()
		u.step(t, ctx, step, u.layout([2]int{0, 3}, [2]int{0, 1}, [2]int{0, 3}))
	}
	s.moveMDS(t, ctx)
	moved("mds-moved")
	s.moveGateway(t, ctx)
	moved("rgw-moved")
}

// startUpgradeServices starts one active MDS, one gateway and one RBD image on
// the source release, and uses them after every later step of u.
func startUpgradeServices(t *testing.T, ctx context.Context, u *pairUpgrade) *upgradeServices {
	t.Helper()
	s := &upgradeServices{pairUpgrade: u}
	var err error
	if s.fs, err = cephfs.Start(ctx, u.cluster, cephfs.Config{Name: "upgradefs"}); err != nil {
		t.Fatal(err)
	}
	if err := s.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if s.gateway, err = rgw.Start(ctx, u.cluster, rgw.Config{}); err != nil {
		t.Fatal(err)
	}
	s.s3 = harness.S3HTTPClient{AccessKey: s.gateway.AccessKey, SecretKey: s.gateway.SecretKey, Region: s.gateway.Region, HTTP: &http.Client{Timeout: time.Minute}}
	s.useGateway(t, ctx)
	s.s3.Request(t, ctx, http.MethodPut, "/upgrade", nil, http.StatusOK)
	if _, err := u.cluster.CreatePool(ctx, ceph.PoolConfig{Name: "rbd", Application: "rbd"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(u.cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, u.cluster, "rbd"); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, u.client, "rbd", "create", "--size", "64M", "rbd/upgrade")

	s.newer, err = testcontainers.Run(ctx, u.to.Images.Client, u.cluster.WithClient(), ceph.WithIdleEntrypoint())
	harness.TerminateOnCleanup(t, "the client of the destination release", s.newer)
	if err != nil {
		t.Fatal(err)
	}
	for client, want := range map[testcontainers.Container]string{u.client: u.from.Release, s.newer: u.to.Release} {
		if release := harness.NativeBinaryRelease(t, ctx, client, "rbd"); release != want {
			t.Fatalf("a client has Ceph %s, want %s", release, want)
		}
	}
	u.services = map[string]string{"mds": u.from.Release, "rgw": u.from.Release}
	u.workload = s.use
	return s
}

func (s *upgradeServices) useGateway(t *testing.T, ctx context.Context) {
	t.Helper()
	endpoint, err := s.gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.s3.Endpoint = endpoint
}

// use asks the MDS and the gateway for their release, then writes through each
// service and reads back everything that was written before.
func (s *upgradeServices) use(t *testing.T, ctx context.Context, step string) {
	t.Helper()
	daemons := s.fs.MDSs()
	if len(daemons) != 1 {
		t.Fatalf("%s: %d MDSs, want one", step, len(daemons))
	}
	if release, err := daemons[0].Version(ctx); err != nil || release != s.services["mds"] {
		t.Fatalf("%s: mds.%s runs %q, want %s: %v", step, daemons[0].DaemonName, release, s.services["mds"], err)
	}
	// The binary of the running process, not the one on the image's path.
	if release := harness.NativeBinaryRelease(t, ctx, s.gateway.Container, "/proc/1/exe"); release != s.services["rgw"] {
		t.Fatalf("%s: the gateway runs %s, want %s", step, release, s.services["rgw"])
	}
	for _, client := range []struct {
		release string
		ctr     testcontainers.Container
	}{{s.from.Release, s.client}, {s.to.Release, s.newer}} {
		s.tags = append(s.tags, step+"-"+client.release)
		harness.ExecCommand(t, ctx, client.ctr, append([]string{"python3", "-c", serviceIO, s.fs.FilesystemName, upgradePool}, s.tags...)...)
	}
	s.keys = append(s.keys, "/upgrade/"+step)
	s.s3.Request(t, ctx, http.MethodPut, "/upgrade/"+step, servicePayload("/upgrade/"+step), http.StatusOK)
	for _, key := range s.keys {
		if got := s.s3.Request(t, ctx, http.MethodGet, key, nil, http.StatusOK); !bytes.Equal(got, servicePayload(key)) {
			t.Fatalf("%s: %s has %d other bytes", step, key, len(got))
		}
	}
	t.Logf("UPGRADE_SERVICES %s: mds %s, rgw %s, clients %s and %s read %d files, RBD ranges and RADOS objects, S3 read %d objects",
		step, s.services["mds"], s.services["rgw"], s.from.Release, s.to.Release, len(s.tags), len(s.keys))
}

func servicePayload(key string) []byte { return bytes.Repeat([]byte(key), 1024) }

// moveMDS replaces the only MDS with one of the destination release, which
// takes its rank.
func (s *upgradeServices) moveMDS(t *testing.T, ctx context.Context) {
	t.Helper()
	old := s.fs.MDSs()[0]
	status, err := s.fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 || status.Active[0].Name != old.DaemonName {
		t.Fatalf("mds.%s is not the one active MDS: %+v, %v", old.DaemonName, status, err)
	}
	timeout := 10 * time.Second
	if err := old.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	// Without a standby the MONs keep the stopped daemon in its rank. An MDS that
	// gets SIGTERM can respawn under another GID, so its name selects it.
	harness.MustCeph(t, ctx, s.cluster, "mds", "fail", old.DaemonName)
	replacement, err := old.StartReplacement(ctx, cephfs.MDSOptions{}.WithImage(s.to.Images.CephFS))
	if err != nil {
		t.Fatal("replace the MDS:", err)
	}
	if err := old.RemoveStopped(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = s.fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 || status.Active[0].Name != replacement.DaemonName || status.Active[0].Rank != 0 {
		t.Fatalf("mds.%s is not the one active MDS: %+v, %v", replacement.DaemonName, status, err)
	}
	s.services["mds"] = s.to.Release
}

// moveGateway removes the gateway and starts one of the destination release
// with the same user.
func (s *upgradeServices) moveGateway(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := s.gateway.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	var err error
	// rgw.Start takes the cluster's image, the source release, unless a
	// customizer changes it.
	s.gateway, err = rgw.Start(ctx, s.cluster, rgw.Config{SkipUserCreation: true}, testcontainers.WithImage(s.to.Images.RGW))
	if err != nil {
		t.Fatal("start the new gateway:", err)
	}
	s.useGateway(t, ctx)
	s.services["rgw"] = s.to.Release
}
