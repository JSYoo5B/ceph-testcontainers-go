package integration_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// TestRollingUpgradeAdminKeyring rotates client.admin to an aes256k key after an
// upgrade and adopts it in every container of the cluster, with an interrupted
// copy that a second call completes. The source cluster has aes keys, as one that
// began before Squid 19.2.6 does, and accepts both types. It runs in one network mode, host unless
// CEPH_TEST_NETWORK names bridge.
func TestRollingUpgradeAdminKeyring(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	mode := harness.NetworkModes(t, "host", "bridge")[0]
	t.Run(mode.Name, func(t *testing.T) { upgradeAdminKeyring(t, older, newer, mode.Host) })
}

func upgradeAdminKeyring(t *testing.T, from, to harness.PairRelease, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster := upgradeDaemons(t, ctx, from, to, host, nil, ceph.WithAuthConfig(ceph.AuthConfig{
		KeyType: ceph.CipherAES, AllowedCiphers: []ceph.CephxCipher{ceph.CipherAES, ceph.CipherAES256K}}))
	migrateServiceKeys(t, ctx, cluster)
	mons, err := cluster.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	old, err := cluster.ConnectionConfig(ctx)
	if err != nil || cephxKeyType(t, old.Keyring, "client.admin") != ceph.CipherAES {
		t.Fatal("expected an aes admin key before its rotation")
	}
	code, out, err := harness.SessionExec(ctx, mons[0], "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
	if err != nil || code != 0 {
		t.Fatal("rotate client.admin failed")
	}
	entry := []byte(out)
	if cephxKeyType(t, entry, "client.admin") != ceph.CipherAES256K {
		t.Fatal("expected aes256k admin")
	}
	images := ceph.ImageSet{Essential: to.Images.Essential, Client: to.Images.Client}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := docker.Close(); err != nil {
			t.Error("close Docker client", err)
		}
	}()
	info, err := mons[0].Inspect(ctx)
	if err != nil || info.Config == nil {
		t.Fatal("cannot inspect monitor")
	}
	owner := info.Config.Labels[clusterutil.OwnerLabel]
	if owner == "" {
		t.Fatal("missing cluster ownership label")
	}
	before, next := adminValue(t, old.Keyring), adminValue(t, entry)
	original := checkUpgradeAdmin(t, ctx, cluster, before, before)
	if err := cluster.AdoptAdminKeyring(ctx, old.Keyring, images); !errors.Is(err, ceph.ErrNativeFailure) || strings.Contains(err.Error(), before) {
		t.Fatal("expected redacted stale credential refusal")
	}
	if checkUpgradeAdmin(t, ctx, cluster, before, before) != original {
		t.Fatal("stale input replaced CLI containers")
	}
	interruptAdminCopy(t, ctx, cluster, entry, images)
	partial := checkUpgradeAdmin(t, ctx, cluster, next, before)
	checkAdminRemoved(t, ctx, docker.Client, original, "")
	if err := cluster.AdoptAdminKeyring(ctx, entry, images); err != nil {
		t.Fatal(err)
	}
	recovered := checkUpgradeAdmin(t, ctx, cluster, next, next)
	checkAdminRemoved(t, ctx, docker.Client, partial, "")
	checkNewAdminClient(t, ctx, cluster, to.Images.Client, next)
	if _, err := cluster.Ceph(ctx, "status"); err != nil {
		t.Fatal(err)
	}
	current, err := cluster.ConnectionConfig(ctx)
	if err != nil || cephxKeyType(t, current.Keyring, "client.admin") != ceph.CipherAES256K {
		t.Fatal("expected an updated admin snapshot")
	}
	harness.ExecCommand(t, ctx, mons[1], "ceph", "status")
	harness.ExecCommand(t, ctx, harness.ToolkitContainer(t, cluster), "rados", "lspools")
	osd, err := cluster.AddOSD(ctx, ceph.OSDOptions{}.WithImage(to.Images.Essential))
	if err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, osd, "ceph", "status")
	mon, err := mons[0].Replace(ctx, ceph.DaemonOptions{}.WithImage(to.Images.Essential))
	if err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, mon, "ceph", "status")
	// Interrupt a second adoption and terminate without retrying.
	code, out, err = harness.SessionExec(ctx, mon, "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
	if err != nil || code != 0 || adminValue(t, []byte(out)) == next {
		t.Fatal("second admin rotation failed")
	}
	interruptAdminCopy(t, ctx, cluster, []byte(out), images)
	checkAdminRemoved(t, ctx, docker.Client, recovered, "")
	control, err := cluster.ControlContainer(ctx)
	if err != nil {
		t.Fatal("missing replacement control")
	}
	last := [2]string{control.GetContainerID(), harness.ToolkitContainer(t, cluster).GetContainerID()}
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatal("termination after partial adoption failed")
	}
	checkAdminRemoved(t, ctx, docker.Client, last, owner)
}

func migrateServiceKeys(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	mgrs, err := cluster.Managers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgr := mgrs[0]
	for _, d := range []struct {
		name   string
		rotate func(context.Context) error
	}{{"mgr.u0", mgr.RotateKey}, {"osd.0", osds[0].RotateKey}} {
		if err := d.rotate(ctx); err != nil {
			t.Fatal(err)
		}
		out, err := cluster.Ceph(ctx, "auth", "get", d.name)
		if err != nil || cephxKeyType(t, out, d.name) != ceph.CipherAES {
			t.Fatalf("expected default aes for %s", d.name)
		}
	}
	observer := harness.ObserveCluster(cluster)
	before, err := observer.ManagerStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rotateUpgradeService(t, ctx, mgr, "mgr.u0", "/etc/ceph/mgr.keyring")
	registered, done := context.WithTimeout(ctx, time.Minute)
	defer done()
	if err := clusterutil.Poll(registered, func() (bool, error) {
		after, err := observer.ManagerStatus(registered)
		return after.Available && after.ActiveName == "u0" && before.ActiveGID != after.ActiveGID, err
	}); err != nil {
		t.Fatal("manager did not rejoin with a new gid", err)
	}
	for _, osd := range osds {
		id := strconv.Itoa(osd.ID)
		rotateUpgradeService(t, ctx, osd, "osd."+id, "/var/lib/ceph/osd/ceph-"+id+"/keyring")
		if err := observer.WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	check, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	if err := clusterutil.Poll(check, func() (bool, error) {
		health, err := observer.HealthDetails(check)
		_, found := health.Checks["AUTH_INSECURE_SERVICE_KEY_TYPE"]
		return !found, err
	}); err != nil {
		t.Fatal("legacy service keys after migration", err)
	}
}

func rotateUpgradeService(t *testing.T, ctx context.Context, ctr testcontainers.Container, name, path string) {
	t.Helper()
	code, out, err := harness.SessionExec(ctx, ctr, "sh", "-ec", `umask 077
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
ceph auth rotate --key-type=aes256k "$1" >"$tmp"
ceph-authtool "$2" --import-keyring "$tmp" >/dev/null
ceph auth get "$1"`, "sh", name, path)
	if err != nil || code != 0 {
		t.Fatalf("external rotation failed for %s", name)
	}
	if cephxKeyType(t, []byte(out), name) != ceph.CipherAES256K {
		t.Fatalf("expected aes256k for %s", name)
	}
	if err := ctr.Stop(ctx, nil); err != nil {
		t.Fatalf("stop %s failed", name)
	}
	if err := ctr.Start(ctx); err != nil {
		t.Fatalf("start %s failed", name)
	}
}

func TestRollingUpgradeServiceAdminKeyring(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster := upgradeDaemons(t, ctx, older, newer, false, nil)
	fs, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "servicefs"})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	mds := fs.MDSs()[0]
	gw, err := rgw.Start(ctx, cluster, rgw.Config{})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gw.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: gw.AccessKey, SecretKey: gw.SecretKey, Region: gw.Region, HTTP: http.DefaultClient}
	payload := []byte("service-bytes")
	client.Request(t, ctx, "PUT", "/service-data", nil, 200)
	client.Request(t, ctx, "PUT", "/service-data/object", payload, 200)
	file := func(mode string) {
		t.Helper()
		code, _, err := harness.SessionExec(ctx, harness.ToolkitContainer(t, cluster), "python3", "-c", `import cephfs,sys
fs=cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=b"servicefs")
fd=fs.open("/probe",sys.argv[1],0o600)
data=b"service-bytes"
if sys.argv[1]=="w":
    if fs.write(fd,data,0)!=len(data): raise RuntimeError("short write")
else:
    if fs.read(fd,0,100)!=data: raise RuntimeError("wrong bytes")
fs.close(fd)
fs.shutdown()`, mode)
		if err != nil || code != 0 {
			t.Fatalf("CephFS %s failed (%d)", mode, code)
		}
	}
	file("w")
	serviceKey := func() string {
		code, out, err := harness.SessionExec(ctx, mds, "cat", "/etc/ceph/mds.keyring")
		if err != nil || code != 0 || out == "" {
			t.Fatal("missing MDS credentials")
		}
		return out
	}
	original := serviceKey()
	targets := []struct {
		name string
		ctr  testcontainers.Container
	}{{"mds." + mds.DaemonName, mds.Container}, {"rgw." + gw.DaemonName, gw.Container}}
	status := func(ctr testcontainers.Container, want bool) {
		t.Helper()
		code, diagnostic, err := harness.SessionExec(ctx, ctr, "ceph", "--connect-timeout", "5", "status")
		if !want && code != 13 && !strings.Contains(strings.ToLower(diagnostic), "permission denied") && !strings.Contains(diagnostic, "EACCES") {
			t.Fatalf("expected stale credential refusal, exit %d", code)
		}
		if err != nil || (code == 0) != want {
			t.Fatalf("service admin status exit %d, want success %v", code, want)
		}
	}
	for _, target := range targets {
		status(target.ctr, true)
	}
	mons, err := cluster.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	code, out, err := harness.SessionExec(ctx, mons[0], "ceph", "auth", "rotate", "--key-type=aes256k", "client.admin")
	if err != nil || code != 0 {
		t.Fatal("admin rotation failed")
	}
	if err := cluster.AdoptAdminKeyring(ctx, []byte(out), ceph.ImageSet{Essential: newer.Images.Essential, Client: newer.Images.Client}); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		status(target.ctr, false)
		if err := cluster.RefreshServiceAdminKeyring(ctx, target.name); err != nil {
			t.Fatal(err)
		}
		status(target.ctr, true)
		if err := target.ctr.Stop(ctx, nil); err != nil {
			t.Fatal("service stop failed")
		}
		if err := cluster.RefreshServiceAdminKeyring(ctx, target.name); err == nil {
			t.Fatal("refreshed stopped service")
		}
		if err := target.ctr.Start(ctx); err != nil {
			t.Fatal("service restart failed")
		}
		status(target.ctr, true)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if original != serviceKey() {
		t.Fatal("MDS credentials changed")
	}
	if _, err := gw.Admin(ctx, "user", "list"); err != nil {
		t.Fatal("gateway administration failed")
	}
	file("r")
	endpoint, err = gw.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client.Endpoint = endpoint
	if !bytes.Equal(client.Request(t, ctx, "GET", "/service-data/object", nil, 200), payload) {
		t.Fatal("S3 data changed")
	}
}
