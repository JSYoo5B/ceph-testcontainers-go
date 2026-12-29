package integration_test

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

func testRegionalInitialServices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	zones := harness.RegionalZoneConfig(t).WithMDSZones(ceph.DaemonZone{Name: "a", Zone: "b"}, ceph.DaemonZone{Name: "tc-cephfs-1", Zone: "a"}).WithGatewayZones(ceph.DaemonZone{Name: "remote", Zone: "b"})
	c := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(zones), regionalServiceOSD(), cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1, StandbyReplay: true}), rgw.WithGateways(rgw.Config{}, rgw.Config{Name: "remote", SkipUserCreation: true}))
	fs := cephfs.Filesystems(c)[0]
	gateways, err := rgw.Gateways(ctx, c)
	if err != nil || len(gateways) != 2 {
		t.Fatalf("gateways: %v %v", gateways, err)
	}
	client := harness.RegionalClient(t, ctx, c, "a")
	check := func(phase string) {
		layout, err := c.Zones(ctx)
		if err != nil || len(layout.Unzoned) != 0 {
			t.Fatalf("layout: %v %v", layout, err)
		}
		status, err := fs.MDSStatus(ctx)
		if err != nil || len(status.Active) != 1 || len(status.StandbyReplay) != 1 {
			t.Fatalf("MDS: %+v %v", status, err)
		}
		names := []string{status.Active[0].Name, status.StandbyReplay[0].Name}
		slices.Sort(names)
		if !slices.Equal(names, []string{"a", "tc-cephfs-1"}) {
			t.Fatal(names)
		}
		mdsZones := map[string]string{"a": "b", "tc-cephfs-1": "a"}
		for _, d := range fs.MDSs() {
			verifyServiceRoute(t, ctx, layout, "mds."+d.DaemonName, d.Container, mdsZones[d.DaemonName])
		}
		for i, g := range gateways {
			if g.DaemonName != []string{"default", "remote"}[i] {
				t.Fatalf("unexpected gateway %s", g.DaemonName)
			}
			zone := []string{"a", "b"}[i]
			ep := verifyServiceRoute(t, ctx, layout, []string{"rgw", "rgw:remote"}[i], g.Container, zone)
			addr, err := g.DaemonEndpoint(ctx)
			if err != nil || addr != "http://"+ep.PublicAddress.String()+":7480" {
				t.Fatalf("gateway %s endpoint %s: %v", g.DaemonName, addr, err)
			}
			code, evidence, err := harness.SessionExec(ctx, g.Container, "sh", "-c", regionalGatewayProcess, "sh", "/proc/1")
			t.Logf("%s gateway %s zone=%s container=%.12s PID 1 %q", phase, g.DaemonName, zone, ep.ContainerID, evidence)
			if err != nil || code != 0 {
				t.Fatalf("cannot verify gateway %s PID 1 as radosgw (exit %d): %v", g.DaemonName, code, err)
			}
		}
	}
	check("before pause")
	s3 := func(i int) harness.S3HTTPClient {
		addr, err := gateways[i].S3Endpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return harness.S3HTTPClient{Endpoint: addr, AccessKey: gateways[0].AccessKey, SecretKey: gateways[0].SecretKey, Region: gateways[0].Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
	}
	local, remote := s3(0), s3(1)
	local.Request(t, ctx, "PUT", "/regional-test", nil, 200)
	const path = "/regional-test/object"
	remote.Request(t, ctx, "PUT", path, []byte("before"), 200)
	regionalFile(t, ctx, client, "", "before")
	lease, err := fault.PauseZone(ctx, c, "b")
	if lease != nil {
		defer func() {
			if err := lease.Restore(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	if err != nil {
		t.Fatal(err)
	}
	state, err := gateways[1].State(ctx)
	if err != nil || !state.Paused {
		t.Fatalf("remote gateway: %+v %v", state, err)
	}
	probeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(probeCtx, "GET", remote.Endpoint+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	remote.Sign(req, nil, time.Now().UTC())
	if response, err := remote.HTTP.Do(req); err == nil {
		_ = response.Body.Close()
		t.Fatalf("paused gateway replied with %s", response.Status)
	} else if probeCtx.Err() != context.DeadlineExceeded {
		t.Fatalf("expected timeout from paused gateway: %v", err)
	}
	if got := local.Request(t, ctx, "GET", path, nil, 200); string(got) != "before" {
		t.Fatal(string(got))
	}
	local.Request(t, ctx, "PUT", path, []byte("during"), 200)
	regionalFile(t, ctx, client, "before", "during")
	status, err := fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 || status.Active[0].Name != "tc-cephfs-1" {
		t.Fatalf("surviving MDS: %+v %v", status, err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	check("after restore")
	if got := remote.Request(t, ctx, "GET", path, nil, 200); string(got) != "during" {
		t.Fatal(string(got))
	}
	regionalFile(t, ctx, client, "during", "after")
}

// A task can change its comm. Compare the running executable by device and
// inode with the radosgw that rgw.sh resolves on PATH. Never dump the argv.
const regionalGatewayProcess = `
comm=$(cat "$1/comm" 2>/dev/null) || comm=
exe=$(readlink "$1/exe" 2>/dev/null) || exe=
rgw=$(command -v radosgw) || rgw=
printf 'comm=%s exe=%s radosgw=%s' "$comm" "$exe" "$rgw"
[ -n "$comm" ] && [ -n "$exe" ] && [ -n "$rgw" ] && [ "$1/exe" -ef "$rgw" ]
`

func regionalServiceOSD() ceph.Option {
	return ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "a", Host: "host-a"}).WithPoolDefaults(1, 1))
}

func regionalFile(t *testing.T, ctx context.Context, client testcontainers.Container, before, after string) {
	t.Helper()
	harness.ExecOutput(t, ctx, client, "python3", "-c", `import cephfs, os, sys
fs=cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf')
fs.mount()
try:
    if sys.argv[1]:
        fd=fs.open('/regional', os.O_RDONLY)
        assert fs.read(fd,0,100)==sys.argv[1].encode()
        fs.close(fd)
    fd=fs.open('/regional', os.O_CREAT|os.O_WRONLY|os.O_TRUNC, 0o600)
    assert fs.write(fd,sys.argv[2].encode(),0)==len(sys.argv[2])
    fs.close(fd)
finally:
    fs.shutdown()`, before, after)
}

func verifyServiceRoute(t *testing.T, ctx context.Context, l ceph.ZoneLayout, name string, ctr testcontainers.Container, want string) ceph.ZoneEndpoint {
	t.Helper()
	ep, z := harness.ZoneMember(t, l, name)
	if z != want || ep.ContainerID != ctr.GetContainerID() {
		t.Fatalf("%s zone=%s endpoint=%v, want %s", name, z, ep, want)
	}
	peer := "rgw"
	if z == "a" {
		peer = "rgw:remote"
	}
	dest, _ := harness.ZoneMember(t, l, peer)
	probe := harness.NewZoneProbe(t, ctx, name, ep.ContainerID)
	got, err := probe.RouteGet(ctx, dest.PublicAddress)
	for _, zone := range l.Zones {
		if z == zone.Name && (err != nil || got.Via != zone.Router.PublicAddress || got.Src != ep.PublicAddress) {
			t.Fatalf("%s route %+v via %s: %v", name, got, zone.Router.PublicAddress, err)
		}
	}
	return ep
}

func testRegionalPartialServices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	image, base := harness.IntegrationImages(t)
	zones := harness.RegionalZoneConfig(t).WithMDSZones(ceph.DaemonZone{Name: "a", Zone: "b"}).WithGatewayZones(ceph.DaemonZone{Name: "broken", Zone: "b"})
	c, err := ceph.Run(ctx, image, append(base, ceph.WithZoneConfig(zones), regionalServiceOSD(), cephfs.WithFilesystems(), rgw.WithGateways(rgw.Config{}, rgw.Config{Name: "broken", Zone: "missing-zone"}))...)
	if c == nil {
		t.Fatal(err)
	}
	testcontainers.CleanupContainer(t, c)
	if err == nil || len(cephfs.Filesystems(c)) != 1 {
		t.Fatalf("expected partial gateway startup: %v", err)
	}
	gateways, err := rgw.Gateways(ctx, c)
	if err != nil || len(gateways) != 2 {
		t.Fatalf("gateway attempts %v: %v", gateways, err)
	}
	l, err := c.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkRegionalTeardown(t, ctx, &regionalTopology{cluster: c, layout: l, clientA: harness.RegionalClient(t, ctx, c, "a"), clientB: harness.RegionalClient(t, ctx, c, "b")})
}
