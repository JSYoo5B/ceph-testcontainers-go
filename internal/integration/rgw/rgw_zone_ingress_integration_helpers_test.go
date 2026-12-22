//go:build all || integration

package rgw_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const (
	ingressBucket  = "tc-regional"
	ingressKey     = "regional-object"
	ingressOneWay  = 20 * time.Millisecond
	ingressTimeout = 3 * time.Second
)

// ingressGateway binds a zone and public bridge address to the RADOS
// client that names transactions for this gateway.
type ingressGateway struct {
	Name, Zone string
	Container  string
	Endpoint   string
	Addr       netip.AddrPort
	Instance   string
}

// ingressAttempt is one GET of the consumer's routing policy: where it was
// sent, what came back and which gateway issued the response.
type ingressAttempt struct {
	Endpoint  string
	Status    int
	CurlExit  int
	Elapsed   time.Duration
	RequestID string
	Served    string
	SHA256    string
}

// ingressPolicy is the consumer's regional entry point, owned by the test as
// the consumer, not by the fixture: try the client's own zone's gateway
// first, each attempt bounded by a timeout, and fall back to the next one in
// order on a timeout or a non-200 answer.
type ingressPolicy struct {
	Client    testcontainers.Container
	Order     []ingressGateway
	Timeout   time.Duration
	Signer    harness.S3HTTPClient
	Instances map[string]string
}

func (a ingressAttempt) succeeded() bool {
	return a.CurlExit == 0 && a.Status == http.StatusOK
}

type ingressRTTs struct {
	local, selected, unselected harness.ZoneRTT
}

func (r ingressRTTs) check(base ingressRTTs, added time.Duration) error {
	if err := harness.CheckZoneControl(base.local, r.local); err != nil {
		return fmt.Errorf("same-zone path: %w", err)
	}
	if err := harness.CheckZoneControl(base.unselected, r.unselected); err != nil {
		return fmt.Errorf("unselected cross-zone path: %w", err)
	}
	if added == 0 {
		return harness.CheckZoneControl(base.selected, r.selected)
	}
	return harness.CheckZoneShaped(base.selected, r.selected, added)
}

// testRGWZoneIngress answers whether an application in zone a, whose
// routing policy prefers its zone's gateway, reaches the same object through
// zone b's gateway when the local path fails, within one regional cluster and
// one RGW zone. Gateways in zones a and b serve the same storage. The serving
// gateway is identified by a setup transaction and checked against its
// control watcher before and after the faults.
func testRGWZoneIngress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	helper := harness.NetemImage(t)
	cluster := harness.NewRegionalCluster(t, harness.RGWRun,
		ceph.WithZoneConfig(harness.RegionalZoneConfig(t)),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(
			ceph.OSDConfig{Zone: "a", Host: "zone-a-host-0"},
			ceph.OSDConfig{Zone: "b", Host: "zone-b-host-0"},
		).WithPoolDefaults(2, 1)),
		rgw.WithGateways(rgw.Config{Name: "zone-a"}))
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("release %s, images %+v", facts.CephVersion, facts.Images)
	gateways, err := rgw.Gateways(ctx, cluster)
	if err != nil || len(gateways) != 1 {
		t.Fatalf("gateways %v %v", gateways, err)
	}
	gwA := gateways[0]
	gwB, err := rgw.Start(ctx, cluster, rgw.Config{Name: "zone-b", SkipUserCreation: true}, cluster.WithZone("b"))
	if err != nil {
		t.Fatal(err)
	}
	clientA := harness.RegionalClient(t, ctx, cluster, "a")
	clientB := harness.RegionalClient(t, ctx, cluster, "b")
	layout, err := cluster.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientAMember, _ := harness.ZoneMemberByContainer(t, layout, clientA.GetContainerID())
	var all []ingressGateway
	for _, gw := range []*rgw.Gateway{gwA, gwB} {
		member, zone := harness.ZoneMemberByContainer(t, layout, gw.GetContainerID())
		endpoint, err := gw.DaemonEndpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		addr, err := netip.ParseAddrPort(u.Host)
		if err != nil || addr.Addr() != member.PublicAddress {
			t.Fatalf("gateway %s endpoint %s is not its member address %v: %v", gw.DaemonName, endpoint, member.PublicAddress, err)
		}
		all = append(all, ingressGateway{Name: gw.DaemonName, Zone: zone, Container: gw.GetContainerID(), Endpoint: endpoint, Addr: addr})
	}
	if all[0].Zone != "a" || all[1].Zone != "b" {
		t.Fatalf("gateways are in zones %s and %s, want a and b", all[0].Zone, all[1].Zone)
	}
	fsid, err := cluster.Ceph(ctx, "fsid")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("cluster %s; gateway %s in zone a at %s, gateway %s in zone b at %s; client %s in zone a",
		strings.TrimSpace(string(fsid)), all[0].Name, all[0].Endpoint, all[1].Name, all[1].Endpoint, clientAMember.Name)

	// Setup control: one object written once, read through both gateways.
	host, err := gwA.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	signer := harness.S3HTTPClient{Endpoint: host, AccessKey: gwA.AccessKey, SecretKey: gwA.SecretKey, Region: gwA.Region, HTTP: &http.Client{Timeout: 30 * time.Second}}
	payload := []byte(strings.Repeat("regional S3 object through either zone\n", 4096))
	want := harness.S3Hash(payload)
	signer.Request(t, ctx, http.MethodPut, "/"+ingressBucket, nil, http.StatusOK)
	signer.Request(t, ctx, http.MethodPut, "/"+ingressBucket+"/"+ingressKey, payload, http.StatusOK)
	instances := map[string]string{}
	for i := range all {
		attempt := ingressGet(t, ctx, clientA, signer, all[i], 30*time.Second, nil)
		if !attempt.succeeded() || attempt.SHA256 != want {
			t.Fatalf("setup GET through %s: %+v, want 200 and sha256 %s", all[i].Name, attempt, want)
		}
		all[i].Instance = ingressInstance(attempt.RequestID)
		if previous, found := instances[all[i].Instance]; found {
			t.Fatalf("gateways %s and %s issue the same instance %s", previous, all[i].Name, all[i].Instance)
		}
		instances[all[i].Instance] = all[i].Name
		t.Logf("setup GET through %s: 200, sha256 %s, request ID %s (instance %s)", all[i].Name, attempt.SHA256, attempt.RequestID, all[i].Instance)
	}
	ingressWatchers(t, ctx, cluster, all)
	fromA := ingressPolicy{Client: clientA, Order: []ingressGateway{all[0], all[1]}, Timeout: ingressTimeout, Signer: signer, Instances: instances}
	fromB := ingressPolicy{Client: clientB, Order: []ingressGateway{all[1], all[0]}, Timeout: ingressTimeout, Signer: signer, Instances: instances}
	probe := harness.NewZoneProbe(t, ctx, clientAMember.Name, clientA.GetContainerID())
	clientBMember, _ := harness.ZoneMemberByContainer(t, layout, clientB.GetContainerID())
	reverse := harness.NewZoneProbe(t, ctx, clientBMember.Name, clientB.GetContainerID())
	rtt := func(phase string) ingressRTTs {
		t.Helper()
		local, err := probe.ConnectRTT(ctx, all[0].Addr, 20, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		remote, err := probe.ConnectRTT(ctx, all[1].Addr, 20, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// Client-b to gateway-a crosses both zone routers; neither direction
		// targets client-a or gateway-b, the peers selected by the filters.
		unselected, err := reverse.ConnectRTT(ctx, all[0].Addr, 20, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("RTT %s local a→a %s, selected a→b %s, unselected b→a %s", phase, local, remote, unselected)
		return ingressRTTs{local: local, selected: remote, unselected: unselected}
	}
	expect := func(what string, attempts []ingressAttempt, served []string) {
		t.Helper()
		var got []string
		for i, attempt := range attempts {
			t.Logf("%s attempt %d: %s status %d curl exit %d in %v, request ID %q served by %q, sha256 %s",
				what, i, attempt.Endpoint, attempt.Status, attempt.CurlExit, attempt.Elapsed.Round(time.Millisecond), attempt.RequestID, attempt.Served, attempt.SHA256)
			got = append(got, attempt.Served)
		}
		if strings.Join(got, ",") != strings.Join(served, ",") {
			t.Fatalf("%s: attempts served by %q, want %q", what, got, served)
		}
		if last := attempts[len(attempts)-1]; !last.succeeded() || last.SHA256 != want {
			t.Fatalf("%s: the final attempt returned %d with sha256 %s, want 200 and %s", what, last.Status, last.SHA256, want)
		}
	}

	// Baseline: each zone's client is served by its own zone's gateway.
	baseline := rtt("baseline")
	expect("baseline from zone a", fromA.get(t, ctx), []string{all[0].Name})
	expect("baseline from zone b", fromB.get(t, ctx), []string{all[1].Name})

	// The cross-zone path between client-a and the zone b gateway is
	// delayed; the local path stays healthy and keeps serving.
	var delays []*fault.NetworkProfileLease
	for zone, peer := range map[string]netip.Addr{"a": all[1].Addr.Addr(), "b": clientAMember.PublicAddress} {
		lease, err := fault.ApplyZoneProfile(ctx, cluster, zone, fault.NetworkProfile{HelperImage: helper, Plane: ceph.PublicNetworkPlane, Delay: ingressOneWay, Peer: peer})
		if lease != nil {
			delays = append(delays, lease)
			t.Cleanup(func() {
				if err := lease.Restore(context.Background()); err != nil {
					t.Errorf("restore the zone %s delay: %v", zone, err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := rtt("delayed").check(baseline, 2*ingressOneWay); err != nil {
		t.Fatalf("ingress RTT during peer shaping: %v", err)
	}
	expect("delayed remote path, from zone a", fromA.get(t, ctx), []string{all[0].Name})
	direct := ingressGet(t, ctx, clientA, signer, all[1], 30*time.Second, instances)
	t.Logf("direct GET to the remote %s under the delay: status %d in %v, served by %s", all[1].Name, direct.Status, direct.Elapsed.Round(time.Millisecond), direct.Served)
	if !direct.succeeded() || direct.Served != all[1].Name || direct.SHA256 != want {
		t.Fatalf("the direct remote GET: %+v", direct)
	}

	// The local gateway path is cut; the remote gateway and the storage
	// stay healthy, and the policy falls back within its bound.
	cut, err := fault.ApplyNetworkProfile(ctx, cluster, clientA, fault.NetworkProfile{HelperImage: helper, Plane: ceph.PublicNetworkPlane, Loss: 100, Peer: all[0].Addr.Addr(), PeerPort: all[0].Addr.Port()})
	if cut != nil {
		t.Cleanup(func() {
			if err := cut.Restore(context.Background()); err != nil {
				t.Errorf("restore the local path: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	fallback := fromA.get(t, ctx)
	elapsed := time.Since(start)
	expect("local path cut, from zone a", fallback, []string{"", all[1].Name})
	if fallback[0].CurlExit != 28 {
		t.Fatalf("the local attempt ended with curl exit %d, want the timeout 28", fallback[0].CurlExit)
	}
	if bound := ingressTimeout + 15*time.Second; elapsed > bound {
		t.Fatalf("the fallback took %v, more than %v", elapsed, bound)
	}
	t.Logf("fallback within %v: the local attempt timed out after %v, %s served the object", elapsed.Round(time.Millisecond), fallback[0].Elapsed.Round(time.Millisecond), fallback[1].Served)
	viaB := ingressGet(t, ctx, clientB, signer, all[0], 30*time.Second, instances)
	if !viaB.succeeded() || viaB.Served != all[0].Name || viaB.SHA256 != want {
		t.Fatalf("the zone a gateway did not serve zone b during the local cut: %+v", viaB)
	}
	t.Logf("the zone a gateway itself stayed healthy: served client-b in %v", viaB.Elapsed.Round(time.Millisecond))

	// Restoration: failback to the local gateway.
	if err := cut.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	expect("local path restored, from zone a", fromA.get(t, ctx), []string{all[0].Name})
	for i := len(delays) - 1; i >= 0; i-- {
		if err := delays[i].Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := rtt("restored").check(baseline, 0); err != nil {
		t.Fatalf("ingress RTT after restoration: %v", err)
	}
	ingressWatchers(t, ctx, cluster, all)
}

// get runs the policy once: each gateway in order until one answers 200.
func (p ingressPolicy) get(t *testing.T, ctx context.Context) []ingressAttempt {
	t.Helper()
	var attempts []ingressAttempt
	for _, gw := range p.Order {
		attempt := ingressGet(t, ctx, p.Client, p.Signer, gw, p.Timeout, p.Instances)
		attempts = append(attempts, attempt)
		if attempt.succeeded() {
			break
		}
	}
	return attempts
}

// ingressGet sends one signed GET of the object from client to gw with curl,
// bounded by timeout, and reads the status, the transaction ID and the bytes'
// digest. instances maps a transaction ID's instance to its gateway.
func ingressGet(t *testing.T, ctx context.Context, client testcontainers.Container, signer harness.S3HTTPClient, gw ingressGateway, timeout time.Duration, instances map[string]string) ingressAttempt {
	t.Helper()
	target := gw.Endpoint + "/" + ingressBucket + "/" + ingressKey
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	signer.Sign(req, nil, time.Now().UTC())
	script := `rm -f /tmp/ingress.body /tmp/ingress.head
code=$(curl -s -o /tmp/ingress.body -D /tmp/ingress.head -w '%{http_code}' --max-time "$1" -H "X-Amz-Date: $2" -H "X-Amz-Content-Sha256: $3" -H "Authorization: $4" "$5")
exit=$?
id=$(tr -d '\r' < /tmp/ingress.head 2>/dev/null | awk -F': ' 'tolower($1) == "x-amz-request-id" {print $2}')
sum=$(sha256sum /tmp/ingress.body 2>/dev/null | cut -d' ' -f1)
printf '{"code":"%s","exit":%d,"id":"%s","sha":"%s"}\n' "$code" "$exit" "$id" "$sum"`
	args := []string{"sh", "-c", script, "ingress", strconv.FormatFloat(timeout.Seconds(), 'f', 3, 64),
		req.Header.Get("X-Amz-Date"), req.Header.Get("X-Amz-Content-Sha256"), req.Header.Get("Authorization"), target}
	execCtx, cancel := context.WithTimeout(ctx, timeout+time.Minute)
	defer cancel()
	start := time.Now()
	code, r, err := client.Exec(execCtx, args, tcexec.Multiplexed())
	elapsed := time.Since(start)
	if err != nil || code != 0 {
		t.Fatalf("GET through %s: exit %d %v", gw.Name, code, err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Code string `json:"code"`
		Exit int    `json:"exit"`
		ID   string `json:"id"`
		SHA  string `json:"sha"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(out))), &result); err != nil {
		t.Fatalf("GET through %s printed %q: %v", gw.Name, out, err)
	}
	status, _ := strconv.Atoi(result.Code)
	attempt := ingressAttempt{Endpoint: gw.Endpoint, Status: status, CurlExit: result.Exit, Elapsed: elapsed, RequestID: result.ID}
	if status == http.StatusOK {
		attempt.SHA256 = result.SHA
	}
	if result.ID != "" && instances != nil {
		served, found := instances[ingressInstance(result.ID)]
		if !found {
			t.Fatalf("request ID %s through %s names no known gateway instance %v", result.ID, gw.Name, instances)
		}
		attempt.Served = served
	}
	return attempt
}

// ingressInstance returns the instance field of tx<counter>-<time>-<instance>-<zone>.
// It identifies the RADOS client that names transactions in the gateway
// process that issued the ID. Before Squid, a different client registers
// the gateway in the service map.
func ingressInstance(id string) string {
	parts := strings.Split(id, "-")
	if len(parts) < 4 {
		return ""
	}
	return parts[2]
}

// ingressWatcherInstance returns the transaction instance of the one gateway
// process at addr, from the watchers of the zone's control object.
func ingressWatcherInstance(watchers []ceph.ObjectWatcher, addr netip.Addr, decimal bool) (string, error) {
	var found []uint64
	for _, w := range watchers {
		endpoint, _, _ := strings.Cut(w.Address, "/")
		if a, err := netip.ParseAddrPort(endpoint); err == nil && a.Addr() == addr {
			found = append(found, w.ClientID)
		}
	}
	if len(found) != 1 {
		return "", fmt.Errorf("%d control watchers at %s, want 1", len(found), addr)
	}
	base := 16
	if decimal {
		base = 10
	}
	return strconv.FormatUint(found[0], base), nil
}

// Before Squid the service map uses a different RADOS client. The client
// watching notify.0 names transactions on every release.
func ingressWatchers(t *testing.T, ctx context.Context, cluster *ceph.Container, gateways []ingressGateway) {
	t.Helper()
	decimal := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWDecimalTransactionID)
	watchers, err := harness.ObserveCluster(cluster).ObjectWatchers(ctx, "default.rgw.control", "", "notify.0")
	if err != nil {
		t.Fatal(err)
	}
	for _, gw := range gateways {
		id, err := ingressWatcherInstance(watchers, gw.Addr.Addr(), decimal)
		if err != nil {
			t.Fatalf("%s: %v (watchers %v)", gw.Name, err, watchers)
		}
		t.Logf("gateway %s (container %.12s): transaction instance %s, control watcher %s", gw.Name, gw.Container, gw.Instance, id)
		if id != gw.Instance {
			t.Fatalf("gateway %s at %s issued instance %s, want %s", gw.Name, gw.Addr, gw.Instance, id)
		}
	}
}
