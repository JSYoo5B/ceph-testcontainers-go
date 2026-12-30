package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func testRGWThreeZoneTopology(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	essentialImage, options := harness.IntegrationImages(t)
	options = append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	clusters := make([]*ceph.Container, 3)
	fsids := make(map[string]bool)
	for i := range clusters {
		clusterOptions := append([]testcontainers.ContainerCustomizer(nil), options...)
		if i == 0 {
			clusterOptions = append(clusterOptions, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)))
		}
		cluster, err := ceph.Run(ctx, essentialImage, clusterOptions...)
		if cluster != nil {
			testcontainers.CleanupContainer(t, cluster)
		}
		if err != nil {
			t.Fatal(err)
		}
		clusters[i] = cluster
		status, err := harness.ObserveCluster(cluster).Status(ctx)
		if err != nil || status.FSID == "" || fsids[status.FSID] {
			t.Fatalf("cluster identity not independent: status=%+v error=%v", status, err)
		}
		fsids[status.FSID] = true
	}
	// Multicluster construction must use the live control/quorum rather than
	// requiring the original embedded MON container to remain present.
	if err := harness.MonitorHandle(t, ctx, clusters[0], "a").Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if status, err := harness.ObserveCluster(clusters[0]).QuorumStatus(ctx); err != nil || len(status.QuorumNames) != 2 {
		t.Fatalf("source quorum did not survive primary removal: status=%+v error=%v", status, err)
	}
	t.Log("source primary MON a removed before multisite construction; surviving quorum b,c and independent CLI remain available")
	rgwImage := os.Getenv("CEPH_TEST_RGW_IMAGE")
	if rgwImage == "" {
		rgwImage = essentialImage
	}
	// Deliberately declare the master last. Run chooses roles by name rather
	// than assuming that the first caller-provided storage cluster is master.
	fixture, err := multisite.Run(ctx, rgwImage, multisite.WithTopologyConfig(multisite.TopologyConfig{
		Zones:          []multisite.ZoneConfig{{Name: "b", Cluster: clusters[1]}, {Name: "c", Cluster: clusters[2]}, {Name: "a", Cluster: clusters[0]}},
		MetadataMaster: "a",
	}))
	cleanupThreeZoneTopology(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	zones := fixture.Zones()
	if len(zones) != 3 || zones[0].Name != "a" || zones[1].Name != "b" || zones[2].Name != "c" || fixture.Source != zones[0].Gateway {
		t.Fatalf("declared three-zone topology was not produced: %+v", zones)
	}
	ids, peers := make(map[string]bool), make(map[string]bool)
	clients := make([]harness.S3HTTPClient, len(zones))
	for i, zone := range zones {
		if zone.ID == "" || ids[zone.ID] || zone.PeerEndpoint == "" || peers[zone.PeerEndpoint] {
			t.Fatalf("zone identity/advertised endpoint is not distinct: %+v", zone)
		}
		ids[zone.ID], peers[zone.PeerEndpoint] = true, true
		rgwAssertSingleRegionPeriod(t, ctx, fixture, zone.Name, zones, host)
		endpoint, err := zone.Gateway.S3Endpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = harness.S3HTTPClient{Endpoint: endpoint, AccessKey: fixture.Source.AccessKey, SecretKey: fixture.Source.SecretKey, Region: zone.Gateway.Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
		t.Logf("zone=%s native ID=%s peer=%s application=%s", zone.Name, zone.ID, zone.PeerEndpoint, endpoint)
	}
	const bucket = "/tc-three-zone-topology"
	createMultisiteBucket(t, ctx, fixture, clients[0], bucket, nil)
	for _, client := range clients[1:] {
		client.Request(t, ctx, http.MethodHead, bucket, nil, http.StatusOK)
	}
	seed := bytes.Repeat([]byte("three independent RGW storage clusters\n"), 128)
	clients[0].Request(t, ctx, http.MethodPut, bucket+"/retained", seed, http.StatusOK)
	for _, client := range clients[1:] {
		waitMultisiteObject(t, ctx, client, bucket+"/retained", http.StatusOK, seed)
	}
	stop := 2 * time.Second
	if err := zones[1].Gateway.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	if state, err := zones[1].Gateway.State(ctx); err != nil || state == nil || state.Running {
		t.Fatalf("zone b gateway did not stop: state=%+v error=%v", state, err)
	}
	fromC := []byte("zone c remains active while b is stopped")
	clients[2].Request(t, ctx, http.MethodPut, bucket+"/from-c", fromC, http.StatusOK)
	waitMultisiteObject(t, ctx, clients[0], bucket+"/from-c", http.StatusOK, fromC)
	if err := zones[1].Gateway.Start(ctx); err != nil {
		t.Fatal(err)
	}
	clients[1].Endpoint, err = zones[1].Gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitMultisiteObject(t, ctx, clients[1], bucket+"/from-c", http.StatusOK, fromC)
	fromB := []byte("zone b rejoins the three-zone graph")
	clients[1].Request(t, ctx, http.MethodPut, bucket+"/from-b", fromB, http.StatusOK)
	for _, i := range []int{0, 2} {
		waitMultisiteObject(t, ctx, clients[i], bucket+"/from-b", http.StatusOK, fromB)
	}
	// Fence only the metadata master gateway. Existing object requests at the
	// two secondary sites must use their own independent stored copies.
	if err := zones[0].Gateway.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	for _, client := range clients[1:] {
		if got := client.Request(t, ctx, http.MethodGet, bucket+"/retained", nil, http.StatusOK); !bytes.Equal(got, seed) {
			t.Fatal("secondary data differs while the metadata master gateway is stopped")
		}
	}
	if err := zones[0].Gateway.Start(ctx); err != nil {
		t.Fatal(err)
	}
	clients[0].Endpoint, err = zones[0].Gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, zone := range zones {
		rgwAssertSingleRegionPeriod(t, ctx, fixture, zone.Name, zones, host)
		if got := clients[i].Request(t, ctx, http.MethodGet, bucket+"/retained", nil, http.StatusOK); !bytes.Equal(got, seed) {
			t.Fatal("retained zone data changed after gateway restarts")
		}
	}
	t.Log("three independent Ceph clusters: one realm/zonegroup, named metadata master, three native zone IDs/endpoints, secondary outage/rejoin and retained cross-zone communication passed")
}

// The post-failure snapshot can differ from the last readiness observation.
// Keep the local counters separate and summarize each gateway's recent log
// activity without printing markers, request IDs or request contents.
func cleanupThreeZoneTopology(t *testing.T, fixture *multisite.Fixture) {
	t.Helper()
	if fixture == nil {
		return
	}
	t.Cleanup(func() {
		if t.Failed() {
			for _, zone := range fixture.Zones() {
				logThreeZoneMetadata(t, context.Background(), fixture, zone)
			}
			// Collect every log tail before a probe can change it.
			for _, zone := range fixture.Zones() {
				if zone.Gateway != nil {
					t.Logf("post-failure local GET in %s: %s", zone.Name, threeZoneLocalGET(zone))
				}
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := fixture.Terminate(ctx); err != nil {
			t.Errorf("cleanup RGW topology: %v", err)
		}
	})
}

// Bypass both Docker port publishing and the peer bridge. A write alone
// cannot show that Beast handled the request. Even a 403 shows that the
// listener answered this later anonymous GET. Never replay a failed operation.
func threeZoneLocalGET(zone multisite.Zone) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	endpoint, err := zone.Gateway.DaemonEndpoint(ctx)
	if err != nil {
		return "endpoint unavailable"
	}
	code, output, err := zone.Gateway.Exec(ctx, []string{
		"curl", "--disable", "--silent", "--noproxy", "*", "--max-time", "2",
		"--output", "/dev/null", "--write-out", "%{size_request} %{http_code}", endpoint + "/",
	}, tcexec.Multiplexed())
	if err != nil || output == nil {
		return "probe unavailable"
	}
	data, err := io.ReadAll(io.LimitReader(output, 33))
	if err != nil || ctx.Err() != nil || len(data) > 32 {
		return "probe incomplete"
	}
	return threeZoneProbeSummary(code, string(data))
}

var threeZoneProbeFields = regexp.MustCompile(`^([0-9]+) (000|[1-5][0-9]{2})$`)

func threeZoneProbeSummary(exit int, result string) string {
	fields := threeZoneProbeFields.FindStringSubmatch(result)
	if fields == nil {
		return "probe unavailable"
	}
	return fmt.Sprintf("curl_exit=%d wrote=%t http=%s", exit, fields[1] != "0", fields[2])
}

func logThreeZoneMetadata(t *testing.T, parent context.Context, fixture *multisite.Fixture, zone multisite.Zone) {
	t.Helper()
	if zone.Gateway != nil {
		ctx, cancel := context.WithTimeout(parent, 5*time.Second)
		summary := threeZoneGatewayLog(ctx, zone.Gateway)
		cancel()
		t.Logf("post-failure gateway log in %s: captured=%s %s", zone.Name, time.Now().UTC().Format(time.RFC3339Nano), summary)
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	if zone.Gateway != nil {
		state, err := zone.Gateway.State(ctx)
		if err == nil && state != nil {
			t.Logf("post-failure gateway in %s: running=%t exit=%d oom=%t", zone.Name, state.Running, state.ExitCode, state.OOMKilled)
		}
	}
	data, err := fixture.ZoneAdmin(ctx, zone.Name, "metadata", "sync", "status", "--format", "json")
	var local struct {
		Status struct {
			Info struct {
				Shards int    `json:"num_shards"`
				Epoch  uint64 `json:"realm_epoch"`
				State  string `json:"status"`
			} `json:"info"`
		} `json:"sync_status"`
	}
	if err != nil || json.Unmarshal(data, &local) != nil || local.Status.Info.State == "" {
		t.Logf("post-failure local metadata unavailable in %s", zone.Name)
		return
	}
	info := local.Status.Info
	t.Logf("post-failure local metadata in %s: syncing=%t epoch=%d shards=%d", zone.Name, info.State == "sync", info.Epoch, info.Shards)
}

// Retain only the tail half of rgwLogWindow. A failed read cannot tell us
// when the gateway last logged, even if it returned a valid prefix.
func threeZoneGatewayLog(ctx context.Context, gateway rgwDiagnosticGateway) string {
	const tailBytes = 16000
	logs, err := gateway.Logs(ctx)
	if err != nil {
		return "unavailable"
	}
	data, _, err := rgwLogWindow(logs, 2*tailBytes)
	if logs.Close() != nil || err != nil || ctx.Err() != nil {
		return "incomplete"
	}
	if len(data) > tailBytes {
		data = data[len(data)-tailBytes:]
	}
	return threeZoneLogSummary(string(data))
}

var threeZoneRequest = regexp.MustCompile(`^[[:xdigit:]]+ +[0-9]+ ====== (starting new request|req done) req=(0x[[:xdigit:]]+) `)

// Match only timestamped daemon records. An unmatched start in this window
// need not still be in flight. An earlier completion may reuse the same ID.
func threeZoneLogSummary(tail string) string {
	var last time.Time
	pending := make(map[string]int)
	started, unfinished := 0, 0
	for line := range strings.SplitSeq(tail, "\n") {
		stamp := rgwCrashTime.FindStringSubmatch(line)
		if stamp == nil {
			continue
		}
		when, err := time.Parse("2006-01-02T15:04:05.999999999-0700", stamp[1])
		if err != nil {
			continue
		}
		last = when
		event := threeZoneRequest.FindStringSubmatch(line[len(stamp[0]):])
		if event == nil {
			continue
		}
		id := event[2]
		if event[1] == "starting new request" {
			pending[id]++
			started++
			unfinished++
		} else if pending[id] > 0 {
			pending[id]--
			unfinished--
		}
	}
	if last.IsZero() {
		return "no timestamped records"
	}
	return fmt.Sprintf("last=%s tail_starts=%d tail_unfinished=%d", last.UTC().Format(time.RFC3339Nano), started, unfinished)
}

func rgwAssertSingleRegionPeriod(t *testing.T, ctx context.Context, fixture *multisite.Fixture, name string, expected []multisite.Zone, host bool) {
	t.Helper()
	data, err := fixture.ZoneAdmin(ctx, name, "period", "get", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var period struct {
		RealmID    string `json:"realm_id"`
		MasterZone string `json:"master_zone"`
		PeriodMap  struct {
			Zonegroups []struct {
				MasterZone string `json:"master_zone"`
				Zones      []struct {
					Name, ID  string
					Endpoints []string `json:"endpoints"`
				} `json:"zones"`
			} `json:"zonegroups"`
		} `json:"period_map"`
	}
	if err := json.Unmarshal(data, &period); err != nil || period.RealmID != fixture.RealmID || period.MasterZone != fixture.SourceZoneID || len(period.PeriodMap.Zonegroups) != 1 {
		t.Fatalf("native realm/master/group mismatch in %s: error=%v", name, err)
	}
	group := period.PeriodMap.Zonegroups[0]
	if group.MasterZone != fixture.SourceZoneID || len(group.Zones) != len(expected) {
		t.Fatalf("native zone count/master mismatch in %s", name)
	}
	for _, want := range expected {
		endpoint := rgwAdvertisedEndpoint(t, ctx, want, host)
		found := false
		for _, actual := range group.Zones {
			if actual.Name == want.Name && actual.ID == want.ID && rgwPeriodHasEndpoint(actual.Endpoints, want.PeerEndpoint, endpoint) {
				found = true
			}
		}
		if !found {
			t.Fatalf("zone %s period omits native identity/endpoint for %s", name, want.Name)
		}
	}
}

// In host mode DaemonEndpoint reports the gateway's configured address and
// port. Compare those advertised values with the committed period.
func rgwAdvertisedEndpoint(t *testing.T, ctx context.Context, zone multisite.Zone, host bool) string {
	t.Helper()
	if !host {
		return zone.PeerEndpoint
	}
	endpoint, err := zone.Gateway.DaemonEndpoint(ctx)
	if err != nil || endpoint == "" {
		t.Fatalf("zone %s daemon endpoint %q, reserved %q: %v", zone.Name, endpoint, zone.PeerEndpoint, err)
	}
	return endpoint
}

func rgwPeriodHasEndpoint(committed []string, reserved, advertised string) bool {
	return advertised != "" && advertised == reserved && len(committed) == 1 && committed[0] == advertised
}
