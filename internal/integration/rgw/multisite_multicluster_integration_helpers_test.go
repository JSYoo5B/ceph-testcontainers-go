package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testMultiClusterRGWMultisite(t *testing.T, options ...testcontainers.ContainerCustomizer) {
	t.Helper()
	source, destination, _, _ := harness.NewMultiClusterPair(t, options...)
	runMultisitePair(t, source, destination, false)
}

func runMultisitePair(t *testing.T, source, destination *ceph.Container, regional bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	essentialImage, _ := harness.IntegrationImages(t)
	rgwImage := os.Getenv("CEPH_TEST_RGW_IMAGE")
	if rgwImage == "" {
		rgwImage = essentialImage
	}
	// The RGW role needs no Python or Ceph CLI. Setup must select the
	// source and destination essential images without an explicit override.
	multisite, err := multisite.Run(ctx, rgwImage, multisite.WithConfig(multisite.Config{
		Source: source, Destination: destination,
	}))
	if multisite != nil {
		t.Cleanup(func() {
			if t.Failed() {
				logMultisiteReplicationState(t, multisite, multisiteDiagnosticBucket)
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := multisite.Terminate(cleanupCtx); err != nil {
				t.Errorf("terminate RGW multisite: %v", err)
			}
			for _, cluster := range []*ceph.Container{source, destination} {
				gateways, err := rgw.Gateways(cleanupCtx, cluster)
				if err != nil || len(gateways) != 0 {
					t.Errorf("multisite cleanup retained RGW gateway registrations: %d, %v", len(gateways), err)
				}
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	sourceRGW := multisite.Source
	sourceEndpoint, err := sourceRGW.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationEndpoint, err := multisite.Destination.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("independent clusters share realm=%s with distinct primary=%s and secondary=%s zones", multisite.RealmID, multisite.SourceZoneID, multisite.DestinationZoneID)
	sourcePeer, sourcePeerErr := multisite.Source.DaemonEndpoint(ctx)
	destinationPeer, destinationPeerErr := multisite.Destination.DaemonEndpoint(ctx)
	if sourcePeerErr != nil || destinationPeerErr != nil {
		t.Fatalf("gateway daemon endpoints unavailable: source=%v destination=%v", sourcePeerErr, destinationPeerErr)
	}
	zones := multisite.Zones()
	if len(zones) != 2 {
		t.Fatalf("pair has %d zones", len(zones))
	}
	host := harness.StaticFacts(source).UsesHostNetwork
	for _, zone := range zones {
		rgwAssertSingleRegionPeriod(t, ctx, multisite, zone.Name, zones, host)
	}
	t.Logf("S3 endpoints source=%s destination=%s; advertised daemon endpoints source=%s destination=%s; committed master and zone endpoint metadata checked", sourceEndpoint, destinationEndpoint, sourcePeer, destinationPeer)
	sourceS3 := harness.S3HTTPClient{Endpoint: sourceEndpoint, AccessKey: sourceRGW.AccessKey, SecretKey: sourceRGW.SecretKey, Region: sourceRGW.Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
	destinationS3 := sourceS3
	destinationS3.Endpoint = destinationEndpoint
	const bucket = multisiteDiagnosticBucket
	createMultisiteBucket(t, ctx, multisite, sourceS3, bucket, nil)
	payload := bytes.Repeat([]byte("native RGW cross-cluster replication\n"), 1024)
	keys := []string{"keep", "nested/payload", "remove"}
	for _, key := range keys {
		sourceS3.Request(t, ctx, http.MethodPut, bucket+"/"+key, payload, http.StatusOK)
	}
	for _, key := range keys {
		waitMultisiteObject(t, ctx, destinationS3, bucket+"/"+key, http.StatusOK, payload)
	}
	slices.Sort(keys)
	if actual := destinationS3.ListKeys(t, ctx, bucket); !slices.Equal(actual, keys) {
		t.Fatalf("secondary bucket listing: got %v, want %v", actual, keys)
	}
	t.Log("primary -> secondary: ordinary S3 user, bucket, listing and three object payloads replicated through native RGW multisite")

	replacement := bytes.Repeat([]byte("overwritten RGW replication payload\n"), 2048)
	var cut *fault.SiteLinkLease
	var link fault.SiteLink
	if regional {
		path, pathErr := multisite.ZonePath(ctx, zones[0].Name, zones[1].Name)
		if pathErr != nil {
			t.Fatal(pathErr)
		}
		link = fault.SiteLink{From: fault.Site{source}, To: fault.Site{destination}, Paths: []fault.ReplicationPath{path}}
		checkSitePaths(t, ctx, multisite, link, zones[1].PeerEndpoint)
		interrupted, err := multisite.InterruptZoneLink(ctx, zones[0].Name)
		if err != nil {
			t.Fatal(err)
		}
		if err := interrupted.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		pause, err := fault.PauseSite(ctx, link.From)
		if pause != nil {
			t.Cleanup(func() {
				cleanup, done := context.WithTimeout(context.Background(), time.Minute)
				defer done()
				if err := pause.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(pause.ContainerIDs, sourceRGW.GetContainerID()) || slices.Contains(pause.ContainerIDs, multisite.Destination.GetContainerID()) {
			t.Fatal("incorrect gateway ownership")
		}
		if !bytes.Equal(destinationS3.Request(t, ctx, http.MethodGet, bucket+"/keep", nil, http.StatusOK), payload) {
			t.Fatal("remote checkpoint changed while paused")
		}
		if err := pause.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		helper := harness.NetemImage(t)
		az, applyErr := fault.ApplyZoneProfile(ctx, source, "b", fault.NetworkProfile{HelperImage: helper, Plane: ceph.PublicNetworkPlane, Delay: 5 * time.Millisecond})
		if az != nil {
			t.Cleanup(func() {
				cleanup, done := context.WithTimeout(context.Background(), time.Minute)
				defer done()
				if err := az.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if applyErr != nil {
			t.Fatal(applyErr)
		}
		cut, err = fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: helper, Direction: fault.BothDirections, Loss: 100})
		if cut != nil {
			t.Cleanup(func() {
				cleanup, done := context.WithTimeout(context.Background(), time.Minute)
				defer done()
				if err := cut.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := az.Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sourceS3.Request(t, ctx, http.MethodPut, bucket+"/keep", replacement, http.StatusOK)
	if cut != nil {
		if len(cut.Profiles) != 2 {
			t.Fatal("missing gateway coverage")
		}
		_, err := harness.Observe(ctx, time.Minute, 10*time.Second, time.Second, func(probe context.Context) (uint64, bool, error) {
			var drops uint64
			for _, p := range cut.Profiles {
				s, e := p.Status(probe)
				if e != nil || !s.Applied {
					return drops, false, e
				}
				drops += s.Drops
			}
			return drops, drops > 0, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(destinationS3.Request(t, ctx, http.MethodGet, bucket+"/keep", nil, http.StatusOK), payload) {
			t.Fatal("checkpoint changed under cut")
		}
		if err := cut.Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitMultisiteObject(t, ctx, destinationS3, bucket+"/keep", http.StatusOK, replacement)
	sourceS3.Request(t, ctx, http.MethodDelete, bucket+"/remove", nil, http.StatusNoContent)
	waitMultisiteObject(t, ctx, destinationS3, bucket+"/remove", http.StatusNotFound, nil)
	t.Log("primary object overwrite and deletion replicated to secondary; multisite also propagates deletion")

	// Both zones accept object writes by default. Bucket/user metadata still
	// has one master; this is not metadata-master promotion or split-brain DR.
	reversePayload := []byte("created on secondary, replicated to primary\n")
	destinationS3.Request(t, ctx, http.MethodPut, bucket+"/reverse", reversePayload, http.StatusOK)
	waitMultisiteObject(t, ctx, sourceS3, bucket+"/reverse", http.StatusOK, reversePayload)
	destinationS3.Request(t, ctx, http.MethodDelete, bucket+"/reverse", nil, http.StatusNoContent)
	waitMultisiteObject(t, ctx, sourceS3, bucket+"/reverse", http.StatusNotFound, nil)
	t.Log("secondary -> primary: object creation and deletion replicated in active-active mode")
	for _, zone := range multisite.Zones() {
		if _, err := multisite.ZoneAdmin(ctx, zone.Name, "sync", "status"); err != nil {
			t.Fatal(err)
		}
	}

	stopTimeout := 5 * time.Second
	if err := sourceRGW.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	if actual := destinationS3.Request(t, ctx, http.MethodGet, bucket+"/keep", nil, http.StatusOK); !bytes.Equal(actual, replacement) {
		t.Fatal("secondary read during primary gateway outage changed payload")
	}
	outagePayload := []byte("secondary object write while primary gateway is stopped\n")
	destinationS3.Request(t, ctx, http.MethodPut, bucket+"/during-primary-outage", outagePayload, http.StatusOK)
	if actual := destinationS3.Request(t, ctx, http.MethodGet, bucket+"/during-primary-outage", nil, http.StatusOK); !bytes.Equal(actual, outagePayload) {
		t.Fatal("secondary write/read during primary gateway outage changed payload")
	}
	t.Log("with primary gateway stopped: secondary served a replicated object and accepted a new object in the existing bucket")
	if err := sourceRGW.Start(ctx); err != nil {
		t.Fatal(err)
	}
	sourceS3.Endpoint, err = sourceRGW.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitMultisiteObject(t, ctx, sourceS3, bucket+"/during-primary-outage", http.StatusOK, outagePayload)
	t.Log("primary gateway restart caught up the object written during its outage")
	if regional {
		// Take a fresh endpoint snapshot after restart. Leave the lease to
		// cluster termination as the fixture removes its HTTP bridge first.
		live, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: harness.NetemImage(t), Delay: 10 * time.Millisecond, Direction: fault.BothDirections})
		if err != nil || live == nil {
			t.Fatalf("reapply after restart: %v", err)
		}
		return
	}
	if err := sourceRGW.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	harness.StopMultiClusterSource(t, ctx, source)
	if actual := destinationS3.Request(t, ctx, http.MethodGet, bucket+"/keep", nil, http.StatusOK); !bytes.Equal(actual, replacement) {
		t.Fatal("secondary read with the primary gateway, MON and OSDs stopped changed payload")
	}
	t.Log("secondary served its replicated payload with the primary gateway, MON and OSDs stopped")
}

func waitMultisiteObject(t *testing.T, ctx context.Context, client harness.S3HTTPClient, path string, wantStatus int, payload []byte) {
	t.Helper()
	// The first object of a freshly synced bucket regularly takes about two
	// minutes on CI runners; keep enough headroom for one extra sync round.
	pollCtx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	started := time.Now()
	var lastErr error
	for {
		request, err := http.NewRequestWithContext(pollCtx, http.MethodGet, client.Endpoint+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(request, nil, time.Now().UTC())
		response, err := client.HTTP.Do(request)
		if err == nil {
			body, readErr := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if readErr == nil && multisiteObjectMatches(response.StatusCode, body, wantStatus, payload) {
				t.Logf("multisite %s returned the expected HTTP %d answer after %s", path, wantStatus, time.Since(started).Round(time.Millisecond))
				return
			}
			var failure struct {
				Code, Message string
			}
			if response.StatusCode >= http.StatusBadRequest {
				_ = xml.Unmarshal(body, &failure)
			}
			lastErr = fmt.Errorf("HTTP %d, code=%q message=%q, payload bytes=%d, expected bytes=%d, read error=%v", response.StatusCode, failure.Code, failure.Message, len(body), len(payload), readErr)
		} else {
			lastErr = err
		}
		select {
		case <-pollCtx.Done():
			t.Fatalf("wait for RGW native replication of %s: %v; last response: %v", path, pollCtx.Err(), lastErr)
		case <-time.After(time.Second):
		}
	}
}

const multisiteDiagnosticBucket = "/tc-multicluster-bucket"

// createMultisiteBucket creates bucket through client and waits until every
// zone has synced the bucket's metadata. RGW can lose the objects written to a
// new bucket before that, as seen with Tentacle 20.2.4: the data sync of
// another zone then stores the bucket's metadata itself, and a second data
// sync shard may sync the bucket while its index does not exist yet; RGW takes
// the failed index updates for deleted objects and reports the zone caught up.
func createMultisiteBucket(t *testing.T, ctx context.Context, multisite *multisite.Fixture, client harness.S3HTTPClient, bucket string, body []byte) {
	t.Helper()
	client.Request(t, ctx, http.MethodPut, bucket, body, http.StatusOK)
	for _, zone := range multisite.Zones() {
		status, err := multisite.WaitSyncReady(ctx, zone.Name)
		if err != nil {
			t.Fatalf("wait for the metadata of %s in zone %s: %v", bucket, zone.Name, err)
		}
		m := status.Metadata
		if status.ZoneID != zone.ID || !m.CaughtUp || m.PeriodID != status.PeriodID || m.RealmEpoch != status.RealmEpoch ||
			len(status.DataSources) != 0 || !status.MetadataMaster && (m.Shards == 0 || m.IncrementalShards != m.Shards) {
			t.Fatalf("inconsistent metadata readiness in zone %s: master=%t caught_up=%t incremental=%d/%d data_sources=%d",
				zone.Name, status.MetadataMaster, m.CaughtUp, m.IncrementalShards, m.Shards, len(status.DataSources))
		}
		t.Logf("bucket metadata ready in zone %s: master=%t epoch=%d incremental=%d/%d", zone.Name, status.MetadataMaster, m.RealmEpoch, m.IncrementalShards, m.Shards)
	}
}

// logMultisiteReplicationState records, after a failed replication wait, what
// each zone holds and how far its sync went. RGW passes a bucket log entry
// without a sync error when fetching the object returns ENOENT or EPERM, and a
// data log entry when the local bucket does not exist yet, so a zone can
// report caught up while an object is missing. The bucket and data logs, the
// sync markers, the zone endpoints and the gateways' sync warnings show which
// of these happened.
func logMultisiteReplicationState(t *testing.T, multisite *multisite.Fixture, bucket string) {
	t.Helper()
	bucket = strings.TrimPrefix(bucket, "/")
	zones := multisite.Zones()
	for _, zone := range zones {
		inspect, stop := context.WithTimeout(context.Background(), 35*time.Second)
		status, statusErr := multisite.SyncStatus(inspect, zone.Name)
		stop()
		t.Logf("multisite sync diagnostic zone=%s status=%+v error=%v", zone.Name, status, statusErr)
		commands := [][]string{
			{"sync", "error", "list"},
			{"bucket", "sync", "status", "--bucket", bucket},
			{"bucket", "stats", "--bucket", bucket},
			{"bucket", "list", "--bucket", bucket},
			{"bilog", "list", "--bucket", bucket, "--max-entries", "20"},
			{"datalog", "status"},
			{"zonegroup", "get"},
		}
		for _, source := range zones {
			if source.Name != zone.Name {
				commands = append(commands,
					[]string{"bucket", "sync", "markers", "--bucket", bucket, "--source-zone", source.Name},
					[]string{"data", "sync", "status", "--source-zone", source.Name})
			}
		}
		for _, args := range commands {
			inspect, stop := context.WithTimeout(context.Background(), 35*time.Second)
			out, err := multisite.ZoneAdmin(inspect, zone.Name, args...)
			stop()
			text := string(out)
			if args[0] == "sync" {
				text = compactDiagnostic(out)
			}
			t.Logf("multisite native diagnostic zone=%s %v: %s error=%v", zone.Name, args, text, err)
		}
	}
	for _, gateway := range []*rgw.Gateway{multisite.Source, multisite.Destination} {
		if gateway == nil {
			continue
		}
		logCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		logRGWSyncProblems(t, logCtx, gateway.Container)
		harness.MultiClusterLogContainer(t, logCtx, gateway.Container)
		cancel()
	}
}

// rgwSyncProblem matches the RGW log lines of level 0 or -1 that report a
// skipped or failed step, such as "bucket shard callback failed", which RGW
// logs whether or not it records a sync error.
var rgwSyncProblem = regexp.MustCompile(`^\S+ \S+ +(?:-1|0) .*(?i:skipping|error|warning|failed)`)

// logRGWSyncProblems logs the first and last 100 sync problem lines of a
// gateway's whole log, which the tail of the log no longer holds.
func logRGWSyncProblems(t *testing.T, ctx context.Context, ctr testcontainers.Container) {
	t.Helper()
	logs, err := ctr.Logs(ctx)
	if err != nil {
		t.Logf("container %s logs: %v", ctr.GetContainerID(), err)
		return
	}
	data, _ := io.ReadAll(logs)
	_ = logs.Close()
	var problems []string
	for _, line := range strings.Split(string(data), "\n") {
		if rgwSyncProblem.MatchString(line) {
			problems = append(problems, line)
		}
	}
	total := len(problems)
	if total > 200 {
		problems = append(problems[:100], problems[total-100:]...)
	}
	t.Logf("container %s: %d log lines report sync problems:\n%s", ctr.GetContainerID(), total, strings.Join(problems, "\n"))
}

// compactDiagnostic drops empty sync error shards so a failure log keeps the
// entries that explain a stalled bucket.
func compactDiagnostic(out []byte) string {
	var shards []struct {
		ShardID int               `json:"shard_id"`
		Entries []json.RawMessage `json:"entries"`
	}
	if json.Unmarshal(out, &shards) != nil {
		return string(out)
	}
	shards = slices.DeleteFunc(shards, func(shard struct {
		ShardID int               `json:"shard_id"`
		Entries []json.RawMessage `json:"entries"`
	}) bool {
		return len(shard.Entries) == 0
	})
	compact, err := json.Marshal(shards)
	if err != nil {
		return string(out)
	}
	return string(compact)
}

// Give both managers and both gateways valid IPv4 attachments on a second
// private bridge. Generic residency and Docker attachment checks all pass.
func checkSitePaths(t *testing.T, ctx context.Context, fixture *multisite.Fixture, link fault.SiteLink, peerURL string) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	check(err)
	defer func() {
		if err := docker.Close(); err != nil {
			t.Error(err)
		}
	}()
	bridge, err := dockerbridge.NewInternal(ctx)
	check(err)
	defer func() {
		if err := bridge.Remove(ctx); err != nil {
			t.Error(err)
		}
	}()
	path := link.Paths[0]
	a, b := harness.ManagerHandle(t, ctx, path.Home, "a"), harness.ManagerHandle(t, ctx, path.Peer, "a")
	var probes []*harness.ZoneProbe
	for _, ctr := range []testcontainers.Container{path.Daemon, path.PeerGateway, a, b} {
		id := ctr.GetContainerID()
		_, err := docker.NetworkConnect(ctx, bridge.ID, mobycl.NetworkConnectOptions{Container: id})
		check(err)
		defer func() {
			if _, err := docker.NetworkDisconnect(ctx, bridge.ID, mobycl.NetworkDisconnectOptions{Container: id}); err != nil {
				t.Error(err)
			}
		}()
		probes = append(probes, harness.NewZoneProbe(t, ctx, "site endpoint", id))
	}
	qdiscs := func() []string {
		var out []string
		for _, p := range probes {
			v, err := p.Exec(ctx, "tc", "qdisc", "show")
			check(err)
			out = append(out, v)
		}
		return out
	}
	before := qdiscs()
	unchanged := func() {
		if after := qdiscs(); !slices.Equal(before, after) {
			t.Fatalf("changed qdiscs: %v -> %v", before, after)
		}
	}
	profile := fault.NetworkProfile{HelperImage: harness.NetemImage(t), Direction: fault.BothDirections, Delay: 30 * time.Millisecond}
	wrong := path
	wrong.HTTPNetwork = bridge.Name
	managers := wrong
	managers.Daemon, managers.PeerGateway = a, b
	reject := func(paths ...fault.ReplicationPath) {
		t.Helper()
		request := link
		request.Paths = paths
		lease, err := fault.ApplySiteLinkProfile(ctx, request, profile)
		if lease != nil {
			check(lease.Restore(ctx))
		}
		if lease != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("invalid site path returned lease=%t err=%v", lease != nil, err)
		}
		unchanged()
	}
	for _, bad := range []fault.ReplicationPath{wrong, managers} {
		reject(bad)
		reject(path, bad)
	}
	// Replace the public gateway handle while leaving both original
	// containers resident and attached. Only live fixture membership changed.
	func() {
		original := fixture.Destination
		fixture.Destination = fixture.Source
		defer func() { fixture.Destination = original }()
		reject(path)
	}()
	peer, err := path.PeerGateway.Inspect(ctx)
	check(err)
	u, err := url.Parse(peerURL)
	check(err)
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	check(err)
	measure := func(network string) harness.ZoneRTT {
		target := netip.AddrPortFrom(peer.NetworkSettings.Networks[network].IPAddress, uint16(port))
		sample, err := probes[0].ConnectRTT(ctx, target, 12, time.Second)
		check(err)
		check(harness.ZoneComplete(sample))
		return sample
	}
	base, control := measure(path.HTTPNetwork), measure(bridge.Name)
	lease, err := fault.ApplySiteLinkProfile(ctx, link, profile)
	if lease != nil {
		defer func() { check(lease.Restore(ctx)) }()
	}
	check(err)
	shaped := measure(path.HTTPNetwork)
	check(harness.CheckZoneShaped(base, shaped, 2*profile.Delay))
	unselected := measure(bridge.Name)
	check(harness.CheckZoneControl(control, unselected))
	check(lease.Restore(ctx))
	unchanged()
	restored := measure(path.HTTPNetwork)
	check(harness.CheckZoneControl(base, restored))
	t.Logf("site RTT median in ms: baseline %.2f, bidirectional %.2f, restored %.2f; control %.2f -> %.2f", base.Median, shaped.Median, restored.Median, control.Median, unselected.Median)
}
