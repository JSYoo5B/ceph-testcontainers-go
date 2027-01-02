package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const gatewayBucket = "/tc-gateway-build"

// gatewayPair is a pair with one S3 client and one version history per zone.
type gatewayPair struct {
	fixture  *multisite.Fixture
	clusters []*ceph.Container
	image    string
	east     harness.S3HTTPClient
	west     harness.S3HTTPClient
}

// newGatewayPair starts both zones on the images of the test run.
func newGatewayPair(t *testing.T, ctx context.Context) *gatewayPair {
	t.Helper()
	_, image, clusters := rgwTopologyClusters(t, ctx, 2, false)
	return startGatewayPair(t, ctx, clusters, image, "")
}

// newMixedGatewayPair starts both zones on one release, except for the
// destination's gateway if destinationImage is not empty.
func newMixedGatewayPair(t *testing.T, ctx context.Context, release harness.PairRelease, destinationImage string) *gatewayPair {
	t.Helper()
	control, options := harness.PairImages(t, release.Images)
	return startGatewayPair(t, ctx, startTopologyClusters(t, ctx, control, options, 2, false), release.Images.RGW, destinationImage)
}

func startGatewayPair(t *testing.T, ctx context.Context, clusters []*ceph.Container, image, destinationImage string) *gatewayPair {
	t.Helper()
	fixture, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{
		Source: clusters[0], Destination: clusters[1], SourceZone: "east", DestinationZone: "west", DestinationGatewayImage: destinationImage,
	}))
	rgwTopologyCleanup(t, fixture)
	if err != nil {
		t.Fatal(err)
	}
	pair := &gatewayPair{fixture: fixture, clusters: clusters, image: image}
	pair.resolve(t, ctx)
	return pair
}

// resolve reads the current gateways and their endpoints.
func (p *gatewayPair) resolve(t *testing.T, ctx context.Context) {
	t.Helper()
	zones := p.fixture.Zones()
	if len(zones) != 2 || zones[0].Name != "east" || zones[1].Name != "west" || zones[0].ID == "" || zones[0].ID == zones[1].ID {
		t.Fatalf("unexpected zones: %+v", zones)
	}
	p.east, p.west = rgwTopologyS3(t, ctx, zones[0]), rgwTopologyS3(t, ctx, zones[1])
}

// version is one written object version.
type version struct {
	path    string
	payload []byte
}

func putVersion(t *testing.T, ctx context.Context, client harness.S3HTTPClient, key, text string) version {
	t.Helper()
	payload := bytes.Repeat([]byte(text+"\n"), 512)
	_, headers := harness.S3FeatureRequest(t, ctx, client, http.MethodPut, gatewayBucket+"/"+key, payload, nil, http.StatusOK)
	id := headers.Get("X-Amz-Version-Id")
	if id == "" || id == "null" {
		t.Fatalf("PUT %s returned no version: %q", key, id)
	}
	return version{path: gatewayBucket + "/" + key + "?versionId=" + id, payload: payload}
}

func waitVersion(t *testing.T, ctx context.Context, client harness.S3HTTPClient, v version) {
	t.Helper()
	waitMultisiteObject(t, ctx, client, v.path, http.StatusOK, v.payload)
}

// replicate writes one version in each zone, under a key of its own, and
// waits for the exact bytes in the other zone.
func (p *gatewayPair) replicate(t *testing.T, ctx context.Context, phase string) []version {
	t.Helper()
	east, west := putVersion(t, ctx, p.east, "from-east", "east "+phase), putVersion(t, ctx, p.west, "from-west", "west "+phase)
	waitVersion(t, ctx, p.west, east)
	waitVersion(t, ctx, p.east, west)
	return []version{east, west}
}

func (p *gatewayPair) createBucket(t *testing.T, ctx context.Context) {
	t.Helper()
	createMultisiteBucket(t, ctx, p.fixture, p.east, gatewayBucket, nil)
	p.east.Request(t, ctx, http.MethodPut, gatewayBucket+"?versioning", []byte("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"), http.StatusOK)
	if _, err := p.fixture.WaitSyncReady(ctx, "west"); err != nil {
		t.Fatal(err)
	}
}

// native reads the realm documents of both zones and the master's staging
// period. Failures name a document only, because zone documents hold keys.
func (p *gatewayPair) native(t *testing.T, ctx context.Context) map[string]any {
	t.Helper()
	documents := make(map[string]any)
	read := func(zone string, args ...string) {
		data, err := p.fixture.ZoneAdmin(ctx, zone, args...)
		var document any
		if err == nil {
			err = json.Unmarshal(data, &document)
		}
		if err != nil {
			t.Fatalf("read %v of %s: %v", args, zone, err)
		}
		documents[zone+" "+strings.Join(args, " ")] = document
	}
	for _, zone := range []string{"east", "west"} {
		for _, entity := range []string{"realm", "zonegroup", "zone", "period"} {
			read(zone, entity, "get")
		}
	}
	read("east", "period", "get", "--period", p.fixture.RealmID+":staging", "--epoch", "1")
	return documents
}

func requireSameNative(t *testing.T, before, after map[string]any) {
	t.Helper()
	for name, document := range before {
		if !reflect.DeepEqual(after[name], document) {
			t.Errorf("the replacement changed the native document %q", name)
		}
	}
}

// onlyGateway returns the one gateway that cluster registers.
func onlyGateway(t *testing.T, ctx context.Context, cluster *ceph.Container) *rgw.Gateway {
	t.Helper()
	gateways, err := rgw.Gateways(ctx, cluster)
	if err != nil || len(gateways) != 1 {
		t.Fatalf("the cluster registers %d gateways, want 1: %v", len(gateways), err)
	}
	return gateways[0]
}

func gatewayStart(t *testing.T, ctx context.Context, gateway *rgw.Gateway) (running bool, startedAt string) {
	t.Helper()
	state, err := gateway.State(ctx)
	if err != nil || state == nil {
		t.Fatalf("inspect gateway: %v", err)
	}
	return state.Running, state.StartedAt
}

func requireGatewayBuild(t *testing.T, ctx context.Context, gateway *rgw.Gateway, want string) {
	t.Helper()
	if got := harness.NativeBinaryRelease(t, ctx, gateway.Container, "/proc/1/exe"); got != want {
		t.Fatalf("the running gateway is Ceph %s, want %s", got, want)
	}
}

// terminate ends the fixture and checks that it left no gateway behind and
// both clusters usable.
func (p *gatewayPair) terminate(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := p.fixture.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, cluster := range p.clusters {
		if gateways, err := rgw.Gateways(ctx, cluster); err != nil || len(gateways) != 0 {
			t.Errorf("terminated fixture left %d gateways: %v", len(gateways), err)
		}
		if _, err := harness.ObserveCluster(cluster).Status(ctx); err != nil {
			t.Errorf("cluster after fixture termination: %v", err)
		}
	}
}

func testDestinationGatewayImage(t *testing.T, older, newer harness.PairRelease) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	pair := newMixedGatewayPair(t, ctx, older, newer.Images.RGW)
	requireGatewayBuild(t, ctx, pair.fixture.Source, older.Release)
	requireGatewayBuild(t, ctx, pair.fixture.Destination, newer.Release)
	pair.createBucket(t, ctx)
	pair.replicate(t, ctx, "mixed pair")
	pair.terminate(t, ctx)
}

var errInterrupted = errors.New("injected interruption")

// stopOnlyContainer is a package-local container double whose first Terminate
// stops the real container and then fails, as a removal that is interrupted
// between the two does.
type stopOnlyContainer struct {
	testcontainers.Container
	interrupted bool
}

func (c *stopOnlyContainer) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if c.interrupted {
		return c.Container.Terminate(ctx, opts...)
	}
	c.interrupted = true
	grace := 10 * time.Second
	return errors.Join(c.Stop(ctx, &grace), errInterrupted)
}

// interruptedWait fails the first readiness wait of a started container and
// passes every later one to the gateway's own strategy.
type interruptedWait struct {
	wait.Strategy
	interrupted bool
}

func (w *interruptedWait) WaitUntilReady(ctx context.Context, target wait.StrategyTarget) error {
	if w.interrupted {
		return w.Strategy.WaitUntilReady(ctx, target)
	}
	w.interrupted = true
	return errInterrupted
}

func interruptReadiness() testcontainers.ContainerCustomizer {
	return testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
		req.WaitingFor = &interruptedWait{Strategy: req.WaitingFor}
		return nil
	})
}

// stopOldGateway interrupts a replacement after the old gateway stopped.
func (p *gatewayPair) stopOldGateway(t *testing.T, ctx context.Context, image string) {
	t.Helper()
	old := p.fixture.Destination
	old.Container = &stopOnlyContainer{Container: old.Container}
	if _, err := p.fixture.ReplaceGateway(ctx, image, "west"); !errors.Is(err, errInterrupted) {
		t.Fatalf("replacement interrupted after the stop: %v", err)
	}
	if running, _ := gatewayStart(t, ctx, old); running || onlyGateway(t, ctx, p.clusters[1]) != old || p.fixture.Destination != old {
		t.Fatal("the interrupted removal did not leave the stopped old gateway registered")
	}
}

// startSuccessor interrupts a replacement after the new gateway started and
// returns that gateway.
func (p *gatewayPair) startSuccessor(t *testing.T, ctx context.Context, image string) *rgw.Gateway {
	t.Helper()
	old := p.fixture.Destination
	if _, err := p.fixture.ReplaceGateway(ctx, image, "west", interruptReadiness()); !errors.Is(err, errInterrupted) {
		t.Fatalf("replacement interrupted after the start: %v", err)
	}
	successor := onlyGateway(t, ctx, p.clusters[1])
	if running, _ := gatewayStart(t, ctx, successor); !running || successor == old || p.fixture.Destination != old {
		t.Fatal("the interrupted start did not leave one running, unpublished successor")
	}
	return successor
}

// requireReplacementRefused checks each refusal with the old gateway serving.
func (p *gatewayPair) requireReplacementRefused(t *testing.T, ctx context.Context) {
	t.Helper()
	_, started := gatewayStart(t, ctx, p.fixture.Destination)
	refuse := func(image, zone string) {
		t.Helper()
		if _, err := p.fixture.ReplaceGateway(ctx, image, zone); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("replacement of %s: %v", zone, err)
		}
	}
	refuse(p.image, "unknown")
	if images := harness.StaticFacts(p.clusters[1]).Images; images.Client != images.RGW {
		refuse(images.Client, "west")
	}
	group, err := p.fixture.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "tc-unpublished", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	refuse(p.image, "west")
	if err := group.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if running, now := gatewayStart(t, ctx, p.fixture.Destination); !running || now != started {
		t.Fatal("a refused replacement stopped the gateway")
	}
}

// testReplaceGateway replaces the destination's gateway on the same build, or,
// if newer is set, the gateway of a pair of release older by one of newer.
func testReplaceGateway(t *testing.T, older, newer *harness.PairRelease) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	changedBuild := newer != nil
	var pair *gatewayPair
	var image, build string
	if changedBuild {
		pair = newMixedGatewayPair(t, ctx, *older, "")
		image, build = newer.Images.RGW, newer.Release
		requireGatewayBuild(t, ctx, pair.fixture.Destination, older.Release)
	} else {
		pair = newGatewayPair(t, ctx)
		image, build = pair.image, harness.NativeBinaryRelease(t, ctx, pair.fixture.Destination.Container, "/proc/1/exe")
	}
	fixture := pair.fixture
	pair.createBucket(t, ctx)
	written := pair.replicate(t, ctx, "before")
	pair.requireReplacementRefused(t, ctx)

	native, zones := pair.native(t, ctx), fixture.Zones()
	old, peer := fixture.Destination, fixture.Source
	oldID, peerID, peerEndpoint := old.GetContainerID(), peer.GetContainerID(), pair.east.Endpoint
	_, peerStarted := gatewayStart(t, ctx, peer)
	stale, err := fixture.ZonePath(ctx, "east", "west")
	if err != nil {
		t.Fatal(err)
	}

	// The descriptor's name is a copy: the successor must still answer under
	// the alias that the committed peer endpoint names.
	old.DaemonName = "display"
	pair.stopOldGateway(t, ctx, image)
	gap := putVersion(t, ctx, pair.east, "from-east", "east during the gap")
	var partial *rgw.Gateway
	if !changedBuild {
		partial = pair.startSuccessor(t, ctx, image)
	}
	successor, err := fixture.ReplaceGateway(ctx, image, "west")
	if err != nil {
		t.Fatal(err)
	}

	if partial != nil && successor != partial {
		t.Error("the retry started a second gateway")
	}
	if successor.GetContainerID() == oldID || onlyGateway(t, ctx, pair.clusters[1]) != successor || fixture.Destination != successor || fixture.Zones()[1].Gateway != successor {
		t.Fatal("the zone, the pair and the cluster do not name one new gateway")
	}
	if _, err := old.State(ctx); err == nil {
		t.Error("the old gateway container still exists")
	}
	requireGatewayBuild(t, ctx, successor, build)
	if successor.AccessKey != old.AccessKey || successor.SecretKey != old.SecretKey || successor.AccessKey == "" {
		t.Error("the new gateway lost the test user's credentials")
	}
	for i, zone := range fixture.Zones() {
		if zone.ID != zones[i].ID || zone.PeerEndpoint != zones[i].PeerEndpoint || zone.Zonegroup != zones[i].Zonegroup {
			t.Errorf("zone %s changed its identity", zone.Name)
		}
	}
	requireSameNative(t, native, pair.native(t, ctx))
	pair.resolve(t, ctx)
	if running, started := gatewayStart(t, ctx, fixture.Source); !running || started != peerStarted || fixture.Source.GetContainerID() != peerID || pair.east.Endpoint != peerEndpoint {
		t.Error("the replacement changed the peer gateway")
	}
	pair.requirePaths(t, ctx, stale)

	if _, err := fixture.WaitSyncReady(ctx, "west"); err != nil {
		t.Fatal(err)
	}
	waitVersion(t, ctx, pair.west, gap)
	written = append(written, gap)
	written = append(written, pair.replicate(t, ctx, "after")...)
	for _, v := range written {
		waitVersion(t, ctx, pair.east, v)
		waitVersion(t, ctx, pair.west, v)
	}
	requireSameNative(t, native, pair.native(t, ctx))
	pair.terminate(t, ctx)
}

// requirePaths checks that the zone path of the old gateway is refused and a
// new one works.
func (p *gatewayPair) requirePaths(t *testing.T, ctx context.Context, stale fault.ReplicationPath) {
	t.Helper()
	apply := func(path fault.ReplicationPath) (*fault.SiteLinkLease, error) {
		return fault.ApplySiteLinkProfile(ctx, fault.SiteLink{From: fault.Site{p.clusters[0]}, To: fault.Site{p.clusters[1]}, Paths: []fault.ReplicationPath{path}},
			fault.NetworkProfile{HelperImage: harness.NetemImage(t), Direction: fault.BothDirections, Delay: 5 * time.Millisecond})
	}
	if _, err := apply(stale); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("the path of the old gateway: %v", err)
	}
	fresh, err := p.fixture.ZonePath(ctx, "east", "west")
	if err != nil {
		t.Fatal(err)
	}
	lease, err := apply(fresh)
	if err != nil {
		t.Fatalf("the path of the new gateway: %v", err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
}

func testReplaceGatewayTermination(t *testing.T, started bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	pair := newGatewayPair(t, ctx)
	pair.stopOldGateway(t, ctx, pair.image)
	partial := pair.fixture.Destination
	if started {
		partial = pair.startSuccessor(t, ctx, pair.image)
	}
	pair.terminate(t, ctx)
	if _, err := partial.State(ctx); err == nil {
		t.Error("termination left the partial gateway's container")
	}
}
