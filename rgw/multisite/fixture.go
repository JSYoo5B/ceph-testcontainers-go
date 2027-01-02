package multisite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rgwhook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
)

// Config describes a two-zone realm in one zonegroup on fresh test clusters:
// Source is the metadata master and Destination the secondary, and both zones
// accept object writes. Use it when a test needs exactly that pair and lets
// the fixture name the realm and zones; use TopologyConfig for any other
// topology or when every zone is named. Setup clients use each cluster's RGW
// image unless SetupImage overrides it.
//
// Realm and the zone names default to generated names and Zonegroup to
// us-east-1; set the zone names when the test refers to zones by name (sync
// policies, ZoneAdmin, SyncStatus). A name that is set must be non-empty
// without surrounding space, a leading "-" or a control character, and the
// two zones must differ; Run refuses any other with ceph.ErrInvalidRequest
// before it runs a command.
type Config struct {
	Source, Destination                           *ceph.Container
	Realm, Zonegroup, SourceZone, DestinationZone string
	// SetupImage explicitly selects the RGW administration runtime. It does
	// not select a gateway image.
	SetupImage string
	// DestinationGatewayImage selects the image of the Destination gateway, for
	// a pair whose gateways run different builds from their first start. Empty
	// uses the image passed to Run, as the Source gateway always does. An image
	// that either cluster selects for another role is refused, as Run's image
	// is; a custom image is accepted, and acceptance does not establish the
	// version it runs. It does not change an administration image.
	DestinationGatewayImage string
	// Timing selects startup polling and the sync lease period for every
	// gateway this fixture owns.
	Timing TimingProfile
}

// realmSpec is the input of the one realm builder, translated from a Config
// or a TopologyConfig with every name complete and validated. Source and
// SourceZone are the metadata master in zonegroup Zonegroup, Destination and
// DestinationZone the first other zone in destinationZonegroup, and more the
// remaining zones in order, each with its zonegroup. suffix makes the
// fixture's generated names unique.
type realmSpec struct {
	Source, Destination                                                 *ceph.Container
	Realm, Zonegroup, SourceZone, DestinationZone, destinationZonegroup string
	SetupImage, destinationGatewayImage                                 string
	Timing                                                              TimingProfile
	more                                                                []ZoneConfig
	suffix                                                              string
}

// zones lists every zone of the spec, the metadata master first.
func (s realmSpec) zones() []ZoneConfig {
	return append([]ZoneConfig{
		{Name: s.SourceZone, Zonegroup: s.Zonegroup, Cluster: s.Source},
		{Name: s.DestinationZone, Zonegroup: s.destinationZonegroup, Cluster: s.Destination},
	}, s.more...)
}

// Fixture owns one gateway and CLI client per zone: two from Run, and one more
// for each WithTopologyConfig zone, AddZone or AddZonegroup. Bridge mode adds a
// private HTTP network; host mode uses allocated gateway ports on the Docker
// host. Source and Destination expose matching ordinary S3 test credentials.
// Pair fields keep describing the original pair after removal. Use Zones
// for current membership.
type Fixture struct {
	syncBase  map[string]any
	syncOwned map[[2]string]*rgwSyncGroupState
	// syncPublications are the periods that SyncGroup.Apply has asked the
	// master to stage since the last publication it confirmed. Any of them can
	// be the staging or current period although its Apply returned an error.
	syncPublications                         []map[string]any
	Source, Destination                      *rgw.Gateway
	RealmID, SourceZoneID, DestinationZoneID string
	// realm is how the fixture reaches the realm: the configuration, the
	// pair's CLI clients and peer URLs, the system credentials and each added
	// zone's zonegroup.
	realm rgwRealmAccess
	// topology is the zones and zonegroups the fixture added or removed after
	// the pair, their native identities and the gateways awaiting a reload.
	topology    rgwZoneTopology
	owned       multicluster.Resources
	topologyMu  sync.Mutex
	httpNetwork *testcontainers.DockerNetwork
	enrolled    map[string]enrolledGateway
	closed      bool
	syncWrites  mutation.Fence
	// clientReleases are the releases of the zones' CLI clients.
	clientReleases gwbase.Releases
}

// clientRelease returns the release of zone's CLI client, which runs the
// zone's radosgw-admin commands. SetupImage can select another one than the
// zone's cluster or gateway runs.
func (f *Fixture) clientRelease(ctx context.Context, zone *rgwZoneState) (gwbase.Release, error) {
	return f.clientReleases.Read(ctx, zone.client, "radosgw-admin")
}

// String names the fixture by its realm, without the system credentials or
// the S3 test keys.
func (f *Fixture) String() string {
	if f == nil {
		return "RGW multisite fixture <nil>"
	}
	return "RGW multisite fixture " + f.realm.config.Realm
}

// GoString formats the fixture like String, so %#v does not print the
// system credentials.
func (f *Fixture) GoString() string { return f.String() }

// Format prints String for every verb and flag, so no verb, such as %d or %t,
// walks the fields. The methods have pointer receivers because a Fixture
// holds a mutex and is only handed out as *Fixture.
func (f *Fixture) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, f.String()) }

// rgwRealmAccess runs radosgw-admin in the realm. The configuration, the
// pair's clients and URLs and the system credentials are fixed once setup has
// recorded them. zoneGroups, the zonegroup of each added zone, is guarded by
// scopeMu, because commands resolve it without the topology lock.
type rgwRealmAccess struct {
	config                          realmSpec
	sourceClient, destinationClient testcontainers.Container
	sourceURL, destinationURL       string
	system                          systemCredentials
	scopeMu                         sync.RWMutex
	zoneGroups                      map[string]string
}

// systemCredentials holds the realm system user's keys in a closure. fmt
// prints a function as its address for every verb, and formatting a Fixture
// value reaches neither the pointer-receiver Format nor any method of an
// unexported field, so this keeps the keys out of every formatted fixture.
type systemCredentials func() (access, secret string)

// systemKeys returns the systemCredentials of access and secret.
func systemKeys(access, secret string) systemCredentials {
	return func() (string, string) { return access, secret }
}

// systemAccess and systemSecret return the system user's keys, "" before
// setup recorded them.
func (r *rgwRealmAccess) systemAccess() string {
	if r.system == nil {
		return ""
	}
	access, _ := r.system()
	return access
}

func (r *rgwRealmAccess) systemSecret() string {
	if r.system == nil {
		return ""
	}
	_, secret := r.system()
	return secret
}

// rgwZoneTopology is the realm topology beyond the original pair: the added
// zones, the removals in progress, each zonegroup's native ID and master
// zone, whether the pair's bootstrap staging period still needs
// canonicalizing and an unfinished gateway replacement. An interrupted gateway reload is recorded with the
// gateway's cluster, as every RGW restart is (gwbase.RestartTarget). It is guarded
// by Fixture.topologyMu, or owned by setup before the fixture is shared.
type rgwZoneTopology struct {
	additional              map[string]*rgwZoneState
	removed                 map[string]*rgwZoneRemoval
	groupIDs                map[string]string
	groupMasters            map[string]string
	bootstrapStagingPending bool
	// loading is the committed period that every zone holds and the next
	// reload loads into the gateways.
	loading periodVersion
	// replacement is the unfinished ReplaceGateway, nil when there is none.
	replacement *gatewayReplacement
}

// Option carries the realm configuration of a fixture to Run: a two-zone
// Config (WithConfig) or any TopologyConfig (WithTopologyConfig). Both build the
// realm the same way; they differ in their defaults and in how they name the
// zones. It is not a container customization: its Customize does nothing, so
// it never reaches a gateway.
type Option struct {
	config   *Config
	topology *TopologyConfig
}

// spec translates the carried configuration into the realm builder's input.
func (o Option) spec() (realmSpec, error) {
	switch {
	case o.topology != nil:
		return topologySpec(*o.topology)
	case o.config != nil:
		return pairSpec(*o.config, generatedSuffix())
	}
	return realmSpec{}, servicehook.Invalid(errors.New("RGW multisite Option must come from WithConfig or WithTopologyConfig"))
}

// generatedSuffix makes the generated names of one fixture unique.
func generatedSuffix() string { return strings.ReplaceAll(uuid.NewString(), "-", "")[:12] }

// Customize implements testcontainers.ContainerCustomizer.
func (Option) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// WithConfig carries a two-zone realm on two existing clusters to Run, with
// generated names for the realm and zones that Config leaves empty.
//
//purpose:construction
func WithConfig(config Config) Option { return Option{config: &config} }

// WithTopology passes the same settings to Run as WithTopologyConfig.
//
// Deprecated: As of v1.4.0, use WithTopologyConfig.
//
//purpose:construction
func WithTopology(config TopologyConfig) Option { return WithTopologyConfig(config) }

// WithTopologyConfig carries a realm of at least two named zones, in one or several
// zonegroups, to Run. It fits any topology, including a pair whose zones the
// test names. The zone lists are copied.
//
//purpose:construction
func WithTopologyConfig(config TopologyConfig) Option {
	config.Zones = slices.Clone(config.Zones)
	config.Zonegroups = slices.Clone(config.Zonegroups)
	for i := range config.Zonegroups {
		config.Zonegroups[i].Zones = slices.Clone(config.Zonegroups[i].Zones)
	}
	return Option{topology: &config}
}

// Run configures native RGW multisite on existing clusters. Exactly one
// WithConfig or WithTopologyConfig among opts selects the realm; the other
// customizers apply to every gateway, last. Do not replace required
// networking or commands. A non-nil result returned with an error must still
// be terminated. The clusters must not already serve standalone RGW traffic.
// All clusters must use the same network mode. Host mode advertises the
// configured daemon-host addresses, which must be mutually reachable.
// img is the gateway image and is required; Config.DestinationGatewayImage
// overrides it for the Destination gateway of a WithConfig pair. Setup clients
// use each cluster's RGW image unless SetupImage explicitly overrides it.
//
// With WithTopologyConfig the initial master becomes Source and the first remaining
// zone becomes Destination; Zones returns all sites.
//
// Use fresh clusters from ceph.Run, without gateways or RGW configuration.
// WithConfig creates one ordinary S3 test user on the master; both gateways
// expose its keys in AccessKey and SecretKey, and their Region is the zonegroup
// name. Run returns after issuing the keys on the master. Before a client uses
// them on a secondary, call WaitSyncReady(ctx, secondaryZone) to wait for
// user metadata to replicate there.
//
// The two-zone setup, and each further WithTopologyConfig zone, is bounded by
// six minutes in addition to ctx. On Ceph 19.2.6 the master gateway refuses
// the realm pull of a secondary zone unless the test binary is built with the
// ceph_bug_79803 tag.
//
// Timing.IncrementalSync fixes qualified idle polling for each owned gateway
// from startup, including subsequently added zones, on the patches that the
// daemon timing guide lists. It preserves the fixture's sync lease duration.
// Timing.SyncLeasePeriod replaces that duration on every release.
//
//purpose:construction
func Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Fixture, error) {
	carrier, opts, err := multicluster.SplitConfig[Option]("RGW multisite", "WithConfig or WithTopologyConfig", opts)
	if err != nil {
		return nil, err
	}
	spec, err := carrier.spec()
	if err != nil {
		return nil, err
	}
	return buildRealm(ctx, img, spec, opts...)
}

// buildRealm is the one realm builder behind WithConfig and WithTopologyConfig: it
// configures the pair of spec, then joins its further zones. A non-nil result
// on error owns partial resources and needs cleanup.
func buildRealm(ctx context.Context, image string, spec realmSpec, opts ...testcontainers.ContainerCustomizer) (*Fixture, error) {
	if err := spec.Timing.validate(); err != nil {
		return nil, err
	}
	setup, err := prepareRealm(ctx, image, spec)
	if err != nil {
		return nil, err
	}
	f, err := runPair(ctx, image, setup, opts...)
	if err != nil {
		return f, err
	}
	for _, zone := range spec.more {
		f.topologyMu.Lock()
		_, exists := f.topology.groupIDs[zone.Zonegroup]
		_, err := f.addZone(ctx, image, zone, !exists, opts...)
		f.topologyMu.Unlock()
		if err != nil {
			return f, err
		}
	}
	return f, nil
}

// runPair configures the two-zone realm of setup, bounded by six minutes.
func runPair(ctx context.Context, image string, setup pairSetup, opts ...testcontainers.ContainerCustomizer) (*Fixture, error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	f := newPairFixture(setup.config)
	bridge, err := f.startPairClients(ctx, setup)
	if err != nil {
		return f, err
	}
	if err := f.bootstrapSourceZone(ctx, image, setup, bridge, opts...); err != nil {
		return f, err
	}
	if err := f.joinDestinationZone(ctx, setup.destinationGatewayImage, setup, bridge, opts...); err != nil {
		return f, err
	}
	if err := f.recordPairIdentities(ctx); err != nil {
		return f, err
	}
	// With separate zonegroups, the source gateway started against a period
	// whose zonegroup map the destination's new group has since changed.
	reload := setup.config.destinationZonegroup != setup.config.Zonegroup
	if err := f.finishPairBootstrap(ctx, reload); err != nil {
		return f, err
	}
	return f, f.issueS3Credentials(ctx, setup.config.suffix)
}

// pairSetup is a validated realm request: the complete spec and what each
// cluster of its pair provides.
type pairSetup struct {
	config                                    realmSpec
	sourceHostNetwork, destinationHostNetwork bool
	sourceClientImage, destinationClientImage string
	destinationGatewayImage                   string
}

// prepareRealm validates every cluster of spec before anything is created:
// each pair of clusters, the gateway images and that each cluster is fresh.
func prepareRealm(ctx context.Context, image string, spec realmSpec) (pairSetup, error) {
	zones := spec.zones()
	for i, zone := range zones {
		for j := range i {
			if err := multicluster.ValidatePair(ctx, image, zones[j].Cluster, zone.Cluster); err != nil {
				return pairSetup{}, fmt.Errorf("RGW zones %s/%s: %w", zones[j].Name, zone.Name, err)
			}
		}
		if err := multicluster.RequireRoleImage(image, multicluster.RoleRGW, zone.Cluster); err != nil {
			return pairSetup{}, fmt.Errorf("RGW zone %s gateway image: %w", zone.Name, err)
		}
	}
	destinationGatewayImage, err := rgwDestinationGatewayImage(spec.destinationGatewayImage, image, zones)
	if err != nil {
		return pairSetup{}, err
	}
	config := spec
	sourceFacts, err := ceph.FactsOf(config.Source)
	if err != nil {
		return pairSetup{}, err
	}
	destinationFacts, err := ceph.FactsOf(config.Destination)
	if err != nil {
		return pairSetup{}, err
	}
	setup := pairSetup{sourceHostNetwork: sourceFacts.UsesHostNetwork, destinationHostNetwork: destinationFacts.UsesHostNetwork, destinationGatewayImage: destinationGatewayImage}
	if setup.sourceClientImage, err = rgwSetupImage(config.SetupImage, sourceFacts.Images.RGW); err != nil {
		return pairSetup{}, err
	}
	if setup.destinationClientImage, err = rgwSetupImage(config.SetupImage, destinationFacts.Images.RGW); err != nil {
		return pairSetup{}, err
	}
	for _, zone := range zones {
		if err := ensureFreshRGWCluster(ctx, zone.Cluster); err != nil {
			return pairSetup{}, err
		}
	}
	setup.config = config
	return setup, nil
}

// rgwDestinationGatewayImage returns the image of the pair's second gateway:
// shared, which the caller has checked, unless override names another one. An
// override is checked against each cluster by itself, because one check of all
// would accept an image that is the rgw image of one and another role's of
// another.
func rgwDestinationGatewayImage(override, shared string, zones []ZoneConfig) (string, error) {
	if override == "" {
		return shared, nil
	}
	if strings.TrimSpace(override) == "" {
		return "", servicehook.Invalid(errors.New("RGW destination gateway image must not be blank"))
	}
	for _, zone := range zones {
		if err := multicluster.RequireRoleImage(override, multicluster.RoleRGW, zone.Cluster); err != nil {
			return "", fmt.Errorf("RGW destination gateway image: %w", err)
		}
	}
	return override, nil
}

// pairSpec translates a WithConfig pair: it fills the default realm,
// zonegroup and zone names from suffix, puts both zones in that zonegroup and
// refuses names radosgw-admin would misread before any command.
func pairSpec(config Config, suffix string) (realmSpec, error) {
	if config.Realm == "" {
		config.Realm = "tc-multicluster-" + suffix
	}
	if config.Zonegroup == "" {
		config.Zonegroup = "us-east-1"
	}
	if config.SourceZone == "" {
		config.SourceZone = "tc-primary-" + suffix
	}
	if config.DestinationZone == "" {
		config.DestinationZone = "tc-secondary-" + suffix
	}
	for _, name := range []string{config.Realm, config.Zonegroup, config.SourceZone, config.DestinationZone} {
		if !validRGWZoneName(name) {
			return realmSpec{}, servicehook.Invalid(errors.New("invalid RGW realm/zone name"))
		}
	}
	if config.SourceZone == config.DestinationZone {
		return realmSpec{}, servicehook.Invalid(errors.New("RGW zones must be distinct"))
	}
	return realmSpec{
		Source: config.Source, Destination: config.Destination,
		Realm: config.Realm, Zonegroup: config.Zonegroup, SourceZone: config.SourceZone, DestinationZone: config.DestinationZone,
		destinationZonegroup: config.Zonegroup, SetupImage: config.SetupImage, destinationGatewayImage: config.DestinationGatewayImage, Timing: config.Timing, suffix: suffix,
	}, nil
}

func newPairFixture(config realmSpec) *Fixture {
	f := &Fixture{realm: rgwRealmAccess{config: config, zoneGroups: map[string]string{config.SourceZone: config.Zonegroup, config.DestinationZone: config.destinationZonegroup}}, topology: rgwZoneTopology{bootstrapStagingPending: true, groupIDs: make(map[string]string), groupMasters: map[string]string{config.Zonegroup: config.SourceZone}}}
	if config.destinationZonegroup != config.Zonegroup {
		f.topology.groupMasters[config.destinationZonegroup] = config.DestinationZone
	}
	return f
}

// startPairClients creates the bridge network of a bridge-mode pair and both
// CLI clients. Everything it creates is owned by f before an error returns.
func (f *Fixture) startPairClients(ctx context.Context, setup pairSetup) (*testcontainers.DockerNetwork, error) {
	var bridge *testcontainers.DockerNetwork
	peerNetwork := ""
	if !setup.sourceHostNetwork {
		var err error
		// Keep published S3 traffic on the cluster bridge. Docker Desktop may
		// forward host ports to any externally routed gateway attachment.
		bridge, err = dockerbridge.NewInternal(ctx)
		if bridge != nil {
			f.httpNetwork = bridge
			f.owned.AddCleanup("remove RGW HTTP bridge", func(cleanupCtx context.Context) error {
				return multicluster.IgnoreMissing(bridge.Remove(cleanupCtx))
			})
		}
		if err != nil {
			return nil, fmt.Errorf("create RGW HTTP bridge: %w", err)
		}
		peerNetwork = bridge.Name
	}
	var err error
	if f.realm.sourceClient, err = multicluster.RunClient(ctx, setup.sourceClientImage, setup.config.Source, peerNetwork, &f.owned); err != nil {
		return nil, err
	}
	if f.realm.destinationClient, err = multicluster.RunClient(ctx, setup.destinationClientImage, setup.config.Destination, peerNetwork, &f.owned); err != nil {
		return nil, err
	}
	return bridge, nil
}

func pairAliases(suffix string) (source, destination string) {
	return "rgw-primary-" + suffix, "rgw-secondary-" + suffix
}

// bootstrapSourceZone creates the realm, the master zonegroup and zone, with
// the endpoint its gateway will serve, and the system user on the source,
// then starts its gateway.
func (f *Fixture) bootstrapSourceZone(ctx context.Context, image string, setup pairSetup, bridge *testcontainers.DockerNetwork, opts ...testcontainers.ContainerCustomizer) error {
	sourceAlias, destinationAlias := pairAliases(setup.config.suffix)
	source, err := reserveZoneEndpoint(ctx, setup.config.Source, setup.sourceHostNetwork, sourceAlias)
	if err != nil {
		return err
	}
	defer source.releaseUnused(ctx)
	f.realm.sourceURL, f.realm.destinationURL = source.endpoint, bridgeEndpoint(destinationAlias)
	f.realm.system = systemKeys(strings.ReplaceAll(uuid.NewString(), "-", ""), uuid.NewString()+uuid.NewString())
	if err := f.realm.runZoneCommands(ctx, f.realm.sourceClient, f.realm.config.SourceZone, [][]string{
		{"realm", "create", "--default"},
		rgwEndpointArgs([]string{"zonegroup", "create", "--master", "--default"}, f.realm.sourceURL),
		rgwEndpointArgs([]string{"zone", "create", "--master", "--default"}, f.realm.sourceURL),
		{"user", "create", "--uid", "tc-sync-" + setup.config.suffix, "--display-name", "Testcontainers multisite sync", "--system", "--access-key", f.realm.systemAccess(), "--secret-key", f.realm.systemSecret()},
		{"zone", "modify", "--access-key", f.realm.systemAccess(), "--secret", f.realm.systemSecret()},
		{"period", "update", "--commit"},
	}); err != nil {
		return err
	}
	f.Source, err = f.runGateway(ctx, image, setup.config.Source, bridge, sourceAlias, f.realm.config.SourceZone, source.start, opts...)
	return err
}

// joinDestinationZone joins the destination, with the endpoint its gateway
// will serve, to the realm through the source, then starts its gateway.
func (f *Fixture) joinDestinationZone(ctx context.Context, image string, setup pairSetup, bridge *testcontainers.DockerNetwork, opts ...testcontainers.ContainerCustomizer) error {
	newGroup := ""
	if f.realm.config.destinationZonegroup != f.realm.config.Zonegroup {
		newGroup = f.realm.config.destinationZonegroup
	}
	_, destinationAlias := pairAliases(setup.config.suffix)
	destination, err := reserveZoneEndpoint(ctx, setup.config.Destination, setup.destinationHostNetwork, destinationAlias)
	if err != nil {
		return err
	}
	defer destination.releaseUnused(ctx)
	f.realm.destinationURL = destination.endpoint
	if err := f.realm.joinZone(ctx, zoneJoin{client: f.realm.destinationClient, zone: f.realm.config.DestinationZone, masterURL: f.realm.sourceURL, endpoint: f.realm.destinationURL, newGroup: newGroup}); err != nil {
		return err
	}
	f.Destination, err = f.runGateway(ctx, image, setup.config.Destination, bridge, destinationAlias, f.realm.config.DestinationZone, destination.start, opts...)
	return err
}

// zoneEndpoint is the peer endpoint that a zone's gateway will serve, known
// before the gateway exists, so that the zone is committed with it and the
// gateway's first start already loads a period that contains it. A bridge
// gateway serves its alias in the HTTP bridge. A host gateway serves a host
// port reserved for it, and start starts it on that port.
type zoneEndpoint struct {
	endpoint string
	start    rgwhook.GatewayStart
	release  func(context.Context) error
}

// bridgeEndpoint is the peer endpoint of the gateway with alias in the HTTP
// bridge.
func bridgeEndpoint(alias string) string {
	return "http://" + net.JoinHostPort(alias, strconv.Itoa(gwbase.BridgeHTTPPort))
}

func reserveZoneEndpoint(ctx context.Context, cluster *ceph.Container, hostNetwork bool, alias string) (zoneEndpoint, error) {
	if !hostNetwork {
		return zoneEndpoint{endpoint: bridgeEndpoint(alias)}, nil
	}
	endpoint, start, release, err := rgwhook.ReserveGatewayPort(ctx, cluster)
	if err != nil {
		return zoneEndpoint{}, err
	}
	return zoneEndpoint{endpoint: endpoint, start: start, release: release}, nil
}

// releaseUnused frees a host port reservation that no gateway took. The
// cluster's Terminate frees one whose release failed.
func (z zoneEndpoint) releaseUnused(ctx context.Context) {
	if z.release == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	_ = z.release(ctx)
}

// recordPairIdentities reads the native realm, zone and zonegroup IDs and
// requires the destination to have joined the source's realm as a distinct
// zone.
func (f *Fixture) recordPairIdentities(ctx context.Context) error {
	for _, item := range []struct {
		client       testcontainers.Container
		zone, entity string
		target       *string
	}{
		{f.realm.sourceClient, f.realm.config.SourceZone, "realm", &f.RealmID},
		{f.realm.sourceClient, f.realm.config.SourceZone, "zone", &f.SourceZoneID},
		{f.realm.destinationClient, f.realm.config.DestinationZone, "zone", &f.DestinationZoneID},
	} {
		id, err := f.realm.nativeID(ctx, item.client, item.zone, item.entity)
		if err != nil {
			return err
		}
		if id == "" {
			return fmt.Errorf("invalid RGW %s identity", item.entity)
		}
		*item.target = id
	}
	destinationRealm, err := f.realm.nativeID(ctx, f.realm.destinationClient, f.realm.config.DestinationZone, "realm")
	if err != nil {
		return err
	}
	if destinationRealm != f.RealmID || f.SourceZoneID == f.DestinationZoneID {
		return fmt.Errorf("RGW multisite realm/zone identities do not match the requested topology")
	}
	for _, zone := range f.zoneStates() {
		id, err := f.realm.nativeID(ctx, zone.client, zone.Name, "zonegroup")
		if err != nil {
			return err
		}
		if id == "" {
			return fmt.Errorf("invalid RGW zonegroup identity")
		}
		f.topology.groupIDs[zone.Zonegroup] = id
	}
	return nil
}

// finishPairBootstrap waits until both zones commit the same period and
// leaves a canonical staging snapshot. With reload, it loads the verified
// final period into both gateways before S3 operations are admitted instead
// of racing asynchronous reload.
func (f *Fixture) finishPairBootstrap(ctx context.Context, reload bool) error {
	if err := f.waitZonePeriods(ctx, f.zoneStates()[0], f.zoneStates()); err != nil {
		return err
	}
	// A secondary commits its own staging object remotely. The master can
	// retain its earlier source-only staging object after the final current
	// period includes both zones. Finish the fresh bootstrap with a canonical
	// unpublished staging snapshot so later guarded policy updates can proceed.
	if err := f.canonicalizeBootstrapStaging(ctx); err != nil {
		return err
	}
	if !reload {
		return nil
	}
	if err := f.realm.waitZoneMetadataBootstrap(ctx, f.zoneStates()[0], f.zoneStates()); err != nil {
		return err
	}
	return f.topology.reloadZoneGateways(ctx, f.zoneStates(), nil)
}

// issueS3Credentials creates the ordinary S3 test user on the master and
// gives its single key to both gateways.
func (f *Fixture) issueS3Credentials(ctx context.Context, suffix string) error {
	user, err := f.realm.admin(ctx, f.realm.sourceClient, f.realm.config.SourceZone, "user", "create", "--uid", "tc-user-"+suffix, "--display-name", "Testcontainers multicluster S3 user")
	if err != nil {
		return err
	}
	access, secret, err := gwbase.CreatedKeyPair(user)
	if err != nil {
		return fmt.Errorf("invalid RGW S3 test credentials: %w", err)
	}
	setGatewayCredentials(f.realm.config.Source, f.Source, access, secret)
	setGatewayCredentials(f.realm.config.Destination, f.Destination, access, secret)
	return nil
}

// setGatewayCredentials gives gateway, which cluster already publishes, the
// fixture's S3 test key. It holds the cluster mutex, under which the cluster
// reads its gateways' credentials for diagnostic redaction. A nil cluster is
// a descriptor that no cluster publishes.
func setGatewayCredentials(cluster *ceph.Container, gateway *rgw.Gateway, access, secret string) {
	if cluster != nil {
		servicehook.Lock(cluster)
		defer servicehook.Unlock(cluster)
	}
	gateway.AccessKey, gateway.SecretKey = access, secret
}

// zoneJoin is a fresh zone joining the realm through its CLI client: it pulls
// the realm from the metadata master, creates the zone (with newGroup, first
// that zonegroup, with the zone as its master) and commits the period.
// endpoint is the peer endpoint that the zone's gateway will serve.
type zoneJoin struct {
	client                              testcontainers.Container
	zone, masterURL, endpoint, newGroup string
}

func (r *rgwRealmAccess) joinZone(ctx context.Context, join zoneJoin) error {
	if err := r.runZoneCommands(ctx, join.client, join.zone, [][]string{
		{"realm", "pull", "--url", join.masterURL, "--access-key", r.systemAccess(), "--secret", r.systemSecret()},
		{"realm", "default"},
	}); err != nil {
		return err
	}
	// Quincy 17.2.8 skips zonegroup realm inheritance when a realm name
	// is supplied, but zone create stores only the explicit realm ID.
	// Bind the new zone to the realm we just pulled before committing it.
	realmID, err := r.nativeID(ctx, join.client, join.zone, "realm")
	if err != nil {
		return err
	}
	if realmID == "" {
		return fmt.Errorf("pulled RGW realm has no readable ID")
	}
	var commands [][]string
	create := []string{"zone", "create", "--realm-id", realmID, "--access-key", r.systemAccess(), "--secret", r.systemSecret()}
	if join.newGroup != "" {
		commands = append(commands, rgwEndpointArgs([]string{"zonegroup", "create", "--api-name", join.newGroup}, join.endpoint))
		create = append(create, "--master")
	}
	commands = append(commands, rgwEndpointArgs(create, join.endpoint), []string{"period", "update", "--commit"})
	return r.runZoneCommands(ctx, join.client, join.zone, commands)
}

func (r *rgwRealmAccess) runZoneCommands(ctx context.Context, client testcontainers.Container, zone string, commands [][]string) error {
	for _, command := range commands {
		if _, err := r.admin(ctx, client, zone, command...); err != nil {
			return err
		}
	}
	return nil
}

// nativeID reads the id of the zone's native realm, zonegroup or zone
// document. A document without a readable id returns an empty ID and no error.
func (r *rgwRealmAccess) nativeID(ctx context.Context, client testcontainers.Container, zone, entity string) (string, error) {
	data, err := r.admin(ctx, client, zone, entity, "get")
	if err != nil {
		return "", err
	}
	var native struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return "", nil
	}
	return native.ID, nil
}

// An empty override lets each zone select its cluster's RGW administration
// runtime, including zones added after initial setup.
func rgwSetupImage(override, clusterRGWImage string) (string, error) {
	image := override
	if image == "" {
		image = clusterRGWImage
	}
	if strings.TrimSpace(image) == "" {
		return "", servicehook.Invalid(fmt.Errorf("RGW setup image must not be empty"))
	}
	return image, nil
}

// Only secondaries forward bucket creates to the metadata master. All
// gateways can serve data log reads from peers, including after restart.
func gatewayCompatibility(secondary bool) testcontainers.ContainerCustomizer {
	const signer, beast = "CEPH_RGW_FORWARD_V2", "CEPH_RGW_SYNC_BEAST"
	return testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
		if req.Env[signer] != "" {
			return servicehook.Invalid(errors.New("RGW forwarding signer is selected by the multisite build"))
		}
		if req.Env[beast] != "" {
			return servicehook.Invalid(errors.New("RGW Beast request mode is selected by the multisite build"))
		}
		if req.Env == nil && (synchronousBeast || secondary && forwardV2) {
			req.Env = make(map[string]string)
		}
		if secondary && forwardV2 {
			req.Env[signer] = "1"
		}
		if synchronousBeast {
			req.Env[beast] = "1"
		}
		return nil
	})
}

// runGateway starts zone's gateway with start, the starter of a reserved host
// port, or with rgw.Start when start is nil.
func (f *Fixture) runGateway(ctx context.Context, image string, cluster *ceph.Container, bridge *testcontainers.DockerNetwork, alias, zone string, start rgwhook.GatewayStart, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
	moduleOpts := []testcontainers.ContainerCustomizer{testcontainers.WithImage(image)}
	if bridge != nil {
		moduleOpts = append(moduleOpts, network.WithNetwork([]string{alias}, bridge))
	}
	if start == nil {
		start = func(ctx context.Context, config rgw.Config, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
			return rgw.Start(ctx, cluster, config, opts...)
		}
	}
	opts = append(slices.Clone(opts), gatewayCompatibility(zone != f.realm.config.SourceZone))
	gateway, err := start(ctx, rgw.Config{
		Name: alias, Realm: f.realm.config.Realm, Zonegroup: f.realm.zoneGroupName(zone), Zone: zone,
		Region: f.realm.zoneGroupName(zone), SkipUserCreation: true,
	}, f.realm.config.Timing.gatewayOptions(moduleOpts, opts)...)
	if gateway != nil {
		if cluster == nil {
			// A caller-supplied starter without a cluster has no registration.
			f.owned.AddContainer(gateway.Container)
		} else {
			f.owned.AddCleanup("remove RGW gateway", func(cleanupCtx context.Context) error {
				gateways, err := rgw.Gateways(cleanupCtx, cluster)
				if err != nil {
					return err
				}
				// RemoveZone may already have removed this exact descriptor.
				if !slices.Contains(gateways, gateway) {
					return nil
				}
				return gateway.Remove(cleanupCtx)
			})
		}
	}
	if err != nil {
		return gateway, fmt.Errorf("run RGW zone %s: %w", zone, err)
	}
	return gateway, f.confirmGateway(ctx, gateway, zone, alias, bridge != nil && cluster != nil)
}

// enrolledGateway is the fixture's own record of the gateway it started for a
// zone on the HTTP bridge: the descriptor, its container and the alias that the
// committed peer endpoint names. The pair's exported fields and a descriptor's
// fields are writable, so they do not establish which gateway that is.
type enrolledGateway struct {
	gateway   *rgw.Gateway
	id, alias string
}

func enrollGateway(gateway *rgw.Gateway, alias string) enrolledGateway {
	return enrolledGateway{gateway: gateway, id: gateway.GetContainerID(), alias: alias}
}

// intact reports whether the descriptor still holds the recorded container.
func (e enrolledGateway) intact() bool {
	return e.gateway != nil && e.gateway.Container != nil && e.id != "" && e.gateway.GetContainerID() == e.id
}

// confirmGateway verifies the timing profile of zone's started gateway and,
// when it is on the HTTP bridge, enrolls it, which zone paths and gateway
// replacements check.
func (f *Fixture) confirmGateway(ctx context.Context, gateway *rgw.Gateway, zone, alias string, bridged bool) error {
	if err := f.realm.config.Timing.verifyGateway(ctx, gateway); err != nil {
		return fmt.Errorf("verify RGW zone %s timing: %w", zone, err)
	}
	if bridged {
		if f.enrolled == nil {
			f.enrolled = make(map[string]enrolledGateway)
		}
		f.enrolled[zone] = enrollGateway(gateway, alias)
	}
	return nil
}

func rgwEndpointArgs(args []string, endpoint string) []string {
	if endpoint != "" {
		args = append(args, "--endpoints", endpoint)
	}
	return args
}

func (r *rgwRealmAccess) admin(ctx context.Context, client testcontainers.Container, zone string, args ...string) ([]byte, error) {
	return r.adminInGroup(ctx, client, r.zoneGroupName(zone), zone, args...)
}

// adminInGroup runs radosgw-admin in client, a setup client that the fixture
// recorded for its cluster, as gwbase.AdminPrefix does.
func (r *rgwRealmAccess) adminInGroup(ctx context.Context, client testcontainers.Container, group, zone string, args ...string) ([]byte, error) {
	data, _, err := gwbase.AdminPrefix(ctx, nil, client, 0, adminArgv(gwbase.AdminArgv(gwbase.Scope{Realm: r.config.Realm, Zonegroup: group, Zone: zone}, args...)))
	return data, err
}

// adminArgv is the radosgw-admin command line argv as a fixture CLI client
// runs it: with remoteSigning after the program name.
func adminArgv(argv []string) []string {
	if len(remoteSigning) == 0 || len(argv) == 0 {
		return argv
	}
	return slices.Insert(slices.Clone(argv), 1, remoteSigning...)
}

func (r *rgwRealmAccess) zoneGroupName(zone string) string {
	r.scopeMu.RLock()
	defer r.scopeMu.RUnlock()
	if group := r.zoneGroups[zone]; group != "" {
		return group
	}
	return r.config.Zonegroup
}

func ensureFreshRGWCluster(ctx context.Context, cluster *ceph.Container) error {
	gateways, err := rgw.Gateways(ctx, cluster)
	if err != nil {
		return fmt.Errorf("inspect RGW storage gateways: %w", err)
	}
	if len(gateways) != 0 {
		return servicehook.Invalid(fmt.Errorf("RGW topology requires fresh storage clusters without existing gateways"))
	}
	data, err := cluster.Ceph(ctx, "osd", "pool", "ls", "--format", "json")
	if err != nil {
		return fmt.Errorf("inspect RGW storage cluster: %w", err)
	}
	var pools []string
	if err := json.Unmarshal(data, &pools); err != nil {
		return fmt.Errorf("invalid RGW storage pool list: %w", err)
	}
	if slices.Contains(pools, ".rgw.root") {
		return servicehook.Invalid(fmt.Errorf("RGW topology requires fresh storage clusters without existing RGW configuration"))
	}
	return nil
}

// PullSourcePeriod imports the destination's realm and current committed
// period into the source cluster, using private system-user credentials.
// Native realm pull updates the realm's current-period pointer and reflects
// its zonegroups; period pull alone only stores the fetched period. After a
// metadata master change, fence the former master before calling this method
// and restart its gateway afterwards. This does not promote a zone or restart
// a gateway automatically.
//
// It waits for other topology operations within ctx. Calling it on a
// terminated fixture returns ceph.ErrInvalidRequest.
//
//purpose:condition
func (f *Fixture) PullSourcePeriod(ctx context.Context) error {
	if f == nil {
		return servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	return f.PullPeriod(ctx, f.realm.config.SourceZone, f.realm.config.DestinationZone)
}

// PullDestinationPeriod imports the source's realm and current committed
// period into the destination cluster, including the current-period pointer
// and reflected zonegroups. Use it to recover a fenced destination after a
// planned failback; promotion and gateway restart remain caller decisions.
//
// It waits for other topology operations within ctx. Calling it on a
// terminated fixture returns ceph.ErrInvalidRequest.
//
//purpose:condition
func (f *Fixture) PullDestinationPeriod(ctx context.Context) error {
	if f == nil {
		return servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	return f.PullPeriod(ctx, f.realm.config.DestinationZone, f.realm.config.SourceZone)
}

// PullPeriod imports the realm and current committed period of the owned
// zone fromZone into the owned zone zone, through zone's CLI client and
// fromZone's peer endpoint, using private system-user credentials, as
// PullSourcePeriod and PullDestinationPeriod do for the two zones of Run. It
// reaches every zone of a topology, including those that WithTopologyConfig,
// AddZone and AddZonegroup added. Native realm pull updates the realm's
// current-period pointer and reflects its zonegroups. Fencing a former
// metadata master, promotion and gateway restart remain caller decisions.
//
// It waits for other topology operations within ctx. An unknown or equal
// zone name, and a terminated fixture, return ceph.ErrInvalidRequest.
//
//purpose:condition
func (f *Fixture) PullPeriod(ctx context.Context, zone, fromZone string) error {
	if f == nil {
		return servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	return f.pullPeriod(ctx, func() (testcontainers.Container, string, string, error) {
		if zone == fromZone {
			return nil, "", "", servicehook.Invalid(errors.New("RGW period pull needs two different zones"))
		}
		var into, from *rgwZoneState
		for _, state := range f.zoneStates() {
			switch state.Name {
			case zone:
				into = state
			case fromZone:
				from = state
			}
		}
		if into == nil || from == nil {
			return nil, "", "", servicehook.Invalid(fmt.Errorf("RGW zones %s and %s must both be attached owned zones", zone, fromZone))
		}
		if into.client == nil {
			return nil, "", "", servicehook.Invalid(fmt.Errorf("RGW zone %s has no running owned CLI client", zone))
		}
		return into.client, into.Name, from.PeerEndpoint, nil
	})
}

// pullPeriod runs realm pull in the zone that target resolves, through its
// client, from the resolved peer URL. It holds topologyMu, like the other
// operations that change the period, and refuses a terminated fixture before
// it resolves the zones.
func (f *Fixture) pullPeriod(ctx context.Context, target func() (client testcontainers.Container, zone, url string, err error)) error {
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	if err := f.settleSyncWrite(ctx); err != nil {
		return err
	}
	if f.closed {
		return servicehook.Invalid(errors.New("RGW multisite fixture is terminated"))
	}
	client, zone, url, err := target()
	if err != nil {
		return err
	}
	if f.realm.systemAccess() == "" || f.realm.systemSecret() == "" || url == "" {
		return servicehook.Invalid(errors.New("RGW multisite system credentials are unavailable"))
	}
	_, err = f.realm.admin(ctx, client, zone, "realm", "pull", "--url", url, "--access-key", f.realm.systemAccess(), "--secret", f.realm.systemSecret())
	return err
}

// Terminate removes owned gateways, CLI clients and the HTTP bridge. Realm,
// zone configuration and data remain; neither Ceph cluster is terminated. A nil
// fixture, which a refused Run returns, has nothing to remove.
//
//purpose:lifetime
func (f *Fixture) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if f == nil {
		return nil
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	f.closed = true
	return f.owned.Terminate(ctx, opts...)
}
