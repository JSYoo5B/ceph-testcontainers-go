package multisite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// ZoneConfig assigns one fresh, independent storage cluster to a named zone.
type ZoneConfig struct {
	Name, Zonegroup string
	Cluster         *ceph.Container
}

// ZonegroupConfig defines a region and its local master zone. MasterZone
// defaults to the first zone. Object data replicates within each zonegroup;
// users and bucket metadata share the realm across zonegroups.
type ZonegroupConfig struct {
	Name, MasterZone string
	Zones            []ZoneConfig
}

// TopologyConfig creates one realm spanning at least two independent zones.
// Use Zones/Zonegroup/MetadataMaster for a single region, or Zonegroups and
// MasterZonegroup for several regions with separately selected local masters.
// MetadataMaster defaults to the first zone; MasterZonegroup to the first group.
// All clusters use the same network mode and must not serve standalone RGW data.
// SetupImage optionally overrides every zone's setup client image. Otherwise
// each client uses its own cluster's RGW image, including added zones.
type TopologyConfig struct {
	Zones                            []ZoneConfig
	Realm, Zonegroup, MetadataMaster string
	SetupImage                       string
	Zonegroups                       []ZonegroupConfig
	MasterZonegroup                  string
	// Timing applies to the initial and subsequently added owned gateways.
	Timing TimingProfile
}

// Zone describes one owned multisite zone. PeerEndpoint is reachable by
// gateways/CLI containers in the fixture's HTTP network or Docker host namespace.
// Applications obtain their endpoint separately with Gateway.S3Endpoint.
type Zone struct {
	Name, ID, Zonegroup, PeerEndpoint string
	Gateway                           *rgw.Gateway
}

// Zonegroup is an owned region snapshot. MasterZone reflects the last
// topology operation; direct native promotions require a subsequent operation
// to refresh it. Each zone retains its own storage cluster and daemon endpoint.
type Zonegroup struct {
	Name, ID, MasterZone string
	Zones                []Zone
}

type rgwZoneRemoval struct {
	state                                              *rgwZoneState
	detached, converged, gatewayRemoved, clientRemoved bool
}

type rgwZoneState struct {
	Zone
	cluster *ceph.Container
	client  testcontainers.Container
}

// topologySpec translates a WithTopologyConfig realm: the zones in order with the
// metadata master first, each assigned its zonegroup, and the realm name,
// generated when the configuration leaves it empty. Every name is validated
// before any command.
func topologySpec(config TopologyConfig) (realmSpec, error) {
	suffix := generatedSuffix()
	realm := config.Realm
	if realm == "" {
		realm = "tc-multicluster-" + suffix
	}
	if !validRGWZoneName(realm) {
		return realmSpec{}, servicehook.Invalid(errors.New("invalid RGW realm name"))
	}
	zones, err := normalizeRGWTopology(config)
	if err != nil {
		return realmSpec{}, err
	}
	return realmSpec{
		Source: zones[0].Cluster, Destination: zones[1].Cluster,
		Realm: realm, Zonegroup: zones[0].Zonegroup, SourceZone: zones[0].Name, DestinationZone: zones[1].Name,
		destinationZonegroup: zones[1].Zonegroup, SetupImage: config.SetupImage, Timing: config.Timing,
		more: zones[2:], suffix: suffix,
	}, nil
}

func normalizeRGWTopology(config TopologyConfig) ([]ZoneConfig, error) {
	var err error
	if len(config.Zonegroups) > 0 {
		if len(config.Zones) > 0 || config.Zonegroup != "" || config.MetadataMaster != "" {
			return nil, servicehook.Invalid(errors.New("RGW topology must use either Zones or Zonegroups"))
		}
		config.Zones, config.MetadataMaster, err = flattenRGWZonegroups(config.Zonegroups, config.MasterZonegroup)
	} else {
		config.Zones, err = flatRGWZones(config)
	}
	if err != nil {
		return nil, err
	}
	return orderRGWZones(config.Zones, config.MetadataMaster)
}

// flattenRGWZonegroups lists the zones of every group with each group's
// master first and the master group's zones ahead of the others. It returns
// the master group's master zone as the realm metadata master.
func flattenRGWZonegroups(groups []ZonegroupConfig, masterGroup string) ([]ZoneConfig, string, error) {
	groups = slices.Clone(groups)
	if masterGroup == "" {
		masterGroup = groups[0].Name
	}
	var zones []ZoneConfig
	var masterName string
	seen := make(map[string]bool)
	for _, group := range groups {
		if !validRGWZoneName(group.Name) || seen[group.Name] || len(group.Zones) == 0 {
			return nil, "", servicehook.Invalid(errors.New("RGW zonegroups require unique valid names and at least one zone"))
		}
		seen[group.Name] = true
		ordered, master, err := rgwZonegroupZones(group)
		if err != nil {
			return nil, "", err
		}
		if group.Name == masterGroup {
			masterName = master
			zones = append(ordered, zones...)
		} else {
			zones = append(zones, ordered...)
		}
	}
	if masterName == "" {
		return nil, "", servicehook.Invalid(errors.New("RGW master zonegroup must name a configured group"))
	}
	return zones, masterName, nil
}

// rgwZonegroupZones returns the group's zones, assigned to the group, with
// its master zone (by default the first) moved to the front.
func rgwZonegroupZones(group ZonegroupConfig) ([]ZoneConfig, string, error) {
	ordered := slices.Clone(group.Zones)
	master := group.MasterZone
	if master == "" {
		master = ordered[0].Name
	}
	index := slices.IndexFunc(ordered, func(zone ZoneConfig) bool { return zone.Name == master })
	if index < 0 {
		return nil, "", servicehook.Invalid(errors.New("RGW zonegroup master must name a zone in that group"))
	}
	selected := ordered[index]
	ordered = slices.Delete(ordered, index, index+1)
	ordered = append([]ZoneConfig{selected}, ordered...)
	for i := range ordered {
		if ordered[i].Zonegroup != "" && ordered[i].Zonegroup != group.Name {
			return nil, "", servicehook.Invalid(errors.New("RGW zone has conflicting zonegroup"))
		}
		ordered[i].Zonegroup = group.Name
	}
	return ordered, master, nil
}

// flatRGWZones assigns every zone of a single-region topology to its
// zonegroup.
func flatRGWZones(config TopologyConfig) ([]ZoneConfig, error) {
	if config.MasterZonegroup != "" {
		return nil, servicehook.Invalid(errors.New("MasterZonegroup requires Zonegroups"))
	}
	if config.Zonegroup == "" {
		config.Zonegroup = "us-east-1"
	}
	if !validRGWZoneName(config.Zonegroup) {
		return nil, servicehook.Invalid(errors.New("invalid RGW zonegroup name"))
	}
	zones := slices.Clone(config.Zones)
	for i := range zones {
		if zones[i].Zonegroup != "" && zones[i].Zonegroup != config.Zonegroup {
			return nil, servicehook.Invalid(errors.New("flat RGW topology uses one zonegroup; use Zonegroups for multiple groups"))
		}
		zones[i].Zonegroup = config.Zonegroup
	}
	return zones, nil
}

// orderRGWZones requires at least two uniquely and validly named zones and
// moves the metadata master (by default the first) to the front without
// reordering the other sites.
func orderRGWZones(zones []ZoneConfig, master string) ([]ZoneConfig, error) {
	if len(zones) < 2 {
		return nil, servicehook.Invalid(errors.New("RGW multisite topology requires at least two zones"))
	}
	if err := validateRGWZoneNames(zones); err != nil {
		return nil, err
	}
	zones = slices.Clone(zones)
	if master == "" {
		master = zones[0].Name
	}
	masterIndex := slices.IndexFunc(zones, func(zone ZoneConfig) bool { return zone.Name == master })
	if masterIndex < 0 {
		return nil, servicehook.Invalid(errors.New("RGW metadata master must name a configured zone"))
	}
	selected := zones[masterIndex]
	zones = append(slices.Delete(zones, masterIndex, masterIndex+1), ZoneConfig{})
	copy(zones[1:], zones[:len(zones)-1])
	zones[0] = selected
	return zones, nil
}

// validateRGWZoneNames refuses an invalid or repeated zone name.
func validateRGWZoneNames(zones []ZoneConfig) error {
	for i, zone := range zones {
		if !validRGWZoneName(zone.Name) {
			return servicehook.Invalid(errors.New("invalid RGW zone name"))
		}
		for j := range i {
			if zones[j].Name == zone.Name {
				return servicehook.Invalid(fmt.Errorf("duplicate RGW zone %s", zone.Name))
			}
		}
	}
	return nil
}

func validRGWZoneName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name && !strings.HasPrefix(name, "-") && strings.IndexFunc(name, unicode.IsControl) == -1
}

// Zones returns owned zone descriptors sorted by name, including partial zones
// returned by a failed AddZone. It does not expose private system credentials.
// This local snapshot waits for concurrent topology edits to finish.
// Its slice-only signature cannot report cancellation or distinguish it
// from an empty inventory.
//
//purpose:observation
func (f *Fixture) Zones() []Zone {
	if f == nil {
		return nil
	}
	f.topologyMu.Lock()
	defer f.topologyMu.Unlock()
	states := f.zoneStates()
	result := make([]Zone, 0, len(states))
	for _, state := range states {
		result = append(result, state.Zone)
	}
	slices.SortFunc(result, func(a, b Zone) int { return strings.Compare(a.Name, b.Name) })
	return result
}

// zoneStates is called while topologyMu is held.
func (f *Fixture) zoneStates() []*rgwZoneState {
	states := []*rgwZoneState{
		{Zone: Zone{Name: f.realm.config.SourceZone, ID: f.SourceZoneID, Zonegroup: f.realm.zoneGroupName(f.realm.config.SourceZone), PeerEndpoint: f.realm.sourceURL, Gateway: f.Source}, cluster: f.realm.config.Source, client: f.realm.sourceClient},
		{Zone: Zone{Name: f.realm.config.DestinationZone, ID: f.DestinationZoneID, Zonegroup: f.realm.zoneGroupName(f.realm.config.DestinationZone), PeerEndpoint: f.realm.destinationURL, Gateway: f.Destination}, cluster: f.realm.config.Destination, client: f.realm.destinationClient},
	}
	for _, zone := range f.topology.additional {
		states = append(states, zone)
	}
	return slices.DeleteFunc(states, func(state *rgwZoneState) bool {
		removal := f.topology.removed[state.Name]
		return removal != nil && removal.detached
	})
}

// ZoneAdmin runs native radosgw-admin in any owned zone, including a partial
// zone whose CLI client started successfully. Do not edit period/zone state
// concurrently with AddZone or external metadata master transitions.
//
// It passes the zone's realm, zonegroup and zone but does not add --format.
// Arguments are refused as rgw.Gateway.Admin refuses them: control characters
// and flags that would change the zone scope or Ceph connection are refused
// with ceph.ErrInvalidRequest. The command runs in the zone's CLI client under
// the process supervisor, as rgw.Gateway.Admin runs it in a gateway: the
// supervisor stops it shortly before ctx's deadline and the error says where
// it was, a call whose ctx ends stops the command before it returns, and a
// stop that cannot be confirmed returns a *ceph.NativeCommandUnstoppedError,
// whose Stop retries it, as does Terminate of the client's cluster. A failure
// keeps a *ceph.NativeFailure with the exit code and errno but no reason,
// because the native output can include secret keys.
//
//purpose:native
func (f *Fixture) ZoneAdmin(ctx context.Context, name string, args ...string) ([]byte, error) {
	if f == nil {
		return nil, servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	if err := gwbase.ValidateAdminArgs(args); err != nil {
		return nil, err
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	var client testcontainers.Container
	if !f.closed {
		for _, zone := range f.zoneStates() {
			if zone.Name == name {
				client = zone.client
				break
			}
		}
	}
	f.topologyMu.Unlock()
	if client == nil {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s has no running owned CLI client", name))
	}
	return f.realm.admin(ctx, client, name, args...)
}

// AddZone joins another fresh storage cluster to the existing realm/zonegroup.
// The result points to the fixture's own record. Do not edit it. Setup fills
// PeerEndpoint, Gateway and ID in stages. Later reloads can change the
// endpoint exposed by Gateway. Use Zones for a membership snapshot.
// It selects the metadata master from the current committed period, verifies
// every registered zone's identity and endpoint, and refreshes the period in
// all sites. Existing running gateways restart to load the final period,
// retaining their listener ports and storage; fenced gateways stay stopped
// unless a start is owed to that same container and process generation after
// an interrupted restart, which a retry settles first: it waits for the
// original Stop to return, refuses while the original generation still runs,
// and starts that generation once it has stopped. The restart is the one that
// placement activation and TLS replacement use, so a restart one of them left
// unfinished on the gateway is settled the same way.
// The new gateway starts with its committed endpoint and skips this reload.
// Running secondaries finish initial metadata full sync before reload. Complete
// any external master transition first, or keep the previous master fenced.
// Refresh S3Endpoint afterwards because bridge-mode published ports may change.
// A non-nil partial result remains owned on error; terminate the fixture if
// initialization fails rather than adopting an external zone.
// Apply zonegroup sync policy changes and created placements first. Unapplied
// changes cause ceph.ErrInvalidRequest before any zone or zonegroup is created.
// The storage cluster of every attached zone must be available, because the
// call first reads the committed period of each. A stopped gateway does not
// prevent this read.
// The metadata master's staging period follows the addition. One that already
// held another edit is left as it is, and SyncGroup.Apply and Placement.Apply
// keep refusing it.
// image selects the new gateway. Its setup client uses the new cluster's rgw
// image unless the fixture was configured with SetupImage.
// After admission, adding the zone has a six-minute limit.
//
//purpose:construction,condition
func (f *Fixture) AddZone(ctx context.Context, image string, config ZoneConfig, opts ...testcontainers.ContainerCustomizer) (*Zone, error) {
	if f == nil || !validRGWZoneName(config.Name) {
		return nil, servicehook.Invalid(errors.New("invalid RGW fixture or zone name"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	return f.addZone(ctx, image, config, false, opts...)
}

func (f *Fixture) addZone(ctx context.Context, image string, config ZoneConfig, createGroup bool, opts ...testcontainers.ContainerCustomizer) (*Zone, error) {
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	if err := f.requireAppliedPolicy(); err != nil {
		return nil, err
	}
	addition, err := f.admitZoneAddition(ctx, image, config, createGroup)
	if err != nil {
		return nil, err
	}
	config = addition.config
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	master, err := f.additionMaster(ctx, config.Name)
	if err != nil {
		return nil, err
	}
	staging, err := f.ownedStaging(ctx)
	if err != nil {
		return nil, err
	}
	state := f.registerAddedZone(config)
	peerNetwork := ""
	if f.httpNetwork != nil {
		peerNetwork = f.httpNetwork.Name
	}
	state.client, err = multicluster.RunClient(ctx, addition.clientImage, config.Cluster, peerNetwork, &f.owned)
	if err != nil {
		return &state.Zone, err
	}
	alias := "rgw-zone-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	endpoint, err := reserveZoneEndpoint(ctx, config.Cluster, addition.hostNetwork, alias)
	if err != nil {
		return &state.Zone, err
	}
	defer endpoint.releaseUnused(ctx)
	state.PeerEndpoint = endpoint.endpoint
	newGroup := ""
	if createGroup {
		newGroup = config.Zonegroup
	}
	if err := f.realm.joinZone(ctx, zoneJoin{client: state.client, zone: config.Name, masterURL: master.PeerEndpoint, endpoint: state.PeerEndpoint, newGroup: newGroup}); err != nil {
		return &state.Zone, fmt.Errorf("join RGW zone %s: %w", config.Name, err)
	}
	state.Gateway, err = f.runGateway(ctx, image, config.Cluster, f.httpNetwork, alias, config.Name, endpoint.start, opts...)
	if err != nil {
		return &state.Zone, err
	}
	if err := f.recordAddedZoneIdentity(ctx, state, createGroup); err != nil {
		return &state.Zone, err
	}
	states := f.zoneStates()
	if err := f.waitZonePeriods(ctx, master, states); err != nil {
		return &state.Zone, err
	}
	if err := f.recordTopologyCommit(ctx); err != nil {
		return &state.Zone, err
	}
	if err := f.refreshOwnedStaging(ctx, staging); err != nil {
		return &state.Zone, err
	}
	if err := f.realm.waitZoneMetadataBootstrap(ctx, master, states); err != nil {
		return &state.Zone, err
	}
	if err := f.topology.reloadZoneGateways(ctx, states, func(zone *rgwZoneState) bool { return zone == state }); err != nil {
		return &state.Zone, err
	}
	setGatewayCredentials(config.Cluster, state.Gateway, f.Source.AccessKey, f.Source.SecretKey)
	return &state.Zone, nil
}

// zoneAddition is an admitted AddZone or AddZonegroup request: the zone with
// its zonegroup filled in and what its fresh cluster provides.
type zoneAddition struct {
	config      ZoneConfig
	hostNetwork bool
	clientImage string
}

// admitZoneAddition refuses an addition before anything is created: invalid
// names, detached or pending removals, a pending gateway replacement, a
// zonegroup that does not match createGroup, an uninitialized or closed
// fixture, a gateway image that the cluster selects for another role, a
// duplicate or incompatible zone and a cluster that is not fresh. The caller
// holds topologyMu.
func (f *Fixture) admitZoneAddition(ctx context.Context, image string, config ZoneConfig, createGroup bool) (zoneAddition, error) {
	if config.Zonegroup == "" {
		config.Zonegroup = f.realm.config.Zonegroup
	}
	if !validRGWZoneName(config.Name) || !validRGWZoneName(config.Zonegroup) {
		return zoneAddition{}, servicehook.Invalid(errors.New("invalid RGW zone or zonegroup name"))
	}
	if removal := f.topology.removed[config.Name]; removal != nil {
		return zoneAddition{}, servicehook.Invalid(errors.New("detached RGW zones retain configuration and cannot be adopted as fresh zones"))
	}
	if err := f.requireNoReplacement(); err != nil {
		return zoneAddition{}, err
	}
	for _, removal := range f.topology.removed {
		if !removal.converged || !removal.gatewayRemoved || !removal.clientRemoved {
			return zoneAddition{}, servicehook.Invalid(errors.New("finish the pending RGW zone removal before adding zones"))
		}
		if removal.state.cluster == config.Cluster {
			return zoneAddition{}, servicehook.Invalid(errors.New("detached RGW storage clusters retain configuration and cannot be adopted as fresh zones"))
		}
	}
	if _, knownGroup := f.topology.groupIDs[config.Zonegroup]; knownGroup == createGroup {
		return zoneAddition{}, servicehook.Invalid(errors.New("AddZone requires an owned zonegroup; AddZonegroup requires a fresh group name"))
	}
	if f.closed || f.Source == nil || f.Destination == nil || f.RealmID == "" || f.realm.systemAccess() == "" || f.realm.systemSecret() == "" {
		return zoneAddition{}, servicehook.Invalid(errors.New("RGW multisite must be initialized and running"))
	}
	if err := multicluster.RequireRoleImage(image, multicluster.RoleRGW, config.Cluster); err != nil {
		return zoneAddition{}, fmt.Errorf("RGW zone %s gateway image: %w", config.Name, err)
	}
	for _, zone := range f.zoneStates() {
		if zone.Name == config.Name {
			return zoneAddition{}, servicehook.Invalid(fmt.Errorf("RGW zone %s is already owned", config.Name))
		}
		if err := multicluster.ValidatePair(ctx, image, zone.cluster, config.Cluster); err != nil {
			return zoneAddition{}, err
		}
		if zone.ID == "" || zone.client == nil || zone.Gateway == nil {
			return zoneAddition{}, servicehook.Invalid(errors.New("finish initializing existing RGW zones before adding another"))
		}
	}
	facts, err := ceph.FactsOf(config.Cluster)
	if err != nil {
		return zoneAddition{}, err
	}
	clientImage, err := rgwSetupImage(f.realm.config.SetupImage, facts.Images.RGW)
	if err != nil {
		return zoneAddition{}, err
	}
	if err := ensureFreshRGWCluster(ctx, config.Cluster); err != nil {
		return zoneAddition{}, err
	}
	return zoneAddition{config: config, hostNetwork: facts.UsesHostNetwork, clientImage: clientImage}, nil
}

// additionMaster reads the committed period, verifies every owned zone in it
// and returns the current metadata master. It refuses a zone name that the
// period already contains.
func (f *Fixture) additionMaster(ctx context.Context, name string) (*rgwZoneState, error) {
	master, current, err := f.latestPeriod(ctx)
	if err != nil {
		return nil, err
	}
	period := current.topology
	if err := f.checkZonePeriod(period, master, f.zoneStates()); err != nil {
		return nil, err
	}
	if err := f.requireRecordedPolicy(current.native, ""); err != nil {
		return nil, err
	}
	// A lost creation reply can leave a stored change without an owned handle.
	if err := f.checkStoredZonegroups(ctx, master, current.native, ""); err != nil {
		return nil, err
	}
	for _, group := range period.PeriodMap.Zonegroups {
		for _, zone := range group.Zones {
			if zone.Name == name {
				return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s already exists in the committed period", name))
			}
		}
	}
	return master, nil
}

// registerAddedZone records the new zone before its first container exists,
// so a partial addition stays owned and visible through Zones.
func (f *Fixture) registerAddedZone(config ZoneConfig) *rgwZoneState {
	state := &rgwZoneState{Zone: Zone{Name: config.Name, Zonegroup: config.Zonegroup}, cluster: config.Cluster}
	if f.topology.additional == nil {
		f.topology.additional = make(map[string]*rgwZoneState)
	}
	f.topology.additional[config.Name] = state
	f.realm.recordZoneGroup(config.Name, config.Zonegroup)
	return state
}

// recordZoneGroup records the zonegroup that commands for zone run in.
func (r *rgwRealmAccess) recordZoneGroup(zone, group string) {
	r.scopeMu.Lock()
	defer r.scopeMu.Unlock()
	if r.zoneGroups == nil {
		r.zoneGroups = make(map[string]string)
	}
	r.zoneGroups[zone] = group
}

// recordAddedZoneIdentity reads the added zone's native ID and, for a new
// zonegroup, the group's ID with the zone as its master.
func (f *Fixture) recordAddedZoneIdentity(ctx context.Context, state *rgwZoneState, createGroup bool) error {
	id, err := f.realm.nativeID(ctx, state.client, state.Name, "zone")
	if err != nil {
		return err
	}
	if id == "" {
		return errors.New("invalid added RGW zone identity")
	}
	state.ID = id
	if !createGroup {
		return nil
	}
	groupID, err := f.realm.nativeID(ctx, state.client, state.Name, "zonegroup")
	if err != nil {
		return err
	}
	if groupID == "" {
		return errors.New("invalid added RGW zonegroup identity")
	}
	f.topology.groupIDs[state.Zonegroup] = groupID
	f.topology.groupMasters[state.Zonegroup] = state.Name
	return nil
}

// committedPeriod reads and decodes the committed period as zone sees it.
func (r *rgwRealmAccess) committedPeriod(ctx context.Context, zone *rgwZoneState) (*rgwTopologyPeriod, error) {
	data, err := r.admin(ctx, zone.client, zone.Name, "period", "get", "--format", "json")
	if err != nil {
		return nil, err
	}
	return decodeRGWTopologyPeriod(data)
}

func (t *rgwZoneTopology) reloadZoneGateways(ctx context.Context, states []*rgwZoneState, skip func(*rgwZoneState) bool) error {
	for _, zone := range states {
		// A newly added zone already loaded its committed endpoint.
		if skip != nil && skip(zone) {
			continue
		}
		if err := t.reloadZoneGateway(ctx, zone); err != nil {
			return err
		}
	}
	return nil
}

// reloadZoneGateway restarts the running gateway of zone so that it loads
// the committed period, through the restart protocol that every RGW restart
// of the container shares. It holds the topology mutex of the zone's cluster
// while it does. A restart that an earlier reload of this fixture left
// unfinished is settled first and needs no second restart when it was made for
// the period that is loaded now; one for an earlier period, or one that another
// requester (a placement, a TLS replacement) left unfinished, is settled and
// followed by this reload's own restart, unless settling it started the
// gateway now. A stopped gateway stays stopped.
func (t *rgwZoneTopology) reloadZoneGateway(ctx context.Context, zone *rgwZoneState) error {
	if err := gwbase.LockCluster(ctx, zone.cluster); err != nil {
		return err
	}
	defer servicehook.Unlock(zone.cluster)
	target := gwbase.RestartTarget{Cluster: zone.cluster, Container: zone.Gateway.Container}
	owner := zoneReload{topology: t, period: t.loading}
	resumed, err := target.Resume(ctx)
	if err != nil {
		return fmt.Errorf("settle the pending restart of zone %s before its period reload: %w", zone.Name, err)
	}
	if resumed.Started || resumed.Running && resumed.Owner == owner {
		return nil
	}
	status, err := target.Container.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect zone %s before period reload: %w", zone.Name, faulthook.ClassifyDocker(ctx, err))
	}
	if status == nil || status.Paused || status.Restarting {
		return fmt.Errorf("inspect zone %s before period reload: unusable gateway state", zone.Name)
	}
	if !status.Running {
		return nil
	}
	if err := target.Restart(ctx, gwbase.Restart{Owner: owner}); err != nil {
		return fmt.Errorf("restart zone %s after period reload: %w", zone.Name, err)
	}
	return nil
}

// periodVersion identifies one committed version of a realm's period: a
// same-master commit keeps the ID and advances the epoch, a promotion forks a
// new ID.
type periodVersion struct{ id, epoch string }

// zoneReload owns a restart that loads period into the gateways of topology.
type zoneReload struct {
	topology *rgwZoneTopology
	period   periodVersion
}

func periodVersionOf(period map[string]any) periodVersion {
	id, _ := period["id"].(string)
	epoch, _ := period["epoch"].(json.Number)
	return periodVersion{id: id, epoch: epoch.String()}
}

// rgwTopologyPeriod is the part of a committed period that the topology
// checks read: realm, master zone and zonegroup, and each zonegroup's zones
// and endpoints. version identifies it and is not validated.
type rgwTopologyPeriod struct {
	version                              periodVersion
	RealmID, MasterZone, MasterZonegroup string
	PeriodMap                            struct{ Zonegroups []rgwTopologyZonegroup }
}

type rgwTopologyZonegroup struct {
	ID, Name, MasterZone string
	Endpoints            []string
	Zones                []rgwTopologyZone
}

type rgwTopologyZone struct {
	ID, Name  string
	Endpoints []string
}

var errInvalidTopologyPeriod = errors.New("invalid committed RGW topology period")

// decodeRGWTopologyPeriod reads a committed period by exact member name. A
// member of the wrong type, a zonegroup or zone that is not an object, or a
// period without realm, master zone or zonegroup list is invalid.
func decodeRGWTopologyPeriod(data []byte) (*rgwTopologyPeriod, error) {
	document, err := syncJSON(data)
	if err != nil {
		return nil, errInvalidTopologyPeriod
	}
	doc := nativeDoc(document)
	period := rgwTopologyPeriod{version: periodVersionOf(document)}
	var ok [3]bool
	period.RealmID, ok[0] = doc.text("realm_id")
	period.MasterZone, ok[1] = doc.text("master_zone")
	period.MasterZonegroup, ok[2] = doc.text("master_zonegroup")
	groups, isList := doc.object("period_map")["zonegroups"].([]any)
	if ok != [3]bool{true, true, true} || !isList || period.RealmID == "" || period.MasterZone == "" {
		return nil, errInvalidTopologyPeriod
	}
	period.PeriodMap.Zonegroups = make([]rgwTopologyZonegroup, 0, len(groups))
	for _, value := range groups {
		object, isObject := value.(map[string]any)
		if !isObject {
			return nil, errInvalidTopologyPeriod
		}
		group, err := decodeRGWTopologyZonegroup(object)
		if err != nil {
			return nil, err
		}
		period.PeriodMap.Zonegroups = append(period.PeriodMap.Zonegroups, group)
	}
	return &period, nil
}

// decodeZonegroupDocument is the decoder of a `zonegroup get` document,
// which decides zone membership: decodeRGWTopologyZonegroup over a document
// that repeats no member, with an identity for the zonegroup and each zone.
func decodeZonegroupDocument(data []byte) (rgwTopologyZonegroup, error) {
	if strictjson.Check(data, strictjson.Options{}) != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	document, err := syncJSON(data)
	if err != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	group, err := decodeRGWTopologyZonegroup(document)
	if err != nil || group.ID == "" || group.Name == "" {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	for _, zone := range group.Zones {
		if zone.ID == "" || zone.Name == "" {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
	}
	return group, nil
}

func decodeRGWTopologyZonegroup(doc nativeDoc) (rgwTopologyZonegroup, error) {
	var group rgwTopologyZonegroup
	var ok [4]bool
	group.ID, ok[0] = doc.text("id")
	group.Name, ok[1] = doc.text("name")
	group.MasterZone, ok[2] = doc.text("master_zone")
	group.Endpoints, ok[3] = doc.texts("endpoints")
	zones, isList := doc["zones"].([]any)
	if ok != [4]bool{true, true, true, true} || !isList && doc["zones"] != nil {
		return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
	}
	for _, value := range zones {
		object, isObject := value.(map[string]any)
		if !isObject {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
		zone := nativeDoc(object)
		var entry rgwTopologyZone
		var zoneOK [3]bool
		entry.ID, zoneOK[0] = zone.text("id")
		entry.Name, zoneOK[1] = zone.text("name")
		entry.Endpoints, zoneOK[2] = zone.texts("endpoints")
		if zoneOK != [3]bool{true, true, true} {
			return rgwTopologyZonegroup{}, errInvalidTopologyPeriod
		}
		group.Zones = append(group.Zones, entry)
	}
	return group, nil
}

// checkZonePeriod requires a committed period to describe exactly the owned
// topology: this realm and master, one zonegroup per owned group, and every
// owned zone with its identity and peer endpoint.
func (f *Fixture) checkZonePeriod(period *rgwTopologyPeriod, master *rgwZoneState, states []*rgwZoneState) error {
	if period.RealmID != f.RealmID || period.MasterZone != master.ID {
		return errors.New("committed RGW topology realm/master identity mismatch")
	}
	groups := f.zoneStatesByGroup(states)
	if len(period.PeriodMap.Zonegroups) != len(groups) {
		return errors.New("committed RGW topology contains unexpected zonegroups")
	}
	seen := make(map[string]bool)
	for _, group := range period.PeriodMap.Zonegroups {
		expected, ok := groups[group.Name]
		if !ok || seen[group.Name] || len(group.Zones) != len(expected) {
			return errors.New("committed RGW zonegroup contains unexpected zones or duplicate groups")
		}
		seen[group.Name] = true
		if err := f.checkPeriodZonegroup(period, group, expected, master); err != nil {
			return err
		}
		if err := checkPeriodZones(group, expected); err != nil {
			return err
		}
	}
	return nil
}

// zoneStatesByGroup groups the owned zones by zonegroup name; a zone without
// one belongs to the fixture's configured zonegroup.
func (f *Fixture) zoneStatesByGroup(states []*rgwZoneState) map[string][]*rgwZoneState {
	groups := make(map[string][]*rgwZoneState)
	for _, state := range states {
		name := state.Zonegroup
		if name == "" {
			name = f.realm.config.Zonegroup
		}
		groups[name] = append(groups[name], state)
	}
	return groups
}

// checkPeriodZonegroup checks one committed zonegroup's identity, its master
// zone and endpoint, and, for the realm master's group, the realm's master
// zonegroup.
func (f *Fixture) checkPeriodZonegroup(period *rgwTopologyPeriod, group rgwTopologyZonegroup, expected []*rgwZoneState, master *rgwZoneState) error {
	if id := f.topology.groupIDs[group.Name]; id != "" && id != group.ID {
		return errors.New("committed RGW zonegroup identity mismatch")
	}
	var groupMaster *rgwZoneState
	for _, zone := range expected {
		if zone.ID == group.MasterZone {
			groupMaster = zone
		}
	}
	if groupMaster == nil || !slices.Equal(group.Endpoints, []string{groupMaster.PeerEndpoint}) {
		return errors.New("committed RGW topology zonegroup master/endpoint mismatch")
	}
	if groupMaster.ID == master.ID && (period.MasterZonegroup != "" || f.topology.groupIDs[group.Name] != "") && group.ID != period.MasterZonegroup {
		return errors.New("committed RGW realm master zonegroup mismatch")
	}
	return nil
}

// checkPeriodZones requires every owned zone of a zonegroup to be committed
// with its own ID and exactly its peer endpoint.
func checkPeriodZones(group rgwTopologyZonegroup, expected []*rgwZoneState) error {
	for _, state := range expected {
		found := false
		for _, zone := range group.Zones {
			if zone.Name == state.Name {
				if zone.ID != state.ID || state.ID == "" || state.PeerEndpoint == "" || !slices.Equal(zone.Endpoints, []string{state.PeerEndpoint}) {
					return fmt.Errorf("committed RGW zone %s identity/endpoint mismatch", state.Name)
				}
				found = true
			}
		}
		if !found {
			return fmt.Errorf("committed RGW topology omits zone %s", state.Name)
		}
	}
	return nil
}

func (f *Fixture) waitZonePeriods(ctx context.Context, master *rgwZoneState, states []*rgwZoneState) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var last error
	for {
		// The deadline can cut the final attempt, which then names no cause.
		last = multicluster.RetainWaitQueryCause(ctx, last, f.zonePeriodsLag(ctx, master, states))
		if last == nil {
			return f.recordGroupMasters(ctx, master, states)
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// zonePeriodsLag pulls the active topology into every secondary and checks
// each zone's period, returning the first zone that does not have it yet.
func (f *Fixture) zonePeriodsLag(ctx context.Context, master *rgwZoneState, states []*rgwZoneState) error {
	for _, state := range states {
		// A newly started secondary may not yet have received the system
		// user's metadata, so automatic signed period notifications can be
		// rejected. Pull using the master's known bootstrap credentials;
		// realm pull advances the active pointer and reflects zonegroups.
		if state.ID != master.ID {
			if _, err := f.realm.admin(ctx, state.client, state.Name, "realm", "pull", "--url", master.PeerEndpoint,
				"--access-key", f.realm.systemAccess(), "--secret", f.realm.systemSecret()); err != nil {
				return fmt.Errorf("pull active RGW topology into %s: %w", state.Name, err)
			}
		}
		period, err := f.realm.committedPeriod(ctx, state)
		if err == nil {
			err = f.checkZonePeriod(period, master, states)
		}
		if err != nil {
			return fmt.Errorf("RGW topology period in %s: %w", state.Name, err)
		}
	}
	return nil
}

// recordGroupMasters records each zonegroup's master zone from the master's
// committed period, and that period as the one to load into the gateways.
func (f *Fixture) recordGroupMasters(ctx context.Context, master *rgwZoneState, states []*rgwZoneState) error {
	period, err := f.realm.committedPeriod(ctx, master)
	if err != nil {
		return err
	}
	f.topology.loading = period.version
	if f.topology.groupMasters == nil {
		f.topology.groupMasters = make(map[string]string)
	}
	for _, group := range period.PeriodMap.Zonegroups {
		for _, state := range states {
			if state.ID == group.MasterZone {
				f.topology.groupMasters[group.Name] = state.Name
			}
		}
	}
	return nil
}

// HTTP readiness does not imply that a secondary finished creating its local
// metadata full-sync maps. Wait for every native shard to enter incremental
// sync before restarting gateways to apply the new topology.
func (r *rgwRealmAccess) waitZoneMetadataBootstrap(ctx context.Context, master *rgwZoneState, states []*rgwZoneState) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for _, zone := range states {
		if zone.ID == master.ID {
			continue
		}
		status, err := zone.Gateway.State(ctx)
		if err != nil {
			return fmt.Errorf("inspect zone %s before metadata bootstrap: %w", zone.Name, faulthook.ClassifyDocker(ctx, err))
		}
		if status == nil {
			return fmt.Errorf("inspect zone %s before metadata bootstrap: no gateway state", zone.Name)
		}
		if !status.Running {
			continue
		}
		var last error
		for {
			data, err := r.admin(ctx, zone.client, zone.Name, "metadata", "sync", "status", "--format", "json")
			if err == nil {
				err = rgwMetadataBootstrapped(data)
			}
			if err == nil {
				break
			}
			last = multicluster.RetainWaitQueryCause(ctx, last, err)
			select {
			case <-ctx.Done():
				return fmt.Errorf("RGW zone %s metadata bootstrap did not complete: %w", zone.Name, errors.Join(ctx.Err(), last))
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// rgwMetadataBootstrapped is the reload gate: the zone's metadata sync
// status, decoded as SyncStatus decodes it, has entered incremental sync on
// every shard.
func rgwMetadataBootstrapped(data []byte) error {
	status, _, err := decodeSyncMetadata(data)
	if err != nil {
		return err
	}
	if !status.bootstrapped() {
		return fmt.Errorf("RGW metadata sync has %d of %d shards in incremental sync; initial full sync is not complete", status.IncrementalShards, status.Shards)
	}
	return nil
}
