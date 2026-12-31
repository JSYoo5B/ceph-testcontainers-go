package multisite

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// Zonegroups returns a sorted snapshot of the owned groups and their attached
// zones. Detached zones are omitted after their removal period is committed.
//
//purpose:observation
func (f *Fixture) Zonegroups() []Zonegroup {
	if f == nil {
		return nil
	}
	f.topologyMu.Lock()
	defer f.topologyMu.Unlock()
	groups := make(map[string]*Zonegroup)
	for _, state := range f.zoneStates() {
		name := state.Zonegroup
		group := groups[name]
		if group == nil {
			group = &Zonegroup{Name: name, ID: f.topology.groupIDs[name], MasterZone: f.topology.groupMasters[name]}
			groups[name] = group
		}
		group.Zones = append(group.Zones, state.Zone)
	}
	result := make([]Zonegroup, 0, len(groups))
	for _, group := range groups {
		slices.SortFunc(group.Zones, func(a, b Zone) int { return strings.Compare(a.Name, b.Name) })
		result = append(result, *group)
	}
	slices.SortFunc(result, func(a, b Zonegroup) int { return strings.Compare(a.Name, b.Name) })
	return result
}

// AddZonegroup adds a non-master region with one or more fresh independent Ceph
// clusters. MasterZone selects its local master. The realm metadata master is
// unchanged. Metadata is shared across regions; object data replicates within
// each region. Existing S3 endpoint mappings must be refreshed after reload.
// On error, any newly created groups/zones/containers remain owned for Terminate.
// Apply zonegroup sync policy changes and created placements first. Unapplied
// changes cause ceph.ErrInvalidRequest before any zone or zonegroup is created.
// image selects the new gateways. Setup clients use each new cluster's rgw
// image unless the fixture was configured with SetupImage.
// Each zone addition has its own six-minute limit after admission.
//
//purpose:construction,condition
func (f *Fixture) AddZonegroup(ctx context.Context, image string, config ZonegroupConfig, opts ...testcontainers.ContainerCustomizer) (*Zonegroup, error) {
	if f == nil || !validRGWZoneName(config.Name) || len(config.Zones) == 0 {
		return nil, servicehook.Invalid(errors.New("RGW zonegroup requires a valid name and at least one zone"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	if err := f.requireAppliedPolicy(); err != nil {
		return nil, err
	}
	if _, exists := f.topology.groupIDs[config.Name]; exists {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zonegroup %s is already owned", config.Name))
	}
	zones, master, err := rgwZonegroupZones(config)
	if err != nil {
		return nil, err
	}
	if err := validateRGWZoneNames(zones); err != nil {
		return nil, err
	}
	existing := f.zoneStates()
	for _, zone := range zones {
		for _, owned := range existing {
			if owned.Name == zone.Name {
				return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s is already owned", zone.Name))
			}
		}
	}
	for i, zone := range zones {
		for _, owned := range existing {
			if err := multicluster.ValidatePair(ctx, image, owned.cluster, zone.Cluster); err != nil {
				return nil, err
			}
		}
		for j := range i {
			if err := multicluster.ValidatePair(ctx, image, zones[j].Cluster, zone.Cluster); err != nil {
				return nil, err
			}
		}
	}
	result := &Zonegroup{Name: config.Name, MasterZone: master}
	for i, zone := range zones {
		created, err := f.addZone(ctx, image, zone, i == 0, opts...)
		if created != nil {
			result.Zones = append(result.Zones, *created)
		}
		result.ID = f.topology.groupIDs[config.Name]
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

// RemoveZone detaches one owned non-master zone from its zonegroup, commits and
// propagates the new period, then removes that zone's owned gateway and CLI.
// It preserves the original pair fields after removal; use Zones for current
// membership.
// Every attached zone, including the leaving zone, must be able to read
// its committed period. If its storage cluster is unavailable, removal
// stops before detachment because that zone may hold a newer promotion.
// Apply zonegroup sync policy changes and created placements first. Unapplied
// changes cause ceph.ErrInvalidRequest before the gateway stops or the
// zonegroup changes, because the removal would publish them.
// Once a zonegroup sync group is applied, a policy change that the committed
// period holds but the fixture did not record is refused the same way. Retry an
// Apply that failed after its commit until it succeeds, then remove the zone.
// The realm, zone configuration, users, pools and stored objects remain in its
// storage cluster; this is not a destructive zone/pool purge. Detached names and
// clusters cannot be adopted through AddZone. The final zone of a group and any
// current realm/group master must first be replaced or promoted explicitly.
// Partial period propagation/container cleanup can be retried with the same
// name. Unlike a refusal for an unapplied change, which needs its Apply first,
// a failed command, a lost reply or an ended context needs the retry before any
// other period change in the realm. The failed call can have committed the
// detachment and ended before the fixture recorded it. If a zonegroup sync group
// has been applied and Placement.Apply publishes a new period before that retry,
// every later RemoveZone fails and additions stay refused until Terminate.
// Terminate also removes any remaining owned containers. Remaining gateway
// application endpoints may change on bridge-mode reload.
// After admission, removal has a six-minute limit.
//
//purpose:condition,lifetime
func (f *Fixture) RemoveZone(ctx context.Context, name string) error {
	if f == nil || !validRGWZoneName(name) {
		return servicehook.Invalid(errors.New("invalid RGW fixture or zone name"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	if err := f.settleSyncWrite(ctx); err != nil {
		return err
	}
	if f.closed {
		return servicehook.Invalid(errors.New("RGW multisite is terminated"))
	}
	if err := f.requireNoReplacement(); err != nil {
		return err
	}
	for pendingName, pending := range f.topology.removed {
		if pendingName != name && (!pending.converged || !pending.gatewayRemoved || !pending.clientRemoved) {
			return servicehook.Invalid(errors.New("finish the pending RGW zone removal before detaching another zone"))
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	states := f.zoneStates()
	if len(states) == 0 {
		return servicehook.Invalid(errors.New("RGW multisite has no attached zones"))
	}
	master, current, err := f.latestPeriod(ctx)
	if err != nil {
		return err
	}
	// The commit of a detachment publishes every stored zonegroup.
	if recorded := f.topology.removed[name]; recorded == nil || !recorded.detached {
		leaving := ""
		if recorded != nil {
			// An earlier attempt can have stored the change and lost its reply.
			leaving = recorded.state.ID
		}
		if err := f.requireRecordedPolicy(current.native, leaving); err != nil {
			return err
		}
		if err := f.checkStoredZonegroups(ctx, master, current.native, leaving); err != nil {
			return err
		}
	}
	removal, err := f.zoneRemoval(current.topology, master, states, name)
	if err != nil {
		return err
	}
	if !removal.detached {
		if err := f.detachZone(ctx, master, removal.state); err != nil {
			return err
		}
		removal.detached = true
		states = f.zoneStates()
	}
	if !removal.converged {
		if err := f.waitZonePeriods(ctx, master, states); err != nil {
			return err
		}
		if err := f.recordTopologyCommit(ctx); err != nil {
			return err
		}
		if err := f.topology.reloadZoneGateways(ctx, states, nil); err != nil {
			return err
		}
		removal.converged = true
	}
	return removal.removeResources(ctx)
}

// zoneRemoval returns the recorded removal of name, first recording a new one
// for a zone the committed period allows to leave. It refuses to continue a
// removal whose zone has since become a realm or zonegroup master, and accepts
// a committed graph that differs from the owned zones only by the leaving zone
// (a commit whose response was lost); any other difference is refused.
func (f *Fixture) zoneRemoval(period *rgwTopologyPeriod, master *rgwZoneState, states []*rgwZoneState, name string) (*rgwZoneRemoval, error) {
	removal := f.topology.removed[name]
	if removal == nil {
		state, err := f.removableZone(period, master, states, name)
		if err != nil {
			return nil, err
		}
		removal = &rgwZoneRemoval{state: state}
		if f.topology.removed == nil {
			f.topology.removed = make(map[string]*rgwZoneRemoval)
		}
		f.topology.removed[name] = removal
	}
	state := removal.state
	if state.ID == period.MasterZone {
		return nil, servicehook.Invalid(errors.New("cannot finish removal of the current RGW realm metadata master"))
	}
	for _, group := range period.PeriodMap.Zonegroups {
		if group.MasterZone == state.ID {
			return nil, servicehook.Invalid(errors.New("cannot finish removal of the current RGW zonegroup master"))
		}
	}
	if err := f.checkZonePeriod(period, master, states); err != nil {
		remaining := slices.DeleteFunc(slices.Clone(states), func(zone *rgwZoneState) bool { return zone.Name == name })
		if removal.detached || f.checkZonePeriod(period, master, remaining) != nil {
			return nil, err
		}
	}
	return removal, nil
}

// detachZone fences the leaving zone's gateway, removes the zone from its
// zonegroup on the master and commits the period. The master's group is read
// first, so a removal whose earlier response was lost is not repeated.
func (f *Fixture) detachZone(ctx context.Context, master, state *rgwZoneState) error {
	if state.Gateway == nil || state.client == nil {
		return servicehook.Invalid(errors.New("cannot detach a partially initialized RGW zone"))
	}
	status, err := state.Gateway.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect leaving RGW zone: %w", faulthook.ClassifyDocker(ctx, err))
	}
	if status == nil {
		return errors.New("inspect leaving RGW zone: no gateway state")
	}
	if status.Running {
		stop := 10 * time.Second
		if err := state.Gateway.Stop(ctx, &stop); err != nil {
			return servicehook.ClassifyExec(ctx, err)
		}
	}
	groupData, err := f.realm.adminInGroup(ctx, master.client, state.Zonegroup, state.Name, "zonegroup", "get")
	if err != nil {
		return err
	}
	group, err := decodeZonegroupDocument(groupData)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(group.Zones, func(zone rgwTopologyZone) bool { return zone.ID == state.ID }) {
		if _, err := f.realm.adminInGroup(ctx, master.client, state.Zonegroup, state.Name, "zonegroup", "remove", "--zone-id", state.ID); err != nil {
			return err
		}
	}
	_, err = f.realm.admin(ctx, master.client, master.Name, "period", "update", "--commit")
	return err
}

// removeResources removes the detached zone's gateway and then its CLI
// client, each once; a failed step is retried by the next RemoveZone. Realm,
// zone configuration and data stay in the zone's storage cluster.
func (removal *rgwZoneRemoval) removeResources(ctx context.Context) error {
	state := removal.state
	if !removal.gatewayRemoved {
		if state.cluster != nil {
			if err := state.Gateway.Remove(ctx); err != nil {
				return fmt.Errorf("remove detached RGW gateway: %w", err)
			}
		} else if err := multicluster.IgnoreMissing(state.Gateway.Terminate(ctx)); err != nil {
			return err
		}
		removal.gatewayRemoved = true
	}
	if !removal.clientRemoved {
		if err := multicluster.IgnoreMissing(state.client.Terminate(ctx)); err != nil {
			return fmt.Errorf("remove detached RGW CLI: %w", err)
		}
		removal.clientRemoved = true
	}
	return nil
}

func rgwPeriodMaster(period *rgwTopologyPeriod, states []*rgwZoneState) *rgwZoneState {
	for _, state := range states {
		if state.ID == period.MasterZone {
			return state
		}
	}
	return nil
}

func (f *Fixture) removableZone(period *rgwTopologyPeriod, master *rgwZoneState, states []*rgwZoneState, name string) (*rgwZoneState, error) {
	if err := f.checkZonePeriod(period, master, states); err != nil {
		return nil, err
	}
	var target *rgwZoneState
	for _, state := range states {
		if state.Name == name {
			target = state
		}
	}
	if target == nil {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s is not attached and owned", name))
	}
	if target.ID == master.ID {
		return nil, servicehook.Invalid(errors.New("cannot remove the current RGW realm metadata master"))
	}
	for _, group := range period.PeriodMap.Zonegroups {
		if group.Name == target.Zonegroup {
			if group.MasterZone == target.ID {
				return nil, servicehook.Invalid(errors.New("cannot remove the current RGW zonegroup master"))
			}
			if len(group.Zones) < 2 {
				return nil, servicehook.Invalid(errors.New("cannot remove the final RGW zonegroup zone"))
			}
		}
	}
	return target, nil
}
