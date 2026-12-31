package multisite

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

// gatewayReplacement is a ReplaceGateway that has begun to remove the old
// gateway of zone. It stays with the fixture until the successor is confirmed
// and published, so a retry resumes it instead of starting another gateway.
type gatewayReplacement struct {
	zone string
	// image is what successor was started from.
	image          string
	old, successor enrolledGateway
}

// ReplaceGateway replaces the gateway container of one attached zone with a
// new one started from image, and returns the new gateway. Use it to follow a
// zone through a gateway replacement, including a change of gateway build,
// without changing the realm. The old gateway is removed before the new one
// starts, so the zone serves nothing in between while its peers keep working.
//
// The zone keeps its realm, zonegroup and zone IDs, the committed period, the
// staging period, its peer endpoint and its S3 test credentials. Zones,
// rgw.Gateways and, for a zone of the original pair, Source or Destination
// name the new gateway afterwards. Read those fields again and resolve
// S3Endpoint again: the published port changes. A ZonePath opened before the
// replacement is refused. Restore link faults on the zone first, because they
// apply to the old container.
//
// opts customize the new gateway as they do for AddZone; the customizers that
// Run received are not repeated. The administration clients keep their image,
// and accepting image does not establish which version it runs.
//
// These are refused with ceph.ErrInvalidRequest before the old gateway stops:
// an unknown or removed zone, a zone whose Source, Destination or gateway
// container was changed to one that the fixture did not start for it, an
// unfinished RemoveZone, an image that the zone's cluster selects for another
// role, and any policy, zonegroup or period change that is not published, in
// the fixture or in the metadata master's stored zonegroups or staging period.
// The storage cluster of every attached zone must be available for that check.
// Host-network fixtures return ceph.ErrNotImplemented.
//
// After any other error, call it again with the same zone. If the old gateway
// still runs, the retry makes every check again. If it has stopped, the retry
// finishes removing it, or waits for the new gateway that already started
// without starting a second one. If the state of the old gateway cannot be
// read, the retry returns that error and removes nothing; call it again once
// Docker answers. Unless the old gateway is known to run, the replacement
// stays pending until a retry succeeds or finds it running: the zone still
// names the old gateway, and AddZone, AddZonegroup, RemoveZone, a zonegroup
// SyncGroup.Apply and the replacement of another zone are refused. Once a new
// gateway has started, the retry must name its image and ignores opts. To give
// up on that gateway, find it with rgw.Gateways, call its Remove and then
// retry with another image. Terminate cleans up from every state.
//
// Do not read Source or Destination concurrently with this call. After
// admission, the replacement has a six-minute limit.
//
//purpose:condition
func (f *Fixture) ReplaceGateway(ctx context.Context, image, zoneName string, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
	if f == nil {
		return nil, servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	zone, err := f.replaceableZone(image, zoneName)
	if err != nil {
		return nil, err
	}
	registered, err := rgw.Gateways(ctx, zone.cluster)
	if err != nil {
		return nil, err
	}
	if pending := f.topology.replacement; pending != nil {
		if err := pending.reconcile(registered, image); err != nil {
			return nil, err
		}
		// Only a confirmed stop may skip the checks of a first call below.
		if pending.successor.gateway == nil && slices.Contains(registered, pending.old.gateway) {
			if err := f.settleRemoval(ctx); err != nil {
				return nil, err
			}
		}
	}
	replacement := f.topology.replacement
	if replacement == nil {
		enrolled := f.enrolled[zone.Name]
		if zone.Gateway != enrolled.gateway || !enrolled.intact() {
			return nil, servicehook.Invalid(fmt.Errorf("the gateway of RGW zone %s is not the one this fixture started for it", zone.Name))
		}
		if err := f.requirePublished(ctx); err != nil {
			return nil, err
		}
		replacement = &gatewayReplacement{zone: zone.Name, old: enrolled}
		if err := replacement.reconcile(registered, image); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	f.topology.replacement = replacement
	if slices.Contains(registered, replacement.old.gateway) {
		if err := replacement.old.gateway.Remove(ctx); err != nil {
			settle, cancel := gwbase.SettlementContext(ctx)
			defer cancel()
			return nil, errors.Join(fmt.Errorf("remove the replaced gateway of RGW zone %s: %w", zone.Name, err), f.settleRemoval(settle))
		}
	}
	successor := replacement.successor.gateway
	if successor == nil {
		replacement.image = image
		successor, err = f.runGateway(ctx, image, zone.cluster, f.httpNetwork, replacement.old.alias, zone.Name, nil, opts...)
		if successor != nil {
			replacement.successor = enrollGateway(successor, replacement.old.alias)
		}
	} else {
		err = f.resumeGateway(ctx, replacement.successor, zone.Name)
	}
	if err != nil {
		return nil, err
	}
	setGatewayCredentials(zone.cluster, successor, replacement.old.gateway.AccessKey, replacement.old.gateway.SecretKey)
	f.publishGateway(zone.Name, successor)
	f.topology.replacement = nil
	return successor, nil
}

// settleRemoval decides what an unfinished removal of the pending
// replacement's registered old gateway did, by the container's state. A gateway
// that still runs was not stopped: the record is dropped, so that the next call
// is admitted like a first one and a publication that it needs is not refused
// meanwhile. A stopped or missing container keeps the record, and the removal
// can be finished without the checks of a first call, because refusing then
// would leave the zone without a gateway. Any other answer keeps the record
// too, but returns an error: the gateway can still be serving, so nothing may
// be removed until its state is known.
func (f *Fixture) settleRemoval(ctx context.Context) error {
	pending := f.topology.replacement
	state, err := pending.old.gateway.State(ctx)
	switch {
	case err != nil && servicehook.OnlyMissingHostResource(err):
		return nil
	case err != nil:
		return fmt.Errorf("inspect the old gateway of RGW zone %s after its failed removal: %w", pending.zone, faulthook.ClassifyDocker(ctx, err))
	case state == nil || !state.Running && (state.Paused || state.Restarting):
		return fmt.Errorf("the state of the old gateway of RGW zone %s after its failed removal is unknown", pending.zone)
	case state.Running:
		f.topology.replacement = nil
	}
	return nil
}

// replaceableZone returns the attached zone named name after the checks that
// need no native command. The caller holds topologyMu.
func (f *Fixture) replaceableZone(image, name string) (*rgwZoneState, error) {
	if f.closed {
		return nil, servicehook.Invalid(errors.New("RGW multisite is terminated"))
	}
	for _, removal := range f.topology.removed {
		if !removal.converged || !removal.gatewayRemoved || !removal.clientRemoved {
			return nil, servicehook.Invalid(errors.New("finish the pending RGW zone removal before replacing a gateway"))
		}
	}
	if pending := f.topology.replacement; pending != nil && pending.zone != name {
		return nil, f.requireNoReplacement()
	}
	states := f.zoneStates()
	index := slices.IndexFunc(states, func(zone *rgwZoneState) bool { return zone.Name == name })
	if index < 0 {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s is not attached and owned", name))
	}
	zone := states[index]
	if zone.ID == "" || zone.client == nil || zone.cluster == nil || zone.Gateway == nil || zone.Gateway.Container == nil {
		return nil, servicehook.Invalid(fmt.Errorf("RGW zone %s is not completely initialized", name))
	}
	if strings.TrimSpace(image) == "" {
		return nil, servicehook.Invalid(errors.New("RGW gateway image must not be empty"))
	}
	if err := multicluster.RequireRoleImage(image, multicluster.RoleRGW, zone.cluster); err != nil {
		return nil, fmt.Errorf("RGW zone %s gateway image: %w", name, err)
	}
	if f.httpNetwork == nil {
		// The successor would need the exact host port that the period names.
		return nil, &ceph.OperationError{Kind: ceph.ErrNotImplemented, Target: "RGW zone " + name, Capability: "gateway replacement in host network mode",
			Err: errors.New("replacing a multisite gateway requires bridge mode")}
	}
	return zone, nil
}

// requireNoReplacement refuses an operation that needs every zone's gateway
// while a replacement is unfinished.
func (f *Fixture) requireNoReplacement() error {
	if pending := f.topology.replacement; pending != nil {
		return servicehook.Invalid(fmt.Errorf("finish the pending gateway replacement of RGW zone %s first", pending.zone))
	}
	return nil
}

// requirePublished refuses while the realm holds a change that no committed
// period has: a sync policy change of this fixture, a stored zonegroup or a
// staging period that differs from the committed one. It only reads.
func (f *Fixture) requirePublished(ctx context.Context) error {
	if err := f.requireAppliedPolicy(); err != nil {
		return err
	}
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	if err := f.requireRecordedPolicy(current, ""); err != nil {
		return err
	}
	if err := f.checkStoredZonegroups(ctx, master, current, ""); err != nil {
		return err
	}
	staging, err := f.syncStagingPeriod(ctx, master)
	if err != nil || staging == nil {
		return err
	}
	gwbase.AlignPromotionMarkers(staging, current)
	if !syncPeriodPolicyEqual(staging, current) {
		return servicehook.Invalid(errors.New("RGW staging period holds an unpublished change"))
	}
	return nil
}

// reconcile compares the replacement with the gateways its cluster registers.
// A successor that the caller removed is forgotten, so that another one can
// start. It refuses a registered gateway of its own whose container was
// exchanged, a gateway of the same name that is neither the old one nor the
// successor, and an image other than the running successor's.
func (r *gatewayReplacement) reconcile(registered []*rgw.Gateway, image string) error {
	if !slices.Contains(registered, r.successor.gateway) {
		r.successor = enrolledGateway{}
	}
	for _, gateway := range registered {
		switch {
		case gateway == r.old.gateway && !r.old.intact(), gateway == r.successor.gateway && !r.successor.intact():
			return servicehook.Invalid(fmt.Errorf("a gateway of RGW zone %s no longer holds the container this fixture started", r.zone))
		case gateway != r.old.gateway && gateway != r.successor.gateway && gwbase.Of(gateway).Name() == r.old.alias:
			return servicehook.Invalid(fmt.Errorf("RGW zone %s has an unrelated gateway registered as %s", r.zone, r.old.alias))
		}
	}
	if r.successor.gateway != nil && image != r.image {
		return servicehook.Invalid(fmt.Errorf("the replacement gateway of RGW zone %s already started from image %q; retry with it or remove that gateway first", r.zone, r.image))
	}
	return nil
}

// resumeGateway confirms a gateway of zone that an earlier call created but
// did not confirm. Start waits for the readiness of a container that already
// runs without starting it again.
func (f *Fixture) resumeGateway(ctx context.Context, gateway enrolledGateway, zone string) error {
	if err := gateway.gateway.Start(ctx); err != nil {
		return fmt.Errorf("resume the replacement gateway of RGW zone %s: %w", zone, faulthook.ClassifyDocker(ctx, err))
	}
	return f.confirmGateway(ctx, gateway.gateway, zone, gateway.alias, true)
}

// publishGateway makes gateway the gateway of the attached zone. zoneStates
// builds the pair's records from the exported fields, so those are set.
func (f *Fixture) publishGateway(zone string, gateway *rgw.Gateway) {
	switch zone {
	case f.realm.config.SourceZone:
		f.Source = gateway
	case f.realm.config.DestinationZone:
		f.Destination = gateway
	default:
		f.topology.additional[zone].Gateway = gateway
	}
}
