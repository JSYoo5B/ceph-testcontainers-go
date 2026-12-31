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
	zone, alias string
	// image is what successor was started from.
	image          string
	old, successor *rgw.Gateway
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
// an unknown or removed zone, an unfinished RemoveZone, an image that the
// zone's cluster selects for another role, and any policy, zonegroup or period
// change that is not published, in the fixture or in the metadata master's
// stored zonegroups or staging period. The storage cluster of every attached
// zone must be available for that check. Host-network fixtures return
// ceph.ErrNotImplemented.
//
// After any other error, call it again with the same zone: a retry finishes
// removing the old gateway, or waits for the new gateway that already started
// without starting a second one. Until then the zone still names the old
// gateway, and AddZone, AddZonegroup, RemoveZone, a zonegroup SyncGroup.Apply
// and the replacement of another zone are refused. Once a new gateway has
// started, the retry must name its image and ignores opts. To give up on that
// gateway, find it with rgw.Gateways, call its Remove and then retry with
// another image. Terminate cleans up from every state.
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
	replacement := f.topology.replacement
	if replacement == nil {
		// Only the first call checks for unpublished changes: once the old
		// gateway has stopped, refusing would leave the zone without one.
		if err := f.requirePublished(ctx); err != nil {
			return nil, err
		}
		replacement = &gatewayReplacement{zone: zone.Name, alias: zone.Gateway.DaemonName, old: zone.Gateway}
	}
	registered, err := rgw.Gateways(ctx, zone.cluster)
	if err != nil {
		return nil, err
	}
	if err := replacement.reconcile(registered, image); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	f.topology.replacement = replacement
	delete(f.gatewayIDs, zone.Name)
	if slices.Contains(registered, replacement.old) {
		if err := replacement.old.Remove(ctx); err != nil {
			return nil, fmt.Errorf("remove the replaced gateway of RGW zone %s: %w", zone.Name, err)
		}
	}
	if replacement.successor == nil {
		replacement.image = image
		replacement.successor, err = f.runGateway(ctx, image, zone.cluster, f.httpNetwork, replacement.alias, zone.Name, nil, opts...)
	} else {
		err = f.resumeGateway(ctx, replacement.successor, zone.Name)
	}
	if err != nil {
		return nil, err
	}
	setGatewayCredentials(zone.cluster, replacement.successor, replacement.old.AccessKey, replacement.old.SecretKey)
	f.publishGateway(zone.Name, replacement.successor)
	f.topology.replacement = nil
	return replacement.successor, nil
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
// start. It refuses a gateway of the same name that is neither the old one nor
// the successor, and an image other than the running successor's.
func (r *gatewayReplacement) reconcile(registered []*rgw.Gateway, image string) error {
	if !slices.Contains(registered, r.successor) {
		r.successor = nil
	}
	for _, gateway := range registered {
		if gateway != r.old && gateway != r.successor && gateway.DaemonName == r.alias {
			return servicehook.Invalid(fmt.Errorf("RGW zone %s has an unrelated gateway registered as %s", r.zone, r.alias))
		}
	}
	if r.successor != nil && image != r.image {
		return servicehook.Invalid(fmt.Errorf("the replacement gateway of RGW zone %s already started from image %q; retry with it or remove that gateway first", r.zone, r.image))
	}
	return nil
}

// resumeGateway confirms a gateway of zone that an earlier call created but
// did not confirm. Start waits for the readiness of a container that already
// runs without starting it again.
func (f *Fixture) resumeGateway(ctx context.Context, gateway *rgw.Gateway, zone string) error {
	if err := gateway.Start(ctx); err != nil {
		return fmt.Errorf("resume the replacement gateway of RGW zone %s: %w", zone, faulthook.ClassifyDocker(ctx, err))
	}
	return f.confirmGateway(ctx, gateway, zone, true)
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
