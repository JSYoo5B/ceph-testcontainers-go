package multisite

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// Apply publishes confirmed zonegroup changes together because native
// period update includes all stored groups. Verified fixture topology,
// placement and sync commits advance the baseline. Foreign edits are refused
// with ceph.ErrInvalidRequest. Apply pulls the
// resulting period into every owned zone and reloads running gateways. Resolve
// their S3Endpoint again afterwards: a bridge gateway's mapped port can change.
// Bucket policy is dynamic and this method only checks its owned native snapshot.
// Unrelated current, locally pending or staging-period edits are refused before
// period update can overwrite them. Partial publication/reload is not rolled
// back; retry the same handle after resolving an external failure. A retry
// awaits any dispatched policy writer before reading native state. A lost
// transport response retains the writer fence and requires fixture disposal.
// Serialize
// zonegroup publication with Placement.Apply in the same realm. After an
// uncertain placement update or commit, successfully retry the original
// placement handle before calling this method.
//
//purpose:construction,condition
func (g *SyncGroup) Apply(ctx context.Context) error {
	f, err := g.fixture()
	if err != nil {
		return err
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	if err := f.validateSyncGroup(g, true); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	if err := g.finishPending(ctx, master); err != nil {
		return err
	}
	policy, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(syncNativeGroup(policy, g.ID()), g.state.group) {
		return servicehook.Invalid(errors.New("RGW sync group native policy changed before activation"))
	}
	if g.scope.Bucket != "" {
		return nil
	}
	base := gwbase.AfterPlacementCommits(master.cluster, f.syncBase)
	want, err := f.ownedPeriod(base)
	if err != nil {
		return err
	}
	if !syncPeriodPolicyOwned(current, base, want) {
		return servicehook.Invalid(errors.New("RGW current period changed outside this fixture"))
	}
	if err := f.checkStoredZonegroups(ctx, master, want); err != nil {
		return err
	}
	if !syncPeriodPolicyEqual(current, want) {
		if current, err = f.publishSyncPeriod(ctx, master, current, want); err != nil {
			return err
		}
	}
	f.syncBase = current
	states := f.zoneStates()
	if err := f.importSyncPeriod(ctx, master, states, current); err != nil {
		return err
	}
	return f.topology.reloadZoneGateways(ctx, states, nil)
}

// checkStoredZonegroups requires every zonegroup of want to be stored exactly
// as want has it: period update reflects every stored zonegroup, not only the
// selected one, so each native config is checked before the master is asked
// to construct the staging map.
func (f *Fixture) checkStoredZonegroups(ctx context.Context, master *rgwZoneState, want map[string]any) error {
	for _, stored := range syncPeriodGroups(want) {
		name, _ := stored["name"].(string)
		data, err := f.syncPolicyAdmin(ctx, master, name, "zonegroup", "get")
		if err != nil {
			return err
		}
		actual, err := syncJSON(data)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(actual, stored) {
			return servicehook.Invalid(errors.New("RGW stored zonegroup has unrelated pending policy or topology"))
		}
	}
	return nil
}

// publishSyncPeriod stages and commits want on the master and returns the
// committed period. An existing staging period with unrelated policy is
// refused before period update can overwrite it, and the generated staging
// period must differ from current only by this group's policy.
func (f *Fixture) publishSyncPeriod(ctx context.Context, master *rgwZoneState, current, want map[string]any) (map[string]any, error) {
	staging, err := f.syncStagingPeriod(ctx, master)
	if err != nil {
		return nil, err
	}
	if staging != nil && !syncPeriodPolicyOwned(staging, current, want) {
		return nil, servicehook.Invalid(errors.New("RGW existing staging period contains unrelated policy; refusing overwrite"))
	}
	data, err := f.syncPolicyWrite(ctx, master, master.Zonegroup, "period", "update")
	if err != nil {
		return nil, err
	}
	if staging, err = syncJSON(data); err != nil {
		return nil, err
	}
	if !syncPeriodPolicyEqual(staging, want) {
		// The staging period is already updated: a failed check, not a refusal.
		return nil, errors.New("RGW generated staging period changed unrelated policy; refusing publication")
	}
	if _, err := f.syncPolicyWrite(ctx, master, master.Zonegroup, "period", "commit"); err != nil {
		return nil, err
	}
	_, committed, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return nil, err
	}
	if !syncPeriodPolicyEqual(committed, want) {
		return nil, errors.New("RGW committed sync policy differs from the owned change")
	}
	return committed, nil
}

// importSyncPeriod pulls the realm into every secondary and requires every
// owned zone to hold exactly the committed period. It uses the known
// bootstrap system credentials, which work even before that user's metadata
// has arrived at a secondary and never enter returned errors.
func (f *Fixture) importSyncPeriod(ctx context.Context, master *rgwZoneState, states []*rgwZoneState, current map[string]any) error {
	for _, zone := range states {
		// An earlier attempt may have imported this exact period before failing
		// its gateway reload. Do not require the stopped master's HTTP endpoint
		// merely to repeat an import already confirmed in the local store.
		data, err := f.syncPolicyAdmin(ctx, zone, zone.Zonegroup, "period", "get")
		if err != nil {
			return err
		}
		actual, err := syncJSON(data)
		if err != nil {
			return err
		}
		if reflect.DeepEqual(actual, current) {
			continue
		}
		if zone.ID != master.ID {
			if _, err := f.syncPolicyWrite(ctx, zone, zone.Zonegroup, "realm", "pull", "--url", master.PeerEndpoint,
				"--access-key", f.realm.systemAccess(), "--secret", f.realm.systemSecret()); err != nil {
				return err
			}
			data, err = f.syncPolicyAdmin(ctx, zone, zone.Zonegroup, "period", "get")
			if err != nil {
				return err
			}
			actual, err = syncJSON(data)
			if err != nil {
				return err
			}
		}
		if !reflect.DeepEqual(actual, current) {
			return errors.New("RGW owned zone has not imported the exact committed policy period")
		}
	}

	return nil
}

// syncStagingPeriod reads the realm's staging period in the master zone's CLI
// client, nil when there is none, as gwbase.StagingPeriod does.
func (f *Fixture) syncStagingPeriod(ctx context.Context, master *rgwZoneState) (map[string]any, error) {
	return gwbase.StagingPeriod(ctx, nil, master.client, f.zoneScope(master, master.Zonegroup))
}

// zoneScope is the native scope, by IDs, of zone in zonegroup group of the
// fixture's realm.
func (f *Fixture) zoneScope(zone *rgwZoneState, group string) gwbase.NativeScope {
	return gwbase.NativeScope{RealmID: f.RealmID, GroupID: f.topology.groupIDs[group], ZoneID: zone.ID}
}

// Native period update includes every pending group, including removals.
// Derive the entire expected document from confirmed writes only.
func (f *Fixture) ownedPeriod(base map[string]any) (map[string]any, error) {
	want := base
	for key, state := range f.syncOwned {
		var err error
		want, err = syncPeriodWithGroup(want, key[0], key[1], state.group)
		if err != nil {
			return nil, err
		}
	}
	return want, nil
}

// recordTopologyCommit runs after all zones agree on the owned graph.
// Only zone membership and its short IDs can change in existing groups.
// Preserve all unrelated fields when comparing the two documents.
func (f *Fixture) recordTopologyCommit(ctx context.Context) error {
	if f.syncBase == nil {
		return nil
	}
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	base := gwbase.AfterPlacementCommits(master.cluster, f.syncBase)
	want, err := f.ownedPeriod(base)
	if err != nil {
		return err
	}
	if !samePoliciesAfterTopology(base, current) && !samePoliciesAfterTopology(want, current) {
		return servicehook.Invalid(errors.New("RGW topology commit changed unrelated policy"))
	}
	f.syncBase = current
	return nil
}

func samePoliciesAfterTopology(before, after map[string]any) bool {
	old, next := syncPeriodPolicy(before), syncPeriodPolicy(after)
	previous := syncPeriodGroups(old)
	actual := syncPeriodGroups(next)
	for _, group := range previous {
		var found map[string]any
		for _, candidate := range actual {
			if group["id"] == candidate["id"] {
				found = candidate
				break
			}
		}
		if found == nil {
			return false
		}
		group["zones"] = found["zones"]
		if !reflect.DeepEqual(group, found) {
			return false
		}
	}
	for _, doc := range []map[string]any{old, next} {
		pm := doc["period_map"].(map[string]any)
		delete(pm, "zonegroups")
		delete(pm, "short_zone_ids")
	}
	return reflect.DeepEqual(old, next)
}
