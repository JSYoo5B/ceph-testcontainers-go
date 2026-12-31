package multisite

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// Apply publishes confirmed zonegroup changes together because native
// period update includes all stored groups. Verified fixture topology,
// placement and sync commits advance the baseline. Foreign edits are refused
// with ceph.ErrInvalidRequest. Apply pulls the
// resulting period into every owned zone and reloads running gateways. A
// period that an earlier Apply published without confirming it is recognized,
// also after SetStatus, Remove or another change of the group. Resolve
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
	if err := f.requireNoReplacement(); err != nil {
		return err
	}
	f.adoptPublication(current)
	base := f.policyBaseline(current)
	want, err := f.ownedPeriod(base)
	if err != nil {
		return err
	}
	if !syncPeriodPolicyOwned(current, base, want) {
		return servicehook.Invalid(errors.New("RGW current period changed outside this fixture"))
	}
	if err := f.checkStoredZonegroups(ctx, master, want, ""); err != nil {
		return err
	}
	if !syncPeriodPolicyEqual(current, want) {
		if current, err = f.publishSyncPeriod(ctx, master, current, want); err != nil {
			return err
		}
	} else if err := f.replaceUnpublishedStaging(ctx, master, current); err != nil {
		return err
	}
	f.syncBase, f.syncPublications = current, nil
	states := f.zoneStates()
	if err := f.importSyncPeriod(ctx, master, states, current); err != nil {
		return err
	}
	f.topology.loading = periodVersionOf(current)
	return f.topology.reloadZoneGateways(ctx, states, nil)
}

// adoptPublication advances syncBase to a period that an earlier Apply
// committed without confirming it. The group can have changed since, so the
// owned period no longer describes that publication. A placement can also have
// been published on top of it, which its recorded commit shows. A period that
// equals none of the fixture's publications is left for the caller to refuse.
func (f *Fixture) adoptPublication(current map[string]any) {
	if len(f.syncPublications) == 0 || syncPeriodPolicyEqual(f.policyBaseline(current), current) {
		return
	}
	committed := []map[string]any{current}
	for _, zone := range f.zoneStates() {
		if zone.cluster != nil {
			for _, change := range gwbase.PlacementCommits(zone.cluster) {
				committed = append(committed, change[0])
			}
		}
	}
	for _, period := range committed {
		for _, published := range f.syncPublications {
			// The master can have been promoted since that commit.
			if projected, _ := promotedBaseline(published, period); syncPeriodPolicyEqual(projected, period) {
				f.syncBase = period
				return
			}
		}
	}
}

// ownsPublication reports whether period has the policy of a publication that
// no Apply has confirmed.
func (f *Fixture) ownsPublication(period map[string]any) bool {
	return slices.ContainsFunc(f.syncPublications, func(published map[string]any) bool { return syncPeriodPolicyEqual(period, published) })
}

// checkStoredZonegroups requires every zonegroup of want to be stored exactly
// as want has it: period update reflects every stored zonegroup, not only the
// selected one, so each native config is checked before the master is asked
// to construct the staging map. A zonegroup that has already lost the zone
// with the ID leaving, and nothing else, is accepted too; an empty leaving
// accepts no difference.
func (f *Fixture) checkStoredZonegroups(ctx context.Context, master *rgwZoneState, want map[string]any, leaving string) error {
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
		if !reflect.DeepEqual(actual, stored) && (leaving == "" || !sameZonegroupWithoutZone(stored, actual, leaving)) {
			return servicehook.Invalid(errors.New("RGW stored zonegroup has unrelated pending policy or topology"))
		}
	}
	return nil
}

// requirePublishableStore refuses a sync policy change while a stored zonegroup
// differs from period, the committed one, in anything but its sync policy. A
// period update includes that difference, and neither its owner nor the sync
// group could publish afterwards. Sync groups of this fixture are published
// together, so their unapplied changes do not matter.
func (f *Fixture) requirePublishableStore(ctx context.Context, master *rgwZoneState, period map[string]any) error {
	for _, committed := range syncPeriodGroups(period) {
		name, _ := committed["name"].(string)
		data, err := f.syncPolicyAdmin(ctx, master, name, "zonegroup", "get")
		if err != nil {
			return err
		}
		stored, err := syncJSON(data)
		if err != nil {
			return err
		}
		committed = maps.Clone(committed)
		delete(committed, "sync_policy")
		delete(stored, "sync_policy")
		if !reflect.DeepEqual(stored, committed) {
			return servicehook.Invalid(errors.New("RGW zonegroup has a stored change that the committed period lacks; apply the earlier placement first"))
		}
	}
	return nil
}

// sameZonegroupWithoutZone reports whether after is before without the zone
// with the ID leaving. `zonegroup remove` also recomputes log_data of the
// remaining zones from their number, so that member is not compared.
func sameZonegroupWithoutZone(before, after map[string]any, leaving string) bool {
	before, after = syncJSONClone(before), syncJSONClone(after)
	zones, _ := before["zones"].([]any)
	remaining := slices.DeleteFunc(slices.Clone(zones), func(zone any) bool {
		object, _ := zone.(map[string]any)
		return object["id"] == leaving
	})
	if len(remaining) == len(zones) {
		return false
	}
	before["zones"] = remaining
	for _, group := range []map[string]any{before, after} {
		zones, _ := group["zones"].([]any)
		for _, zone := range zones {
			if object, ok := zone.(map[string]any); ok {
				delete(object, "log_data")
			}
		}
	}
	return reflect.DeepEqual(before, after)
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
	gwbase.AlignPromotionMarkers(staging, current)
	if staging != nil && !syncPeriodPolicyOwned(staging, current, want) && !f.ownsPublication(staging) {
		return nil, servicehook.Invalid(errors.New("RGW existing staging period contains unrelated policy; refusing overwrite"))
	}
	// From here the staging period, and after the commit the current one, can be
	// this publication although a reply or the confirming read is lost.
	if !f.ownsPublication(want) {
		f.syncPublications = append(f.syncPublications, want)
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

// replaceUnpublishedStaging restores the staging period to current, which is
// the owned policy already, when an earlier Apply staged a publication that the
// group has since taken back. A placement would refuse that staging period. One
// that the fixture did not stage is left alone.
func (f *Fixture) replaceUnpublishedStaging(ctx context.Context, master *rgwZoneState, current map[string]any) error {
	if len(f.syncPublications) == 0 {
		return nil
	}
	staging, err := f.syncStagingPeriod(ctx, master)
	if err != nil {
		return err
	}
	if staging == nil || syncPeriodPolicyEqual(staging, current) || !f.ownsPublication(staging) {
		return nil
	}
	id, epoch, err := syncCommittedPeriodIdentity(current)
	if err != nil {
		return err
	}
	return f.stageCommittedPeriod(ctx, master, current, id, epoch)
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
	_, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	base := f.policyBaseline(current)
	want, err := f.ownedPeriod(base)
	if err != nil {
		return err
	}
	if !samePoliciesAfterTopology(base, current) && !samePoliciesAfterTopology(want, current) {
		return errors.New("RGW topology commit changed unrelated policy")
	}
	f.syncBase = current
	return nil
}

func samePoliciesAfterTopology(before, after map[string]any) bool {
	old, next := gwbase.PeriodPolicy(before), gwbase.PeriodPolicy(after)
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

// Joining zones publish from the committed period and overwrite local edits.
// Compare confirmed intent (including removals) to the last publication.
func (f *Fixture) requireAppliedPolicy() error {
	for _, state := range f.syncOwned {
		if state.pending != nil {
			return servicehook.Invalid(errors.New("resolve pending RGW sync policy before changing zones or their gateways"))
		}
	}
	if f.syncBase != nil {
		want, err := f.ownedPeriod(f.syncBase)
		if err != nil {
			return err
		}
		if !syncPeriodPolicyEqual(want, f.syncBase) {
			return servicehook.Invalid(errors.New("apply RGW sync policy before changing zones or their gateways"))
		}
	}
	return nil
}

// requireRecordedPolicy refuses a committed period that holds a policy change
// the fixture did not record, because recordTopologyCommit would refuse it
// after the topology has changed. leaving is the ID of the zone whose removal
// an earlier attempt began, or empty: that attempt can have committed the
// detachment and lost the reply, so the absence of this zone is accepted.
func (f *Fixture) requireRecordedPolicy(current map[string]any, leaving string) error {
	if f.syncBase == nil {
		return nil
	}
	base := f.policyBaseline(current)
	if syncPeriodPolicyEqual(base, current) || leaving != "" && samePolicyWithoutZone(base, current, leaving) {
		return nil
	}
	return servicehook.Invalid(errors.New("RGW current period changed outside this fixture"))
}

// samePolicyWithoutZone reports whether after has the policy of before except
// that one zonegroup has lost the zone with the ID leaving. A period update
// also rebuilds short_zone_ids from the zones, so that member is not compared.
func samePolicyWithoutZone(before, after map[string]any, leaving string) bool {
	old, next := gwbase.PeriodPolicy(before), gwbase.PeriodPolicy(after)
	previous, actual := syncPeriodGroups(old), syncPeriodGroups(next)
	if !slices.EqualFunc(previous, actual, func(a, b map[string]any) bool {
		return reflect.DeepEqual(a, b) || sameZonegroupWithoutZone(a, b, leaving)
	}) {
		return false
	}
	for _, doc := range []map[string]any{old, next} {
		pm := doc["period_map"].(map[string]any)
		delete(pm, "zonegroups")
		delete(pm, "short_zone_ids")
	}
	return reflect.DeepEqual(old, next)
}

// A placement is recorded on the cluster that was master at publication.
// Merge the histories by realm epoch, keeping publication order within a
// single master term. Include a just-detached writer until its topology
// commit has advanced syncBase.
func (f *Fixture) policyBaseline(current map[string]any) map[string]any {
	zones := f.zoneStates()
	for _, removal := range f.topology.removed {
		if removal.detached && !removal.converged {
			zones = append(zones, removal.state)
		}
	}
	var changes [][2]map[string]any
	for _, zone := range zones {
		if zone != nil && zone.cluster != nil {
			changes = append(changes, gwbase.PlacementCommits(zone.cluster)...)
		}
	}
	slices.SortStableFunc(changes, func(a, b [2]map[string]any) int {
		_, left, _ := syncCommittedPeriodIdentity(a[0])
		_, right, _ := syncCommittedPeriodIdentity(b[0])
		return cmp.Compare(left, right)
	})
	base := f.syncBase
	currentID, currentRealm, _ := syncCommittedPeriodIdentity(current)
	currentEpoch, _ := syncCommittedPeriodEpoch(current)
	for _, change := range changes {
		before, after := change[0], change[1]
		id, realm, err := syncCommittedPeriodIdentity(after)
		epoch, epochErr := syncCommittedPeriodEpoch(after)
		if err != nil || epochErr != nil || realm > currentRealm ||
			realm == currentRealm && (id != currentID || epoch > currentEpoch) {
			continue
		}
		// Never adopt unrelated edits that preceded a verified placement.
		projected, promoted := promotedBaseline(base, before)
		if reflect.DeepEqual(base, before) || promoted && syncPeriodPolicyEqual(projected, before) {
			base = after
		}
	}
	result, _ := promotedBaseline(base, current)
	return result
}

// A promotion forks a new period and records metadata log markers, even
// when the next promotion returns to the original master. Borrow only the
// validated master fields. Keep all other fields from the owned baseline.
func promotedBaseline(base, current map[string]any) (map[string]any, bool) {
	oldID, oldEpoch, oldErr := syncCommittedPeriodIdentity(base)
	id, epoch, err := syncCommittedPeriodIdentity(current)
	if oldErr != nil || err != nil || epoch <= oldEpoch || id == oldID {
		return base, false
	}
	result := syncJSONClone(base)
	copyFields := func(dst, src map[string]any, fields ...string) {
		for _, key := range fields {
			if value, ok := src[key]; ok {
				dst[key] = value
			} else {
				delete(dst, key)
			}
		}
	}
	copyFields(result, current, "master_zone", "master_zonegroup", "sync_status")
	actualGroups := syncPeriodGroups(current)
	for _, group := range syncPeriodGroups(result) {
		for _, actual := range actualGroups {
			if group["id"] == actual["id"] {
				copyFields(group, actual, "master_zone", "endpoints", "is_master")
				break
			}
		}
	}
	return result, true
}
