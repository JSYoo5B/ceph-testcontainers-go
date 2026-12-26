package multisite

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// This mutation is only admitted inside fresh Run initialization,
// after both clusters passed ensureFreshRGWCluster and before exposing the
// fixture. It must never turn a later foreign staging period into permission
// to overwrite pending configuration in SyncGroup.Apply.
func (f *Fixture) canonicalizeBootstrapStaging(ctx context.Context) error {
	if f == nil || f.closed || !f.topology.bootstrapStagingPending {
		return errors.New("RGW staging canonicalization is restricted to fresh owned bootstrap")
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	id, epoch, err := syncCommittedPeriodIdentity(current)
	if err != nil {
		return err
	}
	if master.Name != f.realm.config.SourceZone || master.ID != f.SourceZoneID {
		return errors.New("RGW fresh bootstrap staging requires its original owned metadata master")
	}
	if err := f.stageCommittedPeriod(ctx, master, current, id, epoch); err != nil {
		return fmt.Errorf("RGW fresh bootstrap: %w", err)
	}
	f.topology.bootstrapStagingPending = false
	return nil
}

// ownedStaging returns the master's staging period before a zone joins, when
// it has the policy of the committed period. It returns nil when there is no
// staging period or when it holds an edit that is not committed: the fixture
// admits no addition while a change of its own is unapplied, so such an edit
// is not the fixture's.
func (f *Fixture) ownedStaging(ctx context.Context) (map[string]any, error) {
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return nil, err
	}
	staging, err := f.syncStagingPeriod(ctx, master)
	if err != nil || staging == nil {
		return nil, err
	}
	aligned := syncJSONClone(staging)
	gwbase.AlignPromotionMarkers(aligned, current)
	if !syncPeriodPolicyEqual(aligned, current) {
		return nil, nil
	}
	return staging, nil
}

// refreshOwnedStaging runs after a joined zone's period is committed. The
// joining zone commits its own staging period, so the master's still describes
// the topology before the addition, which a later guarded publication would
// take for a foreign edit. It is staged again from the committed period, but
// only while it is still the one that ownedStaging returned: any other staging
// period is left for those publications to refuse.
func (f *Fixture) refreshOwnedStaging(ctx context.Context, before map[string]any) error {
	if before == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	master, current, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	id, epoch, err := syncCommittedPeriodIdentity(current)
	if err != nil {
		return err
	}
	staging, err := f.syncStagingPeriod(ctx, master)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(staging, before) {
		return nil
	}
	if err := f.stageCommittedPeriod(ctx, master, current, id, epoch); err != nil {
		return fmt.Errorf("refresh RGW staging period after the zone addition: %w", err)
	}
	return nil
}

// stageCommittedPeriod replaces the master's staging period with an
// unpublished one that has the policy of current, the committed period with
// the given ID and realm epoch. The caller has established that the existing
// staging period may be overwritten.
func (f *Fixture) stageCommittedPeriod(ctx context.Context, master *rgwZoneState, current map[string]any, id string, epoch uint64) error {
	if err := f.checkStoredZonegroups(ctx, master, current, ""); err != nil {
		return fmt.Errorf("RGW stored zonegroups must equal the complete committed period: %w", err)
	}
	data, err := f.syncPolicyWrite(ctx, master, master.Zonegroup, "period", "update")
	if err != nil {
		return err
	}
	staging, err := syncJSON(data)
	if err != nil {
		return err
	}
	// Native fork preserves the committed epoch in its JSON, even though the
	// staging storage key is read with --epoch 1. Only realm_epoch advances.
	if staging["id"] != f.RealmID+":staging" || staging["realm_id"] != f.RealmID || staging["epoch"] != current["epoch"] || staging["predecessor_uuid"] != id || fmt.Sprint(staging["realm_epoch"]) != fmt.Sprint(epoch+1) || !syncPeriodPolicyEqual(staging, current) {
		return errors.New("RGW generated staging differs from its committed topology/policy")
	}
	persisted, err := f.syncStagingPeriod(ctx, master)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(persisted, staging) {
		return errors.New("RGW staging period was not persisted exactly")
	}
	_, after, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(after, current) {
		return errors.New("RGW staging update changed the active committed period")
	}
	return nil
}
