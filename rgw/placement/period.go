package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

var (
	errUnappliedChange = errors.New("RGW zonegroup has a stored change that the committed period lacks; apply the earlier placement or sync group first")
	errStagedChange    = errors.New("RGW staging period has a change that the committed period lacks; apply the placement or sync group that staged it first, even if it was removed")
	errForeignStaging  = errors.New("RGW existing staging period contains unrelated policy; refusing to overwrite it")
	errUnrelatedChange = errors.New("RGW stored zonegroup has a change other than this placement; refusing publication")
)

// requireStoredGroups refuses with ceph.ErrInvalidRequest and refusal unless
// every zonegroup of period is stored exactly as period has it. period update
// publishes all of them, not only the placement's own.
func requireStoredGroups(ctx context.Context, g *gwbase.Core, scope gwbase.NativeScope, period map[string]any, refusal error) error {
	periodMap, _ := period["period_map"].(map[string]any)
	groups, ok := periodMap["zonegroups"].([]any)
	if !ok {
		return errors.New("RGW period has no zonegroups")
	}
	for _, value := range groups {
		want, _ := value.(map[string]any)
		if scope.GroupID, _ = want["id"].(string); scope.GroupID == "" {
			return errors.New("RGW period has a malformed zonegroup")
		}
		data, err := g.Command(ctx, scope, "zonegroup", "get")
		if err != nil {
			return err
		}
		stored, err := gwbase.DecodeObject(data)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(stored, want) {
			return servicehook.Invalid(refusal)
		}
	}
	return nil
}

// periodWriters tracks an unresolved staging update or commit for all placement
// handles publishing to the same realm in a cluster. The cluster lock guards it.
type periodWriters map[string]*ceph.NativeCommandUnstoppedError

func (w periodWriters) run(ctx context.Context, g *gwbase.Core, scope gwbase.NativeScope, operation string) ([]byte, error) {
	// Quincy resolves every listed zonegroup to the pinned ID during update.
	if operation == "update" {
		release, err := g.Release(ctx)
		if err != nil {
			return nil, err
		}
		if release.Before(18) {
			scope.GroupID = ""
		}
	}
	args := []string{"period", operation}
	if operation == "commit" && scope.Realm != "" {
		// period commit compares the master zone with the zone that
		// radosgw-admin itself starts in. Reef selects that zone by the IDs
		// too, Squid and later only by the names: with the IDs alone it is the
		// default realm's zone, and a commit in another realm fails.
		args = append([]string{"--rgw-realm", scope.Realm, "--rgw-zonegroup", scope.Group, "--rgw-zone", scope.Zone}, args...)
	}
	data, err := g.Command(ctx, scope, args...)
	var pending *ceph.NativeCommandUnstoppedError
	if errors.As(err, &pending) {
		w[scope.RealmID] = pending
	}
	return data, err
}

// publishPeriod commits a realm period whose only change is target. The
// current period must be the one recorded at creation and this zone its
// metadata master; an existing staging period must hold nothing but this
// change. The committed period becomes the handle's new baseline.
func publishPeriod(ctx context.Context, g *gwbase.Core, p *Placement, target map[string]any) error {
	writers := servicehook.Extension(g.Cluster(), "rgw/placement/period-writers", func() any {
		return make(periodWriters)
	}).(periodWriters)
	if pending := writers[p.scope.RealmID]; pending != nil {
		if err := pending.Stop(ctx); err != nil {
			return fmt.Errorf("previous RGW period writer may still run: %w", err)
		}
		delete(writers, p.scope.RealmID)
	}
	current, err := currentPeriod(ctx, g, p.scope)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, p.activation.period) {
		if p.activation.commitPending && p.committedChange(current, target) == nil {
			gwbase.RecordPlacementCommit(g.Cluster(), p.activation.period, current)
			p.activation.period, p.activation.commitPending = current, false
			return nil
		}
		return servicehook.Invalid(errors.New("RGW current period changed since placement creation; refusing publication"))
	}
	if current["master_zone"] != p.scope.ZoneID {
		return servicehook.Invalid(errors.New("RGW placement period publication requires its realm metadata master"))
	}
	if err := checkStagingPeriod(ctx, g, p.scope, current, target, errForeignStaging); err != nil {
		return err
	}
	if committedTarget(current, p) == nil {
		return nil
	}
	want, err := periodPolicyWith(current, p.scope.GroupID, target)
	if err != nil {
		return err
	}
	if err := requireStoredGroups(ctx, g, p.scope, want, errUnrelatedChange); err != nil {
		return err
	}
	data, err := writers.run(ctx, g, p.scope, "update")
	if err != nil {
		return err
	}
	staging, err := gwbase.DecodeObject(data)
	if err != nil {
		return err
	}
	if err := periodChange(current, staging, p.scope.GroupID, target); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.activation.commitPending = true
	_, commitErr := writers.run(ctx, g, p.scope, "commit")
	if writers[p.scope.RealmID] != nil {
		return commitErr
	}
	readCtx, cancel := gwbase.SettlementContext(ctx)
	defer cancel()
	committed, err := currentPeriod(readCtx, g, p.scope)
	if err != nil {
		return errors.Join(commitErr, fmt.Errorf("read RGW period after placement commit: %w", err))
	}
	if reflect.DeepEqual(committed, current) {
		p.activation.commitPending = false
		if commitErr != nil {
			return commitErr
		}
		return errors.New("RGW answered the placement commit without publishing the target")
	}
	if err := p.committedChange(committed, target); err != nil {
		p.activation.commitPending = false
		return errors.Join(commitErr, err)
	}
	gwbase.RecordPlacementCommit(g.Cluster(), p.activation.period, committed)
	p.activation.period, p.activation.commitPending = committed, false
	return nil
}

// With the same master a placement commit advances the current period by
// one epoch. A promotion or later epoch cannot satisfy this check even
// if it eventually publishes the same placement policy.
func (p *Placement) committedChange(current, target map[string]any) error {
	previous := p.activation.period
	before, _ := previous["epoch"].(json.Number)
	after, _ := current["epoch"].(json.Number)
	prevEpoch, prevErr := before.Int64()
	nextEpoch, nextErr := after.Int64()
	if prevErr != nil || nextErr != nil || prevEpoch < 1 || nextEpoch < 2 || nextEpoch-1 != prevEpoch ||
		!reflect.DeepEqual(current["id"], previous["id"]) || !reflect.DeepEqual(current["realm_epoch"], previous["realm_epoch"]) ||
		!reflect.DeepEqual(current["predecessor_uuid"], previous["predecessor_uuid"]) {
		return servicehook.Invalid(errors.New("RGW current period is not the next epoch of the owned placement commit"))
	}
	if err := committedTarget(current, p); err != nil {
		return err
	}
	return periodChange(previous, current, p.scope.GroupID, target)
}

// checkStagingPeriod refuses to overwrite a staging period that holds policy
// other than target. A missing staging period is an empty staging area.
func checkStagingPeriod(ctx context.Context, g *gwbase.Core, scope gwbase.NativeScope, current, target map[string]any, refusal error) error {
	pending, err := gwbase.StagingPeriod(ctx, g.Cluster(), g.Container(), scope)
	if err != nil {
		return fmt.Errorf("read RGW staging period: %w", err)
	}
	if pending == nil {
		return nil
	}
	gwbase.AlignPromotionMarkers(pending, current)
	if !reflect.DeepEqual(gwbase.PeriodPolicy(current), gwbase.PeriodPolicy(pending)) {
		if err := periodChange(current, pending, scope.GroupID, target); err != nil {
			return servicehook.Invalid(refusal)
		}
	}
	return nil
}

// currentPeriod reads the realm's current period in scope.
func currentPeriod(ctx context.Context, g *gwbase.Core, scope gwbase.NativeScope) (map[string]any, error) {
	return currentPeriodIn(ctx, g, g.Container(), scope)
}

func currentPeriodIn(ctx context.Context, g *gwbase.Core, target testcontainers.Container, scope gwbase.NativeScope) (map[string]any, error) {
	data, err := g.CommandIn(ctx, target, scope, "period", "get")
	if err != nil {
		return nil, err
	}
	return gwbase.DecodeObject(data)
}

func committedTarget(period map[string]any, p *Placement) error {
	id, _ := period["id"].(string)
	if id == "" || strings.HasSuffix(id, ":staging") {
		return difference(id != "", "RGW placement requires a locally committed period")
	}
	if period["realm_id"] != p.scope.RealmID {
		realm, _ := period["realm_id"].(string)
		return difference(realm != "", "RGW committed placement period belongs to another realm")
	}
	periodMap, _ := period["period_map"].(map[string]any)
	groups, readable := namedMembers(periodMap["zonegroups"], "id", "realm_id")
	for _, group := range groups {
		if group["id"] != p.scope.GroupID || group["realm_id"] != p.scope.RealmID {
			continue
		}
		if target := groupTarget(group, p.config.Name); !reflect.DeepEqual(target, groupTarget(p.group, p.config.Name)) {
			_, readable := namedMembers(group["placement_targets"], "name")
			return difference(readable && (target == nil || readableTarget(target)), "RGW placement target is not published in the local committed period")
		}
		zones, readable := namedMembers(group["zones"], "id")
		for _, zone := range zones {
			if zone["id"] == p.scope.ZoneID {
				return nil
			}
		}
		return difference(readable, "RGW owned placement zone is absent from the local committed period")
	}
	return difference(readable, "RGW owned placement zonegroup is absent from the local committed period")
}

// namedMembers returns the objects of a native list. It reports whether value
// is a list in which every member is an object with a nonempty text in each of
// keys: only such a list shows that a member is absent.
func namedMembers(value any, keys ...string) ([]map[string]any, bool) {
	values, readable := value.([]any)
	var members []map[string]any
	for _, value := range values {
		member, ok := value.(map[string]any)
		if !ok {
			readable = false
			continue
		}
		for _, key := range keys {
			if text, _ := member[key].(string); text == "" {
				readable = false
			}
		}
		members = append(members, member)
	}
	return members, readable
}

// readableTarget reports whether a zonegroup target has the tags and storage
// classes that a comparison needs.
func readableTarget(target map[string]any) bool {
	_, err := nativeTags(target["tags"])
	_, ok := textMembers(target["storage_classes"])
	return err == nil && ok
}

func periodChange(previous, next map[string]any, groupID string, target map[string]any) error {
	for _, key := range []string{"realm_id", "master_zone", "master_zonegroup", "period_config"} {
		if !reflect.DeepEqual(previous[key], next[key]) {
			return errors.New("RGW staging period changes unrelated realm policy or metadata master")
		}
	}
	expected, err := periodPolicyWith(previous, groupID, target)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(expected, gwbase.PeriodPolicy(next)) {
		return errUnrelatedStaging
	}
	return nil
}

var errUnrelatedStaging = errors.New("RGW staging period contains unrelated topology or placement changes; refusing publication")

// periodPolicyWith is the policy of period with target added to the zonegroup
// groupID, or replaced there.
func periodPolicyWith(period map[string]any, groupID string, target map[string]any) (map[string]any, error) {
	policy := gwbase.PeriodPolicy(period)
	periodMap, ok := policy["period_map"].(map[string]any)
	if !ok || target == nil {
		return nil, errors.New("RGW period map or owned placement target is missing")
	}
	groups, ok := periodMap["zonegroups"].([]any)
	if !ok {
		return nil, errors.New("RGW previous period has no zonegroups")
	}
	found := false
	for _, value := range groups {
		group, ok := value.(map[string]any)
		if !ok || group["id"] != groupID {
			continue
		}
		found = true
		targets, ok := group["placement_targets"].([]any)
		if !ok {
			return nil, errors.New("RGW previous period zonegroup has no placements")
		}
		// Reapplying a committed policy can retain the identical target.
		var replaced bool
		for i, value := range targets {
			old, ok := value.(map[string]any)
			if ok && old["name"] == target["name"] {
				targets[i] = target
				replaced = true
			}
		}
		if !replaced {
			targets = append(targets, target)
		}
		slices.SortFunc(targets, func(a, b any) int {
			left, _ := a.(map[string]any)
			right, _ := b.(map[string]any)
			return strings.Compare(fmt.Sprint(left["name"]), fmt.Sprint(right["name"]))
		})
		group["placement_targets"] = targets
	}
	if !found {
		return nil, errUnrelatedStaging
	}
	return policy, nil
}
