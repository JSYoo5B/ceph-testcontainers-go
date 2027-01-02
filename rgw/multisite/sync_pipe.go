package multisite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
)

// SyncPipeConfig selects owned zone names or a sole "*" on each side.
// Nil bucket selectors use the current bucket; an empty Prefix selects all keys.
// Source tags are ORed; when a prefix is also supplied both must match. User
// mode uses a confirmed ordinary user, or a confirmed account root with concrete
// source/destination buckets owned by that same account and no DestinationOwner.
// Principal and selected bucket tenants must match. IAM nonroot, cross-account
// and cross-tenant principal translation remain unproven and are refused.
// This helper never creates S3 buckets or grants access.
//
// ID is unique in the group and required. In system mode (no User) concrete
// source and destination buckets may belong to different tenants when no owner
// or user translation is requested. Without DestinationOwner, RGW preserves
// source object ACLs, so the destination bucket owner may lack read access.
//
// With DestinationOwner, Ceph 19 and later replace the source ACL with the
// new owner's default ACL. If the gateway of a selected destination runs an
// earlier release, CreatePipe returns ceph.ErrUnsupported before creating the
// pipe. The *ceph.OperationError identifies the destination zone and its
// gateway's version. The gateways must be running when their release is first
// read, here and for an account root user below.
//
// On the default image (Ceph 20.2.4) two stored parameters have no reliable
// effect, so a stored policy and a caught-up checkpoint are no evidence that
// they work: Priority does not choose between overlapping pipes with the same
// prefix (the native rebuild order decides which pipe's parameters, such as the
// destination storage class, apply), and user mode with an ordinary user does
// not test source-side denial (RGW authorises the replication GET on the system
// path, so objects replicate even when the principal is denied s3:GetObject).
// User mode with an account root user honours a destination bucket policy that
// denies s3:ReplicateObject. On Ceph 19 a user-mode pipe with an account root
// user replicates nothing, so CreatePipe refuses it with ceph.ErrUnsupported
// when the gateway of any zone runs Ceph 19; the *ceph.OperationError names the
// zone and its gateway's version.
type SyncPipeConfig struct {
	ID                              string
	SourceZones, DestinationZones   []string
	Prefix                          string
	SourceBucket, DestinationBucket *SyncBucketSelector
	Tags                            []SyncObjectTag
	Priority                        int32
	DestinationOwner, User          *rgw.User
	DestinationStorageClass         string
	// Storage-class translation requires a concrete destination bucket and a
	// confirmed native placement for each concrete DestinationZones entry.
	// The caller must publish/import/reload those placements before traffic.
	// Before Ceph 17.2.8 a placement of the master zone must have the class
	// too, or radosgw-admin refuses the pipe with exit status 22.
	DestinationPlacements map[string]*placement.Placement
}

// SyncBucketSelector identifies a preexisting bucket. Its current native
// instance ID is captured and stored in the pipe, preventing a recreated name
// from silently becoming a new replication source/destination. Nil selectors
// retain Ceph's current-bucket wildcard behavior. Same-zone replication is not
// supported by native RGW multisite. Name and Tenant follow the rule of
// SyncPolicyScope's Bucket and Tenant, and Name is not "*".
type SyncBucketSelector struct{ Name, Tenant string }

// SyncObjectTag matches an exact key/value. Multiple pairs are ORed and
// repeated keys with different values are permitted. Native CLI comma parsing
// cannot represent comma-containing keys/values; '=' is only allowed in values.
//
// Key is 1 to 128 characters and Value up to 256.
type SyncObjectTag struct{ Key, Value string }

// CreatePipe adds a fresh identity-checked pipe. Zonegroup policy
// forms an upper bound for a bucket policy; a stored pipe alone does not prove
// effective replication. Verify positive/negative writes through the S3 client.
//
//purpose:construction,condition
func (g *SyncGroup) CreatePipe(ctx context.Context, config SyncPipeConfig) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		if !validRGWSyncID(config.ID) || strings.IndexFunc(config.Prefix, unicode.IsControl) != -1 {
			return nil, nil, servicehook.Invalid(errors.New("invalid RGW sync pipe ID or prefix"))
		}
		source, err := g.zoneIDs(config.SourceZones, true)
		if err != nil {
			return nil, nil, err
		}
		dest, err := g.zoneIDs(config.DestinationZones, true)
		if err != nil {
			return nil, nil, err
		}
		if syncNativePipe(before, config.ID) != nil {
			return nil, nil, servicehook.Invalid(errors.New("RGW sync pipe ID already exists"))
		}
		args, expected, err := g.pipeConfig(opCtx, master, config, source, dest)
		if err != nil {
			return nil, nil, err
		}
		return args, func(after map[string]any) error {
			if !syncPipeAdded(before, after, config.ID, expected) {
				return errors.New("RGW sync pipe readback or unrelated group policy differs")
			}
			return nil
		}, nil
	})
}

// SetPipePrefix changes only the selected owned pipe's source prefix.
// Empty prefix removes the filter. It affects future replication selection;
// historical backfill and deletion of previously copied objects are not promised.
// For a bucket-scoped group, wait for WaitBucketPolicyReady at the intended
// destination before writing objects that depend on the new filter. This method
// confirms the master's stored policy, not its asynchronous import into peers.
//
//purpose:construction,condition
func (g *SyncGroup) SetPipePrefix(ctx context.Context, id, prefix string) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	if !validRGWSyncID(id) || strings.IndexFunc(prefix, unicode.IsControl) != -1 {
		return servicehook.Invalid(errors.New("invalid RGW sync pipe ID or prefix"))
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		want, err := syncGroupWithPipePrefix(before, id, prefix)
		if err != nil {
			return nil, nil, err
		}
		selection, err := syncPipeSelection(syncNativePipe(before, id))
		if err != nil {
			return nil, nil, err
		}
		args := append([]string{"sync", "group", "pipe", "modify", "--group-id", g.ID(), "--pipe-id", id}, selection...)
		if prefix == "" {
			// The option needs a value, which radosgw-admin ignores.
			args = append(args, "--prefix-rm=true")
		} else {
			args = append(args, "--prefix", prefix)
		}
		return args, func(after map[string]any) error {
			if !reflect.DeepEqual(want, after) {
				return errors.New("RGW prefix update changed unrelated pipe policy")
			}
			return nil
		}, nil
	})
}

// RemovePipe removes one pipe from an owned group. The pipe must exist in
// the group's native policy, and the removal must leave the rest of the group
// unchanged. Objects that were already replicated stay. Like the other policy
// changes, it confirms the master's stored policy, not its asynchronous
// import into peers.
//
//purpose:condition
func (g *SyncGroup) RemovePipe(ctx context.Context, id string) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	if !validRGWSyncID(id) {
		return servicehook.Invalid(errors.New("invalid RGW sync pipe ID"))
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		if syncNativePipe(before, id) == nil {
			return nil, nil, servicehook.Invalid(errors.New("RGW sync pipe is absent from owned group"))
		}
		want := syncGroupWithoutPipe(before, id)
		return []string{"sync", "group", "pipe", "remove", "--group-id", g.ID(), "--pipe-id", id}, func(after map[string]any) error {
			if !reflect.DeepEqual(want, after) {
				return errors.New("RGW pipe removal changed unrelated policy")
			}
			return nil
		}, nil
	})
}

// pipeConfig builds the native pipe-create command and the pipe document
// that its readback must equal. Every concrete bucket, principal and storage
// class is confirmed against the native master before anything is returned.
func (g *SyncGroup) pipeConfig(ctx context.Context, master *rgwZoneState, config SyncPipeConfig, source, dest []string) ([]string, map[string]any, error) {
	args := []string{"sync", "group", "pipe", "create", "--group-id", g.ID(), "--pipe-id", config.ID, "--source-zone-ids", strings.Join(source, ","), "--dest-zone-ids", strings.Join(dest, ",")}
	filterArgs, filter, err := syncPipeFilter(config)
	if err != nil {
		return nil, nil, err
	}
	args = append(args, filterArgs...)
	src := map[string]any{"bucket": "*", "zones": syncStrings(source)}
	dst := map[string]any{"bucket": "*", "zones": syncStrings(dest)}
	bucketArgs, sourceInfo, destinationInfo, err := g.pipeBuckets(ctx, master, config, src, dst)
	if err != nil {
		return nil, nil, err
	}
	args = append(args, bucketArgs...)
	destParams := map[string]any{}
	params := map[string]any{"source": map[string]any{"filter": filter}, "dest": destParams, "priority": json.Number(strconv.FormatInt(int64(config.Priority), 10)), "mode": "system"}
	// Before Tentacle the user field is always present. Quincy and Reef
	// default it to the policy bucket's owner even in system mode, independent
	// of a pipe's destination selector or translated owner. radosgw-admin in
	// the master's CLI client writes the pipe.
	release, err := g.owner.clientRelease(ctx, master)
	if err != nil {
		return nil, nil, err
	}
	if release.Before(20) {
		params["user"] = ""
		if config.User == nil && g.scope.Bucket != "" && release.Before(19) {
			bucket := destinationInfo
			if config.DestinationBucket != nil {
				_, bucket, err = g.policyDocument(ctx, master)
				if err != nil {
					return nil, nil, err
				}
			}
			if !bucket.Owner.set || bucket.Owner.value == "" {
				return nil, nil, errors.New("RGW sync policy bucket has no confirmed owner")
			}
			params["user"] = bucket.Owner.value
		}
	}
	if config.Priority != 0 {
		args = append(args, "--priority", strconv.FormatInt(int64(config.Priority), 10))
	}
	principalArgs, err := g.pipePrincipals(ctx, config, sourceInfo, destinationInfo, params, destParams)
	if err != nil {
		return nil, nil, err
	}
	args = append(args, principalArgs...)
	if config.DestinationStorageClass != "" {
		if err := g.destinationClass(ctx, config, destinationInfo); err != nil {
			return nil, nil, err
		}
		destParams["storage_class"] = config.DestinationStorageClass
		classArgs, err := g.classArgs(ctx, master, config.DestinationStorageClass)
		if err != nil {
			return nil, nil, err
		}
		args = append(args, classArgs...)
	} else if len(config.DestinationPlacements) > 0 {
		return nil, nil, servicehook.Invalid(errors.New("RGW destination placements require a requested storage class"))
	}
	return args, map[string]any{"id": config.ID, "source": src, "dest": dst, "params": params}, nil
}

// syncPipeFilter returns the prefix and tag arguments of a pipe and the
// native source filter they produce.
func syncPipeFilter(config SyncPipeConfig) ([]string, map[string]any, error) {
	var args []string
	filter := map[string]any{"tags": []any{}}
	if config.Prefix != "" {
		filter["prefix"] = config.Prefix
		args = append(args, "--prefix", config.Prefix)
	}
	tags, err := normalizeSyncTags(config.Tags)
	if err != nil {
		return nil, nil, err
	}
	if len(tags) > 0 {
		encoded := make([]string, len(tags))
		native := make([]any, len(tags))
		for i, tag := range tags {
			encoded[i] = tag.Key + "=" + tag.Value
			native[i] = map[string]any{"key": tag.Key, "value": tag.Value}
		}
		filter["tags"] = native
		args = append(args, "--tags-add", strings.Join(encoded, ","))
	}
	return args, filter, nil
}

// pipeBuckets pins each selected bucket to its current native instance
// in src and dst and returns the bucket arguments with the native info of
// both sides. Without a destination selector, a bucket-scoped group's own
// bucket is the destination. A side without a selector is passed as "*", the
// value it has anyway: before 17.2.4 radosgw-admin aborts when it is omitted.
func (g *SyncGroup) pipeBuckets(ctx context.Context, master *rgwZoneState, config SyncPipeConfig, src, dst map[string]any) ([]string, *rgwBucketInstance, *rgwBucketInstance, error) {
	var args []string
	var sourceInfo, destinationInfo *rgwBucketInstance
	for _, side := range []struct {
		selector *SyncBucketSelector
		native   map[string]any
		flag     string
		info     **rgwBucketInstance
	}{{config.SourceBucket, src, "--source", &sourceInfo}, {config.DestinationBucket, dst, "--dest", &destinationInfo}} {
		if side.selector == nil {
			args = append(args, side.flag+"-bucket", "*")
			continue
		}
		id, info, err := g.selectedBucket(ctx, master, *side.selector)
		if err != nil {
			return nil, nil, nil, err
		}
		key := side.selector.Name + ":" + id
		if side.selector.Tenant != "" {
			key = side.selector.Tenant + "/" + key
		}
		side.native["bucket"] = key
		args = append(args, side.flag+"-bucket", side.selector.Name, side.flag+"-bucket-id", id)
		if side.selector.Tenant != "" {
			args = append(args, side.flag+"-tenant", side.selector.Tenant)
		}
		*side.info = info
	}
	if destinationInfo == nil && g.scope.Bucket != "" {
		var err error
		if _, destinationInfo, err = g.policyDocument(ctx, master); err != nil {
			return nil, nil, nil, err
		}
	}
	return args, sourceInfo, destinationInfo, nil
}

// pipePrincipals confirms the destination owner and the user-mode
// principal of a pipe, records them in params and destParams and returns
// their arguments.
func (g *SyncGroup) pipePrincipals(ctx context.Context, config SyncPipeConfig, sourceInfo, destinationInfo *rgwBucketInstance, params, destParams map[string]any) ([]string, error) {
	f := g.owner
	var args []string
	if config.DestinationOwner != nil {
		info, err := g.ownedPrincipal(ctx, config.DestinationOwner)
		if err != nil {
			return nil, err
		}
		if info.AccountID != "" || (info.Type != "" && info.Type != "rgw") {
			return nil, servicehook.Invalid(errors.New("RGW owner translation requires a confirmed ordinary user; account owner translation is unproven"))
		}
		if err := checkSyncPrincipalTenants(g.scope, config, info.Tenant); err != nil {
			return nil, err
		}
		if destinationInfo == nil {
			return nil, servicehook.Invalid(errors.New("RGW owner translation requires a concrete destination bucket"))
		}
		if config.User != nil && !destinationInfo.Owner.is(info.ID) {
			return nil, servicehook.Invalid(errors.New("RGW user-mode owner translation must select the destination bucket owner"))
		}
		if err := g.checkOwnerDestinations(ctx, config.DestinationZones); err != nil {
			return nil, err
		}
		destParams["acl_translation"] = map[string]any{"owner": info.ID}
		args = append(args, "--dest-owner", info.ID)
	}
	if config.User == nil {
		return args, nil
	}
	info, err := g.ownedPrincipal(ctx, config.User)
	if err != nil {
		return nil, err
	}
	if err := checkSyncUserModePrincipal(g.scope, config, info, sourceInfo, destinationInfo); err != nil {
		return nil, err
	}
	if info.AccountID != "" {
		if err := f.checkAccountPipe(ctx); err != nil {
			return nil, err
		}
	}
	if destinationInfo == nil {
		return nil, servicehook.Invalid(errors.New("RGW user mode requires a concrete destination bucket"))
	}
	params["mode"], params["user"] = "user", info.ID
	return append(args, "--mode", "user", "--uid", info.ID), nil
}

func checkSyncPrincipalTenants(scope SyncPolicyScope, config SyncPipeConfig, tenant string) error {
	if scope.Bucket == "" && (config.SourceBucket == nil || config.DestinationBucket == nil) {
		return servicehook.Invalid(errors.New("RGW sync principal requires concrete bucket namespaces"))
	}
	sourceTenant, destTenant := scope.Tenant, scope.Tenant
	if config.SourceBucket != nil {
		sourceTenant = config.SourceBucket.Tenant
	}
	if config.DestinationBucket != nil {
		destTenant = config.DestinationBucket.Tenant
	}
	if sourceTenant != tenant || destTenant != tenant || (scope.Bucket != "" && scope.Tenant != tenant) {
		return servicehook.Invalid(errors.New("RGW sync principal and all selected bucket tenants must match; cross-tenant translation is unproven"))
	}
	return nil
}

func normalizeSyncTags(tags []SyncObjectTag) ([]SyncObjectTag, error) {
	result := slices.Clone(tags)
	for _, tag := range result {
		if tag.Key == "" || utf8.RuneCountInString(tag.Key) > 128 || utf8.RuneCountInString(tag.Value) > 256 || strings.ContainsAny(tag.Key, ",=") || strings.Contains(tag.Value, ",") || strings.IndexFunc(tag.Key+tag.Value, unicode.IsControl) != -1 {
			return nil, servicehook.Invalid(errors.New("RGW sync tags require exact key/value pairs without native CLI comma delimiters"))
		}
	}
	slices.SortFunc(result, func(a, b SyncObjectTag) int {
		if n := strings.Compare(a.Key, b.Key); n != 0 {
			return n
		}
		return strings.Compare(a.Value, b.Value)
	})
	for i := 1; i < len(result); i++ {
		if result[i] == result[i-1] {
			return nil, servicehook.Invalid(errors.New("RGW sync tag pairs must be unique"))
		}
	}
	return result, nil
}

func (g *SyncGroup) selectedBucket(ctx context.Context, master *rgwZoneState, selector SyncBucketSelector) (string, *rgwBucketInstance, error) {
	f := g.owner
	if !validSyncBucket(selector.Name) || selector.Name == "*" || !validSyncTenant(selector.Tenant) {
		return "", nil, servicehook.Invalid(errors.New("RGW sync bucket selector requires an existing concrete bucket and valid tenant"))
	}
	selected := &SyncGroup{owner: f, scope: SyncPolicyScope{Zonegroup: g.scope.Zonegroup, Bucket: selector.Name, Tenant: selector.Tenant}, realmID: g.realmID, groupID: g.groupID}
	id, err := selected.bucketInstanceID(ctx, master)
	if err != nil {
		return "", nil, err
	}
	selected.bucketID = id
	_, info, err := selected.policyDocument(ctx, master)
	return id, info, err
}

func (g *SyncGroup) ownedPrincipal(ctx context.Context, user *rgw.User) (rgw.UserInfo, error) {
	f := g.owner
	// Info enforces private creation/key identity and actual gateway scope.
	// A replicated user handle retains its creating cluster's ownership, so
	// it must be served by an attached owned gateway rather than adopting a
	// remote UID.
	if !slices.ContainsFunc(f.zoneStates(), func(zone *rgwZoneState) bool {
		return zone.Zonegroup == g.scope.Zonegroup && zone.Gateway != nil && gwbase.UserOf(user).ServedBy(gwbase.Of(zone.Gateway))
	}) {
		return rgw.UserInfo{}, servicehook.Invalid(errors.New("RGW sync principal was not confirmed as created through an attached owned gateway"))
	}
	info, err := user.Info(ctx)
	if err != nil {
		return rgw.UserInfo{}, principalReadError(ctx, err)
	}
	if info.ID != user.ID() || info.Namespace != "" || info.Admin || info.System {
		return rgw.UserInfo{}, servicehook.Invalid(errors.New("RGW sync principal requires a confirmed local user without global admin or system permissions"))
	}
	return info, nil
}

// principalReadError keeps the cause and category of a failed read of an owned
// user: it says nothing about who created the user.
func principalReadError(ctx context.Context, err error) error {
	if ended := ctx.Err(); ended != nil {
		err = endedBy(ended, err)
	}
	return fmt.Errorf("confirm the RGW sync principal: %w", err)
}

func checkSyncUserModePrincipal(scope SyncPolicyScope, config SyncPipeConfig, info rgw.UserInfo, source, destination *rgwBucketInstance) error {
	if err := checkSyncPrincipalTenants(scope, config, info.Tenant); err != nil {
		return err
	}
	if info.AccountID == "" {
		if info.Type != "" && info.Type != "rgw" {
			return servicehook.Invalid(errors.New("RGW sync user-mode principal is not an ordinary owned user"))
		}
		return nil
	}
	// Native --uid is the canonical root user's ID, never the account ID.
	// User.Info has already checked its private creation account and lifetime.
	if info.Type != "root" || config.DestinationOwner != nil || config.SourceBucket == nil || config.DestinationBucket == nil || source == nil || destination == nil || !source.Owner.is(info.AccountID) || !destination.Owner.is(info.AccountID) {
		return servicehook.Invalid(errors.New("RGW account user mode requires its confirmed root, concrete buckets owned by the same account and no owner translation; IAM or cross-account modes are unproven"))
	}
	return nil
}

func (g *SyncGroup) destinationClass(ctx context.Context, config SyncPipeConfig, info *rgwBucketInstance) error {
	f := g.owner
	if info == nil || len(config.DestinationPlacements) != len(config.DestinationZones) || slices.Contains(config.DestinationZones, "*") {
		return servicehook.Invalid(errors.New("RGW storage-class translation requires a concrete bucket and confirmed placements for concrete destination zones"))
	}
	target := strings.SplitN(info.PlacementRule.value, "/", 2)[0]
	if target == "" {
		return servicehook.Invalid(errors.New("RGW destination bucket native placement is missing"))
	}
	for _, name := range config.DestinationZones {
		var zone *rgwZoneState
		for _, candidate := range f.zoneStates() {
			if candidate.Name == name && candidate.Zonegroup == g.scope.Zonegroup {
				zone = candidate
			}
		}
		if zone == nil || zone.Gateway == nil {
			return servicehook.Invalid(errors.New("RGW destination placement zone is not attached and owned"))
		}
		owned := config.DestinationPlacements[name]
		// The placement's pools and resources live in the cluster of the
		// gateway that created it. Matching native realm, zonegroup and zone
		// IDs do not show this: a period can be imported into another storage
		// cluster.
		if !gwbase.Of(zone.Gateway).SameCluster(gwbase.OriginOf(owned)) {
			return servicehook.Invalid(errors.New("RGW destination placement is not owned by the destination zone's cluster"))
		}
		state, err := owned.Status(ctx)
		if err != nil {
			return err
		}
		if !state.Confirmed || state.RealmID != g.realmID || state.ZonegroupID != g.groupID || state.ZoneID != zone.ID || state.Name != target || !slices.ContainsFunc(state.StorageClasses, func(c placement.StorageClass) bool { return c.Name == config.DestinationStorageClass }) {
			return servicehook.Invalid(errors.New("RGW destination class does not match its confirmed native placement/bucket scope"))
		}
	}
	if len(config.DestinationZones) == 0 {
		return nil
	}
	// The committed period is the same for every destination zone.
	_, period, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	var committed map[string]any
	for _, group := range syncPeriodGroups(period) {
		if group["id"] != g.groupID {
			continue
		}
		targets, _ := group["placement_targets"].([]any)
		for _, value := range targets {
			candidate, _ := value.(map[string]any)
			if candidate["name"] == target {
				committed = candidate
			}
		}
	}
	classes, _ := committed["storage_classes"].([]any)
	if !slices.Contains(classes, any(config.DestinationStorageClass)) {
		return servicehook.Invalid(errors.New("RGW destination class has not been published in the current committed period"))
	}
	return nil
}

// classArgs returns the arguments that store class in a pipe. Before 17.2.8
// radosgw-admin checks the --storage-class of every command against the
// --placement-id in its own zone and exits 22 when no placement is named, so on
// Quincy they name a placement of the master zone that has the class, if any.
// The pipe does not store the placement.
func (g *SyncGroup) classArgs(ctx context.Context, master *rgwZoneState, class string) ([]string, error) {
	args := []string{"--storage-class", class}
	release, err := g.owner.clientRelease(ctx, master)
	if err != nil {
		return nil, err
	}
	if !release.Before(18) {
		return args, nil
	}
	data, err := g.owner.syncPolicyAdmin(ctx, master, g.scope.Zonegroup, "zone", "get")
	if err != nil {
		return nil, err
	}
	zone, err := gwbase.DecodeObject(data)
	if err != nil {
		return nil, err
	}
	for _, pool := range nativeDoc(zone).objects("placement_pools") {
		name, _ := pool["key"].(string)
		if _, ok := pool.object("val").object("storage_classes")[class]; ok && name != "" {
			return append(args, "--placement-id", name), nil
		}
	}
	return args, nil
}

// syncPipeSelection repeats the zones and any wildcard bucket that pipe already
// selects, which leaves them unchanged. A pipe modification needs them on
// Quincy: radosgw-admin aborts without the zones before 17.2.8, and before
// 17.2.4 also without a bucket on a side that selects none.
func syncPipeSelection(pipe map[string]any) ([]string, error) {
	var args []string
	for _, side := range []struct{ key, flag string }{{"source", "--source"}, {"dest", "--dest"}} {
		entity := nativeDoc(pipe).object(side.key)
		values, _ := entity["zones"].([]any)
		var zones []string
		for _, value := range values {
			if zone, ok := value.(string); ok && zone != "" {
				zones = append(zones, zone)
			}
		}
		if len(zones) == 0 || len(zones) != len(values) {
			return nil, errors.New("RGW native pipe zones are missing")
		}
		args = append(args, side.flag+"-zone-ids", strings.Join(zones, ","))
		if entity["bucket"] == "*" {
			args = append(args, side.flag+"-bucket", "*")
		}
	}
	return args, nil
}

// gatewayRelease returns the release of the gateway that serves zone and
// fetches its replicas. The gateway must be running at the first read.
func gatewayRelease(ctx context.Context, zone *rgwZoneState) (gwbase.Release, error) {
	if zone.Gateway == nil {
		return "", servicehook.Invalid(fmt.Errorf("RGW zone %s has no gateway", zone.Name))
	}
	release, err := gwbase.GatewayRelease(ctx, zone.cluster, zone.Gateway.Container)
	if err != nil {
		return "", fmt.Errorf("RGW zone %s: %w", zone.Name, err)
	}
	return release, nil
}

// checkAccountPipe refuses a user-mode pipe of an account principal while the
// gateway of an owned zone runs Ceph 19 or older. RGWUserPermHandler of the
// fetching gateway matches grants only by user ID, so it misses the account ID
// on the object's ACL.
func (f *Fixture) checkAccountPipe(ctx context.Context) error {
	for _, zone := range f.zoneStates() {
		release, err := gatewayRelease(ctx, zone)
		if err != nil {
			return err
		}
		if release.Before(20) {
			return &ceph.OperationError{Kind: ceph.ErrUnsupported, Target: "zone " + zone.Name, Version: string(release),
				Capability: "RGW account principals in user-mode sync pipes",
				Err:        errors.New("RGW user-mode sync with an account principal needs Ceph 20 or later; Ceph 19 matches ACL grants by user ID only, so each account-owned source object fetch fails with EPERM")}
		}
	}
	return nil
}

// The fetching zone's gateway installs the replica ACL. Quincy and Reef change
// the owner on a decoded source ACL but retain its grants. Even a matching
// bucket owner does not establish who wrote each source object.
func (g *SyncGroup) checkOwnerDestinations(ctx context.Context, names []string) error {
	for _, zone := range g.owner.zoneStates() {
		if zone.Zonegroup != g.scope.Zonegroup || !slices.Contains(names, "*") && !slices.Contains(names, zone.Name) {
			continue
		}
		release, err := gatewayRelease(ctx, zone)
		if err != nil {
			return err
		}
		if release.Before(19) {
			return &ceph.OperationError{Kind: ceph.ErrUnsupported, Target: "zone " + zone.Name, Version: string(release),
				Capability: "RGW sync destination owner translation",
				Err:        errors.New("RGW destination owner translation requires Ceph 19 or later because earlier destinations retain source ACL grants")}
		}
	}
	return nil
}
