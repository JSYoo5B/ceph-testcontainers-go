package multisite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// SyncPolicyScope selects an owned zonegroup, or an existing bucket within
// that group. An empty Zonegroup selects the original source's group. Bucket
// policy fixes the native bucket instance ID and rejects a recreated name.
// Bucket and Tenant follow the sync policy ID rule: at most 128 bytes, no
// control or space character and none of ",/:$", and no leading "-". A Tenant
// needs a Bucket.
type SyncPolicyScope struct{ Zonegroup, Bucket, Tenant string }

// SyncGroupStatus separates permission from activation. Allowed permits a
// bucket policy to enable its subset; Enabled activates the group's pipes;
// Forbidden takes precedence over other matching enabled groups.
type SyncGroupStatus string

const (
	// SyncAllowed permits replication without activating it; a bucket group
	// may enable a subset.
	SyncAllowed SyncGroupStatus = "allowed"
	// SyncEnabled activates the group's pipes.
	SyncEnabled SyncGroupStatus = "enabled"
	// SyncForbidden blocks replication and takes precedence over other
	// matching enabled groups.
	SyncForbidden SyncGroupStatus = "forbidden"
)

// SyncGroupConfig selects a new sync group. ID has no spaces or ,/:$ and at
// most 128 characters; empty generates one. Status is required.
type SyncGroupConfig struct {
	ID     string
	Status SyncGroupStatus
}

// SyncFlowConfig selects either a named symmetrical Zones set, or a
// directional SourceZone/DestinationZone pair. Directional flows have no
// native ID: leave ID and Zones empty. Zone names must be attached and owned
// by this fixture in the selected group. Bucket policies may only narrow the
// flow permitted by their parent zonegroup.
type SyncFlowConfig struct {
	ID                          string
	Zones                       []string
	SourceZone, DestinationZone string
}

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

// SyncGroup is a fresh group created by this fixture. Copies share native
// readback and lifecycle state. IDs on unrelated existing groups are never
// adopted. Native edits must not race these methods.
//
// A group is stored on the zonegroup or on one existing bucket. Every mutation
// compares the native policy before and after the change and refuses unrelated
// or external changes. If the caller ends while a dispatched write still runs,
// the next call awaits its terminal response before reconciling the pending
// change. Losing the transport response blocks policy and topology operations:
// readback alone cannot prove that the writer has finished. Dispose of the
// fixture and its clusters when completion evidence cannot be recovered.
// Calls have a two-minute budget; an admitted native write retains its own
// two-minute completion budget after caller cancellation.
type SyncGroup struct {
	owner                      *Fixture
	scope                      SyncPolicyScope
	realmID, groupID, bucketID string
	state                      *rgwSyncGroupState
}

type rgwSyncGroupState struct {
	id                 string
	confirmed, removed bool
	group              map[string]any

	pending *rgwSyncPending
	// removedGroup is the last confirmed group of a removed handle. Its pipes
	// name the destinations whose import of the removal can be observed.
	removedGroup map[string]any
}

type rgwSyncPending struct {
	beforePolicy, beforeGroup map[string]any
	args                      []string
	check                     func(map[string]any) error
}

// ID returns the native sync group ID, or "" for a nil handle.
//
//purpose:observation
func (g *SyncGroup) ID() string {
	if g == nil || g.state == nil {
		return ""
	}
	return g.state.id
}

// String names the sync group.
func (g SyncGroup) String() string { return "RGW sync group " + g.ID() }

// GoString formats the sync group like String.
func (g SyncGroup) GoString() string { return g.String() }

// validRGWSyncID is the rule of sync group, flow and pipe IDs.
func validRGWSyncID(id string) bool { return gwbase.ValidSyncID(id) }

// validSyncBucket and validSyncTenant are the bucket and tenant rules of a
// sync policy's bucket scope and of bucket selectors (gwbase.SyncBucket and
// gwbase.SyncTenant). A selector also refuses the bucket "*".
func validSyncBucket(bucket string) bool { return gwbase.SyncBucket.Valid(bucket) }
func validSyncTenant(tenant string) bool { return gwbase.SyncTenant.Valid(tenant) }

func validRGWSyncStatus(status SyncGroupStatus) bool {
	return status == SyncAllowed || status == SyncEnabled || status == SyncForbidden
}

// CreateSyncGroup stores a fresh empty group on the current owned metadata
// master. Zonegroup changes require SyncGroup.Apply; bucket changes are dynamic
// native metadata updates and need no period commit. A zonegroup change needs
// every placement to be applied first: while a stored zonegroup differs from
// the committed period in anything but its sync policy, creating, changing or
// removing a zonegroup group changes nothing and returns
// ceph.ErrInvalidRequest. For both scopes the
// storage cluster of every attached zone must be available, because the call
// first reads the committed period of each. Every change, Remove and Apply of
// the group needs the same. A stopped gateway does not prevent this read.
// A partial unconfirmed handle cannot remove uncertain native configuration.
// Use Admin inspection or terminate the disposable cluster after an ambiguous
// creation failure.
//
//purpose:construction,condition
func (f *Fixture) CreateSyncGroup(ctx context.Context, scope SyncPolicyScope, config SyncGroupConfig) (*SyncGroup, error) {
	if config.ID == "" {
		config.ID = "tc-sync-" + uuid.NewString()
	}
	if !validRGWSyncID(config.ID) || !validRGWSyncStatus(config.Status) || (scope.Tenant != "" && scope.Bucket == "") || (scope.Bucket != "" && !validSyncBucket(scope.Bucket)) || !validSyncTenant(scope.Tenant) {
		return nil, servicehook.Invalid(errors.New("invalid RGW sync group, status or bucket scope"))
	}
	if f == nil {
		return nil, servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return nil, err
	}
	defer f.topologyMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	master, period, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return nil, err
	}
	if scope.Zonegroup == "" {
		scope.Zonegroup = f.realm.zoneGroupName(f.realm.config.SourceZone)
	}
	gid := f.topology.groupIDs[scope.Zonegroup]
	if gid == "" {
		return nil, servicehook.Invalid(errors.New("RGW sync policy requires an attached owned zonegroup"))
	}
	g := &SyncGroup{owner: f, scope: scope, realmID: f.RealmID, groupID: gid, state: &rgwSyncGroupState{id: config.ID}}
	if scope.Bucket != "" {
		g.bucketID, err = g.bucketInstanceID(ctx, master)
		if err != nil {
			return nil, err
		}
	}
	before, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return nil, err
	}
	if syncNativeGroup(before, config.ID) != nil {
		return nil, servicehook.Invalid(errors.New("RGW sync group ID already exists; refusing adoption"))
	}
	if scope.Bucket == "" {
		if err := f.requirePublishableStore(ctx, master, period); err != nil {
			return nil, err
		}
	}
	if _, err := g.command(ctx, master, "sync", "group", "create", "--group-id", config.ID, "--status", string(config.Status)); err != nil {
		return g, err
	}
	after, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return g, err
	}
	created, err := syncFreshGroup(before, after, config.ID, config.Status)
	if err != nil {
		return g, err
	}
	g.state.group, g.state.confirmed = created, true
	if scope.Bucket == "" {
		if f.syncOwned == nil {
			f.syncOwned = make(map[[2]string]*rgwSyncGroupState)
			f.syncBase = period
		}
		f.syncOwned[[2]string{gid, config.ID}] = g.state
	}
	return g, nil
}

// CreateFlow adds a fresh flow to an owned unchanged group. Native
// directional identity is the exact source/destination pair, not flow-id.
//
//purpose:construction,condition
func (g *SyncGroup) CreateFlow(ctx context.Context, config SyncFlowConfig) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		args, flow, key, err := g.flowConfig(config)
		if err != nil {
			return nil, nil, err
		}
		if syncFlowPresent(before, key, flow) {
			return nil, nil, servicehook.Invalid(errors.New("RGW sync flow already exists"))
		}
		return append([]string{"sync", "group", "flow", "create", "--group-id", g.ID()}, args...), func(after map[string]any) error {
			if !syncFlowAdded(before, after, key, flow) {
				return errors.New("RGW sync flow readback or unrelated group policy differs")
			}
			return nil
		}, nil
	})
}

// RemoveFlow removes only a flow present in the owned group's exact native
// snapshot. Symmetrical removal deletes the entire named set; directional
// removal selects the native pair. It never changes another group's policy.
//
//purpose:condition
func (g *SyncGroup) RemoveFlow(ctx context.Context, config SyncFlowConfig) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		args, flow, key, err := g.flowConfig(config)
		if err != nil {
			return nil, nil, err
		}
		if !syncFlowPresent(before, key, flow) {
			return nil, nil, servicehook.Invalid(errors.New("RGW sync flow is absent from the owned group"))
		}
		if key == "symmetrical" {
			args = []string{"--flow-type", "symmetrical", "--flow-id", config.ID}
		}
		want := syncGroupWithoutFlow(before, key, flow)
		return append([]string{"sync", "group", "flow", "remove", "--group-id", g.ID()}, args...), func(after map[string]any) error {
			if !reflect.DeepEqual(want, after) {
				return errors.New("RGW sync flow removal changed unrelated group policy")
			}
			return nil
		}, nil
	})
}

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

// SetStatus changes an owned group's allowed/enabled/forbidden state.
//
// After forbidden to enabled, earlier log entries may stay unprocessed until an
// explicit bucket sync run through ZoneAdmin.
//
//purpose:construction,condition
func (g *SyncGroup) SetStatus(ctx context.Context, status SyncGroupStatus) error {
	_, err := g.fixture()
	if err != nil {
		return err
	}
	if !validRGWSyncStatus(status) {
		return servicehook.Invalid(errors.New("invalid RGW sync group status"))
	}
	return g.change(ctx, func(opCtx context.Context, master *rgwZoneState, before map[string]any) ([]string, func(map[string]any) error, error) {
		want := syncGroupWithStatus(before, status)
		return []string{"sync", "group", "modify", "--group-id", g.ID(), "--status", string(status)}, func(after map[string]any) error {
			if !reflect.DeepEqual(want, after) {
				return errors.New("RGW group status update changed unrelated policy")
			}
			return nil
		}, nil
	})
}

// Remove removes only this confirmed group's unchanged native policy.
// Bucket/object data remains. Zonegroup removal needs Apply afterwards
// to publish it; removal is idempotent across handle copies.
//
//purpose:condition,lifetime
func (g *SyncGroup) Remove(ctx context.Context) error {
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
	if g.state.removed {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	master, period, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	if err := g.finishPending(ctx, master); err != nil {
		return err
	}
	before, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return err
	}
	actual := syncNativeGroup(before, g.ID())
	if actual == nil {
		g.state.removedGroup, g.state.group = g.state.group, nil
		g.state.removed = true
		return nil
	}
	if !reflect.DeepEqual(actual, g.state.group) {
		return servicehook.Invalid(errors.New("RGW owned sync group was externally changed; refusing removal"))
	}
	// Removing a group that was never published leaves nothing to publish.
	if g.scope.Bucket == "" && g.published(period) {
		if err := f.requirePublishableStore(ctx, master, period); err != nil {
			return err
		}
	}
	if _, err := g.command(ctx, master, "sync", "group", "remove", "--group-id", g.ID()); err != nil {
		return err
	}
	after, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(syncPolicyReplace(before, g.ID(), nil), after) {
		return errors.New("RGW sync group removal readback differs")
	}
	g.state.removedGroup, g.state.group = g.state.group, nil
	g.state.removed = true
	return nil
}

// published reports whether period holds the group.
func (g *SyncGroup) published(period map[string]any) bool {
	for _, group := range syncPeriodGroups(period) {
		if group["id"] == g.groupID {
			policy, err := syncPolicyFromDocument(group)
			return err != nil || syncNativeGroup(policy, g.ID()) != nil
		}
	}
	return false
}

func (f *Fixture) validateSyncGroup(g *SyncGroup, allowRemoved bool) error {
	if f.closed {
		return servicehook.Invalid(errors.New("RGW multisite is terminated"))
	}
	if g == nil || g.owner != f || g.state == nil || !g.state.confirmed || (!allowRemoved && g.state.removed) {
		return servicehook.Invalid(errors.New("RGW sync group must be active and confirmed as created by this fixture"))
	}
	if g.realmID != f.RealmID || g.groupID != f.topology.groupIDs[g.scope.Zonegroup] {
		return servicehook.Invalid(errors.New("RGW sync group realm/zonegroup identity changed"))
	}
	return nil
}

type rgwSyncMutation func(context.Context, *rgwZoneState, map[string]any) ([]string, func(map[string]any) error, error)

func (g *SyncGroup) change(ctx context.Context, change rgwSyncMutation) error {
	f := g.owner
	if f == nil {
		return servicehook.Invalid(errors.New("RGW multisite fixture is required"))
	}
	if err := clusterutil.LockMutex(ctx, &f.topologyMu); err != nil {
		return err
	}
	defer f.topologyMu.Unlock()
	if err := f.validateSyncGroup(g, false); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	master, period, err := f.syncPolicyMaster(ctx)
	if err != nil {
		return err
	}
	if pending := g.state.pending; pending != nil {
		requested, _, requestErr := change(ctx, master, syncJSONClone(pending.beforeGroup))
		same := requestErr == nil && slices.Equal(requested, pending.args)
		completed, err := g.reconcile(ctx, master)
		if err != nil {
			return err
		}
		if completed && same {
			return nil
		}
	}
	before, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return err
	}
	actual := syncNativeGroup(before, g.ID())
	if !reflect.DeepEqual(actual, g.state.group) {
		return servicehook.Invalid(errors.New("RGW owned sync group was externally changed"))
	}
	args, check, err := change(ctx, master, actual)
	if err != nil {
		return err
	}
	// Repeated status/prefix assignments can already satisfy their exact
	// intended readback. Do not create an unresolved pending no-op.
	if check(actual) == nil {
		return nil
	}
	if g.scope.Bucket == "" {
		if err := f.requirePublishableStore(ctx, master, period); err != nil {
			return err
		}
	}
	g.state.pending = &rgwSyncPending{beforePolicy: syncJSONClone(before), beforeGroup: syncJSONClone(actual), args: slices.Clone(args), check: check}
	return g.executePending(ctx, master)
}

func (g *SyncGroup) executePending(ctx context.Context, master *rgwZoneState) error {
	_, commandErr := g.command(ctx, master, g.state.pending.args...)
	if mutation.Uncertain(commandErr) {
		return commandErr
	}
	readCtx := ctx
	cancel := func() {}
	if commandErr != nil || ctx.Err() != nil {
		readCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	}
	completed, readErr := g.reconcile(readCtx, master)
	cancel()
	if completed && readErr == nil {
		return nil
	}
	if readErr != nil && commandErr == nil {
		checkCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		completed, readErr = g.reconcile(checkCtx, master)
		stop()
		if completed && readErr == nil {
			return nil
		}
	}
	if commandErr == nil && readErr == nil {
		commandErr = errors.New("RGW native mutation left the policy unchanged")
	}
	return errors.Join(commandErr, readErr)
}

// reconcile reports whether the intent was applied. A successful read of
// the unchanged policy clears the intent too, but returns false so a retry
// still issues the requested change.
func (g *SyncGroup) reconcile(ctx context.Context, master *rgwZoneState) (bool, error) {
	pending := g.state.pending
	if pending == nil {
		return true, nil
	}
	actual, _, err := g.policyDocument(ctx, master)
	if err != nil {
		return false, err
	}
	group, err := syncPendingOutcome(actual, pending.beforePolicy, g.ID(), pending.check)
	if err != nil {
		return false, err
	}
	if group == nil {
		// Policy reads wait for the writer's terminal reply. The exact
		// before-state therefore settles the request as unapplied.
		g.state.pending = nil
		return false, nil
	}
	g.state.group, g.state.pending = group, nil
	return true, nil
}

func (g *SyncGroup) finishPending(ctx context.Context, master *rgwZoneState) error {
	_, err := g.reconcile(ctx, master)
	return err
}

func (f *Fixture) syncPolicyAdmin(ctx context.Context, zone *rgwZoneState, group string, args ...string) ([]byte, error) {
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	status := (len(args) >= 2 && args[0] == "sync" && args[1] == "status") || (len(args) >= 3 && args[0] == "bucket" && args[1] == "sync" && args[2] == "status")
	data, err := syncNativeExecMode(ctx, zone.client, status, adminArgv(gwbase.CommandArgs(f.zoneScope(zone, group), args...)))
	if err != nil {
		return nil, fmt.Errorf("RGW native command (%s): %w", nativeCommandName(args), err)
	}
	return data, nil
}

// nativeCommandName names the radosgw-admin command of args by its leading
// command words, such as "bucket sync status", so that a failure says which
// of a method's several commands failed. Options and their values, bucket
// names and metadata keys are left out.
func nativeCommandName(args []string) string {
	var words []string
	for _, arg := range args {
		if arg == "" || strings.IndexFunc(arg, func(r rune) bool { return (r < 'a' || r > 'z') && r != '-' }) >= 0 || arg[0] == '-' {
			break
		}
		words = append(words, arg)
	}
	return strings.Join(words, " ")
}

// rgwNoSuchBucket is the whole stderr of radosgw-admin for a bucket the zone
// does not know: RGW's ERR_NO_SUCH_BUCKET (2002), which libc does not name,
// with no stdout. Quincy 17.2.8 exits with the low byte of 2002 (210).
// Reef through Umbrella return 2 for the same bucket stats diagnostic.
var rgwNoSuchBucket = regexp.MustCompile(`\Afailure: \(2002\) Unknown error 2002: ?\n?\z`)

// rgwNoSuchBucketAnswer reports whether a failed command's exit status and
// output are that answer. Any other failure, including exit 2 with another
// diagnostic such as a missing keyring or configuration, is not.
func rgwNoSuchBucketAnswer(code int, stdout, stderr []byte) bool {
	return (code == 2 || code == 210) && len(stdout) == 0 && rgwNoSuchBucket.Match(stderr)
}

// noSuchBucketError is the redacted failure of a command that answered
// ERR_NO_SUCH_BUCKET. It carries only that decision, never the output, so no
// formatting of the error chain can recover what the command printed.
type noSuchBucketError struct{ error }

func (e noSuchBucketError) Unwrap() error { return e.error }

// syncNativeExecMode runs the scoped radosgw-admin command line argv in ctr,
// a zone's CLI client, as gwbase.RunAdmin does, and returns its standard
// output. A nonzero exit is reported as gwbase.AdminReportStderrFailure
// reports it: its *ceph.NativeFailure, whose errno comes from standard error
// alone, and, for a command that died of a signal, the signal, thread and
// frames, never its output. A status comparison that
// reported an error on standard error fails.
func syncNativeExecMode(ctx context.Context, ctr testcontainers.Container, status bool, argv []string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ctr == nil {
		return nil, servicehook.Invalid(errors.New("RGW native CLI container is unavailable"))
	}
	report, limit, err := gwbase.RunAdmin(ctx, nil, ctr, 0, argv)
	if err != nil {
		return nil, err
	}
	if report.TimedOut {
		return nil, gwbase.AdminReportStderrFailure(report, limit)
	}
	if code := report.ExitCode; code != 0 {
		err := gwbase.AdminReportStderrFailure(report, limit)
		if rgwNoSuchBucketAnswer(code, report.Stdout, report.Stderr) {
			return nil, noSuchBucketError{err}
		}
		return nil, err
	}
	if status {
		warnings := strings.ToLower(string(report.Stderr))
		if strings.Contains(warnings, "error") || strings.Contains(warnings, "failed") {
			return nil, errors.New("RGW native sync comparison reported an error; output is redacted")
		}
	}
	return report.Stdout, nil
}

func (g *SyncGroup) command(ctx context.Context, master *rgwZoneState, args ...string) ([]byte, error) {
	f := g.owner
	if g.scope.Bucket != "" {
		args = append(args, "--bucket", syncScopedBucketName(g.scope), "--bucket-id", g.bucketID)
	}
	return f.syncPolicyWrite(ctx, master, g.scope.Zonegroup, args...)
}

func (g *SyncGroup) bucketInstanceID(ctx context.Context, master *rgwZoneState) (string, error) {
	f := g.owner
	args := []string{"bucket", "stats", "--bucket", syncScopedBucketName(g.scope)}
	data, err := f.syncPolicyAdmin(ctx, master, g.scope.Zonegroup, args...)
	if err != nil {
		return "", err
	}
	bucket, err := gwbase.DecodeBucketIdentity(data)
	if err != nil || bucket.Bucket != g.scope.Bucket || bucket.Tenant != g.scope.Tenant || bucket.Zonegroup != g.groupID {
		return "", errors.New("RGW bucket native instance or zonegroup identity differs")
	}
	return bucket.ID, nil
}

// The native bucket CLI accepts tenant/name. Its global --tenant option requires
// a user ID, which bucket statistics and system-mode sync mutations do not need.
// Decoded native metadata is still checked against the separate private fields.
func syncScopedBucketName(scope SyncPolicyScope) string {
	if scope.Tenant != "" {
		return scope.Tenant + "/" + scope.Bucket
	}
	return scope.Bucket
}

// policyDocument reads the sync policy of g's zonegroup or, for a
// bucket-scoped group, of its exact bucket instance, which it also returns.
func (g *SyncGroup) policyDocument(ctx context.Context, master *rgwZoneState) (map[string]any, *rgwBucketInstance, error) {
	f := g.owner
	data, err := f.syncPolicyAdmin(ctx, master, g.scope.Zonegroup, "zonegroup", "get")
	if err != nil {
		return nil, nil, err
	}
	group, err := syncJSON(data)
	if err != nil {
		return nil, nil, err
	}
	if group["id"] != g.groupID || group["realm_id"] != g.realmID {
		return nil, nil, servicehook.Invalid(errors.New("RGW sync policy native zonegroup identity changed"))
	}
	if g.scope.Bucket == "" {
		policy, err := syncPolicyFromDocument(group)
		return policy, nil, err
	}
	id, err := g.bucketInstanceID(ctx, master)
	if err != nil {
		return nil, nil, err
	}
	if id != g.bucketID {
		return nil, nil, servicehook.Invalid(errSyncScopeRecreated)
	}
	key := syncScopedBucketName(g.scope) + ":" + g.bucketID
	data, err = f.syncPolicyAdmin(ctx, master, g.scope.Zonegroup, "metadata", "get", "bucket.instance:"+key)
	if err != nil {
		return nil, nil, err
	}
	instance, matched, err := decodeBucketInstance(data, key, g)
	if err != nil {
		return nil, nil, err
	}
	if !matched {
		return nil, nil, errors.New("RGW bucket metadata instance identity differs")
	}
	return instance.policy, instance, nil
}

// rgwBucketInstance is a native `metadata get bucket.instance:<key>`
// document whose identity matched. Owner and PlacementRule are read from its
// bucket_info; policy is that bucket_info's sync policy, kept untyped because
// it is compared with, and written back as, the exact native document.
type rgwBucketInstance struct {
	Owner, PlacementRule nativeString
	policy               map[string]any
	// version is the document's object version, the "ver" member that every
	// write of the instance advances and metadata sync copies from the master.
	version rgwObjectVersion
}

// rgwObjectVersion is a native RADOS object version: tag names the object's
// version line and ver counts its writes. set is false unless the document
// carried a string tag and an unsigned integer ver.
type rgwObjectVersion struct {
	tag string
	ver uint64
	set bool
}

// atLeast reports whether v is a write of the same version line no older than
// min. Two unset versions never compare.
func (v rgwObjectVersion) atLeast(min rgwObjectVersion) bool {
	return v.set && min.set && v.tag == min.tag && v.ver >= min.ver
}

// decodeObjectVersion reads the "ver" member of a native metadata document.
func decodeObjectVersion(metadata nativeDoc) rgwObjectVersion {
	ver := metadata.object("ver")
	tag := ver.member("tag")
	number, ok := ver["ver"].(json.Number)
	if !tag.set || tag.value == "" || !ok {
		return rgwObjectVersion{}
	}
	count, err := strconv.ParseUint(number.String(), 10, 64)
	if err != nil {
		return rgwObjectVersion{}
	}
	return rgwObjectVersion{tag: tag.value, ver: count, set: true}
}

// decodeBucketInstance decodes the instance document of key. matched is false
// unless the document is that key's, of g's bucket name, tenant and instance
// ID, in g's zonegroup.
func decodeBucketInstance(data []byte, key string, g *SyncGroup) (*rgwBucketInstance, bool, error) {
	metadata, err := syncJSON(data)
	if err != nil {
		return nil, false, err
	}
	// Identity members are read from the decoded document by their exact
	// native key: a typed decode would match keys case-insensitively and keep
	// an earlier value of a repeated key.
	info := nativeDoc(metadata).object("data").object("bucket_info")
	bucket := info.object("bucket")
	if info == nil || !nativeDoc(metadata).member("key").is("bucket.instance:"+key) || !bucket.member("name").is(g.scope.Bucket) ||
		!bucket.member("tenant").is(g.scope.Tenant) || !bucket.member("bucket_id").is(g.bucketID) || !info.member("zonegroup").is(g.groupID) {
		return nil, false, nil
	}
	policy, err := syncPolicyFromDocument(info)
	if err != nil {
		return nil, true, err
	}
	return &rgwBucketInstance{Owner: info.member("owner"), PlacementRule: info.member("placement_rule"), policy: policy, version: decodeObjectVersion(metadata)}, true, nil
}

// zoneIDs resolves names, unique attached owned zones of the group's
// zonegroup, to their native IDs in sorted order; with wildcard, ["*"] stays.
func (g *SyncGroup) zoneIDs(names []string, wildcard bool) ([]string, error) {
	if wildcard && len(names) == 1 && names[0] == "*" {
		return []string{"*"}, nil
	}
	ids, err := g.orderedZoneIDs(names)
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	return ids, nil
}

// orderedZoneIDs resolves names as zoneIDs does, keeping their order.
func (g *SyncGroup) orderedZoneIDs(names []string) ([]string, error) {
	f := g.owner
	if len(names) == 0 {
		return nil, servicehook.Invalid(errors.New("RGW sync zone list must not be empty"))
	}
	ids := make([]string, 0, len(names))
	for _, name := range names {
		var found *rgwZoneState
		for _, zone := range f.zoneStates() {
			if zone.Name == name && zone.Zonegroup == g.scope.Zonegroup {
				found = zone
			}
		}
		if found == nil || found.ID == "" || slices.Contains(ids, found.ID) {
			return nil, servicehook.Invalid(errors.New("RGW sync zones must be unique attached owned zones in this zonegroup"))
		}
		ids = append(ids, found.ID)
	}
	return ids, nil
}

func (g *SyncGroup) flowConfig(c SyncFlowConfig) ([]string, map[string]any, string, error) {
	if len(c.Zones) > 0 {
		if !validRGWSyncID(c.ID) || c.SourceZone != "" || c.DestinationZone != "" || len(c.Zones) < 2 {
			return nil, nil, "", servicehook.Invalid(errors.New("symmetrical RGW flow requires its ID and at least two zones"))
		}
		ids, err := g.zoneIDs(c.Zones, false)
		if err != nil {
			return nil, nil, "", err
		}
		return []string{"--flow-type", "symmetrical", "--flow-id", c.ID, "--zone-ids", strings.Join(ids, ",")}, map[string]any{"id": c.ID, "zones": syncStrings(ids)}, "symmetrical", nil
	}
	if c.ID != "" || c.SourceZone == "" || c.SourceZone == c.DestinationZone {
		return nil, nil, "", servicehook.Invalid(errors.New("directional RGW flow requires distinct owned source/destination zones and no ID"))
	}
	ids, err := g.orderedZoneIDs([]string{c.SourceZone, c.DestinationZone})
	if err != nil {
		return nil, nil, "", err
	}
	source, dest := ids[0], ids[1]
	return []string{"--flow-type", "directional", "--flow-id", source + "-to-" + dest, "--source-zone-id", source, "--dest-zone-id", dest}, map[string]any{"source_zone": source, "dest_zone": dest}, "directional", nil
}

// fixture returns the fixture that created g, refusing a nil or unowned handle.
func (g *SyncGroup) fixture() (*Fixture, error) {
	if g == nil || g.owner == nil {
		return nil, servicehook.Invalid(errors.New("RGW sync group must be active and confirmed as created by this fixture"))
	}
	return g.owner, nil
}
