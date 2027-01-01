package ceph

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
)

// errStalePool marks an operation through a Pool handle that no longer
// identifies a native pool: the handle removed it, or the name belongs to
// another pool now.
var errStalePool = errors.New("pool handle is stale")

// Pool returns a handle for the existing pool with the exact native name.
// Use it for a pool that CreatePool did not create, such as an initial pool
// from WithPools or a default pool of a service. It fails when the pool does
// not exist. The handle identifies the pool by its native ID, so it does not
// act on a later pool that reuses the name.
//
// The returned Pool describes what the cluster reports: Name, PGNum,
// Replicas (of a replicated pool), MinSize and ErasureCodeProfile. The other
// fields, CRUSHRule included, are zero; PoolState has the full native state.
//
//purpose:observation
func (c *Container) Pool(ctx context.Context, name string) (*Pool, error) {
	if err := validateExistingPoolName(name); err != nil {
		return nil, err
	}
	return lockedRead(ctx, c, func(ctx context.Context) (*Pool, error) {
		state, err := poolCatalog{c.conn()}.state(ctx, name)
		if err != nil {
			return nil, err
		}
		return c.poolOf(state), nil
	})
}

// pools lists the native pools as handles, as Container.Pool returns one. It
// implements Observer.Pools.
func (c *Container) pools(ctx context.Context) ([]*Pool, error) {
	return lockedRead(ctx, c, func(ctx context.Context) ([]*Pool, error) {
		states, err := poolCatalog{c.conn()}.states(ctx)
		if err != nil {
			return nil, err
		}
		pools := make([]*Pool, len(states))
		for i, state := range states {
			pools[i] = c.poolOf(state)
		}
		return pools, nil
	})
}

// poolOf returns a handle that identifies the native pool that state
// describes, by name and native ID.
func (c *Container) poolOf(state PoolState) *Pool {
	config := PoolConfig{Name: state.Name, PGNum: state.PGNum, MinSize: state.MinSize}
	if state.Type == "replicated" {
		config.Replicas = state.Size
	}
	return &Pool{
		PoolConfig:         config,
		ErasureCodeProfile: state.ErasureCodeProfile,
		owner:              c,
		ident:              &poolIdentity{bound: true, id: state.ID},
	}
}

// cluster returns the cluster that owns this handle.
func (p *Pool) cluster(op string) (*Container, error) {
	if p == nil || p.owner == nil || p.ident == nil {
		return nil, invalidRequest("%s: the pool does not come from a cluster; obtain it from Container.CreatePool, Container.Pool or Observer.Pools", op)
	}
	return p.owner, nil
}

// poolAdmission is how one Pool handle operation is admitted. The order is
// composition rule 6: the handle's cluster, the context, the pool name and
// the operation's own input, then the topology lock, the pool policy, the
// startup timeout and the native state the handle identifies.
type poolAdmission struct {
	op string
	// check validates the operation's input before the lock; nil checks
	// nothing more.
	check func(*Container) error
	// boundLock bounds the lock wait by the startup timeout as well.
	boundLock bool
	// untimed leaves the operation bounded by the caller's context only.
	untimed bool
	// state reads the native state; otherwise only that the handle did not
	// remove its pool is checked.
	state bool
	// unidentified leaves the check of the pool's identity to the caller,
	// for a restoration that accepts a removed pool.
	unidentified bool
}

// admittedPool is an admitted operation: the cluster, the bounded context
// and the native state when it was read. The caller owns unlock and cancel;
// release does both.
type admittedPool struct {
	c      *Container
	ctx    context.Context
	state  PoolState
	unlock func()
	cancel context.CancelFunc
	// fence owns the writes of a policy override until their reply; it is nil
	// for a one-way setter.
	fence *mutation.Fence
}

// write sends one native policy write. A write under a fence outlives a
// canceled caller, and the fence keeps it until its reply. The caller holds
// Container.mu.
func (a admittedPool) write(args ...string) error {
	if a.fence == nil {
		_, err := a.c.conn().ceph(a.ctx, args...)
		return err
	}
	return a.fence.Record(a.c.overrideCommand(a.ctx, args...))
}

func (a admittedPool) release() { a.unlock(); a.cancel() }

// lockOperation admits one operation of the handle as rule describes. On error
// nothing is held.
func (p *Pool) lockOperation(ctx context.Context, rule poolAdmission) (admittedPool, error) {
	c, err := p.cluster(rule.op)
	if err != nil {
		return admittedPool{}, err
	}
	if err := ctx.Err(); err != nil {
		return admittedPool{}, err
	}
	name := p.Name
	if err := validateExistingPoolName(name); err != nil {
		return admittedPool{}, err
	}
	if rule.check != nil {
		if err := rule.check(c); err != nil {
			return admittedPool{}, err
		}
	}
	cancel := context.CancelFunc(func() {})
	if rule.boundLock {
		ctx, cancel = context.WithTimeout(ctx, c.settings.startupTimeout)
	}
	if err := c.lockTopology(ctx); err != nil {
		cancel()
		return admittedPool{}, err
	}
	admitted := admittedPool{c: c, unlock: c.mu.Unlock, cancel: cancel}
	if err := c.poolPolicyReady(); err != nil {
		admitted.release()
		return admittedPool{}, err
	}
	if !rule.boundLock && !rule.untimed {
		ctx, admitted.cancel = context.WithTimeout(ctx, c.settings.startupTimeout)
	}
	admitted.ctx = ctx
	switch {
	case rule.unidentified:
	case !rule.state:
		err = p.matchLocked(name, -1)
	default:
		admitted.state, err = poolCatalog{c.conn()}.handleState(ctx, name, p)
	}
	if err != nil {
		admitted.release()
		return admittedPool{}, err
	}
	return admitted, nil
}

// matchLocked checks, with the cluster's c.mu held, that the handle still
// identifies the native pool with id. A negative id checks only that the
// handle did not remove the pool. The first match of a handle without a
// known ID, which a CreatePool that failed returns, binds it to id. A nil
// handle matches every pool.
func (p *Pool) matchLocked(name string, id int64) error {
	if p == nil {
		return nil
	}
	if p.ident.removed {
		return invalid(fmt.Errorf("%w: pool %q was removed through it", errStalePool, name))
	}
	switch {
	case id < 0:
	case !p.ident.bound:
		if p.owner.settings.zones.stretch() && p.owner.stretchPools[name] != p.ident {
			return invalid(fmt.Errorf("%w: stretch mode creation of pool %q is no longer pending", errStalePool, name))
		}
		p.ident.bound, p.ident.id = true, id
	case p.ident.id != id:
		return invalid(fmt.Errorf("%w: pool %q was replaced by another pool (native ID %d, this handle identifies %d)", errStalePool, name, id, p.ident.id))
	}
	return nil
}

// handleState reads the pool called name and requires it to be the pool
// that handle identifies. The caller holds c.mu.
func (pc poolCatalog) handleState(ctx context.Context, name string, handle *Pool) (PoolState, error) {
	if err := handle.matchLocked(name, -1); err != nil {
		return PoolState{}, err
	}
	state, err := pc.state(ctx, name)
	if err != nil {
		return PoolState{}, err
	}
	if err := handle.matchLocked(name, state.ID); err != nil {
		return PoolState{}, err
	}
	return state, nil
}

// Status returns the native state of this pool. It fails when the pool does
// not exist or the name belongs to another pool now.
//
//purpose:observation
func (p *Pool) Status(ctx context.Context) (PoolState, error) {
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.Status", untimed: true, state: true})
	if err != nil {
		return PoolState{}, err
	}
	defer admitted.release()
	return admitted.state, nil
}

// Usage reports the pool's stored bytes and objects with the original
// bootstrap FSID and the exact native pool ID/name before and after the
// observation. A pool without a statistics row is an error, not an empty
// result, and AllocatedBytes need not equal StoredBytes times the replica
// count. All failures, including cancellation after a query, return a zero
// snapshot and static errors that omit native output.
// This method makes no writes, command retries or background workers (a MON
// connection that times out before a command is sent is reconnected, as in
// Container.Ceph). External pool or control configuration writers must not
// race it; the native reads are not an atomic transaction. Poll with a caller
// deadline for eventual assertions.
//
//purpose:observation
func (p *Pool) Usage(ctx context.Context) (PoolUsageSnapshot, error) {
	c, err := p.cluster("Pool.Usage")
	if err != nil {
		return PoolUsageSnapshot{}, err
	}
	snapshot, err := p.observeUsage(ctx, c)
	return snapshot, oneShotError(err)
}

// observeUsage is one Usage read of c under the topology lock, released
// before it returns. A terminated cluster and a foreign native FSID are
// marked with endObservation, which Usage removes.
func (p *Pool) observeUsage(ctx context.Context, c *Container) (PoolUsageSnapshot, error) {
	name, handle := p.Name, p
	if err := ctx.Err(); err != nil {
		return PoolUsageSnapshot{}, err
	}
	if err := validateExistingPoolName(name); err != nil {
		return PoolUsageSnapshot{}, err
	}
	if err := c.lockTopology(ctx); err != nil {
		return PoolUsageSnapshot{}, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return PoolUsageSnapshot{}, endObservation(errClusterTerminated, errClusterTerminated)
	}
	if err := handle.matchLocked(name, -1); err != nil {
		return PoolUsageSnapshot{}, err
	}
	session, err := c.observationSession(ctx, "pool usage")
	if err != nil {
		return PoolUsageSnapshot{}, err
	}
	readID := func() (int64, error) {
		data, err := session.query(ctx, "osd", "pool", "ls", "detail", "--format", "json")
		if err != nil {
			return 0, err
		}
		id, err := poolUsageID(data, name)
		return id, errors.Join(err, ctx.Err())
	}
	if err := session.checkFSID(ctx); err != nil {
		return PoolUsageSnapshot{}, err
	}
	id, err := readID()
	if err != nil {
		return PoolUsageSnapshot{}, err
	}
	if err := handle.matchLocked(name, id); err != nil {
		return PoolUsageSnapshot{}, err
	}
	data, err := session.query(ctx, "df", "detail", "--format", "json")
	if err != nil {
		return PoolUsageSnapshot{}, err
	}
	usage, err := decodePoolUsage(data, session.fsid, name, id)
	if err = errors.Join(err, ctx.Err()); err != nil {
		return PoolUsageSnapshot{}, err
	}
	afterID, err := readID()
	if err != nil {
		return PoolUsageSnapshot{}, err
	}
	if afterID != id {
		return PoolUsageSnapshot{}, invalid(fmt.Errorf("pool %q was replaced during usage observation", name))
	}
	if err := session.checkFSID(ctx); err != nil {
		return PoolUsageSnapshot{}, err
	}
	return usage, nil
}

// PGs observes the PGs that Ceph reports for this pool; PoolPGSnapshot
// describes the evidence. All failures, including post-query cancellation,
// return a zero snapshot and static errors that omit native output. There
// are no writes, command retries or workers (a MON connection that times out
// before a command is sent is reconnected, as in Container.Ceph). External native/configuration writers
// must not race these separate reads. Compare original fixture identities
// and data when asserting movement; these reported PGs are not current
// mappings or read-after-write evidence.
//
// A native report of more than 4 MiB, which takes a pool with many thousand
// PGs, is refused. WaitForPGCount has no such limit.
//
// It works before any OSD exists.
//
//purpose:observation
func (p *Pool) PGs(ctx context.Context) (PoolPGSnapshot, error) {
	c, err := p.cluster("Pool.PGs")
	if err != nil {
		return PoolPGSnapshot{}, err
	}
	snapshot, err := p.observePGs(ctx, c)
	return snapshot, oneShotError(err)
}

// observePGs is one PGs read of c under the topology lock, released before
// it returns. A terminated cluster, a foreign native FSID and a pool that is
// no longer the one the handle identifies (removed, renamed or replaced) are
// marked with endObservation, which PGs removes and WatchPGs uses to end the
// watch.
func (p *Pool) observePGs(ctx context.Context, c *Container) (PoolPGSnapshot, error) {
	var ready bool
	var pgs []PGState
	bracket, err := p.observePlacement(ctx, c, "pool PGs", func(session observationSession, pool PoolState) error {
		data, err := session.query(ctx, "pg", "ls-by-pool", pool.Name, "--format", "json")
		if err != nil {
			return err
		}
		ready, pgs, err = decodePoolPGReports(data, pool.ID)
		if err != nil || ctx.Err() != nil {
			failure := "decode native pool PG reports failed"
			if errors.Is(err, errPoolPGReportLimit) {
				failure += ": " + err.Error()
			}
			return clientOperationError(ctx, failure, err)
		}
		return nil
	})
	if err != nil {
		return PoolPGSnapshot{}, err
	}
	return PoolPGSnapshot{FSID: bracket.fsid, PoolBefore: bracket.before, PoolAfter: bracket.after,
		OSDMapEpochBefore: bracket.first, OSDMapEpochAfter: bracket.last, PGReady: ready, PGs: pgs}, nil
}

type placementBracket struct {
	fsid          string
	before, after PoolState
	first, last   uint32
}

// observePlacement checks the cluster and pool on both sides of a native
// read. Callers must discard the read result if the final checks fail.
func (p *Pool) observePlacement(ctx context.Context, c *Container, subject string, read func(observationSession, PoolState) error) (placementBracket, error) {
	name, handle := p.Name, p
	if err := ctx.Err(); err != nil {
		return placementBracket{}, err
	}
	if err := validateExistingPoolName(name); err != nil {
		return placementBracket{}, err
	}
	if err := c.lockTopology(ctx); err != nil {
		return placementBracket{}, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return placementBracket{}, endObservation(errClusterTerminated, errClusterTerminated)
	}
	if err := handle.matchLocked(name, -1); err != nil {
		return placementBracket{}, endObservation(err, err)
	}
	session, err := c.observationSession(ctx, subject)
	if err != nil {
		return placementBracket{}, err
	}
	readPool := func() (PoolState, uint32, error) {
		data, err := session.query(ctx, "osd", "dump", "--format", "json")
		if err != nil {
			return PoolState{}, 0, err
		}
		pool, epoch, err := decodePoolPGOSDMap(data, session.fsid, name)
		if err != nil || ctx.Err() != nil {
			failure := clientOperationError(ctx, "decode native pool PG identity failed", err)
			if errors.Is(err, errPoolPGForeignMap) || errors.Is(err, errPoolPGAbsent) {
				return PoolState{}, 0, endObservation(failure, invalid(err))
			}
			return PoolState{}, 0, failure
		}
		return pool, epoch, nil
	}
	if err := session.checkFSID(ctx); err != nil {
		return placementBracket{}, err
	}
	before, beforeEpoch, err := readPool()
	if err != nil {
		return placementBracket{}, err
	}
	if err := handle.matchLocked(name, before.ID); err != nil {
		return placementBracket{}, endObservation(err, err)
	}
	if err := read(session, before); err != nil {
		return placementBracket{}, err
	}
	after, afterEpoch, err := readPool()
	if err != nil {
		return placementBracket{}, err
	}
	if after.ID != before.ID {
		failure := clientOperationError(ctx, "native pool was replaced during PG observation", nil)
		return placementBracket{}, endObservation(failure, invalid(fmt.Errorf("%w: pool %q was replaced by another pool (native ID %d, then %d)", errStalePool, name, before.ID, after.ID)))
	}
	if err := session.checkFSID(ctx); err != nil {
		return placementBracket{}, err
	}
	if err := ctx.Err(); err != nil {
		return placementBracket{}, err
	}
	return placementBracket{session.fsid, before, after, beforeEpoch, afterEpoch}, nil
}

// SetPGCount requests a new PG count for this pool with autoscaling off or
// warn. It applies to any pool, including one created outside the fixture.
// The fixture does not undo this change.
// Success means Ceph accepted both the pg_num and pgp_num targets.
// The active manager splits or merges PGs in steps. Merges wait for clean
// PGs. Without an active manager the targets remain pending. Use WaitForPGCount
// to observe the new count, then Observer.WaitForClean to wait for the
// resulting movement.
//
// Before a reduction, call Restore on handles returned by OverridePGPrimary.
// On Squid 19.2.5 and Tentacle 20.2.4, a pg-upmap-primary entry that leaves
// the two PGs with different primaries can block their merge even when both
// are clean. SetPGCount can succeed while WaitForPGCount times out.
//
// The native pool ID is checked before each mutation. On partial failure
// inspect Status. Native per-OSD PG limits can still reject the request.
//
//purpose:construction,condition
func (p *Pool) SetPGCount(ctx context.Context, pgNum int) error {
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.SetPGCount", state: true,
		check: func(*Container) error { return validatePoolPGCount(pgNum) }})
	if err != nil {
		return err
	}
	defer admitted.release()
	return admitted.setPGCount(pgNum)
}

// setPGCount uses the admitted pool state. The caller holds Container.mu.
func (admitted admittedPool) setPGCount(pgNum int) error {
	c, ctx, pool, name := admitted.c, admitted.ctx, admitted.state, admitted.state.Name
	if pool.AutoscaleMode == "on" {
		return invalid(fmt.Errorf("pool %q has PG autoscaling on; it would replace the requested PG count", name))
	}
	// pg_num first: native pgp_num targets cannot exceed the pg_num target.
	for i, setting := range []string{"pg_num", "pgp_num"} {
		if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
			return unwrittenIf(err, i > 0)
		}
		if err := admitted.write("osd", "pool", "set", name, setting, strconv.Itoa(pgNum)); err != nil {
			return fmt.Errorf("set pool %q %s target (earlier settings may have changed): %w", name, setting, err)
		}
	}
	return nil
}

// WaitForPGCount waits until the native pool reports pgNum as its current,
// pending and target PG and PGP counts and the manager reports exactly pgNum
// PGs for it. Until then Observer.WaitForClean can pass on the previous PG
// set. It fails if the name is bound to another pool than this handle
// identifies. The count does not imply clean PGs, completed backfill or data
// visibility; call WaitForClean afterwards or use PGs. Cluster startup
// timeout applies.
//
//purpose:observation
func (p *Pool) WaitForPGCount(ctx context.Context, pgNum int) error {
	c, err := p.cluster("Pool.WaitForPGCount")
	if err != nil {
		return err
	}
	name := p.Name
	if err := validateExistingPoolName(name); err != nil {
		return err
	}
	if err := validatePoolPGCount(pgNum); err != nil {
		return err
	}
	poolID := int64(-1)
	return c.lockedPoll(ctx, func(ctx context.Context) (bool, error, error) {
		pool, err := poolCatalog{c.conn()}.handleState(ctx, name, p)
		if p != nil && err != nil && errors.Is(err, errStalePool) {
			return false, nil, err
		}
		if err == nil && poolID >= 0 && pool.ID != poolID {
			return false, nil, invalid(fmt.Errorf("pool %q was replaced while waiting for its PG count", name))
		}
		reported := 0
		if err == nil && poolPGCountReached(pool, pgNum) {
			reported, err = poolCatalog{c.conn()}.reportedPGs(ctx, pool)
		}
		if err != nil {
			return false, err, nil
		}
		poolID = pool.ID
		switch {
		case pool.PGNumTarget == 0 || pool.PGPlacementNumTarget == 0 || pool.PGNumPending == 0:
			return false, fmt.Errorf("pool %q does not report native PG targets", name), nil
		case !poolPGCountReached(pool, pgNum):
			return false, fmt.Errorf("pool %q PG count is %d/%d (pgp %d/%d, pending %d); waiting for %d",
				name, pool.PGNum, pool.PGNumTarget, pool.PGPlacementNum, pool.PGPlacementNumTarget, pool.PGNumPending, pgNum), nil
		case reported != pgNum:
			return false, fmt.Errorf("pool %q reports %d PGs; waiting for %d", name, reported, pgNum), nil
		}
		return true, nil, nil
	})
}

// SetPlacement moves a replicated pool to a simple osd/host/rack/zone CRUSH rule.
// It applies to any pool, including one created outside the fixture.
// The fixture does not undo this change.
// The size and min_size are unchanged and the new placement needs enough owned
// eligible domains in the native CRUSH map. It reuses the pool's CreatePool
// rule or an earlier rule from this method when its native steps match;
// otherwise it creates tc-<pool>-placement-<hash>. Rules are not deleted, so
// a pool can move back to one of these rules. A pool that leaves the shared
// stretch mode rule cannot return to it.
// Success means the pool references the rule; data moves asynchronously. Until PG reports reflect the new map, WaitForClean
// can pass on the previous placement, so poll PGs for the expected up/acting
// sets. Holding both nobackfill and norecover with override.SetOSDFlag keeps the
// move incomplete; nobackfill alone does not stop log-based recovery of small
// PGs. EC rules are bound to their profile and are refused. External
// pool/CRUSH edits must not race this call.
//
//purpose:construction,condition
func (p *Pool) SetPlacement(ctx context.Context, placement PoolPlacement) error {
	var desired PoolPlacement
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.SetPlacement", state: true,
		check: func(c *Container) (err error) {
			desired, err = normalizePoolPlacement(placement, clusterCRUSHRoot(c.settings))
			return err
		}})
	if err != nil {
		return err
	}
	defer admitted.release()
	return admitted.setPlacement(desired)
}

// setPlacement uses the admitted pool state. The caller holds Container.mu.
func (admitted admittedPool) setPlacement(desired PoolPlacement) error {
	plan, err := admitted.planPlacement(desired)
	if err != nil {
		return err
	}
	return admitted.writePlacement(plan)
}

// placementPlan is the rule that a placement change selects. An empty rule
// means the pool already uses the desired placement.
type placementPlan struct {
	desired PoolPlacement
	rule    string
	exists  bool
}

// planPlacement runs the read-only checks of a placement change: the pool
// type, the current rule, the owned domain count and the rule to select. The
// caller holds Container.mu.
func (admitted admittedPool) planPlacement(desired PoolPlacement) (placementPlan, error) {
	c, ctx, pool, name := admitted.c, admitted.ctx, admitted.state, admitted.state.Name
	if pool.Type != "replicated" {
		return placementPlan{}, invalid(errors.New("placement changes require a replicated pool"))
	}
	if current, err := (poolCatalog{c.conn()}).rulePlacement(ctx, pool.CRUSHRuleID); err == nil && current == desired {
		return placementPlan{desired: desired}, nil
	}
	domains, err := c.nativePoolDomains(ctx, desired)
	if err != nil {
		return placementPlan{}, err
	}
	if domains < pool.Size {
		return placementPlan{}, invalid(fmt.Errorf("pool %q needs %d owned %s domains; native CRUSH placement has %d eligible owned domains", name, pool.Size, desired.FailureDomain, domains))
	}
	rule, exists, err := poolCatalog{c.conn()}.placementRule(ctx, name, desired)
	if err != nil {
		return placementPlan{}, err
	}
	return placementPlan{desired: desired, rule: rule, exists: exists}, nil
}

// writePlacement creates the planned rule if needed and selects it. The
// caller holds Container.mu.
func (admitted admittedPool) writePlacement(plan placementPlan) error {
	c, ctx, pool, name := admitted.c, admitted.ctx, admitted.state, admitted.state.Name
	if plan.rule == "" {
		return nil
	}
	if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
		return unwrittenIf(err, false)
	}
	if !plan.exists {
		if err := admitted.write(replicatedCRUSHRuleCommand(plan.desired, plan.rule)...); err != nil {
			return fmt.Errorf("create placement rule for pool %q: %w", name, err)
		}
	}
	if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
		return unwrittenIf(err, !plan.exists)
	}
	if err := admitted.write("osd", "pool", "set", name, "crush_rule", plan.rule); err != nil {
		return fmt.Errorf("set pool %q CRUSH rule %q: %w", name, plan.rule, err)
	}
	return nil
}

// SetQuota replaces both limits, including zero values that remove a limit.
// It applies to any pool, including one created outside the fixture.
// The fixture does not undo this change.
// Commands are sequential and may partially succeed; inspect Status after an
// error. Existing data is never removed. External pool edits must not race
// this operation; native pool IDs are checked before each mutation.
//
// Quotas are enforced from asynchronously reported PG statistics, so writes
// can overshoot briefly; when a quota is reached Ceph marks the pool full and
// clients see writes blocked or EDQUOT, depending on the client.
//
//purpose:construction,condition
func (p *Pool) SetQuota(ctx context.Context, quota PoolQuota) error {
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.SetQuota", state: true})
	if err != nil {
		return err
	}
	defer admitted.release()
	return admitted.setQuota(quota)
}

// setQuota uses the admitted pool state. The caller holds Container.mu.
func (admitted admittedPool) setQuota(quota PoolQuota) error {
	c, ctx, pool, name := admitted.c, admitted.ctx, admitted.state, admitted.state.Name
	wrote := false
	for _, setting := range []struct {
		name             string
		current, desired uint64
	}{
		{"max_objects", pool.Quota.MaxObjects, quota.MaxObjects},
		{"max_bytes", pool.Quota.MaxBytes, quota.MaxBytes},
	} {
		if setting.current == setting.desired {
			continue
		}
		if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
			return unwrittenIf(err, wrote)
		}
		wrote = true
		if err := admitted.write("osd", "pool", "set-quota", name, setting.name, strconv.FormatUint(setting.desired, 10)); err != nil {
			return fmt.Errorf("set pool %q %s quota (earlier settings may have changed): %w", name, setting.name, err)
		}
	}
	return nil
}

// SetReplication changes a replicated pool's size/min_size without changing
// data, PG count or placement. It applies to any pool, including one created
// outside the fixture. The fixture does not undo this change.
// It requires enough owned placement domains in
// the native CRUSH rule. EC shard counts cannot be changed by this method.
// WaitForClean waits for resulting recovery. On partial failure, inspect
// Status; no rollback or data deletion is attempted. External pool/CRUSH
// edits must not race this call.
//
//purpose:construction,condition
func (p *Pool) SetReplication(ctx context.Context, replicas, minSize int) error {
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.SetReplication", state: true,
		check: func(*Container) error {
			if replicas < 1 || replicas > 10 || minSize < 1 || minSize > replicas {
				return invalid(errors.New("pool replicas must be 1..10 and min size must be 1..replicas"))
			}
			return nil
		}})
	if err != nil {
		return err
	}
	defer admitted.release()
	return admitted.setReplication(replicas, minSize)
}

// setReplication uses the admitted pool state. The caller holds Container.mu.
func (admitted admittedPool) setReplication(replicas, minSize int) error {
	if err := admitted.checkReplicationDomains(replicas); err != nil {
		return err
	}
	return admitted.writeReplication(replicas, minSize, nil)
}

// checkReplicationDomains counts eligible domains under the current rule.
// The caller holds Container.mu.
func (admitted admittedPool) checkReplicationDomains(replicas int) error {
	if admitted.state.Type != "replicated" {
		return invalid(errors.New("replication policy requires a replicated pool"))
	}
	placement, domains, err := admitted.replicationDomains()
	if err != nil {
		return err
	}
	if domains < replicas {
		return invalid(fmt.Errorf("pool %q needs %d owned %s domains; native CRUSH rule has %d eligible owned domains", admitted.state.Name, replicas, placement.FailureDomain, domains))
	}
	return nil
}

// replicationDomains reads the placement of the pool's current rule and
// counts its eligible owned domains. The caller holds Container.mu.
func (admitted admittedPool) replicationDomains() (PoolPlacement, int, error) {
	c, ctx, pool := admitted.c, admitted.ctx, admitted.state
	placement, err := poolCatalog{c.conn()}.rulePlacement(ctx, pool.CRUSHRuleID)
	if err != nil {
		return PoolPlacement{}, 0, err
	}
	domains, err := c.nativePoolDomains(ctx, placement)
	if err != nil {
		return PoolPlacement{}, 0, err
	}
	return placement, domains, nil
}

// writeReplication applies a policy checked under the same topology lock.
func (admitted admittedPool) writeReplication(replicas, minSize int, pending map[replicationReset]bool) error {
	c, ctx, pool, name := admitted.c, admitted.ctx, admitted.state, admitted.state.Name
	// Setting size resets min_size on the MON, even when the requested
	// minimum is unchanged. Always write it last after a size change.
	settings := []struct {
		name             string
		current, desired int
	}{
		{"size", pool.Size, replicas}, {"min_size", pool.MinSize, minSize},
	}
	wrote := false
	for _, setting := range settings {
		if !wrote && setting.current == setting.desired {
			continue
		}
		if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
			return unwrittenIf(err, wrote)
		}
		wrote = true
		args := []string{"osd", "pool", "set", name, setting.name, strconv.Itoa(setting.desired)}
		if setting.name == "size" && setting.desired == 1 {
			args = append(args, "--yes-i-really-mean-it")
		}
		err := admitted.write(args...)
		if pending != nil && setting.name == "size" {
			// Until the write is confirmed, either the previous reset or
			// the new one can be visible on the next Restore.
			if err == nil {
				clear(pending)
			}
			pending[replicationReset{replicas, min(replicas, max(1, c.settings.poolMinSize))}] = true
		}
		if err != nil {
			return fmt.Errorf("set pool %q %s (earlier settings may have changed): %w", name, setting.name, err)
		}
	}
	clear(pending)
	return nil
}

// Remove deletes a pool created by CreatePool or WithPools, together with
// the CRUSH rule and erasure-code profile created for it, so a long-lived
// cluster can give each test its own pool without reaching PG limits. Pools
// that Ceph or a service created (.mgr, RGW zone pools, CephFS pools) and
// pools still used by a CephFS filesystem are refused. Every object in the
// pool is destroyed, including RBD images and namespaces; stop clients and
// mirroring that use it first. mon_allow_pool_delete is enabled in the
// central database only while the pool is removed and then restored; a local
// config file that sets it to false blocks removal. In stretch mode the
// fixture checks the native ID bound to the creation handle and keeps the shared
// rule. Otherwise ownership is recognized by
// the pool's tc-<name>-replicated or tc-<name>-ec CRUSH rule, so a pool that
// SetPlacement moved to another rule is refused until it moves back;
// placement rules are not removed. A retry after an error finishes removing
// whichever owned resources remain and settles any pending restoration of
// mon_allow_pool_delete. External edits to either must not race this call.
//
// After a complete removal the handle is stale and every operation through
// it returns an error, so a later pool that reuses the name is not affected.
//
//purpose:lifetime
func (p *Pool) Remove(ctx context.Context) error {
	admitted, err := p.lockOperation(ctx, poolAdmission{op: "Pool.Remove"})
	if err != nil {
		return err
	}
	defer admitted.release()
	if err := admitted.c.removePool(admitted.ctx, p.Name, false, p); err != nil {
		return err
	}
	p.ident.removed = true
	return nil
}
