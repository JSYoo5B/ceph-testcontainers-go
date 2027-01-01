package ceph

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
)

// PoolPolicyOverrideHandle holds one pool setting until Restore. Copies
// share state. Keep a non-nil handle even on error. Serialize policy and
// CRUSH edits with the override and its restoration. Discard the cluster if
// an uncertain command cannot be settled before restoration.
type PoolPolicyOverrideHandle struct{ state *poolPolicyOverride }

type poolPolicyOverride struct {
	pool Pool
	// name and id identify the pool that the override changed. A pool that
	// reuses the name has another id.
	name  string
	id    int64
	token *faultEntry
	// command is the last write of the override or its restoration.
	// Container.mu guards it.
	command  mutation.Fence
	restored atomic.Bool
	// displaced is the refusal of a confirmed outside edit, set once when
	// Restore released the slot for it.
	displaced atomic.Pointer[error]
	undo      func(admittedPool) error
}

// policyDisplaced marks the refusal of a confirmed outside edit. Restore
// records it, releases the slot and returns it from every copy.
type policyDisplaced struct{ err error }

func (d policyDisplaced) Error() string { return d.err.Error() }
func (d policyDisplaced) Unwrap() error { return d.err }

// overridePolicyLocked publishes the handle before mutation. An apply that
// fails before its first native write releases the slot and returns no
// handle. The caller holds Container.mu.
func (p *Pool) overridePolicyLocked(a admittedPool, key string, apply, undo func(admittedPool) error) (*PoolPolicyOverrideHandle, error) {
	token, _, err := a.c.faults.reserve(a.ctx, faultPoolPolicy, strconv.FormatInt(a.state.ID, 10)+"/"+key)
	if err != nil {
		return nil, err
	}
	h := &PoolPolicyOverrideHandle{state: &poolPolicyOverride{pool: *p, name: a.state.Name, id: a.state.ID, token: token, undo: undo}}
	a.c.faults.settle(token, "", h, nil, nil)
	a.fence = &h.state.command
	err = apply(a)
	var unwritten poolUnwritten
	if errors.As(err, &unwritten) {
		a.c.faults.release(token)
		return nil, unwritten.err
	}
	return h, err
}

// poolUnwritten marks a pool policy write that failed before its first
// native write.
type poolUnwritten struct{ err error }

func (u poolUnwritten) Error() string { return u.err.Error() }
func (u poolUnwritten) Unwrap() error { return u.err }

// unwrittenIf marks err as a failure before the first native write when no
// write has been sent.
func unwrittenIf(err error, wrote bool) error {
	if wrote {
		return err
	}
	return poolUnwritten{err}
}

// Restore returns the captured setting on the original pool. A failed write
// keeps the slot, so Restore can be retried. A value that is neither the
// captured nor the applied one is an outside edit: Restore first writes the
// captured value back to each other owned value that still holds the
// applied value, where that write alone is valid for the pool and, for a
// raised size, for the eligible domains of its current rule, then refuses
// with ErrInvalidRequest and releases the slot. Later calls on any copy
// return the same refusal, and a new override of the same pool and setting
// is accepted. As with SetPGCount and SetPlacement, movement after target
// changes is asynchronous.
//
// Restore first waits for a write that outlived its canceled caller, within
// ctx and the cluster's startup timeout, and keeps the slot when the wait
// ends first; retry it then. If the reply of a write was lost to a transport
// failure, every Restore returns an error: terminate the disposable cluster.
// A pool that was removed took the setting with it, which counts as restored;
// a new pool that reuses its name is not touched.
//
//purpose:condition,lifetime
func (h *PoolPolicyOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.state == nil {
		return invalidRequest("pool policy handle is unavailable")
	}
	s := h.state
	if done, err := s.finished(); done {
		return err
	}
	a, err := s.pool.lockOperation(ctx, poolAdmission{op: "PoolPolicyOverrideHandle.Restore", unidentified: true})
	if err != nil {
		return err
	}
	defer a.release()
	if done, err := s.finished(); done {
		return err
	}
	if !a.c.faults.tracks(s.token) {
		return invalidRequest("pool override is no longer tracked")
	}
	// An earlier write must end before the state is read: it could still land
	// after a read that shows the captured value.
	if err := s.command.Wait(a.ctx); err != nil {
		return err
	}
	a.fence = &s.command
	var exists bool
	if a.state, exists, err = s.poolState(a); err != nil {
		return err
	}
	if !exists {
		s.restored.Store(true)
		a.c.faults.release(s.token)
		return nil
	}
	if err := s.undo(a); err != nil {
		var displaced policyDisplaced
		if !errors.As(err, &displaced) {
			return err
		}
		refusal := displaced.err
		s.displaced.Store(&refusal)
		a.c.faults.release(s.token)
		return refusal
	}
	s.restored.Store(true)
	a.c.faults.release(s.token)
	return nil
}

// poolState reads the state of the pool that the override changed and reports
// whether that pool still exists. The caller holds Container.mu.
func (s *poolPolicyOverride) poolState(a admittedPool) (PoolState, bool, error) {
	states, err := poolCatalog{a.c.conn()}.states(a.ctx)
	if err != nil {
		return PoolState{}, false, err
	}
	index := slices.IndexFunc(states, func(state PoolState) bool { return state.ID == s.id })
	if index < 0 {
		return PoolState{}, false, nil
	}
	if state := states[index]; state.Name != s.name {
		return PoolState{}, true, invalidRequest("pool %q was renamed to %q", s.name, state.Name)
	}
	return states[index], true, nil
}

// finished reports whether a Restore already released the slot, and its
// result.
func (s *poolPolicyOverride) finished() (bool, error) {
	if refusal := s.displaced.Load(); refusal != nil {
		return true, *refusal
	}
	return s.restored.Load(), nil
}

// displacePolicy refuses an outside edit of the setting named by what.
func displacePolicy(what string) error {
	return policyDisplaced{invalidRequest("%s changed outside this override", what)}
}

func policyValue[T comparable](current, prior, requested T) bool {
	return current == prior || current == requested
}

// OverrideQuota applies SetQuota and records both limits for Restore.
// A call that fails before its first write returns a nil handle and
// reserves nothing. Keep a handle returned with an error and serialize
// other quota edits.
//
//purpose:condition
func (p *Pool) OverrideQuota(ctx context.Context, q PoolQuota) (*PoolPolicyOverrideHandle, error) {
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverrideQuota", state: true})
	if err != nil {
		return nil, err
	}
	defer a.release()
	old := a.state.Quota
	return p.overridePolicyLocked(a, "quota", func(a admittedPool) error { return a.setQuota(q) }, func(a admittedPool) error {
		v := a.state.Quota
		if policyValue(v.MaxBytes, old.MaxBytes, q.MaxBytes) && policyValue(v.MaxObjects, old.MaxObjects, q.MaxObjects) {
			return a.setQuota(old)
		}
		// Each limit is written alone, so either can go back.
		back := v
		if v.MaxBytes == q.MaxBytes {
			back.MaxBytes = old.MaxBytes
		}
		if v.MaxObjects == q.MaxObjects {
			back.MaxObjects = old.MaxObjects
		}
		if err := a.setQuota(back); err != nil {
			return err
		}
		return displacePolicy("pool quota")
	})
}

// replicationReset identifies the MON default between the size and
// min_size commands of an unfinished override or restore.
type replicationReset struct{ size, minimum int }

// OverrideReplication applies SetReplication and records size and min_size
// for Restore. The current rule must have enough eligible owned domains
// for both sizes. A call that fails before its first write returns a nil
// handle and reserves nothing. Keep a handle returned with an error and
// serialize replication edits.
//
//purpose:condition
func (p *Pool) OverrideReplication(ctx context.Context, size, minSize int) (*PoolPolicyOverrideHandle, error) {
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverrideReplication", state: true, check: func(*Container) error {
		if size < 1 || size > 10 || minSize < 1 || minSize > size {
			return invalidRequest("invalid pool replication")
		}
		return nil
	}})
	if err != nil {
		return nil, err
	}
	defer a.release()
	old := a.state
	if old.Type != "replicated" || old.Size < 1 || old.Size > 10 || old.MinSize < 1 || old.MinSize > old.Size {
		return nil, invalidRequest("expected a replicated pool with a restorable size")
	}
	if err := a.checkReplicationDomains(max(size, old.Size)); err != nil {
		return nil, err
	}
	pending := make(map[replicationReset]bool)
	var displacedMinimum int
	return p.overridePolicyLocked(a, "replication", func(a admittedPool) error {
		return a.writeReplication(size, minSize, pending)
	}, func(a admittedPool) error {
		v := a.state
		// The fresh read settles which side of a lost size reply survived.
		current := replicationReset{v.Size, v.MinSize}
		reset := pending[current]
		clear(pending)
		if !reset {
			displacedMinimum = 0
		} else {
			pending[current] = true
			if displacedMinimum != 0 {
				if err := a.writeReplication(v.Size, displacedMinimum, pending); err != nil {
					return err
				}
				return displacePolicy("pool replication")
			}
		}
		if !policyValue(v.Size, old.Size, size) || (!reset && !policyValue(v.MinSize, old.MinSize, minSize)) {
			// Write back the value that still holds the applied one when
			// min_size stays within 1..size and the current rule still has
			// enough eligible owned domains for a raised size.
			backSize, backMin := v.Size, v.MinSize
			if v.Size == size {
				backSize = old.Size
			}
			if v.MinSize == minSize {
				backMin = old.MinSize
			}
			valid := backMin >= 1 && backMin <= backSize
			if valid && backSize > v.Size {
				_, domains, err := a.replicationDomains()
				if err != nil {
					return err
				}
				valid = domains >= backSize
			}
			if valid {
				// A size write also resets an outside minimum. Remember
				// that value if the second command needs a retry.
				if backSize != v.Size {
					displacedMinimum = backMin
				}
				if err := a.writeReplication(backSize, backMin, pending); err != nil {
					return err
				}
			}
			return displacePolicy("pool replication")
		}
		if v.Size == old.Size && v.MinSize == old.MinSize {
			return nil
		}
		if err := a.checkReplicationDomains(old.Size); err != nil {
			return err
		}
		return a.writeReplication(old.Size, old.MinSize, pending)
	})
}

// OverridePGCount applies SetPGCount when the original PG and placement
// targets are known and equal. A call that fails before its first write
// returns a nil handle and reserves nothing. Keep a handle returned with an
// error and serialize target changes. Restore resets the targets, not data movement.
//
//purpose:condition
func (p *Pool) OverridePGCount(ctx context.Context, count int) (*PoolPolicyOverrideHandle, error) {
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverridePGCount", state: true,
		check: func(*Container) error { return validatePoolPGCount(count) }})
	if err != nil {
		return nil, err
	}
	defer a.release()
	old := a.state.PGNumTarget
	if validatePoolPGCount(old) != nil || a.state.PGPlacementNumTarget != old || a.state.AutoscaleMode == "on" {
		return nil, invalidRequest("expected equal PG targets without automatic scaling")
	}
	return p.overridePolicyLocked(a, "pg", func(a admittedPool) error { return a.setPGCount(count) }, func(a admittedPool) error {
		v := a.state
		if !policyValue(v.PGNumTarget, old, count) || !policyValue(v.PGPlacementNumTarget, old, count) {
			if err := a.writeBackPGTarget(v, old, count); err != nil {
				return err
			}
			return displacePolicy("pool PG targets")
		}
		if v.PGNumTarget == old && v.PGPlacementNumTarget == old {
			return nil
		}
		return a.setPGCount(old)
	})
}

// OverridePlacement applies SetPlacement and records the original CRUSH
// rule. Restore reselects that rule and leaves created rules in place. A
// placement refused or failed before its first write, such as one with too
// few owned domains, returns a nil handle and reserves nothing. Keep a handle returned
// with an error and serialize pool and CRUSH edits.
//
//purpose:condition
func (p *Pool) OverridePlacement(ctx context.Context, placement PoolPlacement) (*PoolPolicyOverrideHandle, error) {
	var desired PoolPlacement
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverridePlacement", state: true,
		check: func(c *Container) (err error) {
			desired, err = normalizePoolPlacement(placement, clusterCRUSHRoot(c.settings))
			return err
		}})
	if err != nil {
		return nil, err
	}
	defer a.release()
	pc := poolCatalog{a.c.conn()}
	rules, err := pc.crushRules(a.ctx)
	if err != nil {
		return nil, err
	}
	old, ok := crushRuleByID(rules, a.state.CRUSHRuleID)
	if !ok || a.state.Type != "replicated" {
		return nil, invalidRequest("expected a replicated pool with a known CRUSH rule")
	}
	plan, err := a.planPlacement(desired)
	if err != nil {
		return nil, err
	}
	selected := plan.rule
	return p.overridePolicyLocked(a, "placement", func(a admittedPool) error { return a.writePlacement(plan) }, func(a admittedPool) error {
		rules, err := pc.crushRules(a.ctx)
		if err != nil {
			return err
		}
		original, ok := crushRuleByID(rules, old.id)
		if !ok || !reflect.DeepEqual(original, old) {
			return policyDisplaced{invalidRequest("original CRUSH rule changed")}
		}
		if a.state.CRUSHRuleID == old.id {
			return nil
		}
		current, ok := crushRuleByID(rules, a.state.CRUSHRuleID)
		if !ok {
			return errors.New("current CRUSH rule is missing")
		}
		active, err := current.placement()
		if err != nil || current.name != selected || active != desired {
			return displacePolicy("placement")
		}
		if err := pc.checkID(a.ctx, a.state); err != nil {
			return err
		}
		return a.write("osd", "pool", "set", a.state.Name, "crush_rule", old.name)
	})
}

// writeBackPGTarget writes old back to the one PG target that still holds
// count after an outside edit of the other, when autoscaling is not on and
// the native pgp_num target stays at most the pg_num target. The caller
// holds Container.mu.
func (a admittedPool) writeBackPGTarget(v PoolState, old, count int) error {
	var setting string
	var value int
	switch {
	case old == count || v.AutoscaleMode == "on":
		return nil
	case v.PGNumTarget == count && v.PGPlacementNumTarget != count && v.PGPlacementNumTarget <= old:
		setting, value = "pg_num", old
	case v.PGPlacementNumTarget == count && v.PGNumTarget != count && old <= v.PGNumTarget:
		setting, value = "pgp_num", old
	default:
		return nil
	}
	if err := (poolCatalog{a.c.conn()}).checkID(a.ctx, v); err != nil {
		return err
	}
	if err := a.write("osd", "pool", "set", v.Name, setting, strconv.Itoa(value)); err != nil {
		return fmt.Errorf("set pool %q %s target: %w", v.Name, setting, err)
	}
	return nil
}
