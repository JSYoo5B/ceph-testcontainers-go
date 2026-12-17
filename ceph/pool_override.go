package ceph

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"sync/atomic"
)

// PoolPolicyOverrideHandle holds one pool setting until Restore. Copies
// share state. Keep a non-nil handle even on error. Serialize policy and
// CRUSH edits with the override and its restoration. Discard the cluster if
// an uncertain command cannot be settled before restoration.
type PoolPolicyOverrideHandle struct{ state *poolPolicyOverride }

type poolPolicyOverride struct {
	pool     Pool
	token    *faultEntry
	restored atomic.Bool
	undo     func(admittedPool) error
}

// overridePolicyLocked publishes the handle before mutation. The caller holds Container.mu.
func (p *Pool) overridePolicyLocked(a admittedPool, key string, apply, undo func(admittedPool) error) (*PoolPolicyOverrideHandle, error) {
	token, _, err := a.c.faults.reserve(a.ctx, faultPoolPolicy, strconv.FormatInt(a.state.ID, 10)+"/"+key)
	if err != nil {
		return nil, err
	}
	h := &PoolPolicyOverrideHandle{state: &poolPolicyOverride{pool: *p, token: token, undo: undo}}
	a.c.faults.settle(token, "", h, nil, nil)
	return h, apply(a)
}

// Restore returns the captured setting on the original pool. It refuses
// unexpected values and leaves failed writes retryable. As with SetPGCount
// and SetPlacement, movement after target changes is asynchronous.
//
//purpose:condition,lifetime
func (h *PoolPolicyOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.state == nil {
		return invalidRequest("pool policy handle is unavailable")
	}
	s := h.state
	if s.restored.Load() {
		return nil
	}
	a, err := s.pool.lockOperation(ctx, poolAdmission{op: "PoolPolicyOverrideHandle.Restore", state: true})
	if err != nil {
		return err
	}
	defer a.release()
	if s.restored.Load() {
		return nil
	}
	if !a.c.faults.tracks(s.token) {
		return invalidRequest("pool override is no longer tracked")
	}
	if err := s.undo(a); err != nil {
		return err
	}
	s.restored.Store(true)
	a.c.faults.release(s.token)
	return nil
}

func policyValue[T comparable](current, prior, requested T) bool {
	return current == prior || current == requested
}

// OverrideQuota applies SetQuota and records both limits for Restore.
// Keep the handle on error and serialize other quota edits.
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
		if !policyValue(v.MaxBytes, old.MaxBytes, q.MaxBytes) || !policyValue(v.MaxObjects, old.MaxObjects, q.MaxObjects) {
			return invalidRequest("pool quota changed outside this override")
		}
		return a.setQuota(old)
	})
}

// OverrideReplication applies SetReplication and records size and min_size
// for Restore. The current rule must have enough eligible owned domains
// for both sizes. Keep the handle on error and serialize replication edits.
//
//purpose:condition
func (p *Pool) OverrideReplication(ctx context.Context, size, minSize int) (*PoolPolicyOverrideHandle, error) {
	if size < 1 || size > 10 || minSize < 1 || minSize > size {
		return nil, invalidRequest("invalid pool replication")
	}
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverrideReplication", state: true})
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
	return p.overridePolicyLocked(a, "replication", func(a admittedPool) error { return a.writeReplication(size, minSize) }, func(a admittedPool) error {
		if !policyValue(a.state.Size, old.Size, size) || !policyValue(a.state.MinSize, old.MinSize, minSize) {
			return invalidRequest("pool replication changed outside this override")
		}
		if a.state.Size == old.Size && a.state.MinSize == old.MinSize {
			return nil
		}
		return a.setReplication(old.Size, old.MinSize)
	})
}

// OverridePGCount applies SetPGCount when the original PG and placement
// targets are known and equal. Keep the handle on error and serialize
// target changes. Restore resets the targets, not data movement.
//
//purpose:condition
func (p *Pool) OverridePGCount(ctx context.Context, count int) (*PoolPolicyOverrideHandle, error) {
	if err := validatePoolPGCount(count); err != nil {
		return nil, err
	}
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverridePGCount", state: true})
	if err != nil {
		return nil, err
	}
	defer a.release()
	old := a.state.PGNumTarget
	if validatePoolPGCount(old) != nil || a.state.PGPlacementNumTarget != old || a.state.AutoscaleMode == "on" {
		return nil, invalidRequest("expected equal PG targets without automatic scaling")
	}
	return p.overridePolicyLocked(a, "pg", func(a admittedPool) error { return a.setPGCount(count) }, func(a admittedPool) error {
		if !policyValue(a.state.PGNumTarget, old, count) || !policyValue(a.state.PGPlacementNumTarget, old, count) {
			return invalidRequest("pool PG targets changed outside this override")
		}
		if a.state.PGNumTarget == old && a.state.PGPlacementNumTarget == old {
			return nil
		}
		return a.setPGCount(old)
	})
}

// OverridePlacement applies SetPlacement and records the original CRUSH
// rule. Restore reselects that rule and leaves created rules in place.
// Keep the handle on error and serialize pool and CRUSH edits.
//
//purpose:condition
func (p *Pool) OverridePlacement(ctx context.Context, placement PoolPlacement) (*PoolPolicyOverrideHandle, error) {
	a, err := p.lockOperation(ctx, poolAdmission{op: "Pool.OverridePlacement", state: true})
	if err != nil {
		return nil, err
	}
	defer a.release()
	desired, err := normalizePoolPlacement(a.state.Name, placement, clusterCRUSHRoot(a.c.settings))
	if err != nil {
		return nil, err
	}
	pc := poolCatalog{a.c.conn()}
	rules, err := pc.crushRules(a.ctx)
	if err != nil {
		return nil, err
	}
	old, ok := crushRuleByID(rules, a.state.CRUSHRule)
	if !ok || a.state.Type != "replicated" {
		return nil, invalidRequest("expected a replicated pool with a known CRUSH rule")
	}
	var selected string
	return p.overridePolicyLocked(a, "placement", func(a admittedPool) error { return a.setPlacement(desired, &selected) }, func(a admittedPool) error {
		rules, err := pc.crushRules(a.ctx)
		if err != nil {
			return err
		}
		original, ok := crushRuleByID(rules, old.id)
		if !ok || !reflect.DeepEqual(original, old) {
			return invalidRequest("original CRUSH rule changed")
		}
		if a.state.CRUSHRule == old.id {
			return nil
		}
		current, ok := crushRuleByID(rules, a.state.CRUSHRule)
		if !ok {
			return errors.New("current CRUSH rule is missing")
		}
		active, err := current.placement()
		if err != nil || current.name != selected || !samePoolPlacement(active, desired) {
			return invalidRequest("placement changed outside this override")
		}
		if err := pc.checkID(a.ctx, a.state); err != nil {
			return err
		}
		_, err = pc.conn.ceph(a.ctx, "osd", "pool", "set", a.state.Name, "crush_rule", old.name)
		return err
	})
}
