package rgw

import (
	"context"
	"errors"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// RolePolicyOverrideHandle shares one restoration across copies.
// A zero or refused handle has nothing to restore.
type RolePolicyOverrideHandle struct{ change *rolePolicyChange }

type rolePolicyChange struct {
	role        *roleState
	original    *rolePolicy
	replacement string
}

// OverridePolicy replaces one inline policy created by the fixture. It
// verifies the role ID, metadata and all permissions before and after the
// write. Until Restore settles the change, Remove and further overrides
// on this role are refused. Always register Restore even on error.
// Serialize external edits and recreation with both calls. Native writes
// select by name and cannot atomically test identity or authorship.
// Existing STS sessions may observe changes after cache propagation.
//
//purpose:condition
func (r *Role) OverridePolicy(ctx context.Context, policy RolePolicy) (*RolePolicyOverrideHandle, error) {
	h := &RolePolicyOverrideHandle{}
	if r == nil || r.state == nil || r.state.handoff == "" || !validPolicyDocument(policy.Document) {
		return h, servicehook.Invalid(errors.New("expected a confirmed RGW role and a single-line policy object"))
	}
	s := r.state
	cluster := s.origin.Cluster()
	if err := gwbase.LockCluster(ctx, cluster); err != nil {
		return h, err
	}
	defer servicehook.Unlock(cluster)
	i := slices.IndexFunc(s.policies, func(p *rolePolicy) bool { return p.name == policy.Name })
	if s.removed || s.unstopped != nil || s.override != nil || i < 0 || s.policies[i].document == policy.Document {
		return h, servicehook.Invalid(errors.New("expected an available fixture policy and a distinct replacement"))
	}
	a, err := s.origin.AdmitLocked(ctx)
	if err != nil {
		return h, err
	}
	defer a.Done()
	c := &rolePolicyChange{s, s.policies[i], policy.Document}
	native, err := readRole(a.Ctx, a.Gateway, s.name)
	if err != nil {
		return h, err
	}
	if err = c.verify(native, false); err != nil {
		return h, err
	}
	h.change, s.override = c, c
	return h, c.put(a.Ctx, a.Gateway, false)
}

// verify checks the complete fixture policy set, including missing siblings.
// Compare against a copy so the creation record always retains the baseline.
func (c *rolePolicyChange) verify(native *nativeRole, changed bool) error {
	expected := *c.role
	if native == nil || len(native.policies) != len(expected.policies) {
		return servicehook.Invalid(errors.New("RGW role or permission set missing"))
	}
	expected.policies = slices.Clone(expected.policies)
	for i, p := range expected.policies {
		if p.status != policyActive {
			return servicehook.Invalid(errors.New("incomplete RGW role policy creation"))
		}
		if changed && p == c.original {
			expected.policies[i] = &rolePolicy{name: p.name, document: c.replacement, status: policyActive}
		}
	}
	return expected.check(native)
}

func (c *rolePolicyChange) put(ctx context.Context, g *gwbase.Core, restore bool) error {
	s := c.role
	doc := c.replacement
	if restore {
		doc = c.original.document
	}
	_, cmdErr := g.AdminCommand(ctx, "role-policy", "put", "--role-name", s.name, "--policy-name", c.original.name, "--policy-doc", doc)
	errors.As(cmdErr, &s.unstopped)
	native, err := settleRole(ctx, g, s.name)
	if err != nil || s.unstopped != nil {
		return errors.Join(cmdErr, err, errors.New("RGW role policy outcome uncertain; call Restore"))
	}
	original := c.verify(native, false) == nil
	if original {
		s.override = nil
	}
	if err := c.verify(native, !restore); err != nil {
		if original {
			return errors.Join(cmdErr, errors.New("RGW role policy replacement did not apply"))
		}
		return errors.Join(cmdErr, err)
	}
	return cmdErr
}

// Restore stops an unsettled command and reads the role again. It writes
// only over the exact replacement on the original role. An intact baseline or
// confirmed absence of the role releases the reservation without writing.
// Retry with a fresh context on failure.
// Cancellation and gateway removal do not restore a policy.
//
//purpose:condition,lifetime
func (h *RolePolicyOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.change == nil {
		return nil
	}
	c := h.change
	s := c.role
	cluster := s.origin.Cluster()
	if err := gwbase.LockCluster(ctx, cluster); err != nil {
		return err
	}
	defer servicehook.Unlock(cluster)
	if s.override != c {
		return nil
	}
	a, err := s.origin.AdmitLocked(ctx)
	if err != nil {
		return err
	}
	defer a.Done()
	if s.unstopped != nil {
		if err := s.unstopped.Stop(a.Ctx); err != nil {
			return err
		}
		s.unstopped = nil
	}
	native, err := readRole(a.Ctx, a.Gateway, s.name)
	if err != nil {
		return err
	}
	if native == nil || c.verify(native, false) == nil {
		s.override = nil
		return nil
	}
	if err := c.verify(native, true); err != nil {
		return err
	}
	return c.put(a.Ctx, a.Gateway, true)
}
