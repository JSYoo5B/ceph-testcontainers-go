package rgw

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestRoleOverrideLostReply(t *testing.T) {
	for _, outcome := range []string{"original", "applied", "outside", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := t.Context()
			g, ctr := newRoleTestGateway()
			role, err := g.CreateRole(ctx, testRoleConfig())
			if err != nil {
				t.Fatal(err)
			}
			ctr.faults["role-policy put"] = keyFault{apply: outcome != "original", err: errors.New(testList)}
			ctr.mutate = func(op string, r *testRole) {
				if op != "role-policy put" {
					return
				}
				switch outcome {
				case "outside":
					r.policies[1][1] = "outside"
				case "unknown":
					ctr.settle = &keyFault{code: 5}
				}
				ctr.mutate = nil
			}
			h, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
			if err == nil || strings.Contains(err.Error(), testList) {
				t.Fatal("missing or unsafe put error")
			}
			before := ctr.mutations()
			if outcome != "original" {
				copyRole := *role
				if _, err := copyRole.OverridePolicy(ctx, RolePolicy{"read", testList}); !errors.Is(err, ceph.ErrInvalidRequest) {
					t.Fatal("overlap accepted")
				}
				if err := role.Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
					t.Fatal("removal accepted")
				}
			}
			if outcome == "outside" {
				if h.Restore(ctx) == nil || ctr.mutations() != before {
					t.Fatal("adopted outside policy")
				}
				return
			}
			copyHandle := *h
			if err := h.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			if err := copyHandle.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			if outcome != "original" {
				before++
			}
			if ctr.mutations() != before {
				t.Fatal("unexpected writes")
			}
			if err := role.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRoleOverrideRefusesDrift(t *testing.T) {
	for name, edit := range map[string]func(*testRole){
		"recreation": func(r *testRole) { r.id = "replacement" },
		"trust":      func(r *testRole) { r.trust = testList },
		"target":     func(r *testRole) { r.policies[1][1] = "outside" },
		"sibling":    func(r *testRole) { r.policies = r.policies[1:] },
	} {
		t.Run(name, func(t *testing.T) {
			g, ctr := newRoleTestGateway()
			ctx := t.Context()
			role, err := g.CreateRole(ctx, testRoleConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := role.OverridePolicy(ctx, RolePolicy{"outside", testList}); err == nil {
				t.Fatal("accepted unmanaged policy")
			}
			h, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
			if err != nil {
				t.Fatal(err)
			}
			edit(ctr.roles["reader"])
			before := ctr.mutations()
			if !errors.Is(h.Restore(ctx), ceph.ErrInvalidRequest) || ctr.mutations() != before {
				t.Fatal("failed to protect outside change")
			}
		})
	}
}

func TestRoleOverrideRestoreAfterRoleDisappears(t *testing.T) {
	ctx := t.Context()
	g, ctr := newRoleTestGateway()
	role, err := g.CreateRole(ctx, testRoleConfig())
	if err != nil {
		t.Fatal(err)
	}
	change, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
	if err != nil {
		t.Fatal(err)
	}
	delete(ctr.roles, role.Name())
	before := ctr.mutations()
	ctr.faults["role get"] = keyFault{code: 5}
	if change.Restore(ctx) == nil || !errors.Is(role.Remove(ctx), ceph.ErrInvalidRequest) {
		t.Fatal("failed read released the reservation")
	}
	for range 2 {
		if err := change.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		if err := role.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if ctr.mutations() != before {
		t.Fatal("cleanup wrote to an absent role")
	}
}
