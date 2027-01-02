package rgw

import (
	"errors"
	"slices"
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

// Every refusal before a native command says what to do about it.
func TestRoleOverrideNamesItsRefusal(t *testing.T) {
	unstopped := &ceph.NativeCommandUnstoppedError{}
	for name, tc := range map[string]struct {
		edit   func(*Role)
		policy RolePolicy
		want   string
	}{
		"unconfirmed role":      {func(r *Role) { r.state.handoff = "" }, RolePolicy{"read", testList}, "RGW role creation has not been confirmed"},
		"document not object":   {nil, RolePolicy{"read", "[]"}, "RGW role policy document must be a single-line JSON object"},
		"removed role":          {func(r *Role) { r.state.removed = true }, RolePolicy{"read", testList}, `RGW role "reader" was removed`},
		"active override":       {func(r *Role) { r.state.override = &rolePolicyChange{} }, RolePolicy{"read", testList}, `RGW role "reader" has an active policy override; call its Restore first`},
		"unfinished override":   {func(r *Role) { r.state.override, r.state.unstopped = &rolePolicyChange{}, unstopped }, RolePolicy{"read", testList}, `RGW role "reader" has an active policy override; call its Restore first`},
		"unfinished command":    {func(r *Role) { r.state.unstopped = unstopped }, RolePolicy{"read", testList}, `an earlier command of RGW role "reader" may still run; call Role.Remove to settle it`},
		"unknown policy name":   {nil, RolePolicy{"outside", testList}, `RGW role "reader" has no fixture policy named "outside"`},
		"unchanged policy text": {nil, RolePolicy{"read", testRead}, `RGW role policy "read" already has this document`},
	} {
		t.Run(name, func(t *testing.T) {
			g, ctr := newRoleTestGateway()
			role, err := g.CreateRole(t.Context(), testRoleConfig())
			if err != nil {
				t.Fatal(err)
			}
			if tc.edit != nil {
				tc.edit(role)
			}
			before := ctr.mutations()
			h, err := role.OverridePolicy(t.Context(), tc.policy)
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.HasSuffix(err.Error(), tc.want) || h.change != nil || ctr.mutations() != before {
				t.Fatalf("refusal: %v, want %q", err, tc.want)
			}
		})
	}
	if _, err := (*Role)(nil).OverridePolicy(t.Context(), RolePolicy{"read", testList}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil role: %v", err)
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
			if _, err := role.OverridePolicy(ctx, RolePolicy{"outside", testList}); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("unmanaged policy: %v", err)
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

// A displaced Restore releases the reservation: Remove and a new override
// are admitted again, and every copy keeps the same refusal.
func TestRoleOverrideDisplacementReleasesTheRole(t *testing.T) {
	for _, edit := range []string{"deleted", "rewritten"} {
		t.Run(edit, func(t *testing.T) {
			ctx := t.Context()
			g, ctr := newRoleTestGateway()
			role, err := g.CreateRole(ctx, testRoleConfig())
			if err != nil {
				t.Fatal(err)
			}
			h, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
			if err != nil {
				t.Fatal(err)
			}
			native := ctr.roles["reader"]
			read := slices.IndexFunc(native.policies, func(p [2]string) bool { return p[0] == "read" })
			switch edit {
			case "deleted":
				native.policies = slices.Delete(native.policies, read, read+1)
			case "rewritten":
				native.policies[read][1] = "outside"
			}
			before := ctr.mutations()
			refusal := h.Restore(ctx)
			if !errors.Is(refusal, ceph.ErrInvalidRequest) || ctr.mutations() != before {
				t.Fatalf("Restore after an outside edit: %v", refusal)
			}
			copied := *h
			if err := copied.Restore(ctx); err != refusal {
				t.Fatalf("copy after displacement: %v", err)
			}
			if edit == "rewritten" {
				native.policies[read][1] = testRead
				next, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
				if err != nil {
					t.Fatalf("override after displacement: %v", err)
				}
				if err := next.Restore(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := role.Remove(ctx); err != nil {
				t.Fatalf("Remove after displacement: %v", err)
			}
		})
	}
}

func TestRoleOverrideRetryUnappliedRestore(t *testing.T) {
	ctx := t.Context()
	g, ctr := newRoleTestGateway()
	role, err := g.CreateRole(ctx, testRoleConfig())
	if err != nil {
		t.Fatal(err)
	}
	h, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
	if err != nil {
		t.Fatal(err)
	}
	ctr.faults["role-policy put"] = keyFault{code: 5}
	if err := h.Restore(ctx); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "restoration did not apply") {
		t.Fatalf("expected retryable restore failure: %v", err)
	}
	if err := role.Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal("lost reservation")
	}
	if err := h.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := role.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRoleOverrideDriftDuringRestore(t *testing.T) {
	ctx := t.Context()
	g, ctr := newRoleTestGateway()
	role, err := g.CreateRole(ctx, testRoleConfig())
	if err != nil {
		t.Fatal(err)
	}
	h, err := role.OverridePolicy(ctx, RolePolicy{"read", testList})
	if err != nil {
		t.Fatal(err)
	}
	ctr.mutate = func(op string, r *testRole) {
		if op == "role-policy put" {
			r.trust = testList
		}
	}
	copyHandle := *h
	if err := h.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || role.state.override != nil {
		t.Fatalf("outside edit did not release reservation: %v", err)
	}
	if err := copyHandle.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("lost refusal: %v", err)
	}
}
