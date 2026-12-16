package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
)

func newRGWUserPlacementFixture(t *testing.T) (*gwtest.Gateway, *gwtest.AccountContainer, *Placement, *gwbase.User) {
	t.Helper()
	g, base := newRGWPlacementFixture()
	f := gwtest.NewAccountContainer(base)
	var doc map[string]any
	g.Replace(f)
	_ = json.Unmarshal([]byte(gwtest.UserDocument("test-user", "PRIVATE-SECRET", false, gwbase.Quota{Enabled: true, MaxSizeBytes: 98304, MaxObjects: 8})), &doc)
	f.Users["test-user"] = doc
	f.Users["test-user"]["default_placement"] = ""
	f.Users["test-user"]["default_storage_class"] = ""
	f.Users["test-user"]["placement_tags"] = []string{}
	f.Users["test-user"]["op_mask"] = "read, write, delete"
	f.Users["test-user"]["caps"] = []map[string]any{{"type": "users", "perm": "read"}}
	f.Users["test-user"]["type"] = "rgw"
	f.Users["test-user"]["path"] = "/"
	f.Users["test-user"]["mfa_ids"] = []string{"device-one"}
	f.Users["test-user"]["unknown_future_attribute"] = map[string]any{"nested": "preserve"}
	config := testConfig()
	config.Tags = []string{"writer", "premium"}
	p, err := create(t.Context(), g.Core, config)
	if err != nil {
		t.Fatal(err)
	}
	f.Calls = nil
	user := &gwbase.User{Origin: g.Core, ID: "test-user", Creation: &gwbase.Key{AccessKey: "PRIVATE-ACCESS", SecretKey: "PRIVATE-SECRET"},
		State: &gwbase.UserState{Created: true, Identity: &gwbase.CreationIdentity{OriginalType: "rgw"}}}
	return g, f, p, user
}

func TestRGWUserPlacementGrantsDefaultsPreservesTagsAndNativePolicy(t *testing.T) {
	_, f, p, user := newRGWUserPlacementFixture(t)
	p.Name, p.ZoneID, p.LocationConstraint = "foreign", "foreign", "foreign:target"
	if err := setUserDefault(t.Context(), p, user, UserDefault{StorageClass: "STANDARD_IA", Tags: []string{"writer", "premium"}}); err != nil {
		t.Fatal(err)
	}
	native, err := gwbase.DecodeUser(mustRGWUserPlacementJSON(t, f.Users["test-user"]))
	if err != nil || native.Info.DefaultPlacement != "tiered" || native.Info.DefaultStorageClass != "STANDARD_IA" || !slices.Equal(native.Info.PlacementTags, []string{"premium", "writer"}) {
		t.Fatal("requested user placement policy was not read back")
	}
	for _, args := range f.Calls {
		if args[0] == "radosgw-admin" && slices.Contains(args, "user") && (!slices.Contains(args, "--zone-id") || slices.Contains(args, "foreign")) {
			t.Fatal("mutable placement descriptor redirected native user operation")
		}
	}
	before := unrelatedUserPolicy(native.Document)
	if err := setUserDefault(t.Context(), p, user, UserDefault{}); err != nil {
		t.Fatal(err)
	}
	after, err := gwbase.DecodeUser(mustRGWUserPlacementJSON(t, f.Users["test-user"]))
	if err != nil || after.Info.DefaultStorageClass != "" || !slices.Equal(after.Info.PlacementTags, []string{"premium", "writer"}) || !reflect.DeepEqual(before, unrelatedUserPolicy(after.Document)) {
		t.Fatal("nil tags or unrelated type, caps, quotas, keys and native attributes were not preserved")
	}
	if err := setUserDefault(t.Context(), p, user, UserDefault{Tags: []string{"unmatched"}}); err != nil {
		t.Fatal(err)
	}
	after, _ = gwbase.DecodeUser(mustRGWUserPlacementJSON(t, f.Users["test-user"]))
	if !slices.Equal(after.Info.PlacementTags, []string{"unmatched"}) {
		t.Fatal("old grant tags survived exact nonmatching replacement")
	}
}

func TestRGWUserPlacementRejectsMigratedAccountIdentity(t *testing.T) {
	_, f, p, user := newRGWUserPlacementFixture(t)
	f.Users["test-user"]["type"], f.Users["test-user"]["account_id"] = "root", "RGW12345678901234567"
	before := mustRGWUserPlacementJSON(t, f.Users["test-user"])
	f.Calls = nil
	if err := setUserDefault(t.Context(), p, user, UserDefault{Tags: []string{"premium"}}); err == nil {
		t.Fatal("ordinary user's original key adopted an externally migrated account root")
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "modify") {
			t.Fatal("account migration reached native placement mutation")
		}
	}
	if !bytes.Equal(before, mustRGWUserPlacementJSON(t, f.Users["test-user"])) {
		t.Fatal("rejected account migration changed native user policy")
	}
}

func mustRGWUserPlacementJSON(t *testing.T, document map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(document)
	if err != nil {
		t.Fatal("encode native fixture")
	}
	return data
}

func TestRGWUserPlacementRejectsInvalidConfigurationBeforeNativeCalls(t *testing.T) {
	for _, config := range []UserDefault{
		{Tags: []string{}}, {Tags: []string{""}}, {Tags: []string{"writer,other"}}, {Tags: []string{"writer\n"}}, {Tags: []string{"writer other"}}, {Tags: []string{"same", "same"}}, {StorageClass: "standard_ia"},
	} {
		_, f, p, user := newRGWUserPlacementFixture(t)
		if err := setUserDefault(t.Context(), p, user, config); !errors.Is(err, ceph.ErrInvalidRequest) || len(f.Calls) != 0 {
			t.Fatal("invalid/unsupported user placement request reached native command")
		}
	}
}

func TestRGWUserPlacementRejectsOwnershipScopePoolMappingAndKeyChanges(t *testing.T) {
	for _, check := range []struct {
		name string
		edit func(*gwtest.Gateway, *gwtest.AccountContainer, *Placement, *gwbase.User)
		// invalid marks a refusal before any native command.
		invalid bool
	}{
		{"foreign user", func(_ *gwtest.Gateway, _ *gwtest.AccountContainer, _ *Placement, user *gwbase.User) {
			user.Origin = gwtest.Foreign()
		}, false},
		{"foreign scope", func(g *gwtest.Gateway, _ *gwtest.AccountContainer, _ *Placement, user *gwbase.User) {
			user.Origin = gwbase.NewCore(gwbase.Params{Cluster: g.Cluster, Name: "default", Scope: gwbase.Scope{Zone: "elsewhere"},
				Gateways: func() []*gwbase.Core { return g.Registered }})
		}, false},
		{"different captured native scope", func(_ *gwtest.Gateway, _ *gwtest.AccountContainer, p *Placement, user *gwbase.User) {
			scope := p.scope
			scope.ZoneID = "elsewhere"
			user.State.NativeScope = &scope
		}, false},
		{"removed user", func(_ *gwtest.Gateway, _ *gwtest.AccountContainer, _ *Placement, user *gwbase.User) {
			user.State.Removed = true
		}, true},
		{"unconfirmed placement", func(_ *gwtest.Gateway, _ *gwtest.AccountContainer, p *Placement, _ *gwbase.User) {
			p.confirmed = false
		}, true},
		{"foreign placement", func(_ *gwtest.Gateway, _ *gwtest.AccountContainer, p *Placement, _ *gwbase.User) {
			p.origin = gwbase.NewOrigin(gwtest.Foreign())
		}, false},
		{"replaced pool", func(_ *gwtest.Gateway, f *gwtest.AccountContainer, _ *Placement, _ *gwbase.User) { f.PoolID = 99 }, false},
		{"changed native scope", func(_ *gwtest.Gateway, f *gwtest.AccountContainer, _ *Placement, _ *gwbase.User) {
			f.Zone["id"] = "elsewhere"
		}, false},
		{"changed mapping", func(_ *gwtest.Gateway, f *gwtest.AccountContainer, _ *Placement, _ *gwbase.User) {
			zonePlacement(f.Zone, "tiered")["data_extra_pool"] = "elsewhere"
		}, false},
		{"changed target tags", func(_ *gwtest.Gateway, f *gwtest.AccountContainer, _ *Placement, _ *gwbase.User) {
			groupTarget(f.Group, "tiered")["tags"] = []any{"foreign"}
		}, false},
		{"replaced native keys", func(_ *gwtest.Gateway, f *gwtest.AccountContainer, _ *Placement, _ *gwbase.User) {
			f.Users["test-user"]["keys"] = []gwbase.NativeKey{{AccessKey: "REPLACED", SecretKey: "SECRET"}}
		}, false},
	} {
		t.Run(check.name, func(t *testing.T) {
			g, f, p, user := newRGWUserPlacementFixture(t)
			check.edit(g, f, p, user)
			err := setUserDefault(t.Context(), p, user, UserDefault{StorageClass: "STANDARD_IA", Tags: []string{"writer"}})
			if err == nil {
				t.Fatal("changed resource accepted")
			}
			if check.invalid && (!errors.Is(err, ceph.ErrInvalidRequest) || len(f.Calls) != 0) {
				t.Fatalf("refusal %v after %d native commands", err, len(f.Calls))
			}
			for _, args := range f.Calls {
				if args[0] == "radosgw-admin" && slices.Contains(args, "modify") {
					t.Fatal("ownership/preflight failure changed native user")
				}
			}
		})
	}
	// A class with valid spelling still needs a mapping on this exact target.
	_, f, p, user := newRGWUserPlacementFixture(t)
	if err := setUserDefault(t.Context(), p, user, UserDefault{StorageClass: "COLD"}); err == nil {
		t.Fatal("absent class accepted")
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "modify") {
			t.Fatal("unmapped class changed native user")
		}
	}
}

func TestRGWUserPlacementReportsNativeReadbackDriftAndRedactsFailures(t *testing.T) {
	for _, edit := range []func(map[string]any){
		func(user map[string]any) { user["default_storage_class"] = "STANDARD" },
		func(user map[string]any) { user["placement_tags"] = []string{"foreign"} },
		func(user map[string]any) { user["op_mask"] = "read" },
		func(user map[string]any) { user["type"] = "root" },
		func(user map[string]any) { user["unknown_future_attribute"] = nil },
	} {
		_, f, p, user := newRGWUserPlacementFixture(t)
		f.OnModify = edit
		if err := setUserDefault(t.Context(), p, user, UserDefault{StorageClass: "STANDARD_IA", Tags: []string{"writer"}}); err == nil || strings.Contains(err.Error(), "PRIVATE") {
			t.Fatalf("native drift was hidden or keys were exposed: %v", err)
		}
	}
	_, f, p, user := newRGWUserPlacementFixture(t)
	f.FailModify = true
	if err := setUserDefault(t.Context(), p, user, UserDefault{Tags: []string{"writer"}}); err == nil || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatalf("native failure was hidden or keys were exposed: %v", err)
	}
}

func TestRGWFreshPlacementTagsAreCopiedAndGuarded(t *testing.T) {
	g, _, p, _ := newRGWUserPlacementFixture(t)
	state, err := p.Status(t.Context())
	if err != nil || !slices.Equal(state.Tags, []string{"premium", "writer"}) {
		t.Fatal("fresh target native tags missing")
	}
	state.Tags[0] = "foreign"
	state, err = p.Status(t.Context())
	if err != nil || !slices.Equal(state.Tags, []string{"premium", "writer"}) {
		t.Fatal("target tag status aliases private configuration")
	}
	if err := apply(t.Context(), g.Core, p); err != nil {
		t.Fatal(err)
	}
}

func TestRGWUserPlacementUsesRunningScopeAfterNativeDefaultsChange(t *testing.T) {
	_, f, p, user := newRGWUserPlacementFixture(t)
	f.ForeignDefault = true
	if err := setUserDefault(t.Context(), p, user, UserDefault{StorageClass: "STANDARD_IA", Tags: []string{"premium"}}); err != nil {
		t.Fatal(err)
	}
	for _, args := range f.Calls {
		if args[0] == "radosgw-admin" && slices.Contains(args, "user") && !slices.Contains(args, "--zonegroup-id") {
			t.Fatal("user placement operation resolved changed native defaults")
		}
	}
}

func TestRGWUserPlacementPreservesCancellationBeforeNativeCalls(t *testing.T) {
	_, f, p, user := newRGWUserPlacementFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := setUserDefault(ctx, p, user, UserDefault{Tags: []string{"writer"}}); !errors.Is(err, context.Canceled) || len(f.Calls) != 0 {
		t.Fatalf("canceled request ran native commands or lost context error: %v", err)
	}
}
