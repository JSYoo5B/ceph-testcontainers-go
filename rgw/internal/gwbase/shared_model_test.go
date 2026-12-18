package gwbase_test

import (
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
)

// The shared models answer only the command words they support. A user info
// read through the production user command path works, and the same path
// with an invalid verb is refused instead of read as user info.
func TestSharedModelsRefuseUnsupportedVerbs(t *testing.T) {
	t.Run("user", testAccountModelRefusesUnsupportedVerb)
	t.Run("zonegroup", testPlacementModelRefusesUnsupportedVerb)
}

func testAccountModelRefusesUnsupportedVerb(t *testing.T) {
	accounts := gwtest.NewAccountContainer(gwtest.NewPlacementContainer())
	accounts.AllowDefaultUserScope = true
	accounts.Users["u"] = map[string]any{"user_id": "u", "display_name": "before"}
	g := gwtest.NewGateway(accounts, nil)
	u := &gwbase.User{Origin: g.Core, ID: "u", State: &gwbase.UserState{Created: true}}
	if _, err := g.Core.UserCommand(t.Context(), u, "user", "info", "--uid", "u"); err != nil {
		t.Fatalf("user info: %v", err)
	}
	if _, err := g.Core.UserCommand(t.Context(), u, "user", "audit-invalid-info", "--uid", "u"); err == nil {
		t.Fatal("an invalid user verb was answered")
	}
}

func testPlacementModelRefusesUnsupportedVerb(t *testing.T) {
	placement := gwtest.NewPlacementContainer()
	p := gwtest.NewGateway(placement, nil)
	if _, err := p.Core.AdminCommand(t.Context(), "zonegroup", "get"); err != nil {
		t.Fatalf("zonegroup get: %v", err)
	}
	before := gwtest.Clone(placement.Group)
	if _, err := p.Core.AdminCommand(t.Context(), "zonegroup", "audit-invalid-get"); err == nil {
		t.Fatal("an invalid zonegroup verb was answered")
	}
	if !reflect.DeepEqual(placement.Group, before) {
		t.Fatal("an invalid zonegroup verb changed the zonegroup")
	}
}

// A user ID equal to a supported verb is an operand: user info reads the
// user and changes no user.
func TestAccountModelReadsUserNamedLikeAVerb(t *testing.T) {
	verbs := []string{"create", "rm", "suspend", "enable", "list", "info", "stats", "caps", "quota", "set", "account", "metadata"}
	accounts := gwtest.NewAccountContainer(gwtest.NewPlacementContainer())
	accounts.AllowDefaultUserScope = true
	for _, id := range verbs {
		accounts.Users[id] = map[string]any{"user_id": id, "display_name": "before", "suspended": 0}
	}
	before := map[string]map[string]any{}
	for id, user := range accounts.Users {
		before[id] = gwtest.Clone(user)
	}
	g := gwtest.NewGateway(accounts, nil)
	for _, id := range verbs {
		data, err := g.Core.AdminCommand(t.Context(), "user", "info", "--uid", id)
		if err != nil {
			t.Fatalf("user info --uid %s: %v", id, err)
		}
		read, err := gwbase.DecodeObject(data)
		if err != nil || read["user_id"] != id || read["display_name"] != "before" {
			t.Fatalf("user info --uid %s read %s (%v)", id, data, err)
		}
	}
	after := map[string]map[string]any{}
	for id, user := range accounts.Users {
		after[id] = gwtest.Clone(user)
	}
	if !reflect.DeepEqual(after, before) || accounts.Account != nil {
		t.Fatalf("user info changed the model: %v", after)
	}
}

func TestNativeScopeRequired(t *testing.T) {
	f := gwtest.NewAccountContainer(gwtest.NewPlacementContainer())
	f.SeedAccount("a", "name", "")
	f.Users["u"] = map[string]any{"user_id": "u"}
	g := gwtest.NewGateway(f, nil)
	for _, args := range [][]string{{"account", "create", "--account-id", "b"}, {"quota", "set", "--account-id", "a"}, {"user", "info", "--uid", "u"}} {
		if _, err := g.Core.AdminCommand(t.Context(), args...); err == nil {
			t.Errorf("accepted unscoped %v", args)
		}
	}
	for _, args := range [][]string{{"account", "create", "--account-id", "a"}, {"user", "create", "--uid", "u"}} {
		if _, err := g.Core.Command(t.Context(), gwtest.Scope(), args...); err == nil {
			t.Errorf("accepted duplicate %v", args)
		}
	}
}
