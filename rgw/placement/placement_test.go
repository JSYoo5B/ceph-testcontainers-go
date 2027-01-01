package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
)

// newRGWPlacementFixture returns the gateway core over the placement model,
// which also answers its cluster's control commands.
func newRGWPlacementFixture() (*gwtest.Gateway, *gwtest.PlacementContainer) {
	f := gwtest.NewPlacementContainer()
	return gwtest.NewGateway(f, f), f
}

func testConfig() Config {
	return Config{Name: "tiered", IndexPool: "index", DataExtraPool: "extra", StorageClasses: []StorageClass{{Name: "STANDARD_IA", DataPool: "ec-data"}, {Name: "STANDARD", DataPool: "data"}}}
}

func TestRGWPlacementValidatesNamesClassesAndCopiesConfig(t *testing.T) {
	for _, edit := range []func(*Config){
		func(c *Config) { c.Name = "--foreign" }, func(c *Config) { c.Name = "default-placement" },
		func(c *Config) { c.StorageClasses = nil }, func(c *Config) { c.StorageClasses[0].Name = "standard_ia" },
		func(c *Config) { c.StorageClasses[0].Name = "STANDARD" }, func(c *Config) { c.IndexPool = "--option" },
	} {
		g, f := newRGWPlacementFixture()
		config := testConfig()
		edit(&config)
		if p, err := create(t.Context(), g.Core, config); err == nil || p != nil || len(f.Calls) != 0 {
			t.Fatal("invalid configuration reached native CLI")
		}
	}
	inline := false
	config := testConfig()
	config.InlineData = &inline
	normalized, err := normalizeConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	config.StorageClasses[0].DataPool = "foreign"
	inline = true
	if normalized.StorageClasses[0].Name != "STANDARD" || normalized.StorageClasses[1].DataPool != "ec-data" || *normalized.InlineData {
		t.Fatal("placement configuration aliases caller memory")
	}
}

func TestRGWPlacementInlineDataReadback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request *bool
		want    bool
	}{
		{"default", nil, true},
		{"enabled", new(true), true},
		{"disabled", new(false), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, _ := newRGWPlacementFixture()
			config := testConfig()
			config.InlineData = tc.request
			p, err := create(t.Context(), g.Core, config)
			if err != nil {
				t.Fatal(err)
			}
			mapping := zonePlacement(p.zone, config.Name)
			for _, value := range []any{tc.want, fmt.Sprint(tc.want)} {
				mapping["inline_data"] = value
				if _, err := snapshot(p, p.group, p.zone); err != nil {
					t.Errorf("inline_data=%#v: %v", value, err)
				}
			}
			for _, value := range []any{!tc.want, fmt.Sprint(!tc.want), nil, "TRUE", "False", " true", "false ", "1", "0", "", json.Number("1"), []any{}, map[string]any{}} {
				mapping["inline_data"] = value
				if _, err := snapshot(p, p.group, p.zone); err == nil {
					t.Errorf("accepted inline_data=%#v", value)
				}
			}
			delete(mapping, "inline_data")
			if _, err := snapshot(p, p.group, p.zone); err == nil {
				t.Error("accepted missing inline_data")
			}
		})
	}
}

// Quincy before 17.2.6 has neither the inline_data field nor its flag and
// always inlines. A zone without placements does not reveal that.
func TestRGWPlacementWithoutInlineDataSetting(t *testing.T) {
	for _, emptyZone := range []bool{false, true} {
		fixture := func() (*gwtest.Gateway, *gwtest.PlacementContainer) {
			g, f := newRGWPlacementFixture()
			f.WithoutInlineData = true
			delete(zonePlacement(f.Zone, "default-placement"), "inline_data")
			if emptyZone {
				f.Zone["placement_pools"] = []any{}
			}
			return g, f
		}
		for name, request := range map[string]*bool{"default": nil, "enabled": new(true)} {
			t.Run(fmt.Sprintf("%s, empty zone %t", name, emptyZone), func(t *testing.T) {
				g, _ := fixture()
				config := testConfig()
				config.InlineData = request
				p, err := create(t.Context(), g.Core, config)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := p.Status(t.Context()); err != nil {
					t.Fatal(err)
				}
				zonePlacement(p.zone, config.Name)["inline_data"] = "false"
				if _, err := snapshot(p, p.group, p.zone); err == nil {
					t.Error("accepted disabled inline data")
				}
			})
		}
		t.Run(fmt.Sprintf("disabled, empty zone %t", emptyZone), func(t *testing.T) {
			g, f := fixture()
			g.Release = "17.2.5"
			before := gwtest.Clone(f.Group)
			config := testConfig()
			config.InlineData = new(false)
			p, err := create(t.Context(), g.Core, config)
			var refusal *ceph.OperationError
			if p != nil || !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Capability != "RGW placement inline data" ||
				refusal.Target != "gateway default" || refusal.Version != "17.2.5" {
				t.Fatalf("placement = %v, error = %v", p, err)
			}
			if !reflect.DeepEqual(gwtest.Clone(f.Group), before) {
				t.Fatalf("refused creation changed the zonegroup: %v", f.Group)
			}
			config.InlineData = nil
			if _, err := create(t.Context(), g.Core, config); err != nil {
				t.Fatalf("the refused name cannot be created: %v", err)
			}
		})
	}
}

func TestRGWPlacementDisablesInlineDataInAnEmptyZone(t *testing.T) {
	g, f := newRGWPlacementFixture()
	f.Zone["placement_pools"] = []any{}
	config := testConfig()
	config.InlineData = new(false)
	if _, err := create(t.Context(), g.Core, config); err != nil {
		t.Fatal(err)
	}
	if got := zonePlacement(f.Zone, config.Name)["inline_data"]; got != false {
		t.Fatalf("stored inline_data = %v", got)
	}
}

func TestRGWPlacementUsesRuntimeIDsAndRetainsDefault(t *testing.T) {
	g, f := newRGWPlacementFixture()
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !p.confirmed || p.LocationConstraint != "active-api:tiered" || p.ZoneID != "zone-id" {
		t.Fatalf("unexpected placement descriptor %+v", p)
	}
	state, err := p.Status(t.Context())
	if err != nil || !state.Confirmed || state.DefaultPlacement != "default-placement" || len(state.StorageClasses) != 2 {
		t.Fatalf("placement status: %+v %v", state, err)
	}
	p.LocationConstraint = "caller-mutated:foreign"
	if state, err := p.Status(t.Context()); err != nil || state.LocationConstraint != "active-api:tiered" {
		t.Fatal("native status trusted a mutable descriptor field")
	}
	state.StorageClasses[0].DataPool = "caller-mutated"
	if state, err := p.Status(t.Context()); err != nil || state.StorageClasses[0].DataPool != "data" {
		t.Fatal("native policy snapshot aliases the owned placement configuration")
	}
	state.Confirmed = false
	if current, err := p.Status(t.Context()); err != nil || !current.Confirmed {
		t.Fatal("public status changed private creation confirmation")
	}
	p.confirmed = false
	if partial, err := p.Status(t.Context()); err != nil || partial.Confirmed {
		t.Fatal("complete partial mapping was misreported as confirmed creation")
	}
	p.confirmed = true
	for _, args := range f.Calls {
		if args[0] == "radosgw-admin" && (slices.Contains(args, "--rgw-zone") || slices.Contains(args, "--rgw-zonegroup")) {
			t.Fatal("native default names were used instead of exact runtime IDs")
		}
	}
	if err := apply(t.Context(), g.Core, p); err != nil || f.StopCount != 1 || f.StartCount != 1 {
		t.Fatalf("standalone placement activation did not explicitly restart gateway: %v", err)
	}
	if _, err := create(t.Context(), g.Core, testConfig()); err == nil {
		t.Fatal("existing placement was overwritten")
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d", "%t", "%10.3f"} {
		if value := fmt.Sprintf(format, p); strings.Contains(value, "PRIVATE") {
			t.Fatal("placement descriptor exposed native zone secrets")
		}
	}
}

func TestRGWPlacementRejectsECMetadataAndUnrelatedChanges(t *testing.T) {
	g, f := newRGWPlacementFixture()
	f.PoolType = 3
	if p, err := create(t.Context(), g.Core, testConfig()); err == nil || p != nil {
		t.Fatal("EC bucket index pool accepted")
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "add") {
			t.Fatal("invalid metadata pool mutated RGW")
		}
	}
	g, f = newRGWPlacementFixture()
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	f.Group["default_placement"] = "other-default"
	if err := apply(t.Context(), g.Core, p); err == nil || f.StopCount != 0 {
		t.Fatal("unrelated zonegroup change was activated")
	}
	f.Group["default_placement"] = "default-placement"
	f.ForeignDefault = true
	if err := apply(t.Context(), g.Core, p); err == nil || f.StopCount != 0 {
		t.Fatal("gateway restarted into changed native defaults")
	}
	f.ForeignDefault = false
	f.PoolID = 99
	if _, err := p.Status(t.Context()); err == nil {
		t.Fatal("recreated pool adopted")
	}
}

func TestRGWPlacementPartialFailureNeverRollsBackOrActivates(t *testing.T) {
	g, f := newRGWPlacementFixture()
	f.FailClass = "STANDARD_IA"
	p, err := create(t.Context(), g.Core, testConfig())
	if err == nil || p == nil || p.confirmed || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatal("partial failure was hidden or secret exposed")
	}
	if zonePlacement(f.Zone, "tiered") == nil {
		t.Fatal("successful STANDARD mapping rolled back")
	}
	if err := apply(t.Context(), g.Core, p); err == nil || f.StopCount != 0 {
		t.Fatal("partial configuration activated")
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "rm") || slices.Contains(args, "delete") || slices.Contains(args, "commit") {
			t.Fatal("partial error removed resources or published realm")
		}
	}
}

func TestRGWPlacementWaitsForAsynchronousServiceRegistration(t *testing.T) {
	g, f := newRGWPlacementFixture()
	f.PendingRegistrations = 1
	if _, err := create(t.Context(), g.Core, testConfig()); err != nil {
		t.Fatal(err)
	}
	g, f = newRGWPlacementFixture()
	f.PendingRegistrations = 1000
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := create(ctx, g.Core, testConfig()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("registration wait lost caller cancellation: %v", err)
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "add") {
			t.Fatal("policy was mutated without a native service identity")
		}
	}
}

func TestRGWPlacementPeriodGuardAllowsOnlyOwnedTarget(t *testing.T) {
	previous, _ := gwbase.DecodeObject([]byte(`{"realm_id":"r","master_zone":"z","master_zonegroup":"g","period_config":{"quota":1},"period_map":{"id":"old","zonegroups":[{"id":"g","default_placement":"default-placement","placement_targets":[{"name":"default-placement","storage_classes":["STANDARD"]}],"zones":[{"id":"z","endpoints":["http://original"]}]}]}}`))
	target := map[string]any{"name": "tiered", "storage_classes": []any{"STANDARD", "STANDARD_IA"}}
	next, _ := gwbase.DecodeObject([]byte(`{"realm_id":"r","master_zone":"z","master_zonegroup":"g","period_config":{"quota":1},"period_map":{"id":"staging","zonegroups":[{"id":"g","default_placement":"default-placement","placement_targets":[{"name":"default-placement","storage_classes":["STANDARD"]},{"name":"tiered","storage_classes":["STANDARD","STANDARD_IA"]}],"zones":[{"id":"z","endpoints":["http://original"]}]}]}}`))
	if err := periodChange(previous, next, "g", target); err != nil {
		t.Fatal(err)
	}
	next["master_zone"] = "foreign"
	if err := periodChange(previous, next, "g", target); err == nil {
		t.Fatal("foreign metadata master published")
	}
	next["master_zone"] = "z"
	next["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["zones"] = []any{map[string]any{"id": "z", "endpoints": []any{"http://foreign"}}}
	if err := periodChange(previous, next, "g", target); err == nil {
		t.Fatal("unrelated endpoint edit published")
	}
}

func TestRGWPlacementExistingStagingIsCheckedBeforeOverwrite(t *testing.T) {
	for _, test := range []struct {
		name     string
		edit     func(*gwtest.PlacementContainer)
		wantFail bool
	}{
		{name: "absent"},
		{name: "current policy", edit: func(f *gwtest.PlacementContainer) {
			data, _ := json.Marshal(f.CurrentPeriod)
			f.StagingPeriod, _ = gwbase.DecodeObject(data)
			f.StagingPeriod["id"] = "realm-id:staging"
		}},
		{name: "promotion fork", edit: func(f *gwtest.PlacementContainer) {
			f.StagingPeriod = gwtest.Clone(f.CurrentPeriod)
			f.StagingPeriod["id"] = "realm-id:staging"
			f.StagingPeriod["sync_status"] = []any{"old-marker"}
		}},
		{name: "different predecessor", wantFail: true, edit: func(f *gwtest.PlacementContainer) {
			f.StagingPeriod = gwtest.Clone(f.CurrentPeriod)
			f.StagingPeriod["id"] = "realm-id:staging"
			f.StagingPeriod["sync_status"] = []any{"old-marker"}
			f.StagingPeriod["predecessor_uuid"] = "another"
		}},
		{name: "unrelated pending policy", wantFail: true, edit: func(f *gwtest.PlacementContainer) {
			data, _ := json.Marshal(f.CurrentPeriod)
			f.StagingPeriod, _ = gwbase.DecodeObject(data)
			f.StagingPeriod["id"] = "realm-id:staging"
			f.StagingPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["api_name"] = "foreign-api"
		}},
		{name: "unknown future policy", wantFail: true, edit: func(f *gwtest.PlacementContainer) {
			data, _ := json.Marshal(f.CurrentPeriod)
			f.StagingPeriod, _ = gwbase.DecodeObject(data)
			f.StagingPeriod["id"] = "realm-id:staging"
			f.StagingPeriod["future_policy"] = map[string]any{"setting": "PRIVATE-KEY"}
		}},
		{name: "permission failure", wantFail: true, edit: func(f *gwtest.PlacementContainer) { f.StagingExit = 13 }},
		{name: "wrong realm", wantFail: true, edit: func(f *gwtest.PlacementContainer) {
			data, _ := json.Marshal(f.CurrentPeriod)
			f.StagingPeriod, _ = gwbase.DecodeObject(data)
			f.StagingPeriod["id"] = "realm-id:staging"
			f.StagingPeriod["realm_id"] = "foreign-realm"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			f.Group["realm_id"], f.Zone["realm_id"] = "realm-id", "realm-id"
			data, _ := json.Marshal(f.Group)
			group, _ := gwbase.DecodeObject(data)
			f.CurrentPeriod = map[string]any{"id": "period-id", "epoch": 3, "realm_epoch": 1, "predecessor_uuid": "older", "realm_id": "realm-id", "master_zone": "zone-id", "master_zonegroup": "group-id", "period_config": map[string]any{}, "period_map": map[string]any{"id": "period-id", "zonegroups": []any{group}}, "sync_status": []any{}}
			p, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if test.edit != nil {
				test.edit(f)
			}
			data, _ = json.Marshal(f.StagingPeriod)
			before, _ := gwbase.DecodeObject(data)
			f.Calls = nil
			err = apply(t.Context(), g.Core, p)
			if (err != nil) != test.wantFail {
				t.Fatalf("unexpected staging guard result: %v", err)
			}
			if err != nil {
				if strings.Contains(err.Error(), "PRIVATE-KEY") {
					t.Fatal("staging guard leaked native policy")
				}
				for _, args := range f.Calls {
					if slices.Contains(args, "update") || slices.Contains(args, "commit") {
						t.Fatal("unrelated staging was overwritten before validation")
					}
				}
				if !reflect.DeepEqual(before, f.StagingPeriod) {
					t.Fatal("refused staging policy changed")
				}
			}
		})
	}
}

func TestRGWPlacementReloadRequiresPublishedTargetAndExactLocalResources(t *testing.T) {
	for _, test := range []struct {
		name     string
		edit     func(*Placement, *gwtest.PlacementContainer)
		wantFail bool
		// incomplete marks a native reply that does not show a change.
		incomplete bool
	}{
		{name: "published secondary zone"},
		{name: "no period identity", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { delete(f.CurrentPeriod, "id") }},
		{name: "no zonegroup list", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { delete(f.CurrentPeriod, "period_map") }},
		{name: "unreadable zonegroup", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"] = []any{nil}
		}},
		{name: "zonegroup without an ID", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"] = []any{map[string]any{"realm_id": "realm-id"}}
		}},
		{name: "zonegroup without a realm", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			delete(f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any), "realm_id")
		}},
		{name: "unreadable zone", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["zones"] = []any{nil}
		}},
		{name: "unreadable target", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["placement_targets"] = []any{nil}
		}},
		{name: "target without storage classes", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			targets := f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["placement_targets"].([]any)
			for _, target := range targets {
				if target := target.(map[string]any); target["name"] == p.config.Name {
					delete(target, "storage_classes")
				}
			}
		}},
		{name: "unreadable storage class", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			groupTarget(f.Group, p.config.Name)["storage_classes"] = []any{nil}
		}},
		{name: "another realm", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { f.CurrentPeriod["realm_id"] = "foreign" }},
		{name: "missing zonegroup", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"] = []any{}
		}},
		{name: "changed storage class pool", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			zonePlacement(f.Zone, p.config.Name)["storage_classes"].(map[string]any)["STANDARD"] = map[string]any{"data_pool": "foreign"}
		}},
		{name: "storage class without a pool", wantFail: true, incomplete: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			zonePlacement(f.Zone, p.config.Name)["storage_classes"].(map[string]any)["STANDARD"] = map[string]any{}
		}},
		{name: "changed inline data", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			zonePlacement(f.Zone, p.config.Name)["inline_data"] = false
		}},
		{name: "changed tags", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			groupTarget(f.Group, p.config.Name)["tags"] = []any{"foreign"}
		}},
		{name: "changed storage class set", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			groupTarget(f.Group, p.config.Name)["storage_classes"] = []any{}
		}},
		{name: "unpublished target", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			group := f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)
			group["placement_targets"] = []any{map[string]any{"name": "default-placement", "storage_classes": []any{"STANDARD"}}}
		}},
		{name: "missing zone", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)["zones"] = []any{}
		}},
		{name: "staging instead of committed", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			f.CurrentPeriod["id"] = "realm-id:staging"
		}},
		{name: "recreated pool", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { f.PoolID = 999 }},
		{name: "changed local mapping", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) {
			zonePlacement(f.Zone, p.config.Name)["index_pool"] = "foreign-index"
		}},
		{name: "changed startup scope", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { f.ForeignDefault = true }},
		{name: "unconfirmed handle", wantFail: true, edit: func(p *Placement, f *gwtest.PlacementContainer) { p.confirmed = false }},
	} {
		t.Run(test.name, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			f.Group["realm_id"], f.Zone["realm_id"] = "realm-id", "realm-id"
			data, _ := json.Marshal(f.Group)
			group, _ := gwbase.DecodeObject(data)
			f.CurrentPeriod = map[string]any{"id": "period-id", "realm_id": "realm-id", "master_zone": "other-zone", "master_zonegroup": "group-id", "period_config": map[string]any{}, "period_map": map[string]any{"id": "period-id", "zonegroups": []any{group}}}
			p, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			data, _ = json.Marshal(f.Group["placement_targets"])
			var published []any
			_ = json.Unmarshal(data, &published)
			group["placement_targets"] = published
			if test.edit != nil {
				test.edit(p, f)
			}
			f.Calls = nil
			err = reload(t.Context(), g.Core, p)
			if (err != nil) != test.wantFail {
				t.Fatalf("unexpected local reload result: %v", err)
			}
			if errors.Is(err, ceph.ErrInvalidRequest) != (test.wantFail && !test.incomplete) {
				t.Fatalf("wrong category: %v", err)
			}
			if test.wantFail && (f.StopCount != 0 || f.StartCount != 0) {
				t.Fatal("failed preflight interrupted the gateway")
			}
			if !test.wantFail && (f.StopCount != 1 || f.StartCount != 1) {
				t.Fatal("confirmed secondary did not restart exactly once")
			}
			for _, args := range f.Calls {
				if slices.Contains(args, "update") || slices.Contains(args, "commit") || slices.Contains(args, "pull") {
					t.Fatal("local activation mutated federation topology")
				}
			}
		})
	}
}

func TestRGWPlacementCreationRequiresCompleteZoneMapping(t *testing.T) {
	for _, tc := range []struct {
		name      string
		pools     []any
		wantError string
	}{
		{name: "missing key"},
		{name: "missing value", pools: []any{map[string]any{"key": "tiered"}}, wantError: "incomplete zone mapping"},
		{name: "null value", pools: []any{map[string]any{"key": "tiered", "val": nil}}, wantError: "incomplete zone mapping"},
		{name: "wrong value type", pools: []any{map[string]any{"key": "tiered", "val": []any{}}}, wantError: "incomplete zone mapping"},
		{name: "existing mapping", pools: []any{map[string]any{"key": "tiered", "val": map[string]any{}}}, wantError: "already exists"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			if tc.pools != nil {
				f.Zone["placement_pools"] = tc.pools
			}
			p, err := create(t.Context(), g.Core, testConfig())
			if tc.wantError == "" {
				if err != nil || p == nil || !p.confirmed {
					t.Fatalf("missing key: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || p != nil {
				t.Fatalf("placement = %v, error = %v", p, err)
			}
			for _, call := range f.Calls {
				if slices.Contains(call, "placement") {
					t.Fatalf("creation reached a placement mutation: %v", call)
				}
			}
		})
	}
}

func TestRGWPlacementUnconfirmedCreationIsRefusedBeforeNativeCommands(t *testing.T) {
	for name, activate := range map[string]func(context.Context, *gwbase.Core, *Placement) error{"Apply": apply, "Reload": reload} {
		t.Run(name, func(t *testing.T) {
			g, f := newRGWPlacementFixture()
			p, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			p.confirmed = false
			f.Calls = nil
			if err := activate(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) || len(f.Calls) != 0 || f.StopCount != 0 {
				t.Fatalf("unconfirmed placement returned %v after %d native commands", err, len(f.Calls))
			}
		})
	}
}

func TestRGWPlacementRejectsMismatchedNativeIdentities(t *testing.T) {
	scope := gwbase.NativeScope{GroupID: "group-id", ZoneID: "zone-id", RealmID: "realm-id"}
	for _, tc := range []struct{ resource, field, value string }{
		{"zonegroup", "id", "other-group"},
		{"zone", "id", "other-zone"},
		{"zonegroup", "realm_id", "other-realm"},
		{"zone", "realm_id", "other-realm"},
		{"zone", "realm_id", ""},
	} {
		g, f := newRGWPlacementFixture()
		f.Group["realm_id"], f.Zone["realm_id"] = scope.RealmID, scope.RealmID
		if _, _, err := nativeScope(t.Context(), g.Core, scope); err != nil {
			t.Fatal(err)
		}
		document := f.Zone
		if tc.resource == "zonegroup" {
			document = f.Group
		}
		document[tc.field] = tc.value
		if _, _, err := nativeScope(t.Context(), g.Core, scope); err == nil {
			t.Errorf("accepted %s %s = %q", tc.resource, tc.field, tc.value)
		}
	}
}
