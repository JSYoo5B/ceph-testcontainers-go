package multisite

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

func TestRGWFreshBootstrapCanonicalizesRemoteCommitStagingWithoutCommit(t *testing.T) {
	f, cli, a, b := newRGWSyncTestFixture()
	f.topology.bootstrapStagingPending = true
	cli.current["epoch"] = json.Number("4")
	cli.staging = syncJSONClone(cli.current)
	cli.staging["id"] = "realm:staging"
	cli.staging["realm_epoch"], cli.staging["predecessor_uuid"] = json.Number("2"), cli.current["id"]
	group := syncPeriodGroups(cli.staging)[0]
	group["zones"] = group["zones"].([]any)[:1]
	group["zones"].([]any)[0].(map[string]any)["log_data"] = false
	before := syncJSONClone(cli.current)
	if syncPeriodPolicyEqual(cli.staging, before) {
		t.Fatal("regression fixture lacks the native stale source-only staging topology")
	}
	if err := f.canonicalizeBootstrapStaging(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.topology.bootstrapStagingPending || cli.staging["epoch"] != json.Number("4") || !syncPeriodPolicyEqual(cli.staging, before) || !reflect.DeepEqual(cli.current, before) || a.starts != 0 || b.starts != 0 {
		t.Fatal("fresh canonicalization changed current topology or failed to retain both zones")
	}
	updates := 0
	for _, args := range cli.calls {
		if syncTestCommand(args, "period", "commit") || slices.Contains(args, "--commit") {
			t.Fatal("bootstrap staging was unexpectedly committed")
		}
		if syncTestCommand(args, "period", "update") {
			updates++
		}
	}
	if updates != 1 {
		t.Fatal("fresh bootstrap did not perform one source-local staging update")
	}
	beforeCalls := len(cli.calls)
	if err := f.canonicalizeBootstrapStaging(t.Context()); err == nil || len(cli.calls) != beforeCalls {
		t.Fatal("completed bootstrap admitted a later staging overwrite")
	}
	// Foreign manual staging remains protected after returning the fixture.
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "later-owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.staging["period_config"].(map[string]any)["foreign_pending"] = true
	pending := syncJSONClone(cli.staging)
	if err := g.Apply(t.Context()); err == nil || !reflect.DeepEqual(cli.staging, pending) {
		t.Fatal("fresh bootstrap weakened later foreign-stage protection")
	}
}

func TestRGWBootstrapStagingPreflightPreservesForeignStoredPolicy(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	f.topology.bootstrapStagingPending = true
	cli.staging = syncJSONClone(cli.current)
	cli.group["foreign_pending"] = true
	before := syncJSONClone(cli.staging)
	if err := f.canonicalizeBootstrapStaging(t.Context()); err == nil || !reflect.DeepEqual(cli.staging, before) {
		t.Fatal("bootstrap canonicalization overwrote unrelated stored policy")
	}
	for _, args := range cli.calls {
		if syncTestCommand(args, "period", "update") {
			t.Fatal("foreign stored configuration reached period update")
		}
	}
}

// joinThirdZone models the period that a joined zone commits. The master's
// staging period stays as it was, because the joining zone stages its own.
func joinThirdZone(f *Fixture, cli *rgwSyncCLI) {
	state := &rgwZoneState{Zone: Zone{Name: "third", ID: "third-id", Zonegroup: "group", PeerEndpoint: "http://third:7480", Gateway: &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}}, cluster: zoneCluster(), client: cli}
	cli.addedZoneID = state.ID
	f.topology.additional = map[string]*rgwZoneState{state.Name: state}
	cli.group["zones"] = append(cli.group["zones"].([]any), map[string]any{"name": state.Name, "id": state.ID, "endpoints": []any{state.PeerEndpoint}})
	nextPeriod(cli)
	cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
}

func TestZoneAdditionRefreshesOnlyOwnedStaging(t *testing.T) {
	edit := func(cli *rgwSyncCLI) { cli.staging["period_config"] = map[string]any{"foreign": true} }
	for name, test := range map[string]struct {
		before, during func(*rgwSyncCLI)
		refused        bool
	}{
		"owned":                       {},
		"no staging period":           {before: func(cli *rgwSyncCLI) { cli.staging = nil }},
		"foreign before the addition": {before: edit, refused: true},
		"foreign during the addition": {during: edit, refused: true},
	} {
		t.Run(name, func(t *testing.T) {
			f, cli, _, _ := newRGWSyncTestFixture()
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
			if err != nil {
				t.Fatal(err)
			}
			if err := g.Apply(t.Context()); err != nil {
				t.Fatal(err)
			}
			if test.before != nil {
				test.before(cli)
			}
			staging, err := f.ownedStaging(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			joinThirdZone(f, cli)
			if test.during != nil {
				test.during(cli)
			}
			if err := f.recordTopologyCommit(t.Context()); err != nil {
				t.Fatal(err)
			}
			kept, committed := syncJSONClone(cli.staging), syncJSONClone(cli.current)
			if err := f.refreshOwnedStaging(t.Context(), staging); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(syncJSONClone(cli.current), committed) {
				t.Fatal("the refresh changed the committed period")
			}
			// Without an owned staging period there is nothing to refresh.
			if name != "owned" && !reflect.DeepEqual(syncJSONClone(cli.staging), kept) {
				t.Fatal("the refresh replaced a staging period it does not own")
			}
			if err := g.SetStatus(t.Context(), SyncEnabled); err != nil {
				t.Fatal(err)
			}
			err = g.Apply(t.Context())
			if test.refused {
				if !errors.Is(err, ceph.ErrInvalidRequest) || !reflect.DeepEqual(syncJSONClone(cli.staging), kept) || !reflect.DeepEqual(syncJSONClone(cli.current), committed) {
					t.Fatalf("foreign staging edit was not kept and refused: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("publication after the addition: %v", err)
			}
		})
	}
}
