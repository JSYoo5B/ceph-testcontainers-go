package multisite

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

// unconfirmedPublications are the ways an Apply can fail after it changed the
// staging period: the commit is stored but its confirming read fails, or the
// commit itself fails and only the staging period is stored.
var unconfirmedPublications = map[string]func(*rgwSyncCLI){
	"committed": func(cli *rgwSyncCLI) { cli.loseCommitConfirmation = true },
	"staged":    func(cli *rgwSyncCLI) { cli.refuseCommit = true },
}

// loseApply applies g, which has to fail after lose arranged it.
func loseApply(t *testing.T, g *SyncGroup, cli *rgwSyncCLI, lose func(*rgwSyncCLI)) {
	t.Helper()
	lose(cli)
	if err := g.Apply(t.Context()); err == nil {
		t.Fatal("Apply confirmed a lost publication")
	}
}

func ownedSyncGroup(t *testing.T, f *Fixture) *SyncGroup {
	t.Helper()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// requirePublished checks that the current and the staging period hold the
// stored zonegroup, so that every later publication is admitted.
func requirePublished(t *testing.T, cli *rgwSyncCLI) {
	t.Helper()
	if !reflect.DeepEqual(syncPeriodGroups(syncJSONClone(cli.current))[0], syncJSONClone(cli.group)) {
		t.Fatal("the committed period lacks the stored zonegroup")
	}
	if !syncPeriodPolicyEqual(cli.staging, cli.current) {
		t.Fatal("the staging period differs from the committed one")
	}
}

func TestApplyRecognizesItsUnconfirmedPublicationAfterAChange(t *testing.T) {
	for publication, lose := range unconfirmedPublications {
		for change, run := range map[string]func(*testing.T, *SyncGroup) error{
			"none":   func(*testing.T, *SyncGroup) error { return nil },
			"status": func(t *testing.T, g *SyncGroup) error { return g.SetStatus(t.Context(), SyncEnabled) },
			"remove": func(t *testing.T, g *SyncGroup) error { return g.Remove(t.Context()) },
		} {
			t.Run(publication+"/"+change, func(t *testing.T) {
				f, cli, _, _ := newRGWSyncTestFixture()
				g := ownedSyncGroup(t, f)
				loseApply(t, g, cli, lose)
				if err := run(t, g); err != nil {
					t.Fatal(err)
				}
				if err := g.Apply(t.Context()); err != nil {
					t.Fatalf("Apply refused the fixture's own publication: %v", err)
				}
				requirePublished(t, cli)
				if _, err := f.additionMaster(t.Context(), "third"); err != nil {
					t.Fatalf("topology changes stay refused: %v", err)
				}
			})
		}
	}
}

func TestApplyRefusesAForeignPeriodAfterItsUnconfirmedPublication(t *testing.T) {
	for publication, lose := range unconfirmedPublications {
		t.Run(publication, func(t *testing.T) {
			f, cli, _, _ := newRGWSyncTestFixture()
			g := ownedSyncGroup(t, f)
			loseApply(t, g, cli, lose)
			if err := g.SetStatus(t.Context(), SyncEnabled); err != nil {
				t.Fatal(err)
			}
			period := cli.current
			if publication == "staged" {
				period = cli.staging
			}
			period["period_config"].(map[string]any)["foreign"] = "edited"
			current, staging := syncJSONClone(cli.current), syncJSONClone(cli.staging)
			if err := g.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("Apply adopted a foreign period: %v", err)
			}
			if !reflect.DeepEqual(current, syncJSONClone(cli.current)) || !reflect.DeepEqual(staging, syncJSONClone(cli.staging)) {
				t.Fatal("a refused Apply changed the period")
			}
		})
	}
}

func TestApplyRecognizesAnyOfItsUnconfirmedPublications(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g := ownedSyncGroup(t, f)
	loseApply(t, g, cli, unconfirmedPublications["committed"])
	if err := g.SetStatus(t.Context(), SyncEnabled); err != nil {
		t.Fatal(err)
	}
	loseApply(t, g, cli, unconfirmedPublications["staged"])
	if err := g.SetStatus(t.Context(), SyncForbidden); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	requirePublished(t, cli)
	// Once a publication is confirmed, the earlier ones are not accepted.
	cli.staging = syncJSONClone(cli.staging)
	syncNativeGroup(syncPeriodGroups(cli.staging)[0]["sync_policy"].(map[string]any), g.ID())["status"] = "enabled"
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Apply accepted an outdated staging period: %v", err)
	}
}

// A change that was staged and then taken back leaves nothing to commit. The
// staging period has to follow, or placement.Apply would refuse it.
func TestApplyReplacesTheStagingPeriodOfATakenBackChange(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g := ownedSyncGroup(t, f)
	loseApply(t, g, cli, unconfirmedPublications["staged"])
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := syncJSONClone(cli.current)
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, syncJSONClone(cli.current)) {
		t.Fatal("Apply committed a period without a change")
	}
	requirePublished(t, cli)
}

// The stored zonegroup equals the committed period although no Apply
// confirmed it, so a placement can be created and published on top.
func TestApplyRecognizesItsPublicationBelowAPlacement(t *testing.T) {
	for _, change := range []SyncGroupStatus{SyncAllowed, SyncEnabled} {
		f, cli, _, _ := newRGWSyncTestFixture()
		g := ownedSyncGroup(t, f)
		loseApply(t, g, cli, unconfirmedPublications["committed"])
		storePlacement(cli)
		if err := g.SetStatus(t.Context(), SyncEnabled); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("a sync change beside the unapplied placement: %v", err)
		}
		commitStoredZonegroup(f, cli)()
		if err := g.SetStatus(t.Context(), change); err != nil {
			t.Fatal(err)
		}
		if err := g.Apply(t.Context()); err != nil {
			t.Fatalf("Apply after the placement: %v", err)
		}
		requirePublished(t, cli)
	}
}

// The gateway started for epoch 2 although the reply was lost. Epoch 3 needs
// its own restart, and a retry without a new period needs none.
func TestApplyRestartsForThePeriodThatIsCurrentNow(t *testing.T) {
	for _, change := range []bool{false, true} {
		f, _, _, _ := newRGWSyncTestFixture()
		g := ownedSyncGroup(t, f)
		m := &reloadGatewayModel{id: "source", generation: "initial", running: true, startError: errors.New("Start response lost"), startApplied: true}
		f.Source = &rgw.Gateway{Container: m}
		if err := g.Apply(t.Context()); err == nil || !m.running {
			t.Fatalf("the lost start reply was not reported: %v", err)
		}
		m.startError = nil
		want := 1
		if change {
			want = 2
			if err := g.SetStatus(t.Context(), SyncEnabled); err != nil {
				t.Fatal(err)
			}
		}
		if err := g.Apply(t.Context()); err != nil || m.starts != want || m.stops != want {
			t.Fatalf("change %t: Apply = %v, starts=%d stops=%d", change, err, m.starts, m.stops)
		}
	}
}
