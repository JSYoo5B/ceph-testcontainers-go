package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// The two documents differ only in the stretch choice, so every other
// difference between the clusters follows from it.
func testDocumentStretch(t *testing.T) {
	data, err := os.ReadFile("../../config/examples/stretch.fixture.yaml")
	if err != nil {
		t.Fatal(err)
	}
	selected := string(data)
	const choice = "    StretchMode: \"c\"\n"
	if strings.Count(selected, choice) != 1 {
		t.Fatal("the example no longer selects stretch mode on one line")
	}
	t.Run("selected", func(t *testing.T) { testStretchDocument(t, selected, true) })
	t.Run("omitted", func(t *testing.T) { testStretchDocument(t, strings.Replace(selected, choice, "", 1), false) })
	t.Run("partial", func(t *testing.T) { testStretchDocumentPartial(t, selected) })
}

func stretchDocumentOption(t *testing.T, document string) testcontainers.ContainerCustomizer {
	t.Helper()
	opt, err := config.Decode([]byte(document))
	if err != nil {
		t.Fatal(err)
	}
	return opt
}

func testStretchDocument(t *testing.T, document string, stretch bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	c := harness.NewRegionalCluster(t, ceph.Run, stretchDocumentOption(t, document))
	t.Logf("Ceph %s", harness.StaticFacts(c).CephVersion)
	obs := harness.ObserveCluster(c)
	if stretch {
		if err := obs.WaitForStretchHealthy(ctx); err != nil {
			t.Fatal(err)
		}
		checkStretchState(t, ctx, obs, false, false)
	} else if got, err := obs.StretchModeStatus(ctx); err != nil || got != (ceph.StretchModeStatus{}) {
		t.Fatalf("zones alone changed the stretch state: %+v %v", got, err)
	}
	if err := obs.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	layout, err := c.Zones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, zone := range map[string]string{
		"mon.a": "east", "mon.b": "west", "mon.c": "witness", "mgr.a": "witness", "mgr.b": "witness",
		"osd.0": "east", "osd.1": "east", "osd.2": "west", "osd.3": "west",
	} {
		if _, got := harness.ZoneMember(t, layout, name); got != zone {
			t.Errorf("%s in %s, want %s", name, got, zone)
		}
	}
	quorum, err := obs.QuorumStatus(ctx)
	if err != nil || len(quorum.QuorumNames) != 3 {
		t.Fatalf("quorum %v: %v", quorum.QuorumNames, err)
	}
	mgr, err := obs.ManagerStatus(ctx)
	if err != nil || !mgr.Available || len(mgr.Standbys) != 1 {
		t.Fatalf("managers %+v: %v", mgr, err)
	}

	pool, err := c.Pool(ctx, "objects")
	if err != nil {
		t.Fatal(err)
	}
	var rules []struct {
		ID   int    `json:"rule_id"`
		Name string `json:"rule_name"`
	}
	if err := json.Unmarshal(harness.MustCeph(t, ctx, c, "osd", "crush", "rule", "dump", "--format", "json"), &rules); err != nil {
		t.Fatal(err)
	}
	installed := map[string]int{}
	for _, r := range rules {
		installed[r.Name] = r.ID
	}
	rule, found := installed["tc-stretch"]
	if found != stretch {
		t.Fatalf("stretch rule installed=%t, want %t: %v", found, stretch, installed)
	}
	if stretch {
		if got := checkStretchPoolState(t, ctx, pool, 2); got != rule {
			t.Fatalf("objects uses rule %d, want tc-stretch (%d)", got, rule)
		}
		return
	}
	state, err := pool.Status(ctx)
	if err != nil || state.Size != 2 || state.MinSize != 1 {
		t.Fatalf("ordinary pool want 2/1, got %+v: %v", state, err)
	}
	t.Logf("objects rule %d size %d/%d", state.CRUSHRuleID, state.Size, state.MinSize)
}

func testStretchDocumentPartial(t *testing.T, document string) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	start, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	c, err := ceph.Run(start, image, append(opts, stretchDocumentOption(t, document), testcontainers.WithEntrypoint("/bin/sh", "-c", "exit 23"))...)
	if c != nil {
		testcontainers.CleanupContainer(t, c)
	}
	if err == nil || c == nil {
		t.Fatalf("expected partial start: %v", err)
	}
	t.Logf("partial start: %v", err)
	checkPartialCleanup(t, ctx, c, false)
}
