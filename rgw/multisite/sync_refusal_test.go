package multisite

import "testing"

func TestSyncRefusalReleasesUnchangedPolicy(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "refused", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.failBeforeMutation = true
	if err := g.SetStatus(t.Context(), SyncEnabled); err == nil || g.state.pending != nil || g.state.group["status"] != "allowed" {
		t.Fatalf("terminal refusal: err=%v pending=%v group=%v", err, g.state.pending != nil, g.state.group)
	}
	cli.failBeforeMutation = false
	if err := g.SetStatus(t.Context(), SyncForbidden); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	cli.failBeforeMutation = true
	if err := g.SetStatus(t.Context(), SyncEnabled); err == nil || g.state.pending != nil {
		t.Fatal("second refusal did not release pending intent")
	}
	cli.failBeforeMutation = false
	if err := g.SetStatus(t.Context(), SyncEnabled); err != nil || g.state.group["status"] != "enabled" {
		t.Fatalf("retry of the refused request: %v", err)
	}
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
}
