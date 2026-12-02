package monstore

import (
	"strings"
	"testing"
)

// These tests use the store's small Docker model to check admission and
// reservation ownership. They do not establish native tool compatibility.
func TestMonOfflineRequiresBoundUnattachedOwnedVolume(t *testing.T) {
	r, d, g := monStoreRunningFixture(t)
	if _, err := r.AcquireOffline(t.Context()); err == nil {
		t.Fatal("running MON admitted offline access")
	}
	if err := r.StopGeneration(t.Context(), g); err != nil {
		t.Fatal(err)
	}
	d.users = []string{"foreign-attachment"}
	if _, err := r.AcquireOffline(t.Context()); err == nil {
		t.Fatal("foreign volume attachment admitted")
	}
	d.users = nil
	label := d.stored.Labels[ownerLabel]
	d.stored.Labels[ownerLabel] = "foreign-owner"
	if _, err := r.AcquireOffline(t.Context()); err == nil {
		t.Fatal("foreign volume owner admitted")
	}
	d.stored.Labels[ownerLabel] = label
	if name, err := r.AcquireOffline(t.Context()); err != nil || name != d.stored.Name {
		t.Fatalf("acquire %q: %v", name, err)
	}
}

func TestMonOfflineReservationExcludesRestartAndDiscardUntilCleanup(t *testing.T) {
	r, d, g := monStoreRunningFixture(t)
	if err := r.StopGeneration(t.Context(), g); err != nil {
		t.Fatal(err)
	}
	if _, err := r.AcquireOffline(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.AcquireOffline(t.Context()); err == nil {
		t.Fatal("duplicate tool reservation admitted")
	}
	before := len(g.events)
	if _, err := r.StartGeneration(t.Context(), g, "new"); err == nil || !strings.Contains(err.Error(), "offline tool") {
		t.Fatalf("start while held: %v", err)
	}
	if len(g.events) != before {
		t.Fatal("restart touched Docker while offline tool held")
	}
	if err := r.release(t.Context(), false); err == nil {
		t.Fatal("store removal while held succeeded")
	}
	if err := r.release(t.Context(), true); err == nil {
		t.Fatal("post-scan store removal bypassed unconfirmed tool")
	}
	if d.removals != 0 {
		t.Fatal("offline reservation failed to preserve store")
	}
	r.ReleaseOffline()
	if _, err := r.StartGeneration(t.Context(), g, "new"); err != nil {
		t.Fatal(err)
	}
}
