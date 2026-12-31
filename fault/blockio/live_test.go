package blockio

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// observeLive reads the status and requires that the read dispatched no step
// and left the record that authorizes a Restore alone.
func observeLive(t *testing.T, b *Container, m *controlReceipts) Status {
	t.Helper()
	record, steps := b.record, len(m.steps)
	status, err := b.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if b.record != record || len(m.steps) != steps {
		t.Fatalf("observation changed the backend: %+v, was %+v; steps %v", b.record, record, m.steps)
	}
	return status
}

func TestLiveProfileFollowsApplyAndRestore(t *testing.T) {
	b, m := newControlFixture(t)
	linear := LiveProfile{Kind: LiveLinear, Settled: true}
	if live := observeLive(t, b, m).Live; live != linear {
		t.Fatalf("before a fault: %+v", live)
	}
	for _, tc := range []struct {
		profile Profile
		want    LiveProfile
	}{
		{Profile{Delay: 25 * time.Millisecond}, LiveProfile{Kind: LiveDelay, Delay: 25 * time.Millisecond, Settled: true}},
		{Profile{Delay: MaxDelay}, LiveProfile{Kind: LiveDelay, Delay: MaxDelay, Settled: true}},
		{Profile{EIO: true}, LiveProfile{Kind: LiveEIO, Settled: true}},
	} {
		if err := b.Apply(t.Context(), tc.profile); err != nil {
			t.Fatal(err)
		}
		status := observeLive(t, b, m)
		if status.Live != tc.want || status.Requested != tc.profile || status.Tables.Live != m.live {
			t.Fatalf("live %+v, want %+v; status %+v", status.Live, tc.want, status)
		}
	}
	if err := b.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if live := observeLive(t, b, m).Live; live != linear {
		t.Fatalf("after Restore: %+v", live)
	}
}

func TestLiveProfileRefusesOtherTables(t *testing.T) {
	const sectors = "2097152"
	for name, table := range map[string]string{
		"empty":                    "",
		"linear on another device": "0 " + sectors + " linear 7:9 0",
		"linear at an offset":      "0 " + sectors + " linear 7:1 8",
		"delay on another device":  "0 " + sectors + " delay 7:9 0 25",
		"delay at an offset":       "0 " + sectors + " delay 7:1 8 25",
		"delay from a later start": "8 " + sectors + " delay 7:1 0 25",
		"delay of a part":          "0 1048576 delay 7:1 0 25",
		"zero delay":               "0 " + sectors + " delay 7:1 0 0",
		"negative delay":           "0 " + sectors + " delay 7:1 0 -25",
		"delay over the maximum":   "0 " + sectors + " delay 7:1 0 10001",
		"overflowing delay":        "0 " + sectors + " delay 7:1 0 9223372036854775807",
		"delay out of range":       "0 " + sectors + " delay 7:1 0 92233720368547758080",
		"unusual number":           "0 " + sectors + " delay 7:1 0 +25",
		"separate write delay":     "0 " + sectors + " delay 7:1 0 25 7:1 0 25",
		"error of a part":          "0 1048576 error",
		"error with a parameter":   "0 " + sectors + " error 7:1",
		"two segments":             "0 1048576 delay 7:1 0 25\n1048576 1048576 linear 7:1 1048576",
		// Joined by whitespace alone these lines would read as one table.
		"split segment":      "0 " + sectors + " delay\n7:1 0 25",
		"unsupported target": "0 " + sectors + " flakey 7:1 0 1 1",
	} {
		t.Run(name, func(t *testing.T) {
			b, m := newControlFixture(t)
			m.live = table
			// Neither the record nor the request may vouch for the live table.
			b.record.Live, b.requested = table, Profile{Delay: 25 * time.Millisecond}
			status := observeLive(t, b, m)
			if status.Live.Kind != LiveUnconfirmed || status.Live.Settled || status.Live.Delay != 0 || status.Live.Reason == "" {
				t.Fatalf("accepted %q: %+v", table, status.Live)
			}
			if status.Tables == nil || status.Tables.Live != table || status.Requested != b.requested {
				t.Fatalf("raw evidence was not kept: %+v", status)
			}
		})
	}
}

func TestLiveProfileIsUnsettledDuringATransition(t *testing.T) {
	const delayed = "0 2097152 delay 7:1 0 100"
	for name, tc := range map[string]struct {
		change func(*Container, *controlReceipts)
		kind   LiveKind
		reason string
	}{
		"suspended":       {func(_ *Container, m *controlReceipts) { m.state = "SUSPENDED" }, LiveLinear, "suspended"},
		"owned staged":    {func(b *Container, m *controlReceipts) { m.inactive, b.record.Loaded = delayed, delayed }, LiveLinear, "staged"},
		"foreign staged":  {func(_ *Container, m *controlReceipts) { m.inactive = "0 2097152 error" }, LiveLinear, "staged"},
		"outside replace": {func(_ *Container, m *controlReceipts) { m.live = delayed }, LiveDelay, "last confirmed"},
		"outside restore": {func(b *Container, _ *controlReceipts) { b.record.Live = delayed }, LiveLinear, "last confirmed"},
	} {
		t.Run(name, func(t *testing.T) {
			b, m := newControlFixture(t)
			tc.change(b, m)
			live := observeLive(t, b, m).Live
			if live.Kind != tc.kind || live.Settled || !strings.Contains(live.Reason, tc.reason) {
				t.Fatalf("live %+v", live)
			}
		})
	}
}

// A failed Apply leaves the new request beside the older live profile.
func TestLiveProfileIgnoresAStaleRequest(t *testing.T) {
	b, m := newControlFixture(t)
	older := LiveProfile{Kind: LiveDelay, Delay: 100 * time.Millisecond, Settled: true}
	if err := b.Apply(t.Context(), Profile{Delay: older.Delay}); err != nil {
		t.Fatal(err)
	}
	m.refuse = "load"
	next := Profile{Delay: 250 * time.Millisecond}
	if err := b.Apply(t.Context(), next); err == nil {
		t.Fatal("a refused load was accepted")
	}
	if status := observeLive(t, b, m); status.Requested != next || status.Live != older {
		t.Fatalf("status %+v", status)
	}
	m.refuse = ""
	if err := b.Apply(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	if live := observeLive(t, b, m).Live; live != (LiveProfile{Kind: LiveDelay, Delay: next.Delay, Settled: true}) {
		t.Fatalf("after the retry: %+v", live)
	}
}

// Settling a lost reply may complete the record; the staged table it leaves
// is still not a settled profile, and Restore clears it.
func TestLiveProfileAfterALostReply(t *testing.T) {
	b, m := newControlFixture(t)
	m.never, m.unconfirmed = "load", true
	if err := b.Apply(t.Context(), Profile{EIO: true}); err == nil {
		t.Fatal("an unconfirmed dispatch was accepted")
	}
	status := observeLive(t, b, m)
	if status.PendingStep != "load" || status.Live.Kind != LiveLinear || status.Live.Settled || !strings.Contains(status.Live.Reason, "load step") {
		t.Fatalf("pending step: %+v", status)
	}

	b, m = newControlFixture(t)
	m.lose = "load"
	if err := b.Apply(t.Context(), Profile{EIO: true}); err == nil {
		t.Fatal("a lost reply was accepted")
	}
	status, err := b.Status(t.Context())
	if err != nil || status.Live.Kind != LiveLinear || status.Live.Settled {
		t.Fatalf("staged table: %+v, %v", status, err)
	}
	if err := b.Restore(t.Context()); err != nil || !reflect.DeepEqual(m.steps, []string{"load", "clear"}) {
		t.Fatalf("Restore after the observation: %v, steps %v", err, m.steps)
	}
	if live := observeLive(t, b, m).Live; live != (LiveProfile{Kind: LiveLinear, Settled: true}) {
		t.Fatalf("after Restore: %+v", live)
	}
}

func TestLiveProfileNeedsAnObservedMapping(t *testing.T) {
	for name, change := range map[string]func(*Container, *controlReceipts){
		"another UUID":   func(_ *Container, m *controlReceipts) { m.uuid = "foreign" },
		"another keeper": func(_ *Container, m *controlReceipts) { m.instance = "replacement" },
		"unknown state":  func(_ *Container, m *controlReceipts) { m.state = "" },
	} {
		t.Run(name, func(t *testing.T) {
			b, m := newControlFixture(t)
			change(b, m)
			if status, err := b.Status(t.Context()); err == nil || status.Live.Kind != LiveUnconfirmed || status.Live.Settled {
				t.Fatalf("status %+v, %v", status, err)
			}
		})
	}
	for name, change := range map[string]func(*Container){
		"released":        func(b *Container) { b.released = true },
		"mapping removed": func(b *Container) { b.mappingRemoved = true },
	} {
		t.Run(name, func(t *testing.T) {
			b, m := newControlFixture(t)
			change(b)
			if live := observeLive(t, b, m).Live; live.Kind != LiveUnconfirmed || live.Settled || live.Reason == "" {
				t.Fatalf("live %+v", live)
			}
		})
	}
}
