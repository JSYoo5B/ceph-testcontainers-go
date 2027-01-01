package override

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func newConfigFixture(ctr *configFixture) *ceph.Container {
	return configCluster(ctr, ceph.MessengerDefault)
}

func TestSetConfigRestoresAbsenceAndKeepsMaskedInheritedValues(t *testing.T) {
	ctr := &configFixture{entries: []ceph.ConfigEntry{{Section: "global", Name: "osd_max_backfills", Value: "3"}, {Section: "osd", Mask: "class:ssd", Name: "osd_max_backfills", Value: "4"}}}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "osd-max-backfills", Value: "2"})
	if err != nil {
		t.Fatal(err)
	}
	copy := *change
	if again, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "osd_max_backfills", Value: "5"}); err == nil || again == nil || again.state.refused == nil {
		t.Fatal("overlapping override accepted")
	}
	if err := copy.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(ctr.entries) != 2 || ctr.entries[0].Value != "3" || ctr.entries[1].Value != "4" || len(heldConfig(c)) != 0 {
		t.Fatal("restoration changed inherited/masked state")
	}
}

func TestSetConfigUsesNativeNormalizedValueAndExistingEntry(t *testing.T) {
	ctr := &configFixture{entries: []ceph.ConfigEntry{{Section: "osd", Mask: "class:ssd", Name: "osd_recovery_sleep", Value: "0"}}, normalized: "1"}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Mask: "class:ssd", Name: "osd_recovery_sleep", Value: "1.000"})
	if err != nil {
		t.Fatal(err)
	}
	ctr.normalized = ""
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(ctr.entries) != 1 || ctr.entries[0].Value != "0" {
		t.Fatal("native canonical value wasn't restored")
	}
}

func TestSetConfigAcknowledgedWriteWithUnchangedReadback(t *testing.T) {
	ctr := &configFixture{entries: []ceph.ConfigEntry{{Section: "osd", Name: "osd_recovery_sleep", Value: "1"}}, normalized: "1"}
	c := newConfigFixture(ctr)
	setting := ceph.ConfigSetting{Section: "osd", Name: "osd_recovery_sleep", Value: "2"}
	change, err := SetConfig(t.Context(), c, setting)
	if err != nil || !change.state.known || change.state.applied != "1" || len(ctr.writes()) != 1 {
		t.Fatalf("acknowledged command should retain the observed value and its handle: %v", err)
	}
	if err := change.Restore(t.Context()); err != nil || len(ctr.writes()) != 1 || len(heldConfig(c)) != 0 {
		t.Fatalf("unchanged stored value should need no rollback write: %v", err)
	}
	setting.Value = "1"
	change, err = SetConfig(t.Context(), c, setting)
	if err != nil || len(ctr.writes()) != 1 {
		t.Fatalf("already-equal request should need no write: %v", err)
	}
	if err := change.Restore(t.Context()); err != nil || len(heldConfig(c)) != 0 {
		t.Fatalf("release the already-equal lease: %v", err)
	}
}

func TestSetConfigRefusesMissingRestorationBaseline(t *testing.T) {
	for _, value := range []string{"", `,"value":null`} {
		ctr := &configFixture{raw: `[{"section":"osd","name":"debug_osd"` + value + ` }]`}
		c := newConfigFixture(ctr)
		setting := ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"}
		if change, err := SetConfig(t.Context(), c, setting); err == nil || change.state.refused == nil || len(ctr.writes()) != 0 || len(heldConfig(c)) != 0 {
			t.Fatalf("invalid stored value %q reached the setter: %v", value, err)
		}
	}
}

func TestSetConfigPreservesModuleOptionsAndStoredStrings(t *testing.T) {
	module := ceph.ConfigEntry{Section: "mgr", Name: "mgr/volumes/pause_cloning", Value: "false"}
	foreign := ceph.ConfigEntry{Section: "client.example", Name: "key", Value: "stored\nstring"}
	ctr := &configFixture{entries: []ceph.ConfigEntry{module, foreign}}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: module.Name, Value: "true"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	servicehook.Lock(c)
	entries, err := overridehook.ConfigEntries(t.Context(), c, "")
	servicehook.Unlock(c)
	if err != nil || len(entries) != 2 || !slices.Contains(entries, module) || !slices.Contains(entries, foreign) {
		t.Fatal("module setting or arbitrary foreign stored string lost")
	}
}

func TestSetConfigRefusesOutsideEditsAndSanitizesValues(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "client.example", Name: "debug_ms", Value: "PRIVATE-VALUE"})
	if err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"%v", "%+v", "%#v"} {
		for _, v := range []any{change, *change} {
			if strings.Contains(fmt.Sprintf(format, v), "PRIVATE-VALUE") {
				t.Fatal("override formatting leaked value")
			}
		}
	}
	ctr.entries[0].Value = "external"
	before := len(ctr.calls)
	if err := change.Restore(t.Context()); err == nil || len(ctr.calls) != before+1 || ctr.entries[0].Value != "external" {
		t.Fatal("outside edit overwritten")
	}
	ctr.entries[0].Value = "PRIVATE-VALUE"
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestSetConfigTerminalNativeFailuresConverge(t *testing.T) {
	ctr := &configFixture{failAfter: "set"}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"})
	if change.state.refused != nil || err == nil || strings.Contains(err.Error(), "PRIVATE-ERROR") {
		t.Fatal("lost reply lost handle or leaked values")
	}
	ctr.failAfter = "rm"
	if err := change.Restore(t.Context()); err == nil {
		t.Fatal("lost restore reply hidden")
	}
	ctr.failAfter = ""
	before := len(ctr.calls)
	if err := change.Restore(t.Context()); err != nil || len(ctr.calls) != before+1 || len(heldConfig(c)) != 0 {
		t.Fatal("applied restoration was not reconciled")
	}
}

func TestSetConfigLostNormalizedReadbackRequiresInspection(t *testing.T) {
	ctr := &configFixture{normalized: "7200", failDumpAt: 2}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "osd_scrub_min_interval", Value: "7200.0000"})
	if err == nil || change.state.refused != nil || change.state.known {
		t.Fatal("lost readback didn't preserve an uncertain handle")
	}
	if err := change.Restore(t.Context()); err == nil || !strings.Contains(err.Error(), "readback was unavailable") || ctr.entries[0].Value != "7200" {
		t.Fatal("unknown normalized value adopted for mutation")
	}
	// Explicit outside cleanup can resolve an uncertain lease without another set.
	ctr.entries = nil
	if err := change.Restore(t.Context()); err != nil || len(heldConfig(c)) != 0 {
		t.Fatal("previous native state was not reconciled")
	}
}

func TestSetConfigValidationAndMaskCanonicalization(t *testing.T) {
	for _, setting := range []ceph.ConfigSetting{{Section: "global|mon", Name: "debug_ms"}, {Section: "global.a", Name: "debug_ms"}, {Section: "osd", Name: "--option"}, {Section: "osd", Name: "debug_ms", Value: "bad\nvalue"}, {Section: "osd", Name: "debug_ms", Mask: "host:a/rack:b"}, {Section: "osd", Name: "debug_ms", Mask: "class:ssd/class:hdd"}} {
		ctr := &configFixture{}
		change, err := SetConfig(t.Context(), newConfigFixture(ctr), setting)
		if err == nil || change.state.refused == nil || len(ctr.calls) != 0 {
			t.Fatal("invalid setting reached Ceph")
		}
	}
	setting, err := overridehook.NormalizeConfigSetting(ceph.ConfigSetting{Section: "osd.0", Mask: "class:ssd/host:a", Name: "debug-ms"})
	if err != nil || overridehook.ConfigWho(setting) != "osd.0/host:a/class:ssd" || setting.Name != "debug_ms" {
		t.Fatal("mask/name canonicalization failed")
	}
}

// A refused call returns a handle that owns nothing: Restore returns nil
// without a lock or a native command, and the registry holds no key.
func TestSetConfigRefusalsReturnNotAppliedHandles(t *testing.T) {
	setting := ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	ctr := &configFixture{}
	own := newConfigFixture(ctr)
	terminated := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second, Closed: true})
	for name, tc := range map[string]struct {
		c       *ceph.Container
		ctx     context.Context
		setting ceph.ConfigSetting
	}{
		"canceled context":   {own, canceled, setting},
		"invalid section":    {own, t.Context(), ceph.ConfigSetting{Section: "bad", Name: "debug_ms"}},
		"terminated cluster": {terminated, t.Context(), setting},
	} {
		change, err := SetConfig(tc.ctx, tc.c, tc.setting)
		if err == nil || change == nil || change.state == nil || change.state.refused == nil || len(ctr.calls) != 0 {
			t.Fatalf("%s: handle %v, error %v, calls %v", name, change, err, ctr.calls)
		}
		// Hold the cluster lock: a not-applied Restore must not take it.
		servicehook.Lock(tc.c)
		done := make(chan error, 1)
		go func() { done <- change.Restore(t.Context()) }()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s: Restore of a not-applied handle = %v", name, err)
			}
		case <-time.After(time.Second):
			t.Errorf("%s: Restore of a not-applied handle waited for a lock", name)
		}
		servicehook.Unlock(tc.c)
		if len(heldConfig(tc.c)) != 0 {
			t.Errorf("%s: a refused call holds a key", name)
		}
	}
}

func TestSetConfigNilClusterIsInvalidRequestWithOp(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	// A nil cluster is reported before the context and the input.
	change, err := SetConfig(canceled, nil, ceph.ConfigSetting{Section: "bad"})
	var op *ceph.OperationError
	if change == nil || !errors.Is(err, ceph.ErrInvalidRequest) || !errors.As(err, &op) || op.Op != "override.SetConfig" || errors.Is(err, context.Canceled) {
		t.Fatalf("nil cluster: %v %v", change, err)
	}
	if err := change.Restore(t.Context()); err != nil {
		t.Fatalf("Restore of the not-applied handle: %v", err)
	}
	policy, err := SetMessengerPolicy(canceled, nil, ceph.MessengerPolicy{})
	if policy == nil || !errors.Is(err, ceph.ErrInvalidRequest) || !errors.As(err, &op) || op.Op != "override.SetMessengerPolicy" {
		t.Fatalf("nil cluster policy: %v %v", policy, err)
	}
}

// The reservation of a call that fails before the first write is settled: no
// key stays held and the key is free for a retry.
func TestSetConfigEarlyReturnsLeaveNoReservation(t *testing.T) {
	setting := ceph.ConfigSetting{Section: "osd", Name: "osd_max_backfills", Value: "2"}
	ctr := &configFixture{failDumpAt: 1}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, setting)
	if err == nil || change.state.refused == nil || len(heldConfig(c)) != 0 {
		t.Fatalf("failed read: %v %v", change, err)
	}
	change, err = SetConfig(t.Context(), c, setting)
	if err != nil || len(heldConfig(c)) != 1 {
		t.Fatalf("a freed key stayed refused: %v", err)
	}
	if again, err := SetConfig(t.Context(), c, setting); err == nil || err.Error() != "restore the existing configuration override first" || again.state.refused == nil {
		t.Fatalf("overlap: %v", err)
	}
	if err := change.Restore(t.Context()); err != nil || len(heldConfig(c)) != 0 {
		t.Fatalf("restore: %v", err)
	}
}

// A handle whose state is a copy of a restored predecessor's is stale: its
// key now maps to the successor, and Restore must refuse it without a native
// call or a change to the successor.
func TestSetConfigRestoreRefusesStaleTokens(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	setting := ceph.ConfigSetting{Section: "osd", Name: "osd_max_backfills", Value: "2"}
	first, err := SetConfig(t.Context(), c, setting)
	if err != nil {
		t.Fatal(err)
	}
	stale := &ConfigHandle{owner: c, setting: first.setting, state: &configState{previous: first.state.previous, applied: "2", known: true, lifecycle: lifecycle{token: first.state.token}}}
	if err := first.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	second, err := SetConfig(t.Context(), c, setting)
	if err != nil {
		t.Fatal(err)
	}
	before := len(ctr.calls)
	key := overridehook.ConfigKey(first.setting)
	if err := stale.Restore(t.Context()); err == nil || err.Error() != "configuration override is not tracked by this cluster" || len(ctr.calls) != before || heldConfig(c)[key] != second {
		t.Fatalf("a stale handle was not refused: %v", err)
	}
}

func TestSetConfigRestoreAfterTerminateIsRefusedAndKeepsTheEntry(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"})
	if err != nil {
		t.Fatal(err)
	}
	servicehook.Lock(c)
	testhelper.TestSetClosed(c, true)
	servicehook.Unlock(c)
	before := len(ctr.calls)
	if err := change.Restore(t.Context()); err == nil || len(ctr.calls) != before || len(heldConfig(c)) != 1 {
		t.Fatalf("restore after Terminate: %v", err)
	}
}

func TestSetConfigWaitsForTopologyOnlyUntilTheContextEnds(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	servicehook.Lock(c)
	short, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	started := time.Now()
	change, err := SetConfig(short, c, ceph.ConfigSetting{Section: "global", Name: "debug_ms", Value: "1"})
	servicehook.Unlock(c)
	if !errors.Is(err, context.DeadlineExceeded) || change.state.refused == nil || len(ctr.calls) != 0 || time.Since(started) > time.Second {
		t.Fatalf("configuration admission ignored the caller deadline: %v", err)
	}
}

func TestSetConfigConcurrentOverlapAdmitsOne(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	var wg sync.WaitGroup
	results := make([]*ConfigHandle, 8)
	errs := make([]error, len(results))
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"})
		}()
	}
	wg.Wait()
	applied := 0
	for i, change := range results {
		if change == nil {
			t.Fatal("a call returned a nil handle")
		}
		if errs[i] == nil {
			applied++
		}
	}
	if applied != 1 || len(heldConfig(c)) != 1 {
		t.Fatalf("%d overlapping calls applied, %d held", applied, len(heldConfig(c)))
	}
}

// commandsAfter returns the config set and rm commands that ctr received
// from index from on.
func commandsAfter(ctr *configFixture, from int) [][]string {
	var commands [][]string
	for _, call := range ctr.calls[from:] {
		if len(call) > 1 && (call[1] == "set" || call[1] == "rm") {
			commands = append(commands, call)
		}
	}
	return commands
}

// The MGR keeps an mgr/ key that a configuration update no longer carries,
// so removal alone leaves the running module with the override. An empty
// value erases it there first.
func TestSetConfigRestoresAbsentMGRModuleOptionThroughAnEmptyValue(t *testing.T) {
	for _, name := range []string{"mgr/balancer/mode", "mgr/alerts/x/smtp_password"} {
		t.Run(name, func(t *testing.T) {
			ctr := &configFixture{}
			c := newConfigFixture(ctr)
			change, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: name, Value: "none"})
			if err != nil {
				t.Fatal(err)
			}
			from := len(ctr.calls)
			if err := change.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := [][]string{{"config", "set", "mgr", name, "", "--force"}, {"config", "rm", "mgr", name}}
			if got := commandsAfter(ctr, from); !slices.EqualFunc(got, want, slices.Equal) {
				t.Fatalf("restoration commands = %q, want %q", got, want)
			}
			if len(ctr.entries) != 0 || len(heldConfig(c)) != 0 {
				t.Fatalf("restoration left %+v", ctr.entries)
			}
		})
	}
}

func TestSetConfigRestoresOtherKeysWithoutAnEmptyValue(t *testing.T) {
	cases := map[string]struct {
		entries []ceph.ConfigEntry
		setting ceph.ConfigSetting
		want    [][]string
	}{
		"absent MGR daemon option": {
			setting: ceph.ConfigSetting{Section: "mgr", Name: "mgr_stats_period", Value: "7"},
			want:    [][]string{{"config", "rm", "mgr", "mgr_stats_period"}},
		},
		"present module option": {
			entries: []ceph.ConfigEntry{{Section: "mgr", Name: "mgr/balancer/mode", Value: "upmap"}},
			setting: ceph.ConfigSetting{Section: "mgr", Name: "mgr/balancer/mode", Value: "none"},
			want:    [][]string{{"config", "set", "mgr", "mgr/balancer/mode", "upmap"}},
		},
		"absent module option overridden with the empty value": {
			setting: ceph.ConfigSetting{Section: "mgr", Name: "mgr/alerts/smtp_password", Value: ""},
			want:    [][]string{{"config", "rm", "mgr", "mgr/alerts/smtp_password"}},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctr := &configFixture{entries: slices.Clone(tc.entries)}
			c := newConfigFixture(ctr)
			change, err := SetConfig(t.Context(), c, tc.setting)
			if err != nil {
				t.Fatal(err)
			}
			from := len(ctr.calls)
			if err := change.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := commandsAfter(ctr, from); !slices.EqualFunc(got, tc.want, slices.Equal) {
				t.Fatalf("restoration commands = %q, want %q", got, tc.want)
			}
			if !slices.Equal(ctr.entries, tc.entries) {
				t.Fatalf("restored entries = %+v, want %+v", ctr.entries, tc.entries)
			}
		})
	}
}

func TestSetConfigModuleRestoreRetryAcceptsItsOwnEmptyValue(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	setting := ceph.ConfigSetting{Section: "mgr", Name: "mgr/balancer/mode", Value: "none"}
	change, err := SetConfig(t.Context(), c, setting)
	if err != nil {
		t.Fatal(err)
	}
	ctr.failAfter = "set --force"
	if err := change.Restore(t.Context()); err == nil {
		t.Fatal("lost reply of the empty module value hidden")
	}
	if len(ctr.entries) != 1 || ctr.entries[0].Value != "" || len(heldConfig(c)) != 1 {
		t.Fatalf("lost empty value reply: entries %+v", ctr.entries)
	}
	ctr.failAfter = ""
	from := len(ctr.calls)
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, want := commandsAfter(ctr, from), [][]string{{"config", "rm", "mgr", setting.Name}}; !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("retry commands = %q, want %q", got, want)
	}
	if len(ctr.entries) != 0 || len(heldConfig(c)) != 0 {
		t.Fatalf("retry left %+v", ctr.entries)
	}
}

func TestSetConfigModuleRestoreRefusesAnOutsideEditAfterItsEmptyValue(t *testing.T) {
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	setting := ceph.ConfigSetting{Section: "mgr", Name: "mgr/balancer/mode", Value: "none"}
	change, err := SetConfig(t.Context(), c, setting)
	if err != nil {
		t.Fatal(err)
	}
	ctr.failAfter = "set --force"
	if err := change.Restore(t.Context()); err == nil {
		t.Fatal("lost reply of the empty module value hidden")
	}
	ctr.failAfter = ""
	ctr.entries = []ceph.ConfigEntry{{Section: "mgr", Name: setting.Name, Value: "crush-compat"}}
	from := len(ctr.calls)
	if err := change.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("outside edit after the empty value was not refused: %v", err)
	}
	if got := commandsAfter(ctr, from); len(got) != 0 || ctr.entries[0].Value != "crush-compat" {
		t.Fatalf("outside edit overwritten: commands %q entries %+v", got, ctr.entries)
	}
}

// TestSetConfigKeepsLocalizedMGRIdentity sets and restores the localized
// Dashboard port of every form of MGR name, over an existing entry and over
// absence, and holds node-a and node_a as two overrides at once.
func TestSetConfigKeepsLocalizedMGRIdentity(t *testing.T) {
	for _, id := range []string{"node-a", "node.a", "NodeA", "7"} {
		t.Run(id, func(t *testing.T) {
			name := "mgr/dashboard/" + id + "/ssl_server_port"
			existing := ceph.ConfigEntry{Section: "mgr", Name: name, Value: "8080"}
			ctr := &configFixture{entries: []ceph.ConfigEntry{existing}}
			c := newConfigFixture(ctr)
			h, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: name, Value: "8443"})
			if err != nil {
				t.Fatal(err)
			}
			if len(ctr.entries) != 1 || ctr.entries[0].Name != name || ctr.entries[0].Value != "8443" {
				t.Fatalf("requested %s, stored %+v", name, ctr.entries)
			}
			if err := h.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(ctr.entries, []ceph.ConfigEntry{existing}) || len(heldConfig(c)) != 0 {
				t.Fatalf("restoration left %+v", ctr.entries)
			}
		})
	}
	ctr := &configFixture{}
	c := newConfigFixture(ctr)
	var handles []*ConfigHandle
	for _, id := range []string{"node-a", "node_a"} {
		h, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: "mgr/dashboard/" + id + "/ssl_server_port", Value: "8443"})
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		handles = append(handles, h)
	}
	if len(ctr.entries) != 2 || len(heldConfig(c)) != 2 {
		t.Fatalf("node-a and node_a share an entry or a reservation: %+v", ctr.entries)
	}
	for _, h := range handles {
		if err := h.Restore(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(ctr.entries) != 0 || len(heldConfig(c)) != 0 {
		t.Fatalf("restoration left %+v", ctr.entries)
	}
}

func TestSetConfigCollapsedManagerNames(t *testing.T) {
	const base = "mgr/dashboard/ssl_server_port"
	const a = "mgr/dashboard/a/ssl_server_port"
	const b = "mgr/dashboard/b/ssl_server_port"
	before := []ceph.ConfigEntry{
		{Section: "mgr", Name: a, Value: "8000"},
		{Section: "mgr", Mask: "class:ssd", Name: a, Value: "8001"},
		{Section: "mgr.a", Name: a, Value: "8002"},
	}
	ctr := &configFixture{entries: slices.Clone(before), collapseMGR: true}
	c := newConfigFixture(ctr)
	var handles []*ConfigHandle
	for _, name := range []string{base, a, b} {
		h, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: name, Value: "8443"})
		if err != nil {
			t.Fatalf("set %s: %v", name, err)
		}
		handles = append(handles, h)
	}
	if len(ctr.entries) != 5 || len(heldConfig(c)) != 3 {
		t.Fatal("manager and base options did not stay distinct")
	}
	// An edit of b must survive restoration of a and of the base option.
	last := &ctr.entries[len(ctr.entries)-1]
	if last.Name != b {
		t.Fatal("missing localized entry")
	}
	last.Value = "PRIVATE-EDIT"
	writes := len(ctr.writes())
	if err := handles[2].Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || strings.Contains(err.Error(), "PRIVATE") || len(ctr.writes()) != writes {
		t.Fatalf("outside edit not protected: %v", err)
	}
	for _, h := range handles[:2] {
		if err := h.Restore(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for i, e := range ctr.entries {
		if e.Name == b {
			if e.Value != "PRIVATE-EDIT" {
				t.Fatal("outside edit overwritten")
			}
			ctr.entries[i].Value = "8443"
		}
	}
	if err := handles[2].Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(heldConfig(c)) != 0 || len(ctr.entries) != len(before) {
		t.Fatal("restoration left entries or handles")
	}
	for _, e := range before {
		if !slices.Contains(ctr.entries, e) {
			t.Fatal("restoration changed prior or masked state")
		}
	}
}

func TestSetConfigRefusesAmbiguousManagerBeforeWrite(t *testing.T) {
	entry := ceph.ConfigEntry{Section: "mgr", Name: "mgr/dashboard/a/ssl_server_port", Value: "PRIVATE-OLD"}
	for name, ctr := range map[string]*configFixture{
		"unavailable before first write": {failPlain: true},
		"single alias":                   {entries: []ceph.ConfigEntry{entry}, collapseMGR: true, failPlain: true},
		"duplicate exact key":            {entries: []ceph.ConfigEntry{entry, entry}, collapseMGR: true},
	} {
		t.Run(name, func(t *testing.T) {
			before := slices.Clone(ctr.entries)
			c := newConfigFixture(ctr)
			h, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr", Name: entry.Name, Value: "PRIVATE-NEW"})
			if err == nil || strings.Contains(err.Error(), "PRIVATE") || h.Restore(t.Context()) != nil ||
				len(heldConfig(c)) != 0 || len(ctr.writes()) != 0 || !slices.Equal(before, ctr.entries) {
				t.Fatal("ambiguous entry was applied, retained, or disclosed")
			}
		})
	}
}
