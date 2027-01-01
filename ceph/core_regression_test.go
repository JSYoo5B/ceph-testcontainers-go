package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestStoredModuleOptionCase(t *testing.T) {
	const name = "mgr/dashboard/RGW_API_ACCESS_KEY"
	const row = `{"section":"mgr","name":"` + name + `","value":"value"}`
	entries, err := decodeConfiguration([]byte("[" + row + "," + strings.ToLower(row) + "]"))
	if err != nil || len(entries) != 2 || entries[0].Name != name {
		t.Fatalf("entries %v: %v", entries, err)
	}
	if _, err := decodeConfiguration([]byte("[" + row + "," + row + "]")); err == nil {
		t.Fatal("duplicate accepted")
	}
	if _, err := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: name}); err == nil {
		t.Fatal("setter accepted uppercase")
	}
}

func TestManagerDeliveryWithoutSession(t *testing.T) {
	c, _, _, _ := managerLifecycleFixture()
	c.members.roster.manager("a").terminated = true
	c.members.roster.manager("b").Container = nil
	managers, err := c.Managers(t.Context())
	if err != nil || len(managers) != 2 {
		t.Fatalf("listing: %v %v", managers, err)
	}
	for _, m := range managers {
		if err := (overrideHooks{}).WaitMGRConfigDelivery(t.Context(), c, m.DaemonName, "marker", "1"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRunRetainsClockHelperOwner(t *testing.T) {
	old := clockHelperFiles
	t.Cleanup(func() { clockHelperFiles = old })
	var label string
	clockHelperFiles = func(_ context.Context, _, owner string) ([]byte, []byte, error) {
		label = owner
		return nil, nil, errClockHelperRemoval
	}
	c, err := Run(t.Context(), testImage, WithClockConfig(ClockConfig{}.WithHelperImage("helper:v1")), expiredStartup())
	if !errors.Is(err, errClockHelperRemoval) || c == nil || label == "" || c.startup.owner != label {
		t.Fatalf("lost helper owner: %v", err)
	}
}

func TestBarrierReportsIdentityRemovalFailure(t *testing.T) {
	failure := errors.New("auth rm failed")
	m := monitorSettling{
		commandResult: func(context.Context, int, int, ...string) (supervised.Result, error) { return supervised.Result{}, nil },
		command:       func(context.Context, ...string) ([]byte, error) { return nil, failure },
	}
	if err := m.barrier(t.Context(), monitorRoute{}, nil); !errors.Is(err, failure) || !strings.Contains(err.Error(), "client.tc-key-rotation-") {
		t.Fatalf("cleanup: %v", err)
	}
}

func TestRefreshGetsFullTimeoutAfterTopologyLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, control := newMonitorConfigFixture()
		c.mu.Lock()
		control.afterRead = func() { time.Sleep(800 * time.Millisecond) }
		done := make(chan error, 1)
		go func() { done <- c.RefreshMonitorConfig(t.Context()) }()
		time.Sleep(900 * time.Millisecond)
		c.mu.Unlock()
		if err := <-done; err != nil || control.writes == 0 {
			t.Fatalf("refresh: %v, writes %d", err, control.writes)
		}
	})
}

func TestReplaceAndRemoveQuorum(t *testing.T) {
	for _, tc := range []struct {
		members int
		votes   []string
		safe    bool
	}{
		{1, []string{"a"}, false}, {2, []string{"a", "b"}, false}, {3, []string{"a", "b"}, false}, {3, []string{"a", "c"}, true}, {3, []string{"a", "b", "c"}, true},
	} {
		control := &monitorLifecycleControl{members: []string{"a", "b", "c"}[:tc.members], quorum: tc.votes}
		cluster := monitorLifecycleFixture(control)
		name := "a"
		if tc.members > 1 {
			name = "b"
			cluster.members.roster.addMonitor(name, &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: name})
		}
		replace := cluster.monitorReplacementQuorum(t.Context(), name)
		remove := monitorHandle(t, t.Context(), cluster, name).Remove(t.Context())
		if (replace == nil) != tc.safe || (remove == nil) != tc.safe {
			t.Errorf("%+v: replace %v, remove %v", tc, replace, remove)
		}
	}
}

func TestFeatureClientRetryRetainsFailedCleanup(t *testing.T) {
	c := &Container{}
	c.settings.startupTimeout = time.Second
	partial := &monitorLifecycleDaemon{terminateErr: errors.New("cleanup failed")}
	c.toolkit.markAttempted()
	c.toolkit.publish(partial)
	f := c.featureClient()
	f.facts = func() ClusterFacts { return ClusterFacts{Images: ImageSet{Essential: "essential", Client: "client"}} }
	for i := 1; i <= 2; i++ {
		if _, err := f.startedContainer(t.Context()); !errors.Is(err, partial.terminateErr) || partial.terminations != i || c.toolkit.current() != partial {
			t.Fatalf("retry %d: %v", i, err)
		}
	}
}

func TestClientConfigEveryVerb(t *testing.T) {
	client := ClientConfig{name: "client.reader", keyring: []byte("KEY")}
	for _, v := range []any{client, &client} {
		for _, verb := range []string{"%v", "%#v", "%+v", "%s", "%x", "%q", "%d", "%c", "%t", "%b", "%o", "%e", "%f"} {
			if fmt.Sprintf(verb, v) != client.String() {
				t.Errorf("%T %s did not print the label", v, verb)
			}
		}
	}
}

func TestInternalCredentialFormatting(t *testing.T) {
	for _, v := range []any{clientRecord{keyring: []byte("KEY")}, &bootstrapRecord{keyring: []byte("KEY")}} {
		for _, verb := range []string{"%#v", "%d", "%c", "%t"} {
			if fmt.Sprintf(verb, v) != "[REDACTED]" {
				t.Errorf("%T exposed fields through %s", v, verb)
			}
		}
	}
}
