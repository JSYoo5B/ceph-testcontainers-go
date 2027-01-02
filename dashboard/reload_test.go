package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/moby/moby/api/types/container"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// listenerCLI models when one manager's dashboard module reads its stored
// certificate: when the manager loads the module, and again only while the
// module waits for a complete pair. TestDashboardStoredCertificate checks that
// rule against Ceph.
type listenerCLI struct {
	*restoreCLI
	enabled bool
	// served is the certificate the listener presents, empty while it waits.
	served string
	// restarts counts the manager restarts that membership changes caused.
	restarts int
	// failEnable fails that many enable commands before they take effect.
	failEnable int
	standbys   []string
}

func (f *listenerCLI) GetContainerID() string { return "dashboard-listener" }

func (f *listenerCLI) State(context.Context) (*container.State, error) {
	return &container.State{Running: true}, nil
}

// poll is the waiting module's repeated read of its configuration.
func (f *listenerCLI) poll() {
	if f.enabled && f.served == "" && f.keys[privateKeyKey] != "" {
		f.served = f.keys[certificateKey]
	}
}

func (f *listenerCLI) setModule(enabled bool) {
	if f.enabled != enabled {
		f.enabled, f.served = enabled, ""
		f.restarts++
		f.poll()
	}
}

func (f *listenerCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	return clustertest.Supervise(ctx, args, opts, f.exec)
}

func (f *listenerCLI) exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	reply := func(value any) (int, io.Reader, error) {
		data, err := json.Marshal(value)
		if err != nil {
			return 0, nil, err
		}
		return clustertest.Reply(args, 0, data)
	}
	refuse := func(reason string) (int, io.Reader, error) {
		command := clustertest.ModuleArgs(args)
		refused := clustertest.CannedCommandContainer{Fail: strings.Join(command, " "), FailCode: 1, FailReason: reason}
		return refused.Exec(ctx, args)
	}
	enabled, disabled := []string{}, []map[string]string{}
	if f.enabled {
		enabled = append(enabled, "dashboard")
	} else {
		disabled = append(disabled, map[string]string{"name": "dashboard"})
	}
	switch command := strings.Join(clustertest.ModuleArgs(args), " "); command {
	case "mgr module ls --format json":
		return reply(map[string]any{"enabled_modules": enabled, "always_on_modules": []string{}, "disabled_modules": disabled})
	case "mgr dump --format json":
		standbys := []map[string]any{}
		for i, name := range f.standbys {
			standbys = append(standbys, map[string]any{"name": name, "gid": 9000 + i})
		}
		return reply(map[string]any{"epoch": 1, "available": true, "active_name": "a", "active_gid": 100 + f.restarts, "services": map[string]string{}, "standbys": standbys,
			"modules": enabled, "available_modules": []map[string]any{{"name": "dashboard", "can_run": true, "error_string": ""}}})
	case "mgr services --format json":
		return reply(map[string]string{})
	case "mgr module enable dashboard":
		if f.failEnable > 0 {
			f.failEnable--
			return refuse("Error EINVAL: injected enable failure")
		}
		f.setModule(true)
		return reply(map[string]string{})
	case "mgr module disable dashboard":
		f.setModule(false)
		return reply(map[string]string{})
	case "config-key ls --format json":
		return reply(slices.Collect(maps.Keys(f.keys)))
	case "dashboard get-jwt-token-ttl":
		if !f.enabled {
			return refuse("Error ENOTSUP: module dashboard is not enabled")
		}
		return reply(28800)
	}
	return f.restoreCLI.Exec(ctx, args, opts...)
}

// AttachExec applies a write once its whole input arrived.
func (f *listenerCLI) AttachExec(_ context.Context, cmd, _ []string) (supervised.Attachment, error) {
	key := ""
	switch line := strings.Join(cmd, " "); {
	case strings.Contains(line, "dashboard set-ssl-certificate -i -") && f.enabled:
		key = certificateKey
	case strings.Contains(line, "dashboard set-ssl-certificate-key -i -") && f.enabled:
		key = privateKeyKey
	case strings.Contains(line, "config-key set "+certificateKey+" -i -"):
		key = certificateKey
	case strings.Contains(line, "config-key set "+privateKeyKey+" -i -"):
		key = privateKeyKey
	default:
		return supervised.Attachment{}, errors.New("expected a certificate write that the module state allows")
	}
	reader, writer := io.Pipe()
	in := &settledProbeInput{inputLifetimeStream: inputLifetimeStream{output: writer}}
	in.complete = func() {
		f.keys[key] = in.String()
		f.poll()
	}
	return supervised.Attachment{Input: in, Output: reader, ExitCode: func(context.Context) (int, error) { return 0, nil },
		Release: func() { _ = reader.Close() }}, nil
}

func newListenerState(enabled bool, keys map[string]string) (*listenerCLI, *state) {
	f := &listenerCLI{restoreCLI: &restoreCLI{keys: maps.Clone(keys)}, standbys: []string{"b"}}
	f.setModule(enabled)
	f.restarts = 0
	s := dashboardRestoreState(f.restoreCLI)
	s.cluster = testhelper.TestCluster(f, testhelper.TestConfig{StartupTimeout: 20 * time.Second})
	return f, s
}

// serveDashboard runs the part of Start that decides which certificate the
// listeners present.
func serveDashboard(t *testing.T, s *state) error {
	t.Helper()
	observer, err := ceph.Observe(s.cluster)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := readPriorListener(t.Context(), s.cluster, observer)
	if err != nil {
		return err
	}
	if err := s.claim(t.Context(), prior); err != nil {
		return err
	}
	return s.serve(t.Context(), prior, runWithInput)
}

// TestListenerPresentsInstalledThenPriorCertificate covers every combination
// of an enabled module and stored entries, and how often each restarts the
// managers: a cluster without a listener that already serves gets no restart
// beyond the one that enabling the module causes.
func TestListenerPresentsInstalledThenPriorCertificate(t *testing.T) {
	pair := map[string]string{certificateKey: "old-cert", privateKeyKey: "old-key"}
	for _, test := range []struct {
		name            string
		enabled         bool
		keys            map[string]string
		start, restored int
	}{
		{name: "disabled, nothing stored", keys: map[string]string{}, start: 1, restored: 1},
		{name: "disabled, pair stored", keys: pair, start: 1, restored: 1},
		{name: "enabled, nothing stored", enabled: true, keys: map[string]string{}, start: 0, restored: 2},
		{name: "enabled, only a certificate stored", enabled: true, keys: map[string]string{certificateKey: "old-cert"}, start: 0, restored: 2},
		{name: "enabled, pair stored", enabled: true, keys: pair, start: 2, restored: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, s := newListenerState(test.enabled, test.keys)
			before := f.served
			if err := serveDashboard(t, s); err != nil {
				t.Fatal(err)
			}
			if f.served != string(s.cert) || f.restarts != test.start {
				t.Fatalf("after Start the listener presents %q after %d restarts, want %q after %d", f.served, f.restarts, s.cert, test.start)
			}
			f.restarts = 0
			if err := s.restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if f.served != before || f.enabled != test.enabled || !maps.Equal(f.keys, test.keys) || f.restarts != test.restored {
				t.Fatalf("after Restore the listener presents %q, want %q; enabled=%t, stored entries restored=%t, %d restarts, want %d",
					f.served, before, f.enabled, maps.Equal(f.keys, test.keys), f.restarts, test.restored)
			}
			if err := s.restore(t.Context()); err != nil || f.restarts != test.restored {
				t.Fatalf("repeated Restore: %d restarts, %v", f.restarts, err)
			}
		})
	}
}

// TestRestoreResumesModuleThatStartLeftDisabled fails the enable command
// while Start holds a previously enabled module disabled.
func TestRestoreResumesModuleThatStartLeftDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := map[string]string{certificateKey: "old-cert", privateKeyKey: "old-key"}
		f, s := newListenerState(true, pair)
		testhelper.TestSetStartupTimeout(s.cluster, time.Second)
		f.failEnable = 1 << 20
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		prior := priorListener{enabled: true, stored: true}
		if err := s.claim(ctx, prior); err != nil {
			t.Fatal(err)
		}
		if err := s.serve(ctx, prior, runWithInput); err == nil || f.enabled {
			t.Fatalf("serve with a failing enable: enabled=%t err=%v", f.enabled, err)
		}
		if err := s.restore(t.Context()); err == nil || s.registry.active != s {
			t.Fatalf("Restore released a module it could not enable: %v", err)
		}
		f.failEnable = 0
		testhelper.TestSetStartupTimeout(s.cluster, 20*time.Second)
		if err := s.restore(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !f.enabled || f.served != "old-cert" || !maps.Equal(f.keys, pair) || s.registry.active != nil {
			t.Fatalf("after Restore enabled=%t, the listener presents %q, active=%t", f.enabled, f.served, s.registry.active != nil)
		}
	})
}

// TestStartRefusesHeldModuleBeforeChanges holds the module disabled with
// another handle. That handle restarts the listeners when it is restored, so
// a refused Start must leave everything that they load untouched.
func TestStartRefusesHeldModuleBeforeChanges(t *testing.T) {
	pair := map[string]string{certificateKey: "old-cert", privateKeyKey: "old-key"}
	for _, test := range []struct {
		name string
		host bool
		keys map[string]string
	}{
		{name: "bridge, pair stored", keys: pair},
		{name: "bridge, nothing stored", keys: map[string]string{}},
		{name: "host, pair stored", host: true, keys: pair},
		{name: "host, nothing stored", host: true, keys: map[string]string{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, s := newListenerState(true, test.keys)
			if test.host {
				s.cluster = testhelper.TestCluster(f, testhelper.TestConfig{StartupTimeout: 20 * time.Second, HostNetwork: true, PublicAddress: "127.0.0.1"})
			}
			before := f.served
			held, err := override.SetMGRModule(t.Context(), s.cluster, "dashboard", false)
			if err != nil {
				t.Fatal(err)
			}
			err = s.start(t.Context())
			if err == nil || !strings.Contains(err.Error(), "restore the existing MGR module override first") {
				t.Errorf("Start with a held module: %v", err)
			}
			if !maps.Equal(f.keys, test.keys) || len(s.settings) != 0 || f.restarts != 1 {
				t.Errorf("the refused Start changed the cluster: stored entries unchanged=%t, %d listener options, %d restarts",
					maps.Equal(f.keys, test.keys), len(s.settings), f.restarts)
			}
			if err := held.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := s.restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if f.served != before || !f.enabled || !maps.Equal(f.keys, test.keys) {
				t.Errorf("after both restorations enabled=%t, the listener presents %q, want %q", f.enabled, f.served, before)
			}
		})
	}
}

func TestStartRefusesCertificateOfOneManager(t *testing.T) {
	for _, name := range []string{"mgr/dashboard/a/crt", "mgr/dashboard/b/key"} {
		t.Run(name, func(t *testing.T) {
			keys := map[string]string{name: "one manager's value"}
			f, s := newListenerState(true, keys)
			if err := serveDashboard(t, s); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), name) {
				t.Fatalf("want a refusal that names %s, got %v", name, err)
			}
			if f.restarts != 0 || !maps.Equal(f.keys, keys) {
				t.Fatalf("the refusal changed the cluster: %d restarts, entries unchanged=%t", f.restarts, maps.Equal(f.keys, keys))
			}
		})
	}
	// An entry of a manager that is not registered is never read.
	f, s := newListenerState(true, map[string]string{"mgr/dashboard/gone/crt": "stale"})
	if err := serveDashboard(t, s); err != nil || f.served != string(s.cert) {
		t.Fatalf("entry of an unregistered manager: presents %q, %v", f.served, err)
	}
}
