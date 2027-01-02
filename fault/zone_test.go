package fault

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func TestZoneLeaseRetriesPartialRecovery(t *testing.T) {
	var first, second int
	lease := &ZoneLease{undo: []func(context.Context) error{
		func(context.Context) error { first++; return nil },
		func(ctx context.Context) error { second++; return ctx.Err() },
	}}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := lease.Restore(canceled); !errors.Is(err, context.Canceled) || first != 1 || second != 1 {
		t.Fatalf("partial restore %d/%d: %v", first, second, err)
	}
	if err := lease.Restore(t.Context()); err != nil || second != 2 {
		t.Fatalf("retry %d: %v", second, err)
	}
}

func TestZoneLeaseRecoversMonitorsFirst(t *testing.T) {
	failed := errors.New("MON start failed")
	monErr := failed
	var calls []string
	lease := &ZoneLease{
		monitors: []func(context.Context) error{
			func(context.Context) error { calls = append(calls, "mon.a"); return nil },
			func(context.Context) error { calls = append(calls, "mon.b"); return monErr },
		},
		undo: []func(context.Context) error{
			func(context.Context) error { calls = append(calls, "mgr"); return nil },
		},
	}
	if err := lease.Restore(t.Context()); !errors.Is(err, failed) || !slices.Equal(calls, []string{"mon.b", "mon.a"}) {
		t.Fatalf("restore with a failed MON %v: %v", calls, err)
	}
	monErr, calls = nil, nil
	if err := lease.Restore(t.Context()); err != nil || !slices.Equal(calls, []string{"mon.b", "mon.a", "mgr"}) {
		t.Fatalf("retry %v: %v", calls, err)
	}
}

func TestZoneFaultRequiresCluster(t *testing.T) {
	for _, apply := range []func(context.Context, *ceph.Container, string) (*ZoneLease, error){IsolateZone, PauseZone, CrashZone} {
		if lease, err := apply(t.Context(), nil, "a"); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
			t.Fatalf("missing cluster: %v %v", lease, err)
		}
	}
}

// processEngine connects to server as a Docker engine.
func processEngine(server *httptest.Server) processConnector {
	return func(context.Context) (*testcontainers.DockerClient, error) {
		client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(server.URL, "http://")), mobycl.WithAPIVersion("1.51"))
		if err != nil {
			return nil, err
		}
		return &testcontainers.DockerClient{Client: client}, nil
	}
}

func TestZoneRecoveryRetriesOwnStartOnly(t *testing.T) {
	for _, tc := range []struct {
		name              string
		lostReply, verify bool
	}{
		{"acknowledged then verification fails", false, true},
		{"lost reply then exit", true, false},
		{"lost reply then verification fails before exit", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var starts atomic.Int32
			var running atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/containers/osd/json"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"Id":"osd","State":{"Running":%t,"StartedAt":"run%d"}}`, running.Load(), starts.Load())
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/containers/osd/start"):
					starts.Add(1)
					running.Store(true)
					if tc.lostReply && starts.Load() == 1 {
						// Docker committed the start but the caller got no response.
						panic(http.ErrAbortHandler)
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					t.Errorf("unexpected Docker call %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			docker, err := processEngine(server)(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = docker.Close() }()
			failed := errors.New("post-start verification failed")
			p := &zoneProcess{cluster: pauseCluster(), ctr: pauseTestContainer{id: "osd"}, id: "osd", crash: true, start: "older", pin: func(_ context.Context, verify bool) error {
				if verify && starts.Load() == 1 {
					return failed
				}
				return nil
			}}
			if err := p.restoreWithDocker(t.Context(), docker); err == nil || starts.Load() != 0 {
				t.Fatalf("foreign generation accepted: %v", err)
			}
			p.start = "run0"
			if tc.lostReply {
				if err := p.restoreWithDocker(t.Context(), docker); err == nil || errors.Is(err, failed) || starts.Load() != 1 {
					t.Fatalf("lost reply: %v, starts %d", err, starts.Load())
				}
			}
			if tc.verify {
				if err := p.restoreWithDocker(t.Context(), docker); !errors.Is(err, failed) {
					t.Fatalf("verification: %v", err)
				}
			}
			running.Store(false)
			if err := p.restoreWithDocker(t.Context(), docker); err != nil || starts.Load() != 2 || !p.done {
				t.Fatalf("retry: %v, starts %d", err, starts.Load())
			}
		})
	}
}

func TestCrashAdmissionChecksLastDaemonBeforeKillingFirst(t *testing.T) {
	for _, reason := range []string{"stopped", "paused", "CPU limit"} {
		t.Run(reason, func(t *testing.T) {
			c := pauseCluster()
			testhelper.TestReplaceOSDs(c, map[int]*ceph.OSDContainer{
				0: {Container: pauseTestContainer{id: "first"}},
				1: {Container: pauseTestContainer{id: "last"}},
			})
			var inspected atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/json") {
					t.Errorf("unexpected operation before refusal: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				id := "first"
				if strings.HasSuffix(r.URL.Path, "/last/json") {
					id = "last"
				}
				inspected.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"Id":%q,"State":{"Running":%t,"Paused":%t,"StartedAt":"run"}}`, id, id != "last" || reason != "stopped", id == "last" && reason == "paused")
			}))
			defer server.Close()
			ctx := t.Context()
			err := faulthook.WithTopology(ctx, c, func() error {
				if reason == "CPU limit" {
					if _, _, err := faulthook.Reserve(ctx, c, faulthook.CPULimit, "last"); err != nil {
						return err
					}
				}
				lease, err := applyProcesses(ctx, processEngine(server), Site{c}, "", true, true)
				if lease != nil {
					t.Fatal("unexpected partial lease")
				}
				return err
			})
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), reason) || inspected.Load() != 2 || len(testhelper.TestFaults(c, faulthook.ContainerPause)) != 0 {
				t.Fatalf("admission: %v, inspected %d", err, inspected.Load())
			}
		})
	}
}

// daemonState is one daemon of the engine in TestPartialProcessFault.
type daemonState struct {
	running, paused bool
	starts          int
}

// The fault of the second of three daemons is refused, or is made and its reply
// is lost. The third daemon receives nothing and is free again.
func TestPartialProcessFaultRestoresEveryEffect(t *testing.T) {
	for _, crash := range []bool{false, true} {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("crash %t, reply lost %t", crash, lost), func(t *testing.T) {
				var mu sync.Mutex
				daemons := map[string]*daemonState{"a": {running: true}, "b": {running: true}, "c": {running: true}}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					parts := strings.Split(r.URL.Path, "/")
					id, action := parts[len(parts)-2], parts[len(parts)-1]
					daemon := daemons[id]
					if daemon == nil {
						t.Errorf("unexpected Docker call %s", r.URL.Path)
						http.NotFound(w, r)
						return
					}
					faulted := action == "pause" || action == "kill"
					if faulted && id == "b" && !lost {
						http.Error(w, `{"message":"cannot signal the container"}`, http.StatusInternalServerError)
						return
					}
					switch action {
					case "json":
						w.Header().Set("Content-Type", "application/json")
						_, _ = fmt.Fprintf(w, `{"Id":%q,"State":{"Running":%t,"Paused":%t,"StartedAt":"run%d"}}`, id, daemon.running, daemon.paused, daemon.starts)
						return
					case "pause", "unpause":
						daemon.paused = action == "pause"
					case "kill":
						daemon.running = false
					case "start":
						daemon.running = true
						daemon.starts++
					default:
						t.Errorf("unexpected Docker call %s", r.URL.Path)
					}
					if faulted && id == "b" {
						panic(http.ErrAbortHandler)
					}
					w.WriteHeader(http.StatusNoContent)
				}))
				defer server.Close()
				state := func(id string) daemonState {
					mu.Lock()
					defer mu.Unlock()
					return *daemons[id]
				}
				affected := func(id string) bool { return state(id).paused || !state(id).running }

				// Without a control container: the address check of a MON needs Docker.
				c := testhelper.TestCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second})
				testhelper.TestReplaceOSDs(c, map[int]*ceph.OSDContainer{
					0: {Container: pauseTestContainer{id: "a"}},
					1: {Container: pauseTestContainer{id: "b"}},
					2: {Container: pauseTestContainer{id: "c"}},
				})
				var lease *ZoneLease
				err := faulthook.WithTopology(t.Context(), c, func() (err error) {
					lease, err = applyProcesses(t.Context(), processEngine(server), Site{c}, "", crash, true)
					return err
				})
				if err == nil || lease == nil || len(lease.processes) != 2 || lease.processes[0].id != "a" || lease.processes[1].id != "b" {
					t.Fatalf("partial lease %+v: %v", lease, err)
				}
				if !affected("a") || affected("b") != lost || affected("c") {
					t.Fatalf("after the failure: a %+v, b %+v, c %+v", state("a"), state("b"), state("c"))
				}
				held := testhelper.TestFaults(c, faulthook.ContainerPause)
				if len(held) != 2 || held["a"] != lease.processes[0] || held["b"] != lease.processes[1] {
					t.Fatalf("the cluster holds %v, want both effects and not the third daemon", held)
				}
				if err := lease.Restore(t.Context()); err != nil {
					t.Fatal(err)
				}
				for _, id := range []string{"a", "b", "c"} {
					if affected(id) {
						t.Errorf("Restore left %s at %+v", id, state(id))
					}
				}
				if crash && (state("a").starts != 1 || state("c").starts != 0) {
					t.Errorf("Restore started a %d and c %d times", state("a").starts, state("c").starts)
				}
			})
		}
	}
}
