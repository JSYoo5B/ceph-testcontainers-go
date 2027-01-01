package fault

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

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
			client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(server.URL, "http://")), mobycl.WithAPIVersion("1.51"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			docker := &testcontainers.DockerClient{Client: client}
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
			client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(server.URL, "http://")), mobycl.WithAPIVersion("1.51"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			ctx := t.Context()
			err = faulthook.WithTopology(ctx, c, func() error {
				if reason == "CPU limit" {
					if _, _, err := faulthook.Reserve(ctx, c, faulthook.CPULimit, "last"); err != nil {
						return err
					}
				}
				lease, err := applyProcesses(ctx, &testcontainers.DockerClient{Client: client}, Site{c}, "", true, true)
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
