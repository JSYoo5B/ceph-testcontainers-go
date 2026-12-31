package rgw_test

import (
	"context"
	"errors"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// Two gateways share the client.admin section. Each must answer for its own
// process, with the value it runs with rather than the stored one.
func TestRGWGatewayEffectiveConfig(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, client := harness.NewServiceCluster(t, opts...)
			const interval, threads = "rgw_lc_debug_interval", "rgw_thread_pool_size"
			store := func(name, value string) *override.ConfigHandle {
				t.Helper()
				change, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "client.admin", Name: name, Value: value})
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
					defer stop()
					if err := change.Restore(cleanup); err != nil {
						t.Error(err)
					}
				})
				if err != nil {
					t.Fatal(err)
				}
				return change
			}
			change := store(interval, "7")
			store(threads, "32")
			var gateways [2]*rgw.Gateway
			for i, name := range []string{"gateway-a", "gateway-b"} {
				var err error
				if gateways[i], err = rgw.Start(ctx, cluster, rgw.Config{Name: name, SkipUserCreation: true}); err != nil {
					t.Fatal(err)
				}
			}
			a, b := gateways[0], gateways[1]
			// read checks the value and that the named gateway's current
			// process gave it.
			read := func(g *rgw.Gateway, name, want string) ceph.EffectiveConfig {
				t.Helper()
				got, err := g.EffectiveConfig(ctx, name)
				if err != nil {
					t.Fatal(err)
				}
				state, err := g.State(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if got.Name != name || got.Value() != want || got.Daemon != "rgw."+g.DaemonName || got.ContainerID != g.GetContainerID() || got.StartedAt != state.StartedAt {
					t.Fatalf("%s of %s: %v value %q, want %q", name, g.DaemonName, got, got.Value(), want)
				}
				return got
			}
			for _, g := range gateways {
				read(g, interval, "7")
				// The fixture's command line hides the stored value.
				read(g, threads, "4")
				pollTimingSettings(t, ctx, g, map[string]int{interval: 7, threads: 4})
			}
			if stored := harness.ExecOutput(t, ctx, client, "ceph", "config", "get", "client.admin", threads); stored != "32" {
				t.Fatalf("stored %s = %q", threads, stored)
			}
			if _, err := a.EffectiveConfig(ctx, "rgw-lc-debug-interval"); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("noncanonical name: %v", err)
			}
			if got, err := a.EffectiveConfig(ctx, "rgw_tc_missing"); err == nil || errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("missing option: %v %v", got, err)
			}

			// A killed process leaves its socket file for the next one.
			before := read(a, interval, "7")
			grace := time.Duration(0)
			if err := a.Stop(ctx, &grace); err != nil {
				t.Fatal(err)
			}
			if got, err := a.EffectiveConfig(ctx, interval); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("stopped gateway answered: %v %v", got, err)
			}
			read(b, interval, "7")
			if err := a.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if after := read(a, interval, "7"); after.ContainerID != before.ContainerID || after.StartedAt == before.StartedAt {
				t.Fatalf("restart is not visible: %v then %v", before, after)
			}
			read(a, threads, "4")
			pollTimingSettings(t, ctx, a, map[string]int{interval: 7, threads: 4})
			if files := harness.ExecOutput(t, ctx, a, "sh", "-c", "ls /var/run/ceph/*.asok | wc -l"); files != "2" {
				t.Fatalf("restarted gateway has %s admin socket files, want its own and a stale one", files)
			}

			// Running gateways take the restored value over without a restart.
			if err := change.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			for _, g := range gateways {
				seen, err := harness.Observe(ctx, time.Minute, 30*time.Second, 200*time.Millisecond, func(ctx context.Context) (string, bool, error) {
					got, err := g.EffectiveConfig(ctx, interval)
					return got.Value(), got.Value() == "-1", err
				})
				if err != nil {
					t.Fatalf("restored %s of %s: last %q: %v", interval, g.DaemonName, seen.Value, err)
				}
			}
			if err := b.Remove(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := b.EffectiveConfig(ctx, interval); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("removed gateway: %v", err)
			}
			read(a, interval, "-1")
		})
	}
}
