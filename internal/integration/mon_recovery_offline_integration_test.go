package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// unpullableImage names a registry that no process serves.
const unpullableImage = "localhost:1/missing/ceph:none"

// TestMonitorOfflineTools edits and restores an acknowledged config-key value
// in one offline MON store, then checks the retained monmap, quorum and value
// after reopening. The CLI and tool use separate containers; the tool gets no
// network or separately supplied admin credentials.
func TestMonitorOfflineTools(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		if !t.Run(mode.Name, func(t *testing.T) { testMonitorOfflineTools(t, mode.Host) }) {
			return
		}
	}
}

func testMonitorOfflineTools(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithNoInitialOSDs().WithNoInitialManagers()))
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 2*time.Minute)
			defer done()
			if err := cluster.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	client := harness.ToolkitContainer(t, cluster)
	native := func(args ...string) ceph.NativeCommandResult {
		t.Helper()
		result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{Argv: args, Timeout: time.Minute, MaxStdout: 64 << 10, MaxStderr: 64 << 10})
		if err != nil || result.ExitCode != 0 {
			t.Fatalf("native command: %+v %v", result, err)
		}
		return result
	}
	const key = "offline-tool-recovery"
	const value = "acknowledged-monitor-store-value"
	native("ceph", "config-key", "set", key, value)
	before, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	beforeMap, _ := json.Marshal(before.MonMap)
	mons, err := cluster.Monitors(ctx)
	if err != nil || len(mons) != 3 {
		t.Fatalf("monitors %v %v", mons, err)
	}
	toolImage := harness.OfflineToolImage(t, cluster)
	// Ordinary MON attachments mount the whole volume and need no subpath.
	assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractKVStoreTool}, "", preflight.StateObserved)
	for _, mon := range mons {
		local, err := mon.LocalStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		detached, err := mon.Detach(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if detached.Name() != mon.DaemonName || detached.ClusterFSID() != before.MonMap.FSID {
			t.Fatal("detached identity changed")
		}
		if _, err := mon.Replace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("stale MON accepted Replace: %v", err)
		}
		// A failed image pull comes before the create request, so the handle
		// stays usable for a tool and for the Reopen below.
		if next, err := detached.Reopen(ctx, ceph.DaemonOptions{}.WithImage(unpullableImage)); next != nil || err == nil || !strings.Contains(err.Error(), "create MON") {
			t.Fatalf("Reopen from an image that cannot be pulled: %v %v", next, err)
		}
		tool, err := detached.OpenOfflineTool(ctx, toolImage)
		if err != nil {
			t.Fatal(err)
		}
		stale := *tool
		if err := stale.Close(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("copied tool close: %v", err)
		}
		run := func(args ...string) ceph.NativeCommandResult {
			t.Helper()
			result, err := tool.Run(ctx, ceph.NativeCommand{Argv: args, Timeout: time.Minute, MaxStdout: 64 << 10, MaxStderr: 64 << 10})
			if err != nil || result.ExitCode != 0 {
				t.Fatalf("offline tool: %+v %v", result, err)
			}
			return result
		}
		if _, err := detached.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("reopen while tool open: %v", err)
		}
		if _, err := detached.OpenOfflineTool(ctx, toolImage); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("duplicate tool: %v", err)
		}
		db := tool.StorePath() + "/store.db"
		run("ceph-kvstore-tool", "rocksdb", db, "get", "mon_config_key", key, "out", "/tmp/original-value")
		run("ceph-kvstore-tool", "rocksdb", db, "rm", "mon_config_key", key)
		missing, err := tool.Run(ctx, ceph.NativeCommand{Argv: []string{"ceph-kvstore-tool", "rocksdb", db, "exists", "mon_config_key", key}, Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096})
		if err != nil || missing.ExitCode == 0 {
			t.Fatalf("offline deletion not observed: %+v %v", missing, err)
		}
		run("ceph-kvstore-tool", "rocksdb", db, "set", "mon_config_key", key, "in", "/tmp/original-value")
		run("ceph-kvstore-tool", "rocksdb", db, "get", "mon_config_key", key, "out", "/tmp/restored-value")
		restored := run("cat", "/tmp/restored-value")
		if string(restored.Stdout) != value {
			t.Fatalf("offline restored value %q", restored.Stdout)
		}
		if _, err := tool.Run(ctx, ceph.NativeCommand{Argv: []string{"missing-offline-tool"}, Timeout: time.Second, MaxStdout: 4096, MaxStderr: 4096}); !errors.Is(err, ceph.ErrImageCapability) {
			t.Fatalf("missing tool not classified: %v", err)
		}
		canceled, stop := context.WithCancel(ctx)
		stop()
		if _, err := tool.Run(canceled, ceph.NativeCommand{Argv: []string{"sleep", "60"}, Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled tool run: %v", err)
		}
		deadline, end := context.WithTimeout(ctx, 250*time.Millisecond)
		interrupted, err := tool.Run(deadline, ceph.NativeCommand{Argv: []string{"sleep", "60"}, Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096})
		end()
		if !errors.Is(err, context.DeadlineExceeded) && !(errors.Is(err, ceph.ErrNativeCommandIncomplete) && interrupted.TimedOut) {
			t.Fatalf("interrupted tool run: %+v %v", interrupted, err)
		}
		if _, err := detached.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("interrupted tool released ownership: %v", err)
		}
		if err := tool.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := tool.Close(ctx); err != nil {
			t.Fatal(err)
		}
		nextTool, err := detached.OpenOfflineTool(ctx, toolImage)
		if err != nil {
			t.Fatal(err)
		}
		if err := stale.Close(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("stale close: %v", err)
		}
		if err := tool.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := detached.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("new reservation lost: %v", err)
		}
		if err := nextTool.Close(ctx); err != nil {
			t.Fatal(err)
		}
		reopened, err := detached.Reopen(ctx)
		if err != nil {
			t.Fatal(err)
		}
		current, err := reopened.LocalStatus(ctx)
		if err != nil || current.ElectionEpoch <= local.ElectionEpoch {
			t.Fatalf("local status across reopen: %+v -> %+v, %v", local, current, err)
		}
		if reopened.DaemonName != mon.DaemonName || reopened.GetContainerID() == mon.GetContainerID() {
			t.Fatal("MON was not reopened as a new generation")
		}
		if _, err := detached.OpenOfflineTool(ctx, toolImage); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("consumed detached handle accepted: %v", err)
		}
		if _, err := tool.Run(ctx, ceph.NativeCommand{Argv: []string{"true"}, Timeout: time.Second, MaxStdout: 4096, MaxStderr: 4096}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("stale tool accepted: %v", err)
		}
		// Reopen returns once the reopened MON is in the quorum. Its return
		// starts another election, which another member can join a few
		// seconds later, so the full quorum is waited for, not read once.
		topologyWaitLast(t, ctx, func(ctx context.Context) (bool, error) {
			after, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
			if err != nil {
				return false, err
			}
			if afterMap, _ := json.Marshal(after.MonMap); string(afterMap) != string(beforeMap) {
				t.Fatalf("MON identity changed: %+v", after)
			}
			if len(after.QuorumNames) != 3 || !slices.Contains(after.QuorumNames, mon.DaemonName) {
				return false, fmt.Errorf("quorum after reopening mon.%s: %+v", mon.DaemonName, after)
			}
			return true, nil
		})
		if got := strings.TrimSpace(string(native("ceph", "config-key", "get", key).Stdout)); got != value {
			t.Fatalf("recovered config-key %q", got)
		}
	}
	failed, err := cluster.AddMonitor(ctx, "d", ceph.DaemonOptions{}.WithImage(unpullableImage))
	if failed == nil || err == nil || !strings.Contains(err.Error(), "create MON") {
		t.Fatalf("AddMonitor from an image that cannot be pulled: %v %v", failed, err)
	}
	if err := failed.Remove(ctx); err != nil {
		t.Fatalf("remove the MON whose image could not be pulled: %v", err)
	}
	t.Logf("MON_OFFLINE_RECOVERY tool=%s host=%v fsid=%s monitors=3", toolImage, host, before.MonMap.FSID)
	if !host {
		testJoinWhileDetached(t, ctx, cluster)
	}
}

func testJoinWhileDetached(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	mons, err := cluster.Monitors(ctx)
	if err != nil || len(mons) != 3 || mons[0].DaemonName != "a" {
		t.Fatalf("expected three monitors starting with a: %v %v", mons, err)
	}
	old := mons[0].GetContainerID()
	detached, err := mons[0].Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wait := func(names ...string) {
		t.Helper()
		topologyWaitLast(t, ctx, func(ctx context.Context) (bool, error) {
			status, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
			if err != nil {
				return false, err
			}
			got := slices.Clone(status.QuorumNames)
			slices.Sort(got)
			if !slices.Equal(got, names) {
				return false, fmt.Errorf("quorum %v, want %v", got, names)
			}
			return true, nil
		})
	}
	wait("b", "c")
	if _, err := cluster.AddMonitor(ctx, "d"); err != nil {
		t.Fatal(err)
	}
	wait("b", "c", "d")
	if again, err := mons[0].Detach(ctx); err != nil || again != detached {
		t.Fatalf("repeat detach after join: %v", err)
	}
	next, err := detached.Reopen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if next.DaemonName != "a" || next.GetContainerID() == old {
		t.Fatal("expected a new generation of mon.a")
	}
	wait("a", "b", "c", "d")
	// A stopped member still owns its monmap address without a Detach.
	if err := next.Stop(ctx, nil); err != nil {
		t.Fatal(err)
	}
	wait("b", "c", "d")
	if _, err := cluster.AddMonitor(ctx, "e"); err != nil {
		t.Fatal(err)
	}
	wait("b", "c", "d", "e")
	if err := next.Start(ctx); err != nil {
		t.Fatal(err)
	}
	wait("a", "b", "c", "d", "e")
}
