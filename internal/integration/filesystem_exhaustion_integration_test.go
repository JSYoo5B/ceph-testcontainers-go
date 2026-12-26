//go:build all || (integration && (!ci || (ci_recovery && (!ci_batch || ci_batch_scratch_tmpfs))))

//ci: timeout=20m job-timeout=30 image-roles=essential,client

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func TestFilesystemExhaustion(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		if !t.Run(mode.Name, func(t *testing.T) { testFilesystemExhaustion(t, mode.Host) }) {
			return
		}
	}
}

func testFilesystemExhaustion(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2).WithMonitorCount(3)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithFilesystemLimit(512<<20).WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithFilesystemLimit(128<<20)))
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	c, err := ceph.Run(ctx, image, opts...)
	if c != nil {
		t.Cleanup(func() {
			done, stop := context.WithTimeout(context.Background(), 2*time.Minute)
			defer stop()
			if err := c.Terminate(done); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	client := harness.ToolkitContainer(t, c)
	native := func(input []byte, args ...string) ceph.NativeCommandResult {
		t.Helper()
		cmd := ceph.NativeCommand{Argv: args, Timeout: time.Minute, MaxStdout: 2 << 20, MaxStderr: 64 << 10}
		result, err := capacityNative(ctx, c, client, cmd, input)
		if err != nil || result.ExitCode != 0 {
			t.Fatalf("native %s: exit=%d err=%v stderr=%s", args[0], result.ExitCode, err, result.Stderr)
		}
		return result
	}
	pool, err := c.CreatePool(ctx, ceph.PoolConfig{Name: "filesystem-fault", Application: "rados", Replicas: 2, MinSize: 1, PGNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("known-file-capacity-payload"), 32768)
	native(payload, "rados", "-p", pool.Name, "put", "seed", "-")
	osds, err := c.OSDs(ctx)
	if err != nil || len(osds) != 2 {
		t.Fatalf("OSDs: %v %v", osds, err)
	}
	// A bounded attempt is explicitly unreached. It cannot affect its sibling.
	small, err := osds[1].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 64 << 10, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := small.Status(ctx)
	if err != nil || sibling.Outcome != "unreached" || !sibling.Closed {
		t.Fatalf("budget outcome: %+v %v", sibling, err)
	}
	if _, err := osds[1].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 64 << 10, Timeout: time.Second}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("overlap: %v", err)
	}
	copyOfSmall := *small
	if err := copyOfSmall.Release(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := osds[1].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 4096, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := small.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if status, err := next.Status(ctx); err != nil || status.Released {
		t.Fatalf("old handle disturbed next fill: %+v %v", status, err)
	}
	if err := next.Release(ctx); err != nil {
		t.Fatal(err)
	}
	fill, err := osds[0].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 512 << 20, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	full, err := fill.Status(ctx)
	if err != nil || full.Outcome != "byte-ceiling" || !full.Closed || full.AtRefusal == nil || full.AtRefusal.AvailableBytes != 0 || full.Before.Device == sibling.Before.Device {
		t.Fatalf("OSD ceiling/isolation: %+v %v", full, err)
	}
	t.Logf("OSD native allocation: %+v", full)
	// Force real daemon I/O, without changing full ratios. The full store may
	// abort or hold the write; an accepted write is not itself a failure of the
	// outer-filesystem condition, since it can overwrite already allocated pages.
	result, writeErr := capacityNative(ctx, c, client, ceph.NativeCommand{Argv: []string{"rados", "-p", pool.Name, "put", "during-fault", "-"}, Timeout: 15 * time.Second, MaxStdout: 1024, MaxStderr: 64 << 10}, payload)
	t.Logf("client during full OSD: exit=%d err=%v stderr=%s", result.ExitCode, writeErr, result.Stderr)
	state, stateErr := osds[0].State(ctx)
	if stateErr != nil || state == nil || state.OOMKilled {
		t.Fatalf("OSD outcome is unknown or OOM: %+v %v", state, stateErr)
	}
	t.Logf("full OSD state: running=%t exit=%d oom=%t", state.Running, state.ExitCode, state.OOMKilled)

	if err := fill.Release(ctx); err != nil {
		t.Fatal(err)
	}
	released, err := fill.Status(ctx)
	if err != nil || !released.Released || released.After.AvailableBytes <= full.After.AvailableBytes {
		t.Fatalf("capacity did not recover: %+v %v", released, err)
	}
	restartCapacityDaemon(t, ctx, osds[0])
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if got := native(nil, "rados", "-p", pool.Name, "get", "seed", "-").Stdout; !bytes.Equal(got, payload) {
		t.Fatal("acknowledged OSD payload changed")
	}
	if writeErr == nil && result.ExitCode == 0 {
		if got := native(nil, "rados", "-p", pool.Name, "get", "during-fault", "-").Stdout; !bytes.Equal(got, payload) {
			t.Fatal("write acknowledged during fault changed after recovery")
		}
	}
	// MONs use independent filesystems as well. Observe exact native membership
	// and acknowledged state after the selected daemon restarts.
	native(nil, "ceph", "config-key", "set", "capacity-seed", "known-monitor-value")
	before, err := harness.ObserveCluster(c).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mons, err := c.Monitors(ctx)
	if err != nil || len(mons) != 3 {
		t.Fatalf("MONs: %v %v", mons, err)
	}
	monfill, err := mons[1].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 128 << 20, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	monfull, err := monfill.Status(ctx)
	if err != nil || monfull.Outcome != "byte-ceiling" || !monfull.Closed || monfull.Before.Device == full.Before.Device {
		t.Fatalf("MON ceiling: %+v %v", monfull, err)
	}
	t.Logf("MON native allocation: %+v", monfull)
	monControl, err := mons[0].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 4096, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	controlStatus, err := monControl.Status(ctx)
	if err != nil || controlStatus.Before.Device == monfull.Before.Device || controlStatus.Before.AvailableBytes == 0 {
		t.Fatalf("MON sibling is not isolated: %+v %v", controlStatus, err)
	}
	if err := monControl.Release(ctx); err != nil {
		t.Fatal(err)
	}

	native(nil, "ceph", "config-key", "set", "capacity-during-fault", "quorum-survived")
	if err := monfill.Release(ctx); err != nil {
		t.Fatal(err)
	}
	monreleased, err := monfill.Status(ctx)
	if err != nil || monreleased.After.AvailableBytes <= monfull.After.AvailableBytes {
		t.Fatalf("MON capacity recovery: %+v %v", monreleased, err)
	}
	restartCapacityDaemon(t, ctx, mons[1])
	deadline := time.Now().Add(90 * time.Second)
	for {
		after, e := harness.ObserveCluster(c).QuorumStatus(ctx)
		if e == nil && len(after.QuorumNames) == 3 {
			a, _ := json.Marshal(before.MonMap)
			b, _ := json.Marshal(after.MonMap)
			if !bytes.Equal(a, b) {
				t.Fatal("MON map changed")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("MON quorum did not recover: %+v %v", after, e)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	if got := strings.TrimSpace(string(native(nil, "ceph", "config-key", "get", "capacity-seed").Stdout)); got != "known-monitor-value" {
		t.Fatal("acknowledged MON value changed", got)
	}
	if got := strings.TrimSpace(string(native(nil, "ceph", "config-key", "get", "capacity-during-fault").Stdout)); got != "quorum-survived" {
		t.Fatal("surviving quorum mutation lost", got)
	}
	// Leave a bounded partial allocation owned: fixture teardown must discard it.
	if _, err := mons[2].ExhaustFilesystem(ctx, ceph.FilesystemFill{MaxBytes: 4096, Timeout: time.Second}); err != nil {
		t.Fatal(err)
	}
}

func restartCapacityDaemon(t *testing.T, ctx context.Context, daemon testcontainers.Container) {
	t.Helper()
	state, err := daemon.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Running {
		delay := 2 * time.Second
		if err := daemon.Stop(ctx, &delay); err != nil {
			t.Fatal(err)
		}
	}
	if err := daemon.Start(ctx); err != nil {
		t.Fatal(err)
	}
}

func capacityNative(ctx context.Context, c *ceph.Container, client testcontainers.Container, cmd ceph.NativeCommand, data []byte) (ceph.NativeCommandResult, error) {
	if data == nil {
		return c.RunNativeCommand(ctx, client, cmd)
	}
	input := ceph.NewNativeInput()
	cmd.Input, cmd.MaxInput = input, len(data)
	done := make(chan error, 1)
	go func() { err := input.Write(ctx, data); _ = input.Close(); done <- err }()
	result, err := c.RunNativeCommand(ctx, client, cmd)
	return result, errors.Join(err, <-done)
}
