package integration_test

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

func memoryLeaseCleanup(t *testing.T, lease *fault.MemoryLimitLease) {
	t.Helper()
	if lease != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := lease.Restore(ctx); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestMemoryLimitLiveDaemons uses the same API and independent native evidence
// on OSD and MON targets. A bounded allocator produces local reclaim events;
// a separate hard ceiling kills the daemon, then explicit restart recovers it.
func TestMemoryLimitLiveDaemons(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
	cluster, client := harness.NewServiceClusterWithOptions(t, image, opts...)
	osd, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "tc-memory-limit", PGNum: 1, Replicas: 1, MinSize: 1, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	report, err := preflight.Observe(ctx, preflight.Request{Capabilities: []preflight.Capability{preflight.CapabilityMemoryLimit}, Level: preflight.LevelHelper, Images: preflight.Images{Ceph: image}})
	if err != nil || report.Verdict(preflight.CapabilityMemoryLimit) != preflight.StateObserved {
		t.Fatalf("memory preflight: %+v %v", report, err)
	}
	write := func() {
		t.Helper()
		harness.ExecCommand(t, ctx, client, "sh", "-c", "printf memory-payload > /tmp/memory-payload && rados -p tc-memory-limit put object /tmp/memory-payload && rados -p tc-memory-limit get object /tmp/memory-read && cmp /tmp/memory-payload /tmp/memory-read")
	}
	write()
	helper, err := memorylimit.Start(ctx, image)
	if err != nil {
		t.Fatal(err)
	}
	testcontainers.CleanupContainer(t, helper)
	inspected, err := osd.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	request := memorylimit.Request{PID: inspected.State.Pid, Container: osd.GetContainerID()}
	initial, err := memorylimit.Run(ctx, helper, request)
	if err != nil {
		t.Fatal(err)
	}
	request.Identity = &initial.Identity
	request.Swap = initial.Swap
	request.Baseline = initial.Limits
	request.Applied = map[string]string{"memory.high": "67108864", "memory.max": "134217728"}
	request.Change = maps.Clone(request.Applied)
	if _, err := memorylimit.Run(ctx, helper, request); err != nil {
		t.Fatal(err)
	}
	finite, err := fault.ApplyMemoryLimit(ctx, cluster, osd, fault.MemoryLimit{HighBytes: 32 << 20, MaxBytes: 64 << 20})
	memoryLeaseCleanup(t, finite)
	if err != nil {
		t.Fatal(err)
	}
	if err := finite.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := finite.Status(ctx)
	if err != nil || status.LastKernel == nil || status.LastKernel.High != "67108864" || status.LastKernel.Max != "134217728" || status.LastKernel.SwapMax != initial.Swap {
		t.Fatalf("finite baseline round trip: %+v %v", status, err)
	}
	request.Restore = true
	request.Change = maps.Clone(initial.Limits)
	if _, err := memorylimit.Run(ctx, helper, request); err != nil {
		t.Fatal(err)
	}
	if err := helper.Terminate(ctx); err != nil {
		t.Fatal(err)
	}

	for _, target := range []struct {
		name string
		ctr  testcontainers.Container
	}{{"osd", osd.Container}, {"mon", cluster.Container}} {
		t.Run(target.name, func(t *testing.T) {
			baseline, err := cluster.RunNativeCommand(ctx, target.ctr, ceph.NativeCommand{Argv: []string{"cat", "/sys/fs/cgroup/memory.high", "/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.swap.max"}, Label: "memory limits before pressure", Timeout: 5 * time.Second, MaxStdout: 4096, MaxStderr: 4096})
			limits := strings.Fields(string(baseline.Stdout))
			if err != nil || !baseline.Complete() || baseline.ExitCode != 0 || len(limits) != 3 {
				t.Fatalf("pressure baseline: %+v error=%v", baseline, err)
			}
			lease, err := fault.ApplyMemoryLimit(ctx, cluster, target.ctr, fault.MemoryLimit{HighBytes: 16 << 20})
			memoryLeaseCleanup(t, lease)
			if err != nil {
				t.Fatal(err)
			}
			if previous, err := fault.ApplyMemoryLimit(ctx, cluster, target.ctr, fault.MemoryLimit{HighBytes: 8 << 20}); !errors.Is(err, ceph.ErrInvalidRequest) || previous != lease {
				t.Fatalf("overlap lost ownership: %v", err)
			}
			before, err := lease.Status(ctx)
			if err != nil || before.Kernel == nil {
				t.Fatalf("baseline: %+v %v", before, err)
			}
			if before.Kernel.High != "16777216" || before.Kernel.Max != limits[1] || before.Kernel.SwapMax != limits[2] {
				t.Fatalf("pressure limits: baseline=%v applied=%+v", limits, before.Kernel)
			}
			// memory.high can reclaim and still let this bounded 48 MiB allocation
			// finish. Completion is not evidence for or against local pressure.
			done := make(chan memoryAllocation, 1)
			go func() {
				result, e := cluster.RunNativeCommand(ctx, target.ctr, ceph.NativeCommand{Argv: []string{"python3", "-I", "-c", "x=bytearray(48*1024*1024); print(len(x))"}, Label: "memory pressure allocation", Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096})
				done <- memoryAllocation{exit: result.ExitCode, complete: result.Complete(), err: e}
			}()
			pressureCtx, stopPressure := context.WithTimeout(ctx, 20*time.Second)
			defer stopPressure()
			tick := time.NewTicker(200 * time.Millisecond)
			defer tick.Stop()
			observation, pressureErr := waitMemoryPressure(pressureCtx, before.Kernel, done, tick.C, func() (fault.MemoryLimitStatus, error) {
				readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
				defer cancelRead()
				return lease.Status(readCtx)
			})
			t.Logf("MEMORY_PRESSURE target=%s baseline=%v before=%+v final=%+v allocator=%+v error=%v", target.name, limits, before.Kernel, observation.status.Kernel, observation.allocation, pressureErr)
			if pressureErr != nil {
				t.Fatal(pressureErr)
			}
			if err := lease.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			allocation := observation.allocation
			if allocation == nil {
				select {
				case result := <-done:
					allocation = &result
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Minute):
					t.Fatal("allocation did not complete after restoration")
				}
			}
			t.Logf("MEMORY_ALLOCATION target=%s result=%+v", target.name, allocation)
			if err := allocation.check(); err != nil {
				t.Fatal(err)
			}
			restored, err := lease.Status(ctx)
			if err != nil || restored.LastKernel == nil || restored.LastKernel.High != limits[0] || restored.LastKernel.Max != limits[1] || restored.LastKernel.SwapMax != limits[2] {
				t.Fatalf("pressure restore: baseline=%v restored=%+v error=%v", limits, restored.LastKernel, err)
			}
			t.Logf("MEMORY_RESTORED target=%s kernel=%+v", target.name, restored.LastKernel)
			write()
			// Deliberately below daemon anonymous usage, but confined to this one
			// owned cgroup. Exit 137 alone is not evidence of an OOM kill.
			hard, applyErr := fault.ApplyMemoryLimit(ctx, cluster, target.ctr, fault.MemoryLimit{MaxBytes: 1 << 20})
			memoryLeaseCleanup(t, hard)
			if hard == nil {
				t.Fatalf("hard limit lost ownership: %v", applyErr)
			}
			var outcome fault.MemoryLimitStatus
			var oomErr error
			until := time.Now().Add(20 * time.Second)
			for time.Now().Before(until) {
				outcome, err = hard.Status(ctx)
				if err == nil {
					if oomErr = memoryOOMKill(restored.LastKernel, outcome); oomErr == nil {
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(100 * time.Millisecond):
				}
			}
			if err != nil || oomErr != nil {
				t.Fatalf("no attributable daemon OOM: %v; last kernel %+v error=%v apply=%v", oomErr, outcome.LastKernel, err, applyErr)
			}
			t.Logf("MEMORY_OOM target=%s outcome=%+v last_kernel=%+v apply_error=%v", target.name, outcome, outcome.LastKernel, applyErr)
			failed, failureErr := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{Argv: []string{"rados", "-p", "tc-memory-limit", "get", "object", "/tmp/memory-failed-read"}, Label: "client read while daemon is OOM killed", Timeout: 3 * time.Second, MaxStdout: 4096, MaxStderr: 4096})
			if failureErr == nil && failed.Complete() && failed.ExitCode == 0 {
				t.Fatal("client read unexpectedly succeeded with its only daemon OOM killed")
			}
			t.Logf("MEMORY_SUT_FAILURE target=%s exit=%d complete=%t error=%v", target.name, failed.ExitCode, failed.Complete(), failureErr)
			if err := hard.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			// This is the test's recovery action; Restore deliberately does not
			// resurrect the killed daemon.
			if err := target.ctr.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			write()
		})
	}
	if _, err := fault.ApplyMemoryLimit(ctx, cluster, osd, fault.MemoryLimit{HighBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	checkLimitHelperRemoval(t, ctx, cluster, client, osd, "memory-limit-helper")
}

func TestMemoryLimitRestoreAfterSupervisorDeath(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))...)
	testLimitAfterSupervisorDeath(t, ctx, image, limitUnderSupervisorDeath{
		target: cluster.Container,
		read: func(ctx context.Context) string {
			return harness.ExecOutput(t, ctx, cluster.Container, "cat", "/sys/fs/cgroup/memory.high")
		},
		applied: func(high string) bool { return high == "1073741824" },
		apply: func(ctx context.Context) (restore, status func(context.Context) error, err error) {
			lease, err := fault.ApplyMemoryLimit(ctx, cluster, cluster.Container, fault.MemoryLimit{HighBytes: 1 << 30})
			if lease == nil {
				return nil, nil, err
			}
			return lease.Restore, func(ctx context.Context) error { _, err := lease.Status(ctx); return err }, err
		},
	})
}
