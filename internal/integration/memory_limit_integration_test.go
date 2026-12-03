//go:build all || (integration && (!ci || (ci_recovery && (!ci_batch || ci_batch_memory_limit))))

//ci: timeout=15m job-timeout=25 image-roles=essential,client

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
	"github.com/testcontainers/testcontainers-go"
	"maps"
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
			// The allocator is bounded to 48 MiB and shares the daemon cgroup. Its
			// allocation stays pending under high and completes after Restore.
			done := make(chan error, 1)
			go func() {
				result, e := cluster.RunNativeCommand(ctx, target.ctr, ceph.NativeCommand{Argv: []string{"python3", "-I", "-c", "x=bytearray(48*1024*1024); print(len(x))"}, Label: "memory pressure allocation", Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096})
				if e == nil && (!result.Complete() || result.ExitCode != 0) {
					e = fmt.Errorf("allocator incomplete: %d", result.ExitCode)
				}
				done <- e
			}()
			// One bounded observation window; settings or an exit code alone are
			// never accepted as memory pressure evidence.
			deadline := time.NewTimer(20 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(200 * time.Millisecond)
			defer tick.Stop()
			var after fault.MemoryLimitStatus
		witness:
			for {
				select {
				case e := <-done:
					t.Fatalf("allocation ended before a reclaim witness: %v", e)
				case <-deadline.C:
					t.Fatal("no local high event")
				case <-tick.C:
					after, err = lease.Status(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if after.Kernel != nil && after.Kernel.Events["high"] > before.Kernel.Events["high"] {
						break witness
					}
				}
			}
			t.Logf("MEMORY_PRESSURE target=%s before=%+v after=%+v", target.name, before.Kernel, after.Kernel)
			if err := lease.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Minute):
				t.Fatal("allocation did not recover")
			}
			restored, err := lease.Status(ctx)
			if err != nil || restored.LastKernel == nil || restored.LastKernel.High != "max" {
				t.Fatalf("pressure restore: %+v %v", restored, err)
			}
			write()
			// Deliberately below daemon anonymous usage, but confined to this one
			// owned cgroup. OOMKilled, not exit 137, is the retained death evidence.
			hard, applyErr := fault.ApplyMemoryLimit(ctx, cluster, target.ctr, fault.MemoryLimit{MaxBytes: 1 << 20})
			memoryLeaseCleanup(t, hard)
			if hard == nil {
				t.Fatalf("hard limit lost ownership: %v", applyErr)
			}
			var outcome fault.MemoryLimitStatus
			until := time.Now().Add(20 * time.Second)
			for time.Now().Before(until) {
				outcome, err = hard.Status(ctx)
				if err == nil && !outcome.Running {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(100 * time.Millisecond):
				}
			}
			if err != nil || outcome.Running || !outcome.OOMKilled || outcome.Kernel != nil {
				t.Fatalf("no attributable daemon OOM: %+v error=%v apply=%v", outcome, err, applyErr)
			}
			t.Logf("MEMORY_OOM target=%s outcome=%+v apply_error=%v", target.name, outcome, applyErr)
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
}
