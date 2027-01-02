package integration_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const ioLimitWrite = `import pathlib,rados,sys
c=rados.Rados(conffile='/etc/ceph/ceph.conf'); c.connect()
with c.open_ioctx('tc-io-limit') as io:
 payload=bytes(range(256))*16384
 pathlib.Path('/tmp/io-'+sys.argv[1]+'-submitted').touch()
 io.write_full(sys.argv[1],payload)
 assert io.read(sys.argv[1],len(payload))==payload
c.shutdown()
print('verified')
`

func ioPressureTotal(t *testing.T, raw string) uint64 {
	t.Helper()
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "some ") {
			continue
		}
		for _, field := range strings.Fields(line) {
			if value, ok := strings.CutPrefix(field, "total="); ok {
				n, err := strconv.ParseUint(value, 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
		}
	}
	t.Fatalf("missing pressure total: %q", raw)
	return 0
}

// TestIOLimitLiveOSD holds a durable client write behind an actual io.max
// limit, observes a synchronous direct-I/O witness in the same cgroup while
// the asynchronous OSD write remains pending, and
// releases that same write by restoring the limit. A control runs before
// and after. Timing is logged, never used as a throughput threshold.
func TestIOLimitLiveOSD(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
	cluster, client := harness.NewServiceClusterWithOptions(t, image, opts...)
	osd, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "tc-io-limit", PGNum: 1, Replicas: 1, MinSize: 1, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	write := func(name string) error {
		started := time.Now()
		result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{Argv: []string{"python3", "-c", ioLimitWrite, name}, Timeout: 2 * time.Minute, MaxStdout: 4096, MaxStderr: 4096, Label: "I/O limit write " + name})
		t.Logf("IO_LIMIT_WRITE phase=%s elapsed=%s exit=%d complete=%t", name, time.Since(started), result.ExitCode, result.Complete())
		if err != nil || result.ExitCode != 0 || !result.Complete() || !strings.Contains(string(result.Stdout), "verified") {
			return ioLimitFailure("write "+name, result, err)
		}
		return nil
	}
	if err := write("control"); err != nil {
		t.Fatal(err)
	}
	direct := func() error {
		result, err := cluster.RunNativeCommand(ctx, osd, ceph.NativeCommand{Argv: []string{"dd", "if=/dev/zero", fmt.Sprintf("of=/var/lib/ceph/osd/ceph-%d/io-witness", osd.ID), "bs=1M", "count=4", "oflag=direct"}, Timeout: 2 * time.Minute, MaxStdout: 4096, MaxStderr: 4096, Label: "I/O direct witness"})
		if err != nil || result.ExitCode != 0 || !result.Complete() {
			return ioLimitFailure("direct witness", result, err)
		}
		return nil
	}
	if err := direct(); err != nil {
		t.Fatal(err)
	}
	lease, err := fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteBytesPerSecond: 4096})
	if lease != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), time.Minute)
			defer done()
			if err := lease.Restore(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	before, err := lease.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.Limits.WriteBytesPerSecond != 4096 {
		t.Fatalf("not applied: %+v", before)
	}
	if previous, err := fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteIOPS: 1}); !errors.Is(err, fault.ErrPreviousFault) || !errors.Is(err, ceph.ErrInvalidRequest) || previous != lease {
		t.Fatalf("overlap lost ownership: %p %v", previous, err)
	}
	done := make(chan error, 1)
	go func() { done <- write("limited") }()
	directDone := make(chan error, 1)
	writerEnded, directEnded := false, true
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		if err := lease.Restore(cleanup); err != nil {
			t.Error(err)
		}
		if !writerEnded {
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-cleanup.Done():
				t.Error("writer cleanup timed out")
			}
		}
		if !directEnded {
			select {
			case err := <-directDone:
				if err != nil {
					t.Error(err)
				}
			case <-cleanup.Done():
				t.Error("direct witness cleanup timed out")
			}
		}
	})
	// Establish submission before the direct witness; a busy runner may take
	// longer to connect the client than to start an OSD-side command.
	submitted, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:    []string{"python3", "-c", "import pathlib,time\nwhile not pathlib.Path('/tmp/io-limited-submitted').exists(): time.sleep(0.05)"},
		Timeout: 20 * time.Second, MaxStdout: 4096, MaxStderr: 4096, Label: "I/O client submission",
	})
	if err != nil || submitted.ExitCode != 0 || !submitted.Complete() {
		t.Fatalf("client submission was not observed: %v %+v", err, submitted)
	}
	directEnded = false
	go func() { directDone <- direct() }()
	pressure := ioPressureTotal(t, before.Pressure)
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	witnessed := false
	for !witnessed {
		select {
		case err := <-done:
			writerEnded = true
			t.Fatalf("client write completed before a throttled witness: %v", err)
		case err := <-directDone:
			directEnded = true
			t.Fatalf("direct I/O completed before a throttled witness: %v", err)
		case <-deadline.C:
			t.Fatal("no kernel I/O pressure from the synchronous direct witness")
		case <-tick.C:
			after, err := lease.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if ioPressureTotal(t, after.Pressure) > pressure {
				t.Logf("IO_LIMIT_PENDING device=%s before=%+v after=%+v", after.Device, before, after)
				witnessed = true
			}
		}
	}
	harness.ExecCommand(t, ctx, client, "test", "-e", "/tmp/io-limited-submitted")
	select {
	case err := <-done:
		writerEnded = true
		t.Fatalf("client write was not pending at restoration: %v", err)
	case err := <-directDone:
		directEnded = true
		t.Fatalf("direct I/O was not pending at restoration: %v", err)
	default:
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		writerEnded = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("write did not recover after Restore")
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-directDone:
		directEnded = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Minute):
		t.Fatal("direct witness did not recover")
	}
	if err := direct(); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, osd, "rm", "--", fmt.Sprintf("/var/lib/ceph/osd/ceph-%d/io-witness", osd.ID))
	if err := write("restored"); err != nil {
		t.Fatal(err)
	}
	// Readback of each independent setting and exact restoration are observed
	// with fresh leases; none of these idle probes claims workload throttling.
	for _, limit := range []fault.IOLimit{{ReadBytesPerSecond: 1 << 20}, {WriteBytesPerSecond: 1 << 20}, {ReadIOPS: 128}, {WriteIOPS: 128}} {
		lease, err := fault.ApplyIOLimit(ctx, cluster, osd, limit)
		if err != nil {
			if lease != nil {
				_ = lease.Restore(ctx)
			}
			t.Fatal(err)
		}
		status, readErr := lease.Status(ctx)
		restoreErr := lease.Restore(ctx)
		if readErr != nil || restoreErr != nil || status.Limits != limit {
			t.Fatalf("independent control %+v: %+v %v %v", limit, status, readErr, restoreErr)
		}
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{ReadIOPS: 128}); err != nil {
		t.Fatal(err)
	}
	checkLimitHelperRemoval(t, ctx, cluster, client, osd, "io-limit-helper")
}

func TestIOLimitNativeOwnership(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
	cluster, client := harness.NewServiceClusterWithOptions(t, image, opts...)
	osd, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	helper, err := testcontainers.Run(ctx, image, iolimit.HelperOptions()...)
	if helper != nil {
		testcontainers.CleanupContainer(t, helper)
	}
	if err != nil {
		t.Fatal(err)
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	inspection, err := docker.ContainerInspect(ctx, osd.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	request, err := iolimit.Device(ctx, osd, fmt.Sprintf("/var/lib/ceph/osd/ceph-%d/block", osd.ID))
	if err != nil {
		t.Fatal(err)
	}
	request.PID, request.Container = inspection.Container.State.Pid, osd.GetContainerID()
	baseline, err := iolimit.Run(ctx, helper, request)
	if err != nil {
		t.Fatal(err)
	}
	request.Identity = &baseline.Identity
	request.Resolved = baseline.Device
	change := func(want map[string]string) {
		t.Helper()
		current, err := iolimit.Run(ctx, helper, request)
		if err != nil {
			t.Fatal(err)
		}
		command := request
		command.Baseline = current.Limits
		command.Applied = want
		command.Change = want
		if _, err := iolimit.Run(ctx, helper, command); err != nil {
			t.Fatal(err)
		}
	}
	finite := map[string]string{"rbps": "67108864", "wbps": "67108864", "riops": "1024", "wiops": "1024"}
	change(finite)
	lease, err := fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{ReadBytesPerSecond: 1 << 20, WriteBytesPerSecond: 1 << 20, ReadIOPS: 128, WriteIOPS: 128})
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	observed, err := iolimit.Run(ctx, helper, request)
	if err != nil || !maps.Equal(observed.Limits, finite) {
		t.Fatalf("finite baseline not restored: %+v %v", observed, err)
	}
	lease, err = fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteIOPS: 64})
	if err != nil {
		t.Fatal(err)
	}
	change(map[string]string{"wiops": "32", "riops": "777"})
	if err := lease.Restore(ctx); err == nil {
		t.Fatal("foreign key was overwritten")
	}
	observed, err = iolimit.Run(ctx, helper, request)
	if err != nil || observed.Limits["wiops"] != "32" || observed.Limits["riops"] != "777" {
		t.Fatalf("foreign state changed: %+v %v", observed, err)
	}
	change(map[string]string{"wiops": "64"})
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	observed, err = iolimit.Run(ctx, helper, request)
	if err != nil || observed.Limits["wiops"] != "1024" || observed.Limits["riops"] != "777" {
		t.Fatalf("unselected key was overwritten: %+v %v", observed, err)
	}
	change(baseline.Limits)
	// Terminate must undo its outstanding lease before stopping the daemon.
	lease, err = fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteIOPS: 64})
	if err != nil {
		t.Fatal(err)
	}
	// The client is caller-owned and must leave the fixture network first.
	if err := client.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal("teardown left the lease incomplete:", err)
	}
	t.Logf("IO_LIMIT_OWNERSHIP device=%s finite_roundtrip=true foreign_refused=true unrelated_preserved=true teardown_restored=true", baseline.Device)
}

func TestIOLimitRestoreAfterSupervisorDeath(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip)))
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, opts...)
	osd, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	testLimitAfterSupervisorDeath(t, ctx, image, limitUnderSupervisorDeath{
		target: osd.Container,
		read: func(ctx context.Context) string {
			return harness.ExecOutput(t, ctx, osd.Container, "cat", "/sys/fs/cgroup/io.max")
		},
		applied: func(limits string) bool { return strings.Contains(limits, "wiops=512") },
		apply: func(ctx context.Context) (restore, status func(context.Context) error, err error) {
			lease, err := fault.ApplyIOLimit(ctx, cluster, osd, fault.IOLimit{WriteIOPS: 512})
			if lease == nil {
				return nil, nil, err
			}
			return lease.Restore, func(ctx context.Context) error { _, err := lease.Status(ctx); return err }, err
		},
	})
}

// ioLimitFailure describes a command that failed by its error or only by its
// result.
func ioLimitFailure(what string, result ceph.NativeCommandResult, err error) error {
	outcome := fmt.Sprintf("exit=%d complete=%t stdout=%.1024s stderr=%.1024s", result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	if err != nil {
		return fmt.Errorf("%s: %w (%s)", what, err, outcome)
	}
	return fmt.Errorf("%s: %s", what, outcome)
}

func TestPreflightIOLimit(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	image, _ := harness.IntegrationImages(t)
	report, err := preflight.Observe(ctx, preflight.Request{Capabilities: []preflight.Capability{preflight.CapabilityIOLimit}, Level: preflight.LevelHelper, Images: preflight.Images{Ceph: image}})
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict(preflight.CapabilityIOLimit) != preflight.StateObserved {
		t.Fatalf("I/O preflight: %+v", report)
	}
	for _, helper := range report.Helpers {
		if !helper.Released {
			t.Fatalf("leaked helper: %+v", helper)
		}
	}
	t.Logf("IO_LIMIT_PREFLIGHT %+v", report.Engine)
}
