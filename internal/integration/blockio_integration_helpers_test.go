package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

var errBlockIORecoveryRead = errors.New("recovery read did not return acknowledged bytes")

// blockIOClusterOptions selects the Ceph images and a cluster without initial
// OSDs for an OSD on a blockio backend.
func blockIOClusterOptions(t *testing.T) (image string, opts []testcontainers.ContainerCustomizer) {
	t.Helper()
	opts = []testcontainers.ContainerCustomizer{
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
	}
	essential, clientImage := os.Getenv("CEPH_TEST_ESSENTIAL_IMAGE"), os.Getenv("CEPH_TEST_CLIENT_IMAGE")
	if essential != "" || clientImage != "" || os.Getenv("SCENARIO_IMAGE_LAYOUT") == "roles" {
		if essential == "" || clientImage == "" {
			t.Fatal("both essential and client role images are required")
		}
		image = essential
		opts = append(opts, ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: essential, Client: clientImage})))
	} else if selected, err := harness.IntegrationImage(os.Getenv, "CEPH_TEST_IMAGE"); err != nil {
		// CEPH_TEST_IMAGE or the default aggregate image. CI never gets here:
		// tests.py pulls the role images and sets their variables.
		t.Fatal(err)
	} else {
		image = selected
	}
	return image, opts
}

// attachInterrupter is the control container of a cluster whose caller gives
// up once the next OSD is registered: it ends the caller's context after the
// removal of the OSD's stale admin socket, the last command before the OSD
// claims its device and its container is created.
type attachInterrupter struct {
	testcontainers.Container
	interrupt context.CancelFunc
}

func (c *attachInterrupter) Exec(ctx context.Context, argv []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	code, output, err := c.Container.Exec(ctx, argv, opts...)
	if len(argv) == 3 && argv[0] == "rm" && strings.Contains(argv[2], "/ceph-osd.") {
		// The removal must succeed, or the OSD never claims the device: read
		// its output before the context that the exec stream depends on ends.
		if err == nil {
			var data []byte
			data, err = io.ReadAll(output)
			output = bytes.NewReader(data)
		}
		c.interrupt()
	}
	return code, output, err
}

// testBlockIOReleaseAfterFailedAttach ends AttachOSD between the registration
// of the OSD and the creation of its container.
func testBlockIOReleaseAfterFailedAttach(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	backend, err := blockio.Run(ctx, harness.BlockIOImage(t), blockio.WithConfig(blockio.Config{Size: 1 << 30}))
	if backend != nil {
		testcontainers.CleanupContainer(t, backend)
	}
	if err != nil {
		t.Fatal(err)
	}
	image, opts := blockIOClusterOptions(t)
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	attachCtx, interrupt := context.WithCancel(ctx)
	defer interrupt()
	control, err := faulthook.Control(ctx, cluster)
	if err != nil {
		t.Fatal(err)
	}
	testhelper.TestSetControlPlane(cluster, &attachInterrupter{Container: control, interrupt: interrupt})
	osd, err := backend.AttachOSD(attachCtx, cluster)
	if control == cluster.Container {
		// The first MON serves the CLI without a separate control container.
		control = nil
	}
	testhelper.TestSetControlPlane(cluster, control)
	if !errors.Is(err, context.Canceled) || osd == nil || osd.Container != nil {
		t.Fatalf("AttachOSD returned %+v, %v; want a registered OSD without a container", osd, err)
	}
	if err := backend.Terminate(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("the live cluster's claim must retain the backend with ErrInvalidRequest: %v", err)
	}
	blockIOStatus(t, ctx, backend)
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := backend.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := backend.Status(ctx)
	if err != nil || !status.Released {
		t.Fatalf("backend release was not confirmed: status=%+v err=%v", status, err)
	}
	t.Logf("BLOCKIO_FAILED_ATTACH osd=%d container=false claim_retained=true released=true", osd.ID)
}

// blockIODevice is an OSD on an owned block device, with the pool
// "blockio-proof" and a payload that every read must return.
type blockIODevice struct {
	backend  *blockio.Container
	cluster  *ceph.Container
	osd      *ceph.OSDContainer
	observer *ceph.Observer
	client   testcontainers.Container
	payload  []byte
	// linear is the recorded table of the device before any injection.
	linear string
	// baseline is the time of an acknowledged put before any injection.
	baseline time.Duration
}

// testBlockIOMainDeviceRecovery delays and then fails the main device of an
// OSD, and brings the OSD back. Each step needs the state that the last left.
func testBlockIOMainDeviceRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	d := newBlockIODevice(t, ctx)
	d.checkBaseline(t, ctx)
	delayEligible := d.delay(t, ctx)
	d.failWrites(t, ctx)
	d.recoverOSD(t, ctx)
	d.release(t, ctx)
	t.Logf("BLOCKIO_NATIVE eligible=true delay_eligible=%t eio_client_failure=true osd_io_error=true acknowledged_bytes=%d recovery_write=true busy_retained=true released=true", delayEligible, len(d.payload))
}

func newBlockIODevice(t *testing.T, ctx context.Context) *blockIODevice {
	t.Helper()
	backend, err := blockio.Run(ctx, harness.BlockIOImage(t), blockio.WithConfig(blockio.Config{Size: 1 << 30}))
	if backend != nil {
		// Register the backend first, so the cluster is cleaned up first.
		testcontainers.CleanupContainer(t, backend)
	}
	if err != nil {
		if errors.Is(err, ceph.ErrEnvironmentUnavailable) {
			t.Logf("BLOCKIO_NATIVE eligible=false phase=setup kind=ErrEnvironmentUnavailable native_fault_verified=false error=%v", err)
		}
		t.Fatal(err)
	}
	image, opts := blockIOClusterOptions(t)
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	osd, err := backend.AttachOSD(ctx, cluster)
	if err != nil {
		t.Fatal(err)
	}
	attached := blockIOStatus(t, ctx, backend)
	if attached.Tables.Openers < 1 {
		t.Fatal("attached OSD did not hold the owned main device")
	}
	// The recorded linear table, before any injection.
	linear := attached.Tables.Live
	blockIOLive(t, attached, blockio.LiveProfile{Kind: blockio.LiveLinear, Settled: true})
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "blockio-proof", Application: "rados", PGNum: 1, Replicas: 1, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 1<<20)
	for i := range payload {
		payload[i] = byte((i*37 + 19) % 251)
	}
	if err := client.CopyToContainer(ctx, payload, "/tmp/blockio-payload", 0o600); err != nil {
		t.Fatal(err)
	}
	return &blockIODevice{backend: backend, cluster: cluster, osd: osd, observer: observer, client: client, payload: payload, linear: linear}
}

// requireLinear checks that the device has the table from before the faults.
func (d *blockIODevice) requireLinear(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	status := blockIOStatus(t, ctx, d.backend)
	blockIOLive(t, status, blockio.LiveProfile{Kind: blockio.LiveLinear, Settled: true})
	if status.Tables.Live != d.linear || status.Requested != (blockio.Profile{}) {
		t.Fatalf("%s: restored table %q, want the recorded %q; requested %+v", phase, status.Tables.Live, d.linear, status.Requested)
	}
}

// put writes the payload, which the cluster must acknowledge.
func (d *blockIODevice) put(t *testing.T, ctx context.Context, object string) time.Duration {
	t.Helper()
	start := time.Now()
	result := blockIOCommand(t, ctx, d.cluster, d.client, "put", object, "/tmp/blockio-payload")
	if !result.Complete() || result.ExitCode != 0 {
		t.Fatalf("acknowledged put failed: object=%s exit=%d timeout=%t stderr=%s", object, result.ExitCode, result.TimedOut, result.Stderr)
	}
	return time.Since(start)
}

func (d *blockIODevice) read(t *testing.T, ctx context.Context, object, phase string) {
	t.Helper()
	result := blockIOCommand(t, ctx, d.cluster, d.client, "get", object, "-")
	if !result.Complete() || result.ExitCode != 0 || !bytes.Equal(result.Stdout, d.payload) {
		blockIOReadDiagnostics(t, ctx, d.cluster, d.client, d.osd, object, phase)
		t.Fatalf("acknowledged read failed: phase=%s object=%s complete=%t exit=%d timeout=%t bytes=%d stderr=%q", phase, object, result.Complete(), result.ExitCode, result.TimedOut, len(result.Stdout), result.Stderr)
	}
}

// readAfterRecovery retries timeouts of the read for a bounded time.
func (d *blockIODevice) readAfterRecovery(t *testing.T, ctx context.Context, object string) {
	t.Helper()
	result, attempt, err := blockIORecoveryRead(ctx, 45*time.Second, 500*time.Millisecond, d.payload,
		func(readCtx context.Context) (ceph.NativeCommandResult, error) {
			return blockIONativeCommand(readCtx, d.cluster, d.client, "get", object, "-")
		},
		func(readCtx context.Context, attempt int, result ceph.NativeCommandResult) {
			if attempt == 1 {
				blockIOReadDiagnostics(t, readCtx, d.cluster, d.client, d.osd, object, "after-recovery-first-timeout")
			}
			t.Logf("BLOCKIO_RECOVERY_READ_WAIT attempt=%d stderr=%q", attempt, result.Stderr)
		})
	if err != nil {
		// Final diagnostics have their own short bound after the recovery window.
		diagnosticCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		blockIOReadDiagnostics(t, diagnosticCtx, d.cluster, d.client, d.osd, object, "after-recovery")
		t.Fatalf("acknowledged read failed after recovery: attempt=%d error=%v complete=%t exit=%d timeout=%t bytes=%d stderr=%q",
			attempt, err, result.Complete(), result.ExitCode, result.TimedOut, len(result.Stdout), result.Stderr)
	}
	t.Logf("BLOCKIO_RECOVERY_READ attempts=%d bytes=%d", attempt, len(result.Stdout))
}

// checkBaseline writes and reads through the healthy device.
func (d *blockIODevice) checkBaseline(t *testing.T, ctx context.Context) {
	t.Helper()
	d.baseline = d.put(t, ctx, "acknowledged")
	d.read(t, ctx, "acknowledged", "baseline")
	// Prove that a native read failure retains its stderr before faulting the OSD.
	missing := blockIOCommand(t, ctx, d.cluster, d.client, "get", "absent-read-control", "-")
	if !missing.Complete() || missing.ExitCode == 0 || len(missing.Stderr) == 0 {
		t.Fatalf("missing-object read did not provide a complete failure diagnostic: complete=%t exit=%d timeout=%t stderr=%q",
			missing.Complete(), missing.ExitCode, missing.TimedOut, missing.Stderr)
	}
	t.Logf("BLOCKIO_READ_CONTROL missing_object_exit=%d stderr=%q", missing.ExitCode, missing.Stderr)
}

// delay slows the device down for one put and reports whether the kernel has a
// delay target. Without one it returns false, unless the run requires it.
func (d *blockIODevice) delay(t *testing.T, ctx context.Context) bool {
	t.Helper()
	const delay = 250 * time.Millisecond
	if err := d.backend.Apply(ctx, blockio.Profile{Delay: delay}); err != nil {
		if !errors.Is(err, ceph.ErrEnvironmentUnavailable) {
			t.Fatal(err)
		}
		if os.Getenv("CEPH_TEST_BLOCKIO_REQUIRE_DELAY") == "1" {
			t.Fatalf("qualification requires a registered delay target: %v", err)
		}
		t.Logf("BLOCKIO_DELAY eligible=false kind=ErrEnvironmentUnavailable native_delay_verified=false error=%v", err)
		return false
	}
	status := blockIOStatus(t, ctx, d.backend)
	blockIOLive(t, status, blockio.LiveProfile{Kind: blockio.LiveDelay, Delay: delay, Settled: true})
	if status.Requested != (blockio.Profile{Delay: delay}) {
		t.Fatalf("delay request: %+v", status.Requested)
	}
	delayed := d.put(t, ctx, "delayed")
	d.read(t, ctx, "delayed", "delay")
	if err := d.backend.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	d.requireLinear(t, ctx, "after the delay")
	restored := d.put(t, ctx, "restored")
	if delayed < d.baseline+delay/2 || delayed < restored+delay/2 {
		t.Fatalf("delay lacks observed baseline/delay/restore effect: baseline=%s delayed=%s restored=%s", d.baseline, delayed, restored)
	}
	t.Logf("BLOCKIO_DELAY eligible=true native_delay_verified=true baseline=%s delayed=%s restored=%s", d.baseline, delayed, restored)
	return true
}

// failWrites makes the device return EIO for one put.
func (d *blockIODevice) failWrites(t *testing.T, ctx context.Context) {
	t.Helper()
	// Snapshot the exact log prefix immediately before installing EIO. An
	// earlier failure from setup or the delay phase cannot satisfy this check.
	logs, err := d.osd.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	baselineHash := sha256.New()
	logBytes, readErr := io.Copy(baselineHash, logs)
	if err := errors.Join(readErr, logs.Close()); err != nil {
		t.Fatal(err)
	}
	if err := d.backend.Apply(ctx, blockio.Profile{EIO: true}); err != nil {
		t.Fatal(err)
	}
	status := blockIOStatus(t, ctx, d.backend)
	blockIOLive(t, status, blockio.LiveProfile{Kind: blockio.LiveEIO, Settled: true})
	if status.Requested != (blockio.Profile{EIO: true}) {
		t.Fatalf("EIO request: %+v", status.Requested)
	}
	failed := blockIOCommand(t, ctx, d.cluster, d.client, "put", "during-eio", "/tmp/blockio-payload")
	if !blockIOExpectedFailure(failed) {
		t.Fatalf("EIO put failed for an unexpected reason: exit=%d timedOut=%t stderr=%s", failed.ExitCode, failed.TimedOut, failed.Stderr)
	}
	// Read through the end of the fault window before restoring the table.
	logs, err = d.osd.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = checkBlockIOLogWindow(logs, logBytes, baselineHash.Sum(nil))
	if err := errors.Join(err, logs.Close()); err != nil {
		t.Fatal(err)
	}
	if err := d.backend.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	d.requireLinear(t, ctx, "after the EIO")
}

// recoverOSD restarts the OSD on the restored device. The object from before
// the fault must still be there.
func (d *blockIODevice) recoverOSD(t *testing.T, ctx context.Context) {
	t.Helper()
	grace := 3 * time.Second
	if err := d.osd.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := d.osd.Start(ctx); err != nil {
		t.Fatal(err)
	}
	blockIOClusterObservation(t, ctx, d.cluster, d.client, "after-osd-start")
	if err := d.observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	blockIOClusterObservation(t, ctx, d.cluster, d.client, "after-clean")
	d.readAfterRecovery(t, ctx, "acknowledged")
	d.put(t, ctx, "after-recovery")
	d.read(t, ctx, "after-recovery", "after-recovery-write")
}

// release checks that a live cluster keeps the device and that it is released
// after the cluster is gone.
func (d *blockIODevice) release(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := d.backend.Terminate(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrNativeFailure) {
		t.Fatalf("live cluster must retain its backend with ErrInvalidRequest: %v", err)
	}
	status := blockIOStatus(t, ctx, d.backend)
	state, err := d.backend.State(ctx)
	if err != nil || state == nil || !state.Running || status.Released {
		t.Fatalf("live consumer did not retain its keeper: state=%+v status=%+v err=%v", state, status, err)
	}
	if err := d.cluster.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.backend.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.backend.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = d.backend.Status(ctx)
	if err != nil || !status.Released {
		t.Fatalf("final backend release was not confirmed: status=%+v err=%v", status, err)
	}
}

func blockIOCommand(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, args ...string) ceph.NativeCommandResult {
	t.Helper()
	result, err := blockIONativeCommand(ctx, cluster, client, args...)
	if err != nil && !errors.Is(err, ceph.ErrNativeCommandIncomplete) {
		t.Fatal(err)
	}
	return result
}

func blockIONativeCommand(ctx context.Context, cluster *ceph.Container, client testcontainers.Container, args ...string) (ceph.NativeCommandResult, error) {
	argv := []string{"rados", "--client_mount_timeout", "5", "--rados_mon_op_timeout", "5", "--rados_osd_op_timeout", "15", "-p", "blockio-proof"}
	return cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{Argv: append(argv, args...), Timeout: 25 * time.Second, MaxStdout: 2 << 20, MaxStderr: 64 << 10, Label: "block I/O native oracle"})
}

func blockIORecoveryRead(ctx context.Context, budget, retryInterval time.Duration, payload []byte,
	read func(context.Context) (ceph.NativeCommandResult, error),
	onTimeout func(context.Context, int, ceph.NativeCommandResult),
) (ceph.NativeCommandResult, int, error) {
	recoveryCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	deadline, _ := recoveryCtx.Deadline()
	var result ceph.NativeCommandResult
	for attempt := 1; ; attempt++ {
		if err := recoveryCtx.Err(); err != nil {
			return result, attempt - 1, err
		}
		var err error
		result, err = read(recoveryCtx)
		if err != nil {
			return result, attempt, err
		}
		if err := recoveryCtx.Err(); err != nil {
			return result, attempt, err
		}
		if !time.Now().Before(deadline) {
			return result, attempt, context.DeadlineExceeded
		}
		if result.Complete() && result.ExitCode == 0 && bytes.Equal(result.Stdout, payload) {
			return result, attempt, nil
		}
		if !blockIORecoveryReadRetryable(result) {
			return result, attempt, errBlockIORecoveryRead
		}
		if onTimeout != nil {
			onTimeout(recoveryCtx, attempt, result)
		}
		if err := recoveryCtx.Err(); err != nil {
			return result, attempt, err
		}
		if !time.Now().Before(deadline) {
			return result, attempt, context.DeadlineExceeded
		}
		timer := time.NewTimer(retryInterval)
		select {
		case <-recoveryCtx.Done():
			timer.Stop()
			return result, attempt, recoveryCtx.Err()
		case <-timer.C:
		}
	}
}

func blockIOClusterObservation(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, phase string) {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"ceph", "status", "--format", "json"}, Timeout: 10 * time.Second,
		MaxStdout: 64 << 10, MaxStderr: 16 << 10, Label: "block I/O cluster observation",
	})
	t.Logf("BLOCKIO_CLUSTER phase=%s complete=%t exit=%d timeout=%t error=%v stdout=%q stderr=%q",
		phase, result.Complete(), result.ExitCode, result.TimedOut, err, result.Stdout, result.Stderr)
}

func blockIOReadDiagnostics(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, osd *ceph.OSDContainer, object, phase string) {
	t.Helper()
	blockIOClusterObservation(t, ctx, cluster, client, phase+"-read-failure")
	stat, statErr := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:    []string{"rados", "--client_mount_timeout", "5", "--rados_mon_op_timeout", "5", "--rados_osd_op_timeout", "15", "-p", "blockio-proof", "stat", object},
		Timeout: 25 * time.Second, MaxStdout: 16 << 10, MaxStderr: 16 << 10, Label: "block I/O object observation",
	})
	t.Logf("BLOCKIO_OBJECT phase=%s object=%s complete=%t exit=%d timeout=%t error=%v stdout=%q stderr=%q",
		phase, object, stat.Complete(), stat.ExitCode, stat.TimedOut, statErr, stat.Stdout, stat.Stderr)
	logs, err := osd.Logs(ctx)
	if err != nil {
		t.Logf("BLOCKIO_OSD_LOG phase=%s error=%v", phase, err)
		return
	}
	defer func() {
		if err := logs.Close(); err != nil {
			t.Logf("BLOCKIO_OSD_LOG phase=%s close_error=%v", phase, err)
		}
	}()
	data, err := io.ReadAll(io.LimitReader(logs, 4<<20))
	if len(data) > 16<<10 {
		data = data[len(data)-(16<<10):]
	}
	t.Logf("BLOCKIO_OSD_LOG phase=%s read_error=%v tail=%q", phase, err, data)
}

// blockIOLive requires exactly want from the live kernel table.
func blockIOLive(t *testing.T, status blockio.Status, want blockio.LiveProfile) {
	t.Helper()
	if status.Live != want {
		t.Fatalf("live device profile %+v, want %+v; tables %+v", status.Live, want, status.Tables)
	}
	t.Logf("BLOCKIO_LIVE kind=%s delay=%s settled=%t table=%q", status.Live.Kind, status.Live.Delay, status.Live.Settled, status.Tables.Live)
}

func blockIOStatus(t *testing.T, ctx context.Context, backend *blockio.Container) blockio.Status {
	t.Helper()
	status, err := backend.Status(ctx)
	if err != nil || status.Identity == nil || status.Tables == nil || status.PendingStep != "" || status.Released {
		t.Fatalf("backend lacks settled observed identity/tables: status=%+v err=%v", status, err)
	}
	if status.Identity.Size != 1<<30 || status.Identity.UUID == "" {
		t.Fatalf("unexpected owned device identity: %+v", status.Identity)
	}
	return status
}
