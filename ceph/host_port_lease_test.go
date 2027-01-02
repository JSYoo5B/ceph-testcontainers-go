package ceph

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func trackedHostPortFixture() *Container {
	return &Container{settings: options{hostNetwork: true, essentialImage: "fixture-control", publicAddress: "127.0.0.1", startupTimeout: time.Second}}
}

func TestTrackedHostPortsRejectBusyOwnerBeforeAllocation(t *testing.T) {
	cluster := trackedHostPortFixture()
	var allocations atomic.Int32
	clustertest.AssertContextLockQueued(t, &cluster.mu, func(ctx context.Context) error {
		lease, err := cluster.reserveTrackedHostPortsWith(ctx, 1, func(context.Context, string, string, int, time.Duration) (*hostPortLease, error) {
			allocations.Add(1)
			return nil, errors.New("allocator must not run while owner is busy")
		})
		if lease != nil {
			t.Error("failed admission returned an allocator")
		}
		return err
	})
	if allocations.Load() != 0 || cluster.portLeases.count() != 0 || cluster.closed {
		t.Fatal("busy owner admission allocated or changed cleanup inventory")
	}
}

func TestTrackedHostPortsRejectClosedAndCanceledClusterBeforeAllocation(t *testing.T) {
	for _, condition := range []string{"closed", "canceled"} {
		t.Run(condition, func(t *testing.T) {
			cluster := trackedHostPortFixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if condition == "closed" {
				cluster.closed = true
			} else {
				cancel()
			}
			allocations := 0
			lease, err := cluster.reserveTrackedHostPortsWith(ctx, 1, func(context.Context, string, string, int, time.Duration) (*hostPortLease, error) {
				allocations++
				return nil, errors.New("unexpected allocator")
			})
			if lease != nil || err == nil || allocations != 0 || cluster.portLeases.count() != 0 {
				t.Fatalf("rejected admission allocated: lease=%v err=%v calls=%d", lease, err, allocations)
			}
			if condition == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("caller cancellation was lost: %v", err)
			}
		})
	}
}

func TestTrackedHostPortsRetainNativeErrorAndCanceledPartialLease(t *testing.T) {
	for _, result := range []string{"native-error", "canceled-success", "canceled-native-error", "success"} {
		t.Run(result, func(t *testing.T) {
			cluster := trackedHostPortFixture()
			allocator := &hostNetworkFixtureContainer{failTerminationOnce: true}
			lease := &hostPortLease{Ports: []int{42791, 42792}, ctr: allocator}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			nativeErr := errors.New("reservation cleanup could not remove allocator")
			got, err := cluster.reserveTrackedHostPortsWith(ctx, 2, func(_ context.Context, image, address string, count int, timeout time.Duration) (*hostPortLease, error) {
				if image != cluster.settings.essentialImage || address != cluster.staticFacts().PublicAddress || count != 2 || timeout != cluster.settings.startupTimeout {
					t.Error("reservation parameters changed")
				}
				if cluster.mu.TryLock() {
					cluster.mu.Unlock()
					t.Error("allocation did not hold topology owner")
				}
				if result == "canceled-success" || result == "canceled-native-error" {
					cancel()
				}
				if result == "native-error" || result == "canceled-native-error" {
					return lease, nativeErr
				}
				return lease, nil
			})
			if got != lease || cluster.portLeases.count() != 1 || !cluster.portLeases.has(lease) || allocator.terminations != 0 {
				t.Fatal("partial reservation lost lease identity or attempted unowned cleanup")
			}
			if !cluster.mu.TryLock() {
				t.Fatal("reservation retained owner after returning")
			}
			cluster.mu.Unlock()
			if (result == "native-error" || result == "canceled-native-error") && !errors.Is(err, nativeErr) {
				t.Fatalf("native reservation cause was lost: %v", err)
			}
			if (result == "canceled-success" || result == "canceled-native-error") && !errors.Is(err, context.Canceled) {
				t.Fatalf("post-allocation cancellation was swallowed: %v", err)
			}
			if result == "success" && err != nil {
				t.Fatal(err)
			}
			// The caller may have a canceled operation context. Fresh fixture
			// cleanup retries only its tracked allocator, including native errors.
			if err := cluster.Terminate(t.Context()); err == nil || allocator.terminations != 1 || lease.ctr != allocator {
				t.Fatalf("failed cleanup lost ownership: calls=%d err=%v", allocator.terminations, err)
			}
			if err := cluster.Terminate(t.Context()); err != nil || allocator.terminations != 2 || lease.ctr != nil {
				t.Fatalf("fresh cleanup could not retry tracked allocator: calls=%d err=%v", allocator.terminations, err)
			}
			if err := cluster.Terminate(t.Context()); err != nil || allocator.terminations != 2 {
				t.Fatalf("successful allocator cleanup repeated: calls=%d err=%v", allocator.terminations, err)
			}
		})
	}
}

func TestTrackedHostPortsNilFailureAndMissingSuccessDoNotPublishLease(t *testing.T) {
	for _, failure := range []bool{true, false} {
		cluster := trackedHostPortFixture()
		nativeErr := errors.New("allocation failed before any retained resource")
		got, err := cluster.reserveTrackedHostPortsWith(t.Context(), 1, func(context.Context, string, string, int, time.Duration) (*hostPortLease, error) {
			if failure {
				return nil, nativeErr
			}
			return nil, nil
		})
		if got != nil || err == nil || cluster.portLeases.count() != 0 {
			t.Fatal("nil reservation published ownership or reported success")
		}
		if failure && !errors.Is(err, nativeErr) {
			t.Fatalf("pre-allocation native cause was lost: %v", err)
		}
	}
}

func TestTrackedHostPortsPublishBeforeConcurrentTerminationSnapshot(t *testing.T) {
	cluster := trackedHostPortFixture()
	allocator := &hostNetworkFixtureContainer{}
	lease := &hostPortLease{Ports: []int{42791}, ctr: allocator}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	allowReturn := func() { releaseOnce.Do(func() { close(release) }) }
	defer allowReturn()
	type result struct {
		lease *hostPortLease
		err   error
	}
	reservationDone := make(chan result, 1)
	reservationExited := make(chan struct{})
	var cleanupExited chan struct{}
	var stopCleanup context.CancelFunc
	t.Cleanup(func() {
		cancel()
		allowReturn()
		if stopCleanup != nil {
			stopCleanup()
		}
		for _, done := range []chan struct{}{reservationExited, cleanupExited} {
			if done == nil {
				continue
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("allocator/cleanup worker did not exit after fixture release")
			}
		}
	})
	go func() {
		defer close(reservationExited)
		got, err := cluster.reserveTrackedHostPortsWith(ctx, 1, func(context.Context, string, string, int, time.Duration) (*hostPortLease, error) {
			close(entered)
			<-release
			return lease, nil
		})
		reservationDone <- result{got, err}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("allocator did not enter")
	}
	cancel()
	cleanupCtx, stop := context.WithTimeout(t.Context(), time.Second)
	stopCleanup = stop
	defer stop()
	cleanupDone := make(chan error, 1)
	cleanupExited = make(chan struct{})
	go func() {
		defer close(cleanupExited)
		cleanupDone <- cluster.Terminate(cleanupCtx)
	}()
	select {
	case err := <-cleanupDone:
		t.Fatalf("termination completed before allocator publication: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	allowReturn()
	select {
	case outcome := <-reservationDone:
		if outcome.lease != lease || !errors.Is(outcome.err, context.Canceled) {
			t.Fatalf("reservation swallowed ownership/cancellation: %v", outcome.err)
		}
	case <-time.After(time.Second):
		t.Fatal("allocator publication remained blocked after native return")
	}
	select {
	case err := <-cleanupDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("termination could not consume tracked allocator")
	}
	if cluster.portLeases.count() != 1 || !cluster.portLeases.has(lease) || lease.ctr != nil || allocator.terminations != 1 || !cluster.closed {
		t.Fatal("termination missed a late-created allocator or lost lease identity")
	}
}

func TestHostPortLeaseReleaseRetainsFailedCleanupForRetry(t *testing.T) {
	ctr := &hostNetworkFixtureContainer{failTerminationOnce: true}
	lease := &hostPortLease{Ports: []int{45678}, ctr: ctr}
	if err := lease.Release(t.Context()); err == nil || lease.ctr == nil {
		t.Fatalf("failed lease removal lost ownership: error=%v container=%v", err, lease.ctr)
	}
	if err := lease.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(t.Context()); err != nil || ctr.terminations != 2 || lease.ctr != nil {
		t.Fatalf("lease cleanup is not retryable/idempotent: error=%v calls=%d", err, ctr.terminations)
	}
}

type hostMissingSDKError struct{ error }

func (err hostMissingSDKError) Unwrap() error { return err.error }

func (hostMissingSDKError) Is(target error) bool { return target == errdefs.ErrNotFound }

func TestHostPortLeaseReleaseAcceptsOnlyWhollyMissingResources(t *testing.T) {
	cleanupFailure := errors.New("termination cleanup failed")
	for _, test := range []struct {
		name string
		err  error
		safe bool
	}{
		{"removed container", errdefs.ErrNotFound, true},
		{"wrapped missing", fmt.Errorf("remove: %w", errdefs.ErrNotFound), true},
		{"joined missing", errors.Join(errdefs.ErrNotFound, fmt.Errorf("stop: %w", errdefs.ErrNotFound)), true},
		{"SDK missing classifier", hostMissingSDKError{errors.New("Docker object is absent")}, true},
		{"real failure", cleanupFailure, false},
		{"mixed missing and failure", errors.Join(errdefs.ErrNotFound, cleanupFailure), false},
		{"wrapped mixed failure", fmt.Errorf("cleanup: %w", errors.Join(errdefs.ErrNotFound, cleanupFailure)), false},
		{"SDK classified mixed failure", hostMissingSDKError{errors.Join(errdefs.ErrNotFound, cleanupFailure)}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctr := &hostNetworkFixtureContainer{terminationErr: test.err}
			lease := &hostPortLease{ctr: ctr}
			err := lease.Release(t.Context())
			if (err == nil) != test.safe || (lease.ctr == nil) != test.safe {
				t.Fatalf("cleanup lost ownership or accepted a real failure: error=%v retained=%t safe=%t", err, lease.ctr != nil, test.safe)
			}
			if !test.safe && !errors.Is(err, cleanupFailure) {
				t.Fatal("cleanup changed the underlying failure")
			}
			ctr.terminationErr = nil
			if err := lease.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			if !test.safe {
				wantCalls = 2
			}
			if ctr.terminations != wantCalls {
				t.Fatalf("cleanup repeated a missing resource or skipped a failed retry: %d calls", ctr.terminations)
			}
		})
	}
}

func TestHostPortLeaseRejectsInvalidAllocatorOutput(t *testing.T) {
	for _, output := range []string{"missing readiness", hostPortLeasePrefix + "[3300]", hostPortLeasePrefix + "[3300,3300]", hostPortLeasePrefix + "[0,3300]", hostPortLeasePrefix + "[3300,65536]", hostPortLeasePrefix + "[\"3300\",6789]"} {
		if ports, err := parseHostPortLease([]byte(output), 2); err == nil {
			t.Errorf("accepted invalid reservation output %q: %v", output, ports)
		}
	}
}

// allocatorProcess is the allocator script running on the test host.
type allocatorProcess struct {
	ctx context.Context
	cmd *exec.Cmd
	// ready is the first line of output. It is empty when the script ended
	// without one; the script has then exited and diagnostics says why.
	ready       string
	diagnostics *strings.Builder
}

// startAllocator runs script with args until it reports its ports or ends. It
// skips the test only when the host lacks python3 or forbids binding a socket.
func startAllocator(t *testing.T, script string, args ...string) *allocatorProcess {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python 3 is required to exercise the container allocator script")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	p := &allocatorProcess{ctx: ctx, cmd: exec.CommandContext(ctx, python, append([]string{"-u", "-c", script}, args...)...), diagnostics: &strings.Builder{}}
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.cmd.Stderr = p.diagnostics
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if p.cmd.ProcessState == nil {
			_ = p.cmd.Process.Kill()
			_ = p.cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	if scanner.Scan() {
		p.ready = scanner.Text()
		return p
	}
	_ = p.cmd.Wait()
	if output := p.diagnostics.String(); strings.Contains(output, "PermissionError") && strings.Contains(output, "Operation not permitted") {
		t.Skip("environment does not allow binding temporary localhost sockets")
	}
	return p
}

// lease returns the count ports that the script reported.
func (p *allocatorProcess) lease(t *testing.T, count int) []int {
	t.Helper()
	if p.ready == "" {
		t.Fatalf("allocator did not return reservations: %s", p.diagnostics.String())
	}
	ports, err := parseHostPortLease([]byte(p.ready), count)
	if err != nil {
		t.Fatal(err)
	}
	return ports
}

// stop ends the script as the removal of its container does. A script that
// ended on its own after it reported its ports fails the test.
func (p *allocatorProcess) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	p.exitedCleanly(t)
}

func (p *allocatorProcess) exitedCleanly(t *testing.T) {
	t.Helper()
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("allocator did not exit cleanly on SIGTERM: %v\n%s", err, p.diagnostics.String())
	}
}

func TestHostPortAllocatorHoldsAllSocketsUntilProcessEnds(t *testing.T) {
	for _, banner := range []string{"", "bootstrap"} {
		t.Run("banner="+banner, func(t *testing.T) { testHostPortAllocator(t, banner) })
	}
}

func testHostPortAllocator(t *testing.T, banner string) {
	args := []string{"127.0.0.1", "3"}
	if banner != "" {
		args = append(args, banner)
	}
	allocator := startAllocator(t, hostPortAllocatorScript, args...)
	ports := allocator.lease(t, 3)
	if banner != "" {
		lease := &hostPortLease{Ports: ports}
		if got, err := verifyMonitorLease(allocator.ctx, lease, "127.0.0.1", banner); err != nil || got != lease {
			t.Fatalf("lease probe = %v, %v", got, err)
		}
	}
	for _, port := range ports {
		address := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		listener, err := net.Listen("tcp", address)
		if err == nil {
			_ = listener.Close()
			t.Fatalf("allocator returned a port it did not hold: %s", address)
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("held port %s failed for an unrelated reason: %v", address, err)
		}
	}
	allocator.stop(t)
	for _, port := range ports {
		listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			t.Fatalf("allocator process exit did not release port %d: %v", port, err)
		}
		_ = listener.Close()
	}
}

// The prelude sends SIGTERM as the allocator enters its second accept, after
// it has answered one probe. The map calls kill and accept from C, without a
// bytecode boundary between them where Python could run a signal handler.
func TestHostPortAllocatorExitsOnSIGTERMEnteringAccept(t *testing.T) {
	const prelude = `import ctypes, functools, operator, os, signal, socket
real_accept, accepts = socket.socket._accept, []
def accept(self):
    accepts.append(self)
    calls = [functools.partial(real_accept, self)]
    if len(accepts) == 2:
        calls.insert(0, functools.partial(ctypes.CDLL(None).kill, os.getpid(), int(signal.SIGTERM)))
    return list(map(operator.methodcaller("__call__"), calls))[-1]
socket.socket._accept = accept
`
	allocator := startAllocator(t, prelude+hostPortAllocatorScript, "127.0.0.1", "1", "bootstrap")
	lease := &hostPortLease{Ports: allocator.lease(t, 1)}
	if _, err := verifyMonitorLease(allocator.ctx, lease, "127.0.0.1", "bootstrap"); err != nil {
		t.Fatal(err)
	}
	allocator.exitedCleanly(t)
}

func TestAllocatorReadinessExit(t *testing.T) {
	ctr := &hostNetworkFixtureContainer{state: &container.State{Status: container.StateExited, ExitCode: 1}, logs: "Address already in use"}
	exit := wait.ForLog(hostPortLeasePrefix).WithPollInterval(time.Millisecond).WaitUntilReady(t.Context(), ctr)
	if exit == nil || !strings.Contains(exit.Error(), "exited with code 1") {
		t.Fatalf("allocator exit: %v", exit)
	}
	err := allocatorFailure(t.Context(), ctr, "127.0.0.1", exit)
	if !errors.Is(err, exit) || classified(err) {
		t.Fatalf("allocator exit classified: %v", err)
	}
}

func TestAllocatorEngineFailure(t *testing.T) {
	for _, cause := range []error{errdefs.ErrUnavailable, errdefs.ErrPermissionDenied, errdefs.ErrConflict, context.DeadlineExceeded} {
		err := allocatorFailure(t.Context(), nil, "127.0.0.1", fmt.Errorf("run: %w", cause))
		engine := cause == errdefs.ErrUnavailable || cause == errdefs.ErrPermissionDenied
		if !errors.Is(err, cause) || errors.Is(err, ErrEnvironmentUnavailable) != engine || errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%v: %v", cause, err)
		}
	}
}

func TestAllocatorFailureReportsUnassignedAddress(t *testing.T) {
	cause := errors.New("container exited with code 1")
	unassigned := &hostNetworkFixtureContainer{logs: "OSError: [Errno 99] Cannot assign requested address\n"}
	if err := allocatorFailure(t.Context(), unassigned, "192.0.2.10", cause); !errors.Is(err, ErrHostNetworkUnavailable) || !errors.Is(err, cause) || !strings.Contains(err.Error(), "192.0.2.10") {
		t.Fatalf("unassigned host address was not reported as unavailable: %v", err)
	}
	for name, ctr := range map[string]testcontainers.Container{
		"other failure": &hostNetworkFixtureContainer{logs: "ModuleNotFoundError: No module named 'ipaddress'\n"},
		"no container":  nil,
	} {
		if err := allocatorFailure(t.Context(), ctr, "127.0.0.1", cause); errors.Is(err, ErrHostNetworkUnavailable) || !errors.Is(err, cause) {
			t.Fatalf("%s was misclassified: %v", name, err)
		}
	}
}

func TestHostPortAllocatorTakesExactPortsOrFails(t *testing.T) {
	holder := startAllocator(t, hostPortAllocatorScript, "127.0.0.1", "2")
	free := holder.lease(t, 2)
	// The first allocator still holds them: an exact request must fail.
	held := startAllocator(t, hostPortAllocatorScript, "127.0.0.1", "["+strconv.Itoa(free[0])+"]")
	if held.ready != "" || !strings.Contains(held.diagnostics.String(), "Address already in use") {
		t.Fatalf("a held port was taken again: %q %s", held.ready, held.diagnostics.String())
	}
	holder.stop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	// A connection accepted on the port leaves it in TIME_WAIT on this side
	// once this side closes first, as a removed MON's connections do.
	go func() {
		if conn, err := listener.Accept(); err == nil {
			_ = conn.Close()
		}
	}()
	if conn, err := net.Dial("tcp", listener.Addr().String()); err == nil {
		_, _ = conn.Read(make([]byte, 1))
		_ = conn.Close()
	}
	_ = listener.Close()
	exact := startAllocator(t, hostPortAllocatorScript, "127.0.0.1", "["+strconv.Itoa(port)+"]")
	if ports := exact.lease(t, 1); !slices.Equal(ports, []int{port}) {
		t.Fatalf("a released port was not taken exactly: %v", ports)
	}
	exact.stop(t)
}

func TestExactHostPortValidationBeforeAllocation(t *testing.T) {
	const port = 7480
	// An empty image stops the allocator before Docker even if port validation regresses.
	for _, tc := range []struct {
		ports []int
		want  string
	}{{[]int{port, port}, "distinct ports"}, {nil, "at least one port"}} {
		if lease, err := reserveExactHostPorts(t.Context(), "", "127.0.0.1", tc.ports, time.Second); lease != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("ports %v: lease %v, error %v", tc.ports, lease, err)
		}
	}
}

func TestMonitorLeaseRejectsAnotherListenerAndRetainsFailedCleanup(t *testing.T) {
	endpoint := bannerListener(t, func(conn net.Conn) { _, _ = io.WriteString(conn, monitorBanner) })
	addr, err := net.ResolveTCPAddr("tcp", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	for _, fail := range []bool{false, true} {
		allocator := &hostNetworkFixtureContainer{failTerminationOnce: fail}
		lease := &hostPortLease{Ports: []int{addr.Port}, ctr: allocator}
		got, err := verifyMonitorLease(t.Context(), lease, "127.0.0.1", "bootstrap")
		if !errors.Is(err, ErrHostNetworkUnavailable) || !errors.Is(err, ErrEnvironmentUnavailable) || !errors.Is(err, errForeignResponder) {
			t.Fatalf("wrong lease response: %v", err)
		}
		if allocator.terminations != 1 || (got != nil) != fail {
			t.Fatalf("release attempts %d, retained %v on failure=%v", allocator.terminations, got, fail)
		}
		if fail && (got != lease || got.Release(t.Context()) != nil || allocator.terminations != 2) {
			t.Fatal("failed release was not retryable")
		}
	}
}

func TestCanceledMonitorLeaseProbeReleasesWithoutEnvironmentFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	allocator := &hostNetworkFixtureContainer{}
	got, err := verifyMonitorLease(ctx, &hostPortLease{Ports: []int{3300}, ctr: allocator}, "127.0.0.1", "bootstrap")
	if got != nil || !errors.Is(err, context.Canceled) || errors.Is(err, ErrEnvironmentUnavailable) || allocator.terminations != 1 {
		t.Fatalf("canceled probe returned %v, %v after %d releases", got, err, allocator.terminations)
	}
}
