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
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestHostContainerCustomizerRejectsUnusablePublicAddresses(t *testing.T) {
	for _, address := range []string{"", "localhost", "0.0.0.0", "::", "224.0.0.1", "255.255.255.255", "[::1]", "127.0.0.1:3300"} {
		if err := hostContainerCustomizer(address)(&testcontainers.GenericContainerRequest{}); err == nil {
			t.Errorf("accepted an unusable public IP: %q", address)
		}
	}
	for _, address := range []string{"127.0.0.1", "192.0.2.10", "::1"} {
		if err := hostContainerCustomizer(address)(&testcontainers.GenericContainerRequest{}); err != nil {
			t.Errorf("rejected valid public IP %q: %v", address, err)
		}
	}
}

func TestHostContainerCustomizerRemovesPublishingAndPreservesOtherSettings(t *testing.T) {
	req := &testcontainers.GenericContainerRequest{ContainerRequest: testcontainers.ContainerRequest{
		Networks: []string{"old-bridge"}, NetworkAliases: map[string][]string{"old-bridge": {"ceph"}},
		NetworkMode: "bridge", ExposedPorts: []string{"3300/tcp"},
		ConfigModifier: func(config *container.Config) { config.User = "167" },
		HostConfigModifier: func(config *container.HostConfig) {
			config.Resources.Memory = 64 << 20
			config.NetworkMode = "bridge"
			config.PublishAllPorts = true
			config.PortBindings = network.PortMap{network.MustParsePort("3300/tcp"): {{HostPort: "3300"}}}
		},
	}}
	if err := hostContainerCustomizer("127.0.0.1")(req); err != nil {
		t.Fatal(err)
	}
	if req.Networks != nil || req.NetworkAliases != nil || req.ExposedPorts != nil || req.NetworkMode != "" {
		t.Fatalf("host request retained bridge/publishing metadata: %+v", req.ContainerRequest)
	}
	config := &container.Config{ExposedPorts: network.PortSet{network.MustParsePort("3300/tcp"): {}}}
	req.ConfigModifier(config)
	host := &container.HostConfig{}
	req.HostConfigModifier(host)
	if config.User != "167" || config.ExposedPorts != nil || host.Resources.Memory != 64<<20 || host.NetworkMode != "host" || host.PublishAllPorts || host.PortBindings != nil {
		t.Fatalf("host customizer lost another modifier or retained port publishing: config=%+v host=%+v", config, host)
	}
}

func TestPortConflictRequiresExitedDaemonAndActualSocketError(t *testing.T) {
	for _, test := range []struct {
		name  string
		state container.State
		logs  string
		want  bool
	}{
		{"Ceph bind errno", container.State{Status: "exited", ExitCode: 1}, "stderr: failed to bind v2:127.0.0.1:3300: (98) Address already in use\n", true},
		{"Ceph numeric bind errno", container.State{Status: "exited", ExitCode: 1}, "stderr: bind failed: (98)\n", true},
		{"explicit EADDRINUSE", container.State{Status: "exited", ExitCode: 1}, "socket.error EADDRINUSE\n", true},
		{"errno diagnostic", container.State{Status: "exited", ExitCode: 1}, "error: (98) Address already in use\n", true},
		{"running warning", container.State{Status: "running", Running: true, ExitCode: 1}, "bind: Address already in use", false},
		{"success exit", container.State{Status: "exited", ExitCode: 0}, "bind: Address already in use", false},
		{"out of memory", container.State{Status: "exited", ExitCode: 137, OOMKilled: true}, "bind: Address already in use", false},
		{"authentication error", container.State{Status: "exited", ExitCode: 1}, "handle_auth_bad_method: permission denied", false},
		{"invalid address", container.State{Status: "exited", ExitCode: 1}, "bind failed: (99) Cannot assign requested address", false},
		{"unrelated text", container.State{Status: "exited", ExitCode: 1}, "test config note: address already in use\ninvalid fsid", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctr := &hostNetworkFixtureContainer{state: &test.state, logs: test.logs}
			if got := isPortConflict(t.Context(), ctr); got != test.want {
				t.Fatalf("isPortConflict=%v, want %v", got, test.want)
			}
		})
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

func (err hostMissingSDKError) Unwrap() error    { return err.error }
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

func TestHostPortAllocatorHoldsAllSocketsUntilProcessEnds(t *testing.T) {
	for _, banner := range []string{"", "bootstrap"} {
		t.Run("banner="+banner, func(t *testing.T) { testHostPortAllocator(t, banner) })
	}
}

func testHostPortAllocator(t *testing.T, banner string) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python 3 is required to exercise the container allocator script")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", hostPortAllocatorScript, "127.0.0.1", "3")
	if banner != "" {
		cmd.Args = append(cmd.Args, banner)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	cmd.Stderr = &diagnostics
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		_ = cmd.Wait()
		if strings.Contains(diagnostics.String(), "PermissionError") && strings.Contains(diagnostics.String(), "Operation not permitted") {
			t.Skip("environment does not allow binding temporary localhost sockets")
		}
		t.Fatalf("allocator did not return reservations: %s", diagnostics.String())
	}
	ports, err := parseHostPortLease(scanner.Bytes(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if banner != "" {
		lease := &hostPortLease{Ports: ports}
		if got, err := verifyMonitorLease(ctx, lease, "127.0.0.1", banner); err != nil || got != lease {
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
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("allocator did not exit cleanly on SIGTERM: %v", err)
	}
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
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python 3 is required to exercise the container allocator script")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", prelude+hostPortAllocatorScript, "127.0.0.1", "1", "bootstrap")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	cmd.Stderr = &diagnostics
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		_ = cmd.Wait()
		if strings.Contains(diagnostics.String(), "PermissionError") && strings.Contains(diagnostics.String(), "Operation not permitted") {
			t.Skip("environment does not allow binding temporary localhost sockets")
		}
		t.Fatalf("allocator did not return reservations: %s", diagnostics.String())
	}
	ports, err := parseHostPortLease(scanner.Bytes(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifyMonitorLease(ctx, &hostPortLease{Ports: ports}, "127.0.0.1", "bootstrap"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("allocator did not exit cleanly on SIGTERM: %v\n%s", err, diagnostics.String())
	}
}

type hostNetworkFixtureContainer struct {
	testcontainers.Container
	state               *container.State
	logs                string
	terminations        int
	failTerminationOnce bool
	terminationErr      error
}

func (ctr *hostNetworkFixtureContainer) State(context.Context) (*container.State, error) {
	return ctr.state, nil
}

func (ctr *hostNetworkFixtureContainer) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(ctr.logs)), nil
}

func (ctr *hostNetworkFixtureContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	ctr.terminations++
	if ctr.failTerminationOnce && ctr.terminations == 1 {
		return errors.New("Docker removal failed")
	}
	return ctr.terminationErr
}

func bannerListener(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("environment does not allow temporary localhost listeners: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			serve(conn)
			_ = conn.Close()
		}
	}()
	return listener.Addr().String()
}

func TestProbeBannerAcceptsMonitorBanner(t *testing.T) {
	endpoint := bannerListener(t, func(conn net.Conn) { _, _ = io.WriteString(conn, monitorBanner+"\x10\x00") })
	if err := probeBanner(t.Context(), endpoint, monitorBanner, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestProbeBannerRejectsForeignResponderWithoutWaiting(t *testing.T) {
	endpoint := bannerListener(t, func(conn net.Conn) { _, _ = io.WriteString(conn, "SSH-2.0-OpenSSH\r\n") })
	started := time.Now()
	err := probeBanner(t.Context(), endpoint, monitorBanner, 5*time.Second)
	if !errors.Is(err, errForeignResponder) {
		t.Fatalf("foreign listener was not identified: %v", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("a definite foreign responder must not wait for the probe window")
	}
}

func TestProbeBannerRetriesUntilEndpointAppears(t *testing.T) {
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("environment does not allow temporary localhost listeners: %v", err)
	}
	endpoint := reserved.Addr().String()
	_ = reserved.Close()
	go func() {
		time.Sleep(3 * hostProbeRetry)
		listener, err := net.Listen("tcp", endpoint)
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = listener.Close() })
		if conn, err := listener.Accept(); err == nil {
			_, _ = io.WriteString(conn, monitorBanner)
			_ = conn.Close()
		}
	}()
	if err := probeBanner(t.Context(), endpoint, monitorBanner, 5*time.Second); err != nil {
		t.Fatalf("delayed forwarding was not retried: %v", err)
	}
}

func TestProbeBannerFailsWithinWindow(t *testing.T) {
	silentClose := bannerListener(t, func(net.Conn) {})
	refused, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("environment does not allow temporary localhost listeners: %v", err)
	}
	closed := refused.Addr().String()
	_ = refused.Close()
	for name, endpoint := range map[string]string{"refused": closed, "accept then close": silentClose} {
		t.Run(name, func(t *testing.T) {
			started := time.Now()
			err := probeBanner(t.Context(), endpoint, monitorBanner, 600*time.Millisecond)
			if err == nil || errors.Is(err, errForeignResponder) {
				t.Fatalf("unreachable endpoint was accepted or misclassified: %v", err)
			}
			if elapsed := time.Since(started); elapsed > 600*time.Millisecond+hostProbeDial {
				t.Fatalf("probe exceeded its window: %s", elapsed)
			}
		})
	}
}

func TestVerifyHostMonitorWrapsSentinel(t *testing.T) {
	refused, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("environment does not allow temporary localhost listeners: %v", err)
	}
	port := refused.Addr().(*net.TCPAddr).Port
	_ = refused.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err := verifyHostMonitor(ctx, "127.0.0.1", port); !errors.Is(err, ErrHostNetworkUnavailable) {
		t.Fatalf("unreachable MON did not report ErrHostNetworkUnavailable: %v", err)
	}
}

func TestVerifyHostMonitorReadHonorsCallerDeadline(t *testing.T) {
	hold := make(chan struct{})
	defer close(hold)
	endpoint := bannerListener(t, func(net.Conn) { <-hold })
	_, portText, err := net.SplitHostPort(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = verifyHostMonitor(ctx, "127.0.0.1", port)
	if !errors.Is(err, ErrHostNetworkUnavailable) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) >= time.Second {
		t.Fatalf("silent MON returned %v after %s", err, time.Since(start))
	}
}

// The end of the probe can cut an attempt short. The error then also names
// the failure of the attempt before it, which explains the wait.
func TestProbeBannerKeepsTheFailureBeforeAnInterruptedAttempt(t *testing.T) {
	ctx := clustertest.NewSignalDeadline(t.Context())
	var attempts atomic.Int32
	endpoint := bannerListener(t, func(net.Conn) {
		// The first connection is closed without a banner.
		if attempts.Add(1) == 2 {
			ctx.Expire()
		}
	})
	err := probeBanner(ctx, endpoint, monitorBanner, time.Minute)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "no Ceph banner") || attempts.Load() != 2 {
		t.Fatalf("after %d attempts: %v", attempts.Load(), err)
	}
}

// The read deadline of a connection is the probe's own deadline, so a silent
// endpoint can end the attempt before the context reports its end.
func TestProbeBannerKeepsTheFailureBeforeAnEarlyReadDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := lateDeadline(t.Context(), 300*time.Millisecond)
		defer cancel()
		attempts := 0
		err := probeBannerOver(ctx, func(context.Context) (net.Conn, error) {
			client, server := net.Pipe()
			t.Cleanup(func() { _ = server.Close() })
			if attempts++; attempts == 1 {
				// As a forwarder whose backend is absent.
				time.AfterFunc(50*time.Millisecond, func() { _ = server.Close() })
			}
			return client, nil
		}, monitorBanner, time.Minute)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "no Ceph banner") || attempts != 2 {
			t.Fatalf("after %d attempts: %v", attempts, err)
		}
	})
}

func TestProbeBannerRejectsValidResponseAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	accepted := make(chan struct{})
	send := make(chan struct{})
	endpoint := bannerListener(t, func(conn net.Conn) {
		close(accepted)
		select {
		case <-send:
			_, _ = io.WriteString(conn, monitorBanner)
		case <-t.Context().Done():
		}
	})
	done := make(chan error, 1)
	go func() { done <- probeBanner(ctx, endpoint, monitorBanner, 5*time.Second) }()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("probe never connected")
	}
	cancel()
	close(send)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("probe accepted a canceled response: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("probe did not return promptly after cancellation")
	}
}

func TestDescribeHostNetworkFailureNamesTheLikelyCause(t *testing.T) {
	for _, test := range []struct{ name, os, daemon, address, want string }{
		{"Docker Desktop", "Docker Desktop", "unix:///Users/u/.docker/run/docker.sock", "127.0.0.1", "host networking enabled"},
		{"Docker Desktop VM address", "Docker Desktop", "unix:///Users/u/.docker/run/docker.sock", "192.168.65.3", "omit NetworkConfig.WithHostAddress"},
		{"remote loopback", "Ubuntu 24.04 LTS", "tcp://192.0.2.10:2376", "127.0.0.1", "NetworkConfig.WithHostAddress"},
		{"remote explicit address", "Ubuntu 24.04 LTS", "tcp://192.0.2.10:2376", "192.0.2.10", "bridge container"},
		{"local Linux", "Ubuntu 24.04 LTS", "unix:///var/run/docker.sock", "127.0.0.1", "bridge container"},
		{"unknown engine", "", "", "127.0.0.1", "bridge container"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := describeHostNetworkFailure(test.os, test.daemon, test.address, ""); !strings.Contains(got, test.want) {
				t.Fatalf("hint %q does not mention %q", got, test.want)
			}
		})
	}
}

func TestForwardedSocketHint(t *testing.T) {
	for _, host := range []string{"engine.example", "192.0.2.2", "localhost", "127.0.0.1", "::1"} {
		got := describeHostNetworkFailure("Linux", "unix:///run/docker.sock", "127.0.0.1", host)
		remote := host == "engine.example" || host == "192.0.2.2"
		if strings.Contains(got, "NetworkConfig.WithHostAddress") != remote {
			t.Errorf("override %q: %s", host, got)
		}
	}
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

// The failed monitor probe reaches this helper with its original expired
// context. It must use the existing unknown-engine fallback without letting
// that diagnostic seed Testcontainers' process-wide host-discovery error.
func TestHostNetworkHintEndedContextUsesUnknownEngineFallback(t *testing.T) {
	for _, kind := range []string{"canceled", "deadline"} {
		t.Run(kind, func(t *testing.T) {
			var ctx context.Context
			var cancel context.CancelFunc
			if kind == "canceled" {
				ctx, cancel = context.WithCancel(t.Context())
				cancel()
			} else {
				ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			}
			defer cancel()
			if ctx.Err() == nil {
				t.Fatal("fixture context has not ended")
			}
			const address = "127.0.0.1"
			if got, want := hostNetworkHint(ctx, address), describeHostNetworkFailure("", "", address, ""); got != want {
				t.Fatalf("ended diagnostic changed fallback: got=%q want=%q", got, want)
			}
		})
	}
}

// runAllocator starts the allocator script with spec and returns its port
// lease, or the diagnostics of a script that exited without one.
func runAllocator(t *testing.T, spec string, count int) ([]int, string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python 3 is required to exercise the container allocator script")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, python, "-u", "-c", hostPortAllocatorScript, "127.0.0.1", spec)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	cmd.Stderr = &diagnostics
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		_ = cmd.Wait()
		return nil, diagnostics.String()
	}
	ports, err := parseHostPortLease(scanner.Bytes(), count)
	if err != nil {
		t.Fatal(err)
	}
	return ports, ""
}

func TestHostPortAllocatorTakesExactPortsOrFails(t *testing.T) {
	free, _ := runAllocator(t, "2", 2)
	if free == nil {
		t.Skip("environment does not allow binding temporary localhost sockets")
	}
	// The first allocator still holds them: an exact request must fail.
	if ports, diagnostics := runAllocator(t, "["+strconv.Itoa(free[0])+"]", 1); ports != nil || !strings.Contains(diagnostics, "Address already in use") {
		t.Fatalf("a held port was taken again: %v %s", ports, diagnostics)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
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
	ports, diagnostics := runAllocator(t, "["+strconv.Itoa(port)+"]", 1)
	if !slices.Equal(ports, []int{port}) {
		t.Fatalf("a released port was not taken exactly: %v %s", ports, diagnostics)
	}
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

func TestHostAddressWithoutHostModeIsInvalidBeforeReservation(t *testing.T) {
	_, err := admit(t, testImage, WithNetworkConfig(NetworkConfig{}.WithHostAddress("127.0.0.1")))
	wantRefused(t, err)
	if errors.Is(err, ErrEnvironmentUnavailable) {
		t.Fatal(err)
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
