package ceph

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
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

// The caller's options come before the module's host network settings, so they
// cannot bring back bridge networking or a published port.
func TestFirstMonitorKeepsHostNetworkingOverCallerOptions(t *testing.T) {
	c := monitorLifecycleFixture(&monitorLifecycleControl{})
	c.settings.publicAddress = "127.0.0.1"
	published := network.MustParsePort("3300/tcp")
	req := &testcontainers.GenericContainerRequest{}
	for _, opt := range c.firstMonitorOptions("fsid", []int{41000, 41001}, []testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts("3300/tcp"),
		testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
			req.Networks, req.NetworkAliases = []string{"caller-bridge"}, map[string][]string{"caller-bridge": {"ceph"}}
			req.NetworkMode = "bridge"
			return nil
		}),
		testcontainers.WithHostConfigModifier(func(config *container.HostConfig) {
			config.Resources.Memory = 64 << 20
			config.NetworkMode = "bridge"
			config.PublishAllPorts = true
			config.PortBindings = network.PortMap{published: {{HostPort: "3300"}}}
		}),
	}) {
		if err := opt.Customize(req); err != nil {
			t.Fatal(err)
		}
	}
	if req.Networks != nil || req.NetworkAliases != nil || req.ExposedPorts != nil || req.NetworkMode != "" || req.Started {
		t.Fatalf("the caller's options changed the host network request: networks=%v aliases=%v ports=%v mode=%q started=%t",
			req.Networks, req.NetworkAliases, req.ExposedPorts, req.NetworkMode, req.Started)
	}
	config := &container.Config{ExposedPorts: network.PortSet{published: {}}}
	req.ConfigModifier(config)
	host := &container.HostConfig{}
	req.HostConfigModifier(host)
	if config.ExposedPorts != nil || host.NetworkMode != "host" || host.PortBindings != nil || host.PublishAllPorts || host.Resources.Memory != 64<<20 {
		t.Fatalf("the container is not in host mode or lost the caller's memory limit: config=%+v host=%+v", config, host)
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

func TestHostAddressWithoutHostModeIsInvalidBeforeReservation(t *testing.T) {
	_, err := admit(t, testImage, WithNetworkConfig(NetworkConfig{}.WithHostAddress("127.0.0.1")))
	wantRefused(t, err)
	if errors.Is(err, ErrEnvironmentUnavailable) {
		t.Fatal(err)
	}
}
