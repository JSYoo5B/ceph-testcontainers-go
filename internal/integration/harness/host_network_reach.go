package harness

import (
	"context"
	"net"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/system"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// HostNetworkReport decides what a failed connection from the test process to
// a host-network address means. On a Linux engine of this machine the two
// share one network, so report fails the test. Where the test process cannot
// see the engine's host network, such as with Docker Desktop or a remote
// engine, report only logs the failure with the reason.
func HostNetworkReport(t *testing.T, ctx context.Context) (report func(format string, args ...any)) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	info, err := docker.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	hidden := hostNetworkHidden(runtime.GOOS, hostname, info.Info, docker.DaemonHost(), os.Getenv("TESTCONTAINERS_HOST_OVERRIDE"))
	return func(format string, args ...any) {
		t.Helper()
		if hidden == "" {
			t.Fatalf(format, args...)
		}
		t.Logf(format+"; not a failure here: "+hidden, args...)
	}
}

// hostNetworkHidden returns why the test process cannot be expected to see the
// engine's host network, or "" when it must. A TCP address of this machine can
// be a tunnel to another engine, so such an engine must also report hostname.
func hostNetworkHidden(goos, hostname string, engine system.Info, daemonHost, hostOverride string) string {
	override := strings.Trim(hostOverride, "[]")
	switch {
	case strings.Contains(engine.OperatingSystem, "Docker Desktop"):
		return "Docker Desktop runs host-network containers in its VM"
	case goos != "linux":
		return "the test process does not run on Linux"
	case !strings.HasPrefix(daemonHost, "unix://") && !(loopbackTCP(daemonHost) && engine.Name == hostname):
		return "the engine is remote"
	case override != "" && !strings.EqualFold(override, "localhost") && !net.ParseIP(override).IsLoopback():
		return "TESTCONTAINERS_HOST_OVERRIDE names another host"
	case slices.Contains(engine.SecurityOptions, "name=rootless"):
		return "a rootless engine has a network namespace of its own"
	}
	return ""
}

func loopbackTCP(daemonHost string) bool {
	address, err := url.Parse(daemonHost)
	if err != nil || !slices.Contains([]string{"tcp", "http", "https"}, address.Scheme) {
		return false
	}
	return strings.EqualFold(address.Hostname(), "localhost") || net.ParseIP(address.Hostname()).IsLoopback()
}
