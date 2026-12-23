package rgw

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// rgwTLSInspectTarget answers Inspect with the given container details, so
// the bridge address lookup can be exercised without Docker.
type rgwTLSInspectTarget struct {
	rgwReadinessTarget
	info *container.InspectResponse
}

func (target *rgwTLSInspectTarget) Inspect(context.Context) (*container.InspectResponse, error) {
	return target.info, nil
}

func TestRGWTLSProbeAddressFollowsTheClusterNetwork(t *testing.T) {
	host := rgwTLSProbe{facts: ceph.ClusterFacts{UsesHostNetwork: true, PublicAddress: "10.0.0.5"}}
	if address, err := host.address(t.Context(), nil); err != nil || address != "10.0.0.5" {
		t.Fatalf("host network address: %q, %v", address, err)
	}
	bridge := rgwTLSProbe{facts: ceph.ClusterFacts{NetworkName: "ceph-net", PublicAddress: "10.0.0.5"}}
	for name, info := range map[string]*container.InspectResponse{
		"no settings":   {},
		"other network": {NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{"other": {IPAddress: netip.MustParseAddr("172.18.0.9")}}}},
		"no address":    {NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{"ceph-net": {}}}},
	} {
		if _, err := bridge.address(t.Context(), &rgwTLSInspectTarget{info: info}); err == nil {
			t.Errorf("%s: a missing bridge address was accepted", name)
		}
	}
	info := &container.InspectResponse{NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{"ceph-net": {IPAddress: netip.MustParseAddr("172.18.0.9")}}}}
	if address, err := bridge.address(t.Context(), &rgwTLSInspectTarget{info: info}); err != nil || address != "172.18.0.9" {
		t.Fatalf("bridge address: %q, %v", address, err)
	}
}

func TestRGWTLSProbeAttemptSeparatesFatalAndRetry(t *testing.T) {
	controller := &rgwTestContainer{}
	probe := rgwTLSProbe{cluster: testCluster(controller, testhelper.TestConfig{StartupTimeout: time.Second}, nil), port: "8443", fingerprint: "pin"}
	stopped := &rgwReadinessTarget{state: container.State{Status: "exited"}}
	if retry, err := probe.attempt(t.Context(), stopped, "10.0.0.5"); err == nil || retry != nil || controller.execCalls != 0 {
		t.Fatalf("stopped gateway: retry %v, err %v, probes %d", retry, err, controller.execCalls)
	}
	unowned := &rgwReadinessTarget{state: container.State{Running: true}, probeCode: 1}
	if retry, err := probe.attempt(t.Context(), unowned, "10.0.0.5"); err != nil || retry == nil || !strings.Contains(retry.Error(), "does not yet own") || controller.execCalls != 0 {
		t.Fatalf("unowned listener: retry %v, err %v, probes %d", retry, err, controller.execCalls)
	}
	owned := &rgwReadinessTarget{state: container.State{Running: true}}
	if retry, err := probe.attempt(t.Context(), owned, "10.0.0.5"); err != nil || retry != nil || controller.execCalls != 1 {
		t.Fatalf("owned listener: retry %v, err %v, probes %d", retry, err, controller.execCalls)
	}
}

// Run the CLI probe locally against a loopback TLS listener.
type localProbeCLI struct {
	rgwTestContainer
	t *testing.T
}

func (c *localProbeCLI) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if len(args) != 7 || args[0] != "python3" || args[1] != "-I" || args[2] != "-c" {
		c.t.Fatal("expected isolated Python probe")
	}
	cmd := exec.CommandContext(ctx, "python3", args[1:]...)
	cmd.Env = append(cmd.Environ(), "PYTHONOPTIMIZE=1")
	if err := cmd.Run(); err != nil {
		return 1, nil, err
	}
	return 0, strings.NewReader(""), nil
}

func TestRGWTLSProbeWithPythonOptimize(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 unavailable")
	}
	for _, tc := range []struct {
		name             string
		status           int
		wrongLeaf, retry bool
	}{
		{"wrong leaf", 200, true, true},
		{"unavailable", 503, false, true},
		{"ready", 200, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tc.status) }))
			defer server.Close()
			host, port, err := net.SplitHostPort(server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			pin := sha256.Sum256(server.Certificate().Raw)
			if tc.wrongLeaf {
				pin[0] ^= 1
			}
			probe := rgwTLSProbe{cluster: testCluster(&localProbeCLI{t: t}, testhelper.TestConfig{}, nil), port: port, fingerprint: fmt.Sprintf("%x", pin)}
			target := &rgwReadinessTarget{state: container.State{Running: true}}
			retry, err := probe.attempt(t.Context(), target, host)
			if err != nil || (retry != nil) != tc.retry {
				t.Fatalf("retry %v, fatal %v", retry, err)
			}
		})
	}
}
