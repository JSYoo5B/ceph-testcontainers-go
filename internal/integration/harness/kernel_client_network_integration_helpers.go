//go:build all || integration

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// PublicEndpoint returns the IPv4 address of ctr's endpoint on the
// cluster's public bridge.
func PublicEndpoint(t *testing.T, ctx context.Context, cluster *ceph.Container, ctr testcontainers.Container) netip.Addr {
	t.Helper()
	inspection, err := ctr.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	name := StaticFacts(cluster).NetworkName
	if inspection.NetworkSettings == nil || inspection.NetworkSettings.Networks[name] == nil {
		t.Fatalf("container %s has no endpoint on %s", ctr.GetContainerID(), name)
	}
	addr := inspection.NetworkSettings.Networks[name].IPAddress
	if !addr.Is4() {
		t.Fatalf("container %s has no IPv4 address on %s: %v", ctr.GetContainerID(), name, addr)
	}
	return addr
}

// EntityAddressHost returns the IP address of a Ceph entity address as
// Ceph reports a client's, such as v1:172.18.0.5:0/3264, 172.18.0.5:0/3264
// or [v2:172.18.0.5:0/3264,v1:172.18.0.5:0/3264] (the first entry).
func EntityAddressHost(addr string) (netip.Addr, error) {
	s := strings.TrimSuffix(strings.TrimPrefix(addr, "["), "]")
	s, _, _ = strings.Cut(s, ",")
	s = strings.TrimPrefix(strings.TrimPrefix(s, "v1:"), "v2:")
	s, _, _ = strings.Cut(s, "/")
	host, err := netip.ParseAddrPort(s)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("entity address %q: %w", addr, err)
	}
	return host.Addr(), nil
}

// StartBackground starts script in ctr detached from the exec and records
// its exit code in /tmp/<name>.rc when it ends.
func StartBackground(t *testing.T, ctx context.Context, ctr testcontainers.Container, name, script string) {
	t.Helper()
	wrapper := fmt.Sprintf(`rm -f /tmp/%[1]s.rc; nohup sh -c '%[2]s; echo $? > /tmp/%[1]s.tmp && mv /tmp/%[1]s.tmp /tmp/%[1]s.rc' >/dev/null 2>&1 &`,
		name, strings.ReplaceAll(script, "'", `'\''`))
	code, r, err := ctr.Exec(ctx, []string{"sh", "-c", wrapper}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(r)
	if code != 0 {
		t.Fatalf("start %s exited %d: %s", name, code, out)
	}
}

// BackgroundExit returns the exit code that a script started with
// StartBackground recorded, and false while it runs.
func BackgroundExit(t *testing.T, ctx context.Context, ctr testcontainers.Container, name string) (string, bool) {
	t.Helper()
	code, r, err := ctr.Exec(ctx, []string{"sh", "-c", fmt.Sprintf(`cat /tmp/%s.rc 2>/dev/null`, name)}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(r)
	return strings.TrimSpace(string(out)), code == 0
}

// WaitBackground waits up to limit for a script started with
// StartBackground and returns its exit code.
func WaitBackground(t *testing.T, ctx context.Context, ctr testcontainers.Container, name string, limit time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		if rc, done := BackgroundExit(t, ctx, ctr, name); done {
			return rc
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not end within %s", name, limit)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// KernelLogLength returns the number of lines in the engine kernel's log,
// read through a privileged container such as a kernel client fixture's
// helper.
func KernelLogLength(t *testing.T, ctx context.Context, ctr testcontainers.Container) int {
	t.Helper()
	var n int
	if _, err := fmt.Sscan(ExecOutput(t, ctx, ctr, "sh", "-c", "dmesg | wc -l"), &n); err != nil {
		t.Fatal(err)
	}
	return n
}

// WaitKernelLog waits up to limit until the engine kernel's log lines after
// the first from lines include, in order, a line that contains each of
// want, and returns those lines.
func WaitKernelLog(t *testing.T, ctx context.Context, ctr testcontainers.Container, from int, limit time.Duration, want ...string) []string {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		lines := strings.Split(ExecOutput(t, ctx, ctr, "sh", "-c", fmt.Sprintf("dmesg | tail -n +%d", from+1)), "\n")
		var matched []string
		for _, line := range lines {
			if len(matched) < len(want) && strings.Contains(line, want[len(matched)]) {
				matched = append(matched, line)
			}
		}
		if len(matched) == len(want) {
			return matched
		}
		if time.Now().After(deadline) {
			t.Fatalf("the kernel log has no lines with %q in order within %s after line %d:\n%s", want, limit, from, strings.Join(lines, "\n"))
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

// MonClientSession is one client session that a MON reports.
type MonClientSession struct {
	GlobalID       uint64 `json:"global_id"`
	GlobalIDStatus string `json:"global_id_status"`
	SocketAddr     struct {
		Addr string `json:"addr"`
	} `json:"socket_addr"`
}

// MonClientSessions returns the MON sessions of the client with globalID.
// The cluster has one MON.
func MonClientSessions(t *testing.T, ctx context.Context, cluster *ceph.Container, globalID uint64) []MonClientSession {
	t.Helper()
	out, err := cluster.Ceph(ctx, "tell", "mon.*", "sessions", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var all []MonClientSession
	if err := json.Unmarshal(out, &all); err != nil {
		t.Fatalf("decode the MON sessions: %v: %s", err, out)
	}
	var found []MonClientSession
	for _, s := range all {
		if s.GlobalID == globalID {
			found = append(found, s)
		}
	}
	return found
}

// RequireReclaimedSession requires a MON session of globalID that reclaimed
// the global ID after a reconnect and whose socket address is at addr.
func RequireReclaimedSession(t *testing.T, ctx context.Context, cluster *ceph.Container, globalID uint64, addr netip.Addr) MonClientSession {
	t.Helper()
	sessions := MonClientSessions(t, ctx, cluster, globalID)
	for _, s := range sessions {
		host, err := netip.ParseAddrPort(s.SocketAddr.Addr)
		if s.GlobalIDStatus == "reclaim_ok" && err == nil && host.Addr() == addr {
			return s
		}
	}
	t.Fatalf("no MON session of global ID %d reclaimed it from %s: %+v", globalID, addr, sessions)
	return MonClientSession{}
}

// RetainedInterruption calls fault.InterruptNetwork again on an endpoint
// whose interruption the caller lost, with a fresh context, and returns the
// handle that the cluster retained, which that call returns with its
// refusal.
func RetainedInterruption(t *testing.T, cluster *ceph.Container, ctr testcontainers.Container) *fault.NetworkInterruption {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	retained, err := fault.InterruptNetwork(ctx, cluster, ctr, ceph.PublicNetworkPlane)
	if err == nil || retained == nil || retained.ContainerID != ctr.GetContainerID() {
		t.Fatalf("a second interruption of %s returned %+v, %v; want the retained handle with a refusal", ctr.GetContainerID(), retained, err)
	}
	t.Logf("KERNEL_CLIENT_RETAINED_INTERRUPTION %v", err)
	return retained
}
