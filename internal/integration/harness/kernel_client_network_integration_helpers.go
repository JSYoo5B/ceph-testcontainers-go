//go:build all || integration

package harness

import (
	"context"
	"fmt"
	"io"
	"net/netip"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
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
