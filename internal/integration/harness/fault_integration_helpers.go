//go:build all || integration

package harness

import (
	"context"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// Helpers shared by fault fixtures that run in separate CI batches.

func MustCeph(t *testing.T, ctx context.Context, cluster *ceph.Container, args ...string) []byte {
	t.Helper()
	data, err := cluster.Ceph(ctx, args...)
	if err != nil {
		t.Fatal(args, err)
	}
	return data
}

func ExecOutput(t *testing.T, ctx context.Context, ctr testcontainers.Container, args ...string) string {
	t.Helper()
	return strings.TrimSpace(string(mustExec(t, ctx, ctr, 3*time.Minute, args...)))
}

// NativeBinaryRelease is the Ceph release that binary in ctr reports with
// --version, the value a role's timing qualification judges, which can differ
// from the cluster's own release when role images are selected separately.
func NativeBinaryRelease(t *testing.T, ctx context.Context, ctr testcontainers.Container, binary string) string {
	t.Helper()
	words := strings.Fields(ExecOutput(t, ctx, ctr, binary, "--version"))
	if len(words) < 3 || words[0] != "ceph" || words[1] != "version" {
		t.Fatalf("%s --version did not report a Ceph release: %q", binary, strings.Join(words, " "))
	}
	return words[2]
}
