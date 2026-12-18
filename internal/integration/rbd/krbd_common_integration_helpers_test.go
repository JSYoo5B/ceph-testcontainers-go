//go:build integration && ci_optional && (ci_batch_krbd_fixture || ci_batch_krbd_filesystem)

package rbd_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// Helpers shared by the krbd fixture and filesystem batches.

// runScript runs a shell script in ctr and returns its exit code and its
// combined output without surrounding space. An exec that fails fails the
// test.
func runScript(t *testing.T, ctx context.Context, ctr testcontainers.Container, script string) (int, string) {
	t.Helper()
	code, out, err := harness.SessionExec(ctx, ctr, "sh", "-c", script)
	if err != nil {
		t.Fatal(err)
	}
	return code, strings.TrimSpace(out)
}

// imageID is the native ID of image (name or namespace/name) in pool, read
// through the admin client.
func imageID(t *testing.T, ctx context.Context, admin testcontainers.Container, pool, image string) string {
	t.Helper()
	var info struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, admin, "rbd", "info", pool+"/"+image, "--format", "json")), &info); err != nil || info.ID == "" {
		t.Fatalf("rbd info %s/%s: %v", pool, image, err)
	}
	return info.ID
}
