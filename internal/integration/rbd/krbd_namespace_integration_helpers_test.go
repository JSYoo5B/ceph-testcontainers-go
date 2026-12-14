//go:build integration && ci_optional && (ci_batch_krbd_fixture || ci_batch_krbd_filesystem)

package rbd_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// requireNamespaceImages checks a complete namespace by name and native ID.
// A failed lookup, an unreadable listing or an image moved to trash cannot
// establish that the fixture removed its clone.
func requireNamespaceImages(t *testing.T, ctx context.Context, admin testcontainers.Container, pool, namespace string, want map[string]string) {
	t.Helper()
	args := []string{"--pool", pool, "--format", "json"}
	prefix := pool + "/"
	if namespace != "" {
		args = append(args, "--namespace", namespace)
		prefix += namespace + "/"
	}
	var names []string
	raw := harness.ExecOutput(t, ctx, admin, append([]string{"rbd", "ls"}, args...)...)
	if err := json.Unmarshal([]byte(raw), &names); err != nil || names == nil || len(names) != len(want) {
		t.Fatalf("images in %s: %q, %v, want %v", prefix, raw, err, want)
	}
	seen := make(map[string]bool)
	for _, name := range names {
		var info struct{ ID string }
		out := harness.ExecOutput(t, ctx, admin, "rbd", "info", "--format", "json", prefix+name)
		if err := json.Unmarshal([]byte(out), &info); err != nil || seen[name] || info.ID == "" || info.ID != want[name] {
			t.Fatalf("image %s%s in %q: %q, %v, want %v", prefix, name, raw, out, err, want)
		}
		seen[name] = true
	}
	var trash []json.RawMessage
	out := harness.ExecOutput(t, ctx, admin, append([]string{"rbd", "trash", "ls"}, args...)...)
	if err := json.Unmarshal([]byte(out), &trash); err != nil || trash == nil || len(trash) != 0 {
		t.Fatalf("trash in %s: %q, %v, want an empty list", prefix, out, err)
	}
}
