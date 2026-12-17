//go:build all || (integration && multicluster)

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func RBDScopeImage(pool, namespace, name string) string {
	if namespace == "" {
		return pool + "/" + name
	}
	return pool + "/" + namespace + "/" + name
}

func RBDScopeCreate(t *testing.T, ctx context.Context, client testcontainers.Container, pool, namespace, name string, journal bool) {
	t.Helper()
	features := "layering,exclusive-lock"
	if journal {
		features += ",journaling"
	}
	ExecCommand(t, ctx, client, "rbd", "create", RBDScopeImage(pool, namespace, name), "--size", "2M", "--object-size", "1M", "--image-feature", features)
}

func RBDScopeAssertUnmirrored(t *testing.T, ctx context.Context, client testcontainers.Container, image string) {
	t.Helper()
	if err := RBDRequireUnmirrored(RBDOutput(t, ctx, client, "info", image, "--format", "json"), image); err != nil {
		t.Fatal(err)
	}
}

func RBDScopeAssertReplicaIdentity(t *testing.T, ctx context.Context, source, destination testcontainers.Container, pool, sourceNamespace, destinationNamespace, name, mode string) {
	t.Helper()
	globalID := ""
	for _, site := range []struct {
		client    testcontainers.Container
		namespace string
		primary   bool
	}{
		{source, sourceNamespace, true}, {destination, destinationNamespace, false},
	} {
		var info struct {
			Features  []string `json:"features"`
			Mirroring struct {
				Mode, State string
				Primary     bool
				GlobalID    string `json:"global_id"`
			} `json:"mirroring"`
		}
		if err := json.Unmarshal(RBDOutput(t, ctx, site.client, "info", RBDScopeImage(pool, site.namespace, name), "--format", "json"), &info); err != nil {
			t.Fatal(err)
		}
		if info.Mirroring.Mode != mode || info.Mirroring.State != "enabled" || info.Mirroring.Primary != site.primary || info.Mirroring.GlobalID == "" || !slices.Contains(info.Features, "exclusive-lock") || (mode == "journal" && !slices.Contains(info.Features, "journaling")) {
			t.Fatalf("native replica identity/mode differs: %+v expected primary=%t mode=%s", info, site.primary, mode)
		}
		if globalID != "" && info.Mirroring.GlobalID != globalID {
			t.Fatalf("destination image is not the source's native replica: source=%s destination=%s", globalID, info.Mirroring.GlobalID)
		}
		globalID = info.Mirroring.GlobalID
	}
}

func RBDScopeIO(t *testing.T, ctx context.Context, client testcontainers.Container, mode, fsid, pool, namespace, name string, offset int, data []byte) {
	t.Helper()
	const path = "/tmp/rbd-scope-fixture"
	if err := client.CopyToContainer(ctx, data, path, 0o600); err != nil {
		t.Fatal(err)
	}
	code, output, err := RBDMultiClusterExec(ctx, client, "python3", "-c", RBDJournalIOScript, mode, fsid, pool, namespace, name, fmt.Sprint(offset), path)
	if err != nil || code != 0 {
		t.Fatalf("native namespace I/O failed mode=%s namespace=%q image=%s: exit=%d error=%v output=%s", mode, namespace, name, code, err, output)
	}
}

func RBDScopeWaitBytes(t *testing.T, parent context.Context, client testcontainers.Container, fsid, pool, namespace, name string, expected []byte) {
	t.Helper()
	waitReplica(t, parent, client, replicaSpec{image: RBDScopeImage(pool, namespace, name), fsid: fsid, pool: pool, namespace: namespace, name: name}, expected)
}
