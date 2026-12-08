//go:build all || integration

package harness

import (
	"os"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// OfflineToolImage reuses the cluster's selected essential or aggregate image
// unless the test explicitly supplies a compatible external toolkit. Missing
// tools fail the native command; no official-image fallback is selected.
func OfflineToolImage(t *testing.T, cluster *ceph.Container) string {
	t.Helper()
	if image := os.Getenv("CEPH_TEST_OFFLINE_TOOL_IMAGE"); image != "" {
		t.Logf("offline toolkit image: %s (explicit override)", image)
		return image
	}
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("offline toolkit image: %s (cluster selection)", facts.Images.Essential)
	return facts.Images.Essential
}
