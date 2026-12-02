//go:build all || integration

package harness

import (
	"os"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// OfflineToolImage selects a toolkit independently of the fixture's role
// images, which intentionally omit objectstore/kvstore recovery programs.
func OfflineToolImage(t *testing.T, cluster *ceph.Container) string {
	t.Helper()
	if image := os.Getenv("CEPH_TEST_OFFLINE_TOOL_IMAGE"); image != "" {
		return image
	}
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	return "quay.io/ceph/ceph:v" + facts.CephVersion
}
