//go:build all || integration

package harness

import (
	"context"
	"os"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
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

// RequireOfflineSubpath checks the mount API and the selected image tools
// before an OSD attachment or a shared MON workspace drill.
func RequireOfflineSubpath(t *testing.T, ctx context.Context, requests ...preflight.ImageRequest) {
	t.Helper()
	mounts, mountErr := preflight.Observe(ctx, preflight.Request{Capabilities: []preflight.Capability{preflight.CapabilityVolumeSubpath}})
	if mountErr != nil || mounts.Verdict(preflight.CapabilityVolumeSubpath) != preflight.StateObserved {
		t.Fatalf("offline mount: %v %v", mounts, mountErr)
	}
	tools, probeErr := preflight.ObserveImages(ctx, requests...)
	if probeErr != nil {
		t.Fatal(probeErr)
	}
	if len(tools.Images) != len(requests) || len(tools.Helpers) != len(requests) {
		t.Fatal("incomplete offline probe report")
	}
	for _, result := range tools.Images {
		if result.Verdict() != preflight.StateObserved {
			t.Fatalf("offline image: %+v", result)
		}
	}
	for _, helper := range tools.Helpers {
		if !helper.Released {
			t.Fatalf("offline probe left behind: %+v", helper)
		}
	}
	t.Logf("offline prerequisites observed with Docker API %s, %d probes released", mounts.Engine.ClientAPI, len(tools.Helpers))
}
