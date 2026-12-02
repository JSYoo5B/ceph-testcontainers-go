//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_mgr_image))))

//ci: timeout=40m job-timeout=55 image-roles=essential,client,mgr-modules

package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/roleprobe"
	"github.com/testcontainers/testcontainers-go"
)

// TestPreflightRGWMetadataImage uses the published official image as a
// curl-capable control. Curl is optional in the pruned RGW setup runtime:
// missing it preserves the operation's combined-status fallback.
func TestPreflightRGWMetadataImage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	metadataImage := "quay.io/ceph/ceph:v" + imageRelease(t, ctx, harness.EssentialImage(t))
	t.Logf("independent metadata image control=%s", metadataImage)
	assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: metadataImage, Contract: preflight.ImageContractRGWMetadata}, "", preflight.StateObserved)
	docker := mgrImageDocker(t, ctx)
	missing := buildMGRTestImage(t, ctx, docker, metadataImage, `RUN rm -f "$(command -v curl)"`+"\n", map[string]string{})
	assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: missing, Contract: preflight.ImageContractRGWMetadata}, preflight.CheckKeyImageCurl, preflight.StateUnavailable)
	ctr, err := testcontainers.Run(ctx, missing, ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	result, err := multicluster.Run(ctx, multicluster.Command{Target: ctr, StdoutLimit: 4096, Argv: roleprobe.CurlArgv("curl", "--version")})
	if err != nil || !roleprobe.MissingCurl(result.ExitCode) {
		t.Fatalf("metadata lookup did not refuse missing curl: exit=%d err=%v", result.ExitCode, err)
	}
}
