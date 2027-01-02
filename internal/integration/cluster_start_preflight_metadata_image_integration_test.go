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
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// TestPreflightRGWMetadataImage uses the published official image as a
// curl-capable control. Curl is optional in the pruned RGW setup runtime:
// missing it preserves the operation's combined-status fallback.
func TestPreflightRGWMetadataImage(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	metadataImage := harness.OfficialCephImage(imageRelease(t, ctx, harness.EssentialImage(t)))
	docker := mgrImageDocker(t, ctx)
	prepareMetadataControl(t, ctx, docker, metadataImage)
	assertMetadataImage(t, ctx, docker, metadataImage, "", preflight.StateObserved)
	missing := buildMGRTestImage(t, ctx, docker, metadataImage, `RUN rm -f "$(command -v curl)"`+"\n", map[string]string{})
	assertMetadataImage(t, ctx, docker, missing, preflight.CheckKeyImageCurl, preflight.StateUnavailable)
	ctr, err := testcontainers.Run(ctx, missing, ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	result, err := multicluster.Run(ctx, multicluster.Command{Target: ctr, StdoutLimit: 4096, Argv: roleprobe.CurlArgv("curl", "--version")})
	if err != nil || !roleprobe.MissingCurl(result.ExitCode) {
		t.Fatalf("metadata lookup did not refuse missing curl: exit=%d err=%v", result.ExitCode, err)
	}
	t.Logf("metadata lookup confirmed missing curl: exit=%d", result.ExitCode)
}

// The pruned role set does not include the official control. Prepare it
// within the test deadline so a cold pull cannot consume the probe budget.
func prepareMetadataControl(t *testing.T, ctx context.Context, docker *mobycl.Client, image string) {
	t.Helper()
	info, err := docker.ImageInspect(ctx, image)
	cached := err == nil
	if errdefs.IsNotFound(err) {
		provider, providerErr := testcontainers.NewDockerProvider()
		if providerErr != nil {
			t.Fatal(providerErr)
		}
		defer func() {
			if err := provider.Close(); err != nil {
				t.Error(err)
			}
		}()
		t.Logf("metadata control %s absent, pulling", image)
		start := time.Now()
		if err := provider.PullImage(ctx, image); err != nil {
			t.Fatalf("pull metadata control %s after %s: %v", image, time.Since(start), err)
		}
		t.Logf("metadata control pull took %s", time.Since(start))
		info, err = docker.ImageInspect(ctx, image)
	}
	if err != nil {
		t.Fatalf("inspect metadata control %s: %v", image, err)
	}
	t.Logf("metadata control=%s cached=%t digests=%v", image, cached, info.RepoDigests)
}

func assertMetadataImage(t *testing.T, ctx context.Context, docker *mobycl.Client, image string, missing preflight.CheckKey, want preflight.State) {
	t.Helper()
	request := preflight.ImageRequest{Image: image, Contract: preflight.ImageContractRGWMetadata}
	report := assertRoleImageVerdict(t, ctx, request, missing, want)
	if checks := report.Images[0].Checks; len(checks) != 1 || checks[0].Key != preflight.CheckKeyImageCurl || checks[0].Source != preflight.SourceHelperProbe {
		t.Fatalf("expected a curl probe: %+v", checks)
	}
	if len(report.Helpers) != 1 || !report.Helpers[0].Started || report.Helpers[0].ContainerID == "" {
		t.Fatalf("expected one started metadata helper: %+v", report.Helpers)
	}
	id := report.Helpers[0].ContainerID
	if _, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("removal of metadata helper %s unconfirmed: %v", id, err)
	}
	t.Logf("metadata curl=%s helper=%s removed", report.Images[0].Checks[0].State, id)
}
