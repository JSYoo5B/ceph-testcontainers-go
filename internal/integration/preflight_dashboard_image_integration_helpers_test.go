//go:build all || integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/dashboard"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testPreflightDashboardImageMatchesOperation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	docker := mgrImageDocker(t, ctx)
	images := harness.IntegrationImageSet(t)
	image := harness.MGRModulesImage(t)
	// Remove only the requested module. The image retains the native MGR,
	// its baseline modules and the same runtime dependencies as the control.
	missing := buildMGRTestImage(t, ctx, docker, image,
		`RUN root="$(ceph-mgr --show-config-value mgr_module_path)" && test -d "$root/dashboard" && rm -rf "$root/dashboard"`+"\n", map[string]string{})
	for _, test := range []struct {
		name  string
		image string
		want  preflight.State
	}{
		{"published", image, preflight.StateObserved},
		{"dashboard removed", missing, preflight.StateUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			report, err := preflight.ObserveImages(ctx, preflight.ImageRequest{
				Image: test.image, Contract: preflight.ImageContractDashboard, BootstrapImage: images.Essential,
			})
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("Dashboard image preflight: %s", encoded)
			if len(report.Images) != 1 || report.Images[0].Verdict() != test.want {
				t.Fatalf("image verdict: got %+v, want %s", report.Images, test.want)
			}
			if report.Images[0].Image != test.image || report.Images[0].ImageID == "" {
				t.Fatalf("subject image identity was not recorded: %+v", report.Images[0])
			}
			if test.want == preflight.StateUnavailable && report.Images[0].Checks[0].Kind != preflight.KindImage {
				t.Fatalf("missing module was not classified as an image requirement: %+v", report.Images[0].Checks)
			}
			if len(report.Helpers) < 3 {
				t.Fatalf("native fixture resources were not recorded: %+v", report.Helpers)
			}
			for _, helper := range report.Helpers {
				if !helper.Released || helper.Cleanup != "" {
					t.Fatalf("probe cleanup was not confirmed: %+v", helper)
				}
			}
			// Exercise the public Dashboard operation against the identical
			// image, independently of the fixture that preflight removed.
			cluster, err := ceph.Run(ctx, "",
				ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: images.Essential, MGR: test.image})),
				ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()),
				ceph.WithStartupTimeout(2*time.Minute))
			testcontainers.CleanupContainer(t, cluster)
			if err != nil {
				t.Fatal(err)
			}
			d, err := dashboard.Start(ctx, cluster, dashboard.Config{TLS: newDashboardCA(t).leaf(t, 2)})
			if d != nil {
				restoreDashboardOnCleanup(t, d)
			}
			if test.want == preflight.StateUnavailable {
				if !errors.Is(err, ceph.ErrImageCapability) {
					t.Fatalf("Dashboard.Start on the missing-module image returned %v", err)
				}
			} else if err != nil {
				t.Fatalf("Dashboard.Start refused the observed image: %v", err)
			}
		})
	}
}

func testPreflightDashboardImageCancellationReleasesFixture(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	docker := mgrImageDocker(t, ctx)
	images := harness.IntegrationImageSet(t)
	image := harness.MGRModulesImage(t)
	probeCtx, stopProbe := context.WithCancel(ctx)
	defer stopProbe()
	type outcome struct {
		report *preflight.ImageReport
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		report, err := preflight.ObserveImages(probeCtx, preflight.ImageRequest{
			Image: image, Contract: preflight.ImageContractDashboard, BootstrapImage: images.Essential,
		})
		done <- outcome{report, err}
	}()
	// Interrupt only after Docker confirms that a probe-owned MON exists.
	// A fixed sleep could cancel before creation and would not exercise a
	// partially started fixture's cleanup.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var containerID string
	for containerID == "" {
		list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true,
			Filters: make(mobycl.Filters).Add("label", "org.testcontainers.ceph.preflight-owner")})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Items) > 0 {
			containerID = list.Items[0].ID
			stopProbe()
			break
		}
		select {
		case finished := <-done:
			t.Fatalf("probe completed before a partial fixture was observed: %+v %v", finished.report, finished.err)
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case finished := <-done:
		if !errors.Is(finished.err, context.Canceled) || finished.report == nil {
			t.Fatalf("interrupted probe returned %+v %v", finished.report, finished.err)
		}
		for _, helper := range finished.report.Helpers {
			if !helper.Released || helper.Cleanup != "" {
				t.Fatalf("interrupted fixture retained a resource: %+v", helper)
			}
		}
		if _, err := docker.ContainerInspect(ctx, containerID, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
			t.Fatalf("interrupted MON %s was not removed: %v", containerID, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
