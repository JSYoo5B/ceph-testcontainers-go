//go:build all || integration

package integration_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testPreflightZoneImageMatchesOperation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	helper := harness.NetemImage(t)
	image, base := harness.NativeIntegrationImages(t)
	// A separately owned bystander must survive every partial-boundary teardown.
	bystander, err := testcontainers.Run(ctx, helper, ceph.WithIdleEntrypoint(), testcontainers.WithLabels(map[string]string{regionalBoundary: "image-contract-bystander"}))
	if bystander != nil {
		testcontainers.CleanupContainer(t, bystander)
	}
	if err != nil {
		t.Fatal(err)
	}
	inventory := func() []string {
		t.Helper()
		filter := mobycl.Filters{}.Add("label", regionalBoundary)
		containers, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: filter})
		if err != nil {
			t.Fatal(err)
		}
		networks, err := docker.NetworkList(ctx, mobycl.NetworkListOptions{Filters: filter})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, ctr := range containers.Items {
			ids = append(ids, "container "+ctr.ID)
		}
		for _, net := range networks.Items {
			ids = append(ids, "network "+net.ID)
		}
		slices.Sort(ids)
		return ids
	}
	baseline := inventory()
	check := func(t *testing.T, subject string, want preflight.State) {
		t.Helper()
		report, err := preflight.ObserveImages(ctx, preflight.ImageRequest{Image: subject, Contract: preflight.ImageContractZoneBoundary})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Images) != 1 || report.Images[0].Verdict() != want || len(report.Images[0].Checks) != 1 {
			t.Fatalf("zone image verdict: %+v", report)
		}
		if entry := report.Images[0].Checks[0]; entry.Key != preflight.CheckKeyImageZoneTools || entry.State != want || (want == preflight.StateUnavailable && entry.Kind != preflight.KindImage) {
			t.Fatalf("zone image check: %+v", entry)
		}
		for _, run := range report.Helpers {
			if !run.Released {
				t.Fatalf("zone image probe retained helper: %+v", run)
			}
		}
		zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(subject)
		cluster, runErr := ceph.Run(ctx, image, append(base, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithNoInitialManagers()))...)
		if want == preflight.StateObserved && runErr != nil {
			t.Errorf("observed helper refused by zone operation: %v", runErr)
		}
		if want == preflight.StateUnavailable && (!errors.Is(runErr, ceph.ErrImageCapability) || errors.Is(runErr, ceph.ErrEnvironmentUnavailable)) {
			t.Errorf("missing helper prerequisite incorrectly classified: %v", runErr)
		}
		if cluster == nil {
			t.Fatal("zone Run returned no cleanup owner")
		}
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		if err := cluster.Terminate(cleanup); err != nil {
			t.Fatal(err)
		}
		if after := inventory(); !slices.Equal(baseline, after) {
			t.Fatalf("boundary cleanup changed bystander inventory: %v -> %v", baseline, after)
		}
		t.Logf("zone image=%s verdict=%s operation-matched=true cleanup-confirmed=true", subject, want)
	}
	t.Run("published", func(t *testing.T) { check(t, helper, preflight.StateObserved) })
	for _, tool := range []string{"cat", "wc", "sh", "sleep", "ip"} {
		t.Run("missing-"+tool, func(t *testing.T) {
			dockerfile := "USER 0\nRUN command -v " + tool + ` >/dev/null && for d in /usr/local/sbin /usr/local/bin /usr/sbin /usr/bin /sbin /bin; do rm -f "$d/` + tool + `"; done; hash -r; ! command -v ` + tool + " >/dev/null\n"
			broken := buildMGRTestImage(t, ctx, docker.Client, helper, dockerfile, map[string]string{})
			check(t, broken, preflight.StateUnavailable)
		})
	}
	t.Run("nonroot-router-root-only-wc", func(t *testing.T) {
		dockerfile := `USER 0
RUN python3 -c 'import os,shutil; data=open(shutil.which("wc"),"rb").read(); [os.unlink(os.path.join(d,"wc")) for d in set(os.environ["PATH"].split(":")) if os.path.lexists(os.path.join(d,"wc"))]; os.makedirs("/usr/local/bin",exist_ok=True); open("/usr/local/bin/wc","wb").write(data); os.chmod("/usr/local/bin/wc",0o700)' 
USER 65532:65532
`
		subject := buildMGRTestImage(t, ctx, docker.Client, helper, dockerfile, map[string]string{})
		check(t, subject, preflight.StateObserved)
	})
	t.Run("no-python-requirement", func(t *testing.T) {
		dockerfile := `USER 0
RUN for d in /usr/local/sbin /usr/local/bin /usr/sbin /usr/bin /sbin /bin; do rm -f "$d/python3"; done; hash -r; ! command -v python3 >/dev/null
`
		subject := buildMGRTestImage(t, ctx, docker.Client, helper, dockerfile, map[string]string{})
		check(t, subject, preflight.StateObserved)
	})
}
