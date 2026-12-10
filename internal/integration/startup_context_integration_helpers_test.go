//go:build all || (integration && diagnostics)

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	cerrdefs "github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// startupContextKey is a synthetic Cephx key that a failing container prints,
// so that the test can check its redaction in the returned context.
const startupContextKey = "AQBzVgxpAAAAABAAqZ0vDgPV3VyGzjYKOxkWJg=="

// testFirstMonitorExitContext makes the first MON's container exit with a
// known code and output, through a public Run customizer only, and checks the
// startup context that Run returns and the cleanup of the partial cluster.
func testFirstMonitorExitContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, testcontainers.WithEntrypoint("/bin/sh", "-c",
		"echo 'controlled first MON failure'; echo 'key = "+startupContextKey+"' >&2; exit 23"), testcontainers.WithCmd())
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	failure := requireStartupContext(t, err)
	t.Logf("startup failure of the first MON:\n%v", err)
	if cluster == nil || cluster.Container == nil {
		t.Fatalf("Run returned no partial cluster with %v", err)
	}
	got := failure.Targets[0]
	if failure.Phase != "readiness" || len(failure.Targets) != 1 || got.Target != "mon.a" || got.ContainerID != cluster.GetContainerID() ||
		got.Status != "exited" || got.ExitCode != 23 || got.OOMKilled || got.Unavailable != "" ||
		!strings.Contains(got.Logs, "controlled first MON failure") || !strings.Contains(got.Logs, "key = [REDACTED]") {
		t.Fatalf("startup context of the first MON = %+v", failure)
	}
	requireUnclassifiedStartup(t, err)
	requireOwnedCleanup(t, cluster, got.ContainerID)
}

// testFirstMonitorReadinessContext keeps the first MON's container running
// without a MON past the startup timeout and checks that the context reports
// the running container and the timeout, and no category.
func testFirstMonitorReadinessContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithStartupTimeout(20*time.Second), testcontainers.WithEntrypoint("/bin/sh", "-c",
		"echo 'controlled first MON stall'; exec sleep 600"), testcontainers.WithCmd())
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	failure := requireStartupContext(t, err)
	t.Logf("startup failure of the first MON:\n%v", err)
	if cluster == nil || cluster.Container == nil {
		t.Fatalf("Run returned no partial cluster with %v", err)
	}
	got := failure.Targets[0]
	if failure.Phase != "readiness" || got.Target != "mon.a" || got.ContainerID != cluster.GetContainerID() || got.Status != "running" ||
		got.Unavailable != "" || !strings.Contains(got.Logs, "controlled first MON stall") {
		t.Fatalf("startup context of the first MON = %+v", failure)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the readiness timeout is not kept: %v", err)
	}
	requireUnclassifiedStartup(t, err)
	requireOwnedCleanup(t, cluster, got.ContainerID)
}

// testGatewayExitContext starts a working cluster and then a gateway whose
// bootstrap script refuses its environment and exits, through rgw.Start and
// a public customizer only.
func testGatewayExitContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{},
		testcontainers.WithEnv(map[string]string{"CEPH_RGW_SYNC_LEASE_PERIOD": "not-a-number"}))
	failure := requireStartupContext(t, err)
	t.Logf("startup failure of the gateway:\n%v", err)
	if gateway == nil || gateway.Container == nil {
		t.Fatalf("rgw.Start returned no partial gateway with %v", err)
	}
	got := failure.Targets[0]
	if failure.Phase != "readiness" || len(failure.Targets) != 1 || !strings.HasPrefix(got.Target, "rgw") ||
		got.ContainerID != gateway.GetContainerID() || got.Status != "exited" || got.ExitCode != 1 || got.Unavailable != "" ||
		!strings.Contains(got.Logs, "invalid RGW sync lease period") {
		t.Fatalf("startup context of the gateway = %+v", failure)
	}
	requireUnclassifiedStartup(t, err)
	requireOwnedCleanup(t, cluster, got.ContainerID)
}

// requireStartupContext returns the startup context of err and checks that
// its text never shows the synthetic key.
func requireStartupContext(t *testing.T, err error) *ceph.StartupFailure {
	t.Helper()
	var failure *ceph.StartupFailure
	if !errors.As(err, &failure) || len(failure.Targets) == 0 {
		t.Fatalf("no startup context in %v", err)
	}
	if strings.Contains(err.Error(), startupContextKey) {
		t.Fatalf("the startup context shows a key: %v", err)
	}
	return failure
}

// requireUnclassifiedStartup checks that an exit or a timeout alone gave the
// failure no category.
func requireUnclassifiedStartup(t *testing.T, err error) {
	t.Helper()
	for _, kind := range []error{ceph.ErrInvalidRequest, ceph.ErrUnsupported, ceph.ErrImageCapability, ceph.ErrEnvironmentUnavailable, ceph.ErrNativeFailure} {
		if errors.Is(err, kind) {
			t.Fatalf("an exit or a timeout was classified as %v: %v", kind, err)
		}
	}
}

// requireOwnedCleanup terminates cluster and checks with its own Docker
// client that the failed container and every container that carries the
// cluster's owner label are gone.
func requireOwnedCleanup(t *testing.T, cluster *ceph.Container, failed string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	inspection, err := docker.ContainerInspect(ctx, failed, mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect the failed container before cleanup: %v", err)
	}
	owner := inspection.Container.Config.Labels[clusterutil.OwnerLabel]
	if owner == "" {
		t.Fatal("the failed container has no owner label")
	}
	if err := cluster.Terminate(ctx); err != nil {
		t.Fatalf("terminate the partial cluster: %v", err)
	}
	if _, err := docker.ContainerInspect(ctx, failed, mobycl.ContainerInspectOptions{}); !cerrdefs.IsNotFound(err) {
		t.Fatalf("the failed container survived cleanup: %v", err)
	}
	left, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("label", clusterutil.OwnerLabel+"="+owner)})
	if err != nil {
		t.Fatal(err)
	}
	if len(left.Items) != 0 {
		t.Fatalf("%d owned containers survived cleanup", len(left.Items))
	}
}
