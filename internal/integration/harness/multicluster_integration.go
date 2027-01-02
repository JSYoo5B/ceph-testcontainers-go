package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Both clusters own separate MON/MGR/OSDs, FSIDs and credentials. Bridge-mode
// clusters have separate networks; host-mode clusters share the host namespace.
// Federation links own the
// additional networking needed by mirror daemons and CephFS MGR peer validation. A client's FSID and credentials are
// checked so copying cannot succeed by accidentally reading the source's pool.
func NewMultiClusterPair(t *testing.T, customizers ...testcontainers.ContainerCustomizer) (*ceph.Container, *ceph.Container, testcontainers.Container, testcontainers.Container) {
	t.Helper()
	return NewMultiClusterPairWithContext(t, t.Context(), customizers...)
}

func NewMultiClusterPairWithContext(t *testing.T, ctx context.Context, customizers ...testcontainers.ContainerCustomizer) (*ceph.Container, *ceph.Container, testcontainers.Container, testcontainers.Container) {
	t.Helper()
	clusters, clients := NewIndependentClusters(t, ctx, 2, customizers...)
	return clusters[0], clusters[1], clients[0], clients[1]
}

// NewIndependentClusters starts count clusters with the same options at the
// same time, then one client of each, and checks that no two of them share an
// FSID, an isolated network or admin credentials.
func NewIndependentClusters(t *testing.T, ctx context.Context, count int, customizers ...testcontainers.ContainerCustomizer) ([]*ceph.Container, []testcontainers.Container) {
	t.Helper()
	image, opts := IntegrationImages(t)
	opts = append(opts, customizers...)
	clusters := StartClusters(t, ctx, image, count, opts...)
	fsids := make([]string, count)
	networks := make(map[string]bool)
	for i, cluster := range clusters {
		status, err := ObserveCluster(cluster).Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		facts := StaticFacts(cluster)
		if status.FSID == "" || slices.Contains(fsids, status.FSID) || !facts.UsesHostNetwork && networks[facts.NetworkName] {
			t.Fatalf("cluster %d is not an independent Ceph cluster: FSID=%q network=%q", i, status.FSID, facts.NetworkName)
		}
		fsids[i] = status.FSID
		networks[facts.NetworkName] = true
		t.Logf("independent cluster %d: FSID=%s OSDs=%d", i, status.FSID, status.OSDMap.NumOSDs)
	}
	clientImage := NativeClientImage(t, image)
	started, err := startTogether(count, func(i int) (*testcontainers.DockerContainer, error) {
		return testcontainers.Run(ctx, clientImage, clusters[i].WithClient(),
			ceph.WithIdleEntrypoint(),
			clusterutil.WaitReady(servicehook.StartupTimeout(clusters[i]), wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
		)
	}, func(client *testcontainers.DockerContainer) {
		if client != nil {
			CleanupMultiClusterContainer(t, client)
		}
	})
	if err != nil {
		t.Fatalf("start the cluster clients: %v", err)
	}
	clients := make([]testcontainers.Container, count)
	keyrings := make(map[string]bool)
	for i, client := range started {
		clients[i] = client
		var status ceph.Status
		if err := json.Unmarshal(MultiClusterExecOutput(t, ctx, client, "ceph", "status", "--format", "json"), &status); err != nil {
			t.Fatal(err)
		}
		if status.FSID != fsids[i] {
			t.Fatalf("client %d connected to FSID %s instead of %s", i, status.FSID, fsids[i])
		}
		keyring := string(MultiClusterReadFile(t, ctx, client, "/etc/ceph/ceph.client.admin.keyring"))
		if keyrings[keyring] {
			t.Fatal("independent clusters unexpectedly share admin credentials")
		}
		keyrings[keyring] = true
	}
	return clusters, clients
}

// StartClusters starts count clusters with the same options at the same time.
// Every cluster that Run returned, a partial one included, is terminated with
// the test, also when another one failed to start.
func StartClusters(t *testing.T, ctx context.Context, image string, count int, opts ...testcontainers.ContainerCustomizer) []*ceph.Container {
	t.Helper()
	began := time.Now()
	clusters, err := startTogether(count, func(int) (*ceph.Container, error) {
		return ceph.Run(ctx, image, slices.Clone(opts)...)
	}, func(cluster *ceph.Container) { cleanupCluster(t, cluster, 3*time.Minute) })
	if err != nil {
		t.Fatalf("start %d clusters: %v", count, err)
	}
	t.Logf("started %d clusters in %s", count, time.Since(began).Round(time.Second))
	return clusters
}

// startTogether calls start for each index at the same time and waits for all
// of them. It then passes every result to own on the calling goroutine, which
// registers the cleanup, and only after that reports the errors.
func startTogether[T any](count int, start func(int) (T, error), own func(T)) ([]T, error) {
	results, errs := make([]T, count), make([]error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			if results[i], errs[i] = start(i); errs[i] != nil {
				errs[i] = fmt.Errorf("number %d: %w", i, errs[i])
			}
		})
	}
	wg.Wait()
	for _, result := range results {
		own(result)
	}
	return results, errors.Join(errs...)
}

func CleanupMultiClusterContainer(t *testing.T, ctr testcontainers.Container) {
	t.Helper()
	t.Cleanup(func() {
		ReleaseAfterDiagnostics(t, time.Minute, func(ctx context.Context) {
			MultiClusterLogContainer(t, ctx, ctr)
		}, func(ctx context.Context) {
			if err := ctr.Terminate(ctx); err != nil {
				t.Errorf("terminate multicluster client/daemon: %v", err)
			}
		})
	})
}

func MultiClusterExecOutput(t *testing.T, ctx context.Context, ctr testcontainers.Container, args ...string) []byte {
	t.Helper()
	return mustExec(t, ctx, ctr, 4*time.Minute, args...)
}

func MultiClusterReadFile(t *testing.T, ctx context.Context, ctr testcontainers.Container, path string) []byte {
	t.Helper()
	reader, err := ctr.CopyFileFromContainer(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// Stop source data/control daemons without removing its network, which is still
// attached to multicluster link resources. The isolated MGR may remain
// running, but no source MON, OSD, MDS or RGW can serve or replicate data.
func StopMultiClusterSource(t *testing.T, ctx context.Context, source *ceph.Container) {
	t.Helper()
	ctrs := append(clusteraccess.ServiceContainers(t, source), OSDContainers(t, source)...)
	ctrs = append(ctrs, source.Container)
	for _, ctr := range ctrs {
		timeout := 3 * time.Second
		if err := ctr.Stop(ctx, &timeout); err != nil {
			t.Fatal(err)
		}
		if ctr.IsRunning() {
			t.Fatalf("source container %s still running after Stop", ctr.GetContainerID())
		}
	}
	t.Log("source MON/OSDs and optional MDS/RGW stopped; destination reads must use its own data")
}

// SiteCluster starts an independent single-OSD site member with an external
// client. Regional clusters use the same names, with quorum opposite the OSD.
func SiteCluster(t *testing.T, zoned bool) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	if zoned {
		c := NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(RegionalZoneConfig(t)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "b"})))
		return c, RegionalClient(t, t.Context(), c, "a")
	}
	c := NewRegionalCluster(t, ceph.Run, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	image, _ := IntegrationImages(t)
	client, err := testcontainers.Run(t.Context(), NativeClientImage(t, image), c.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		CleanupMultiClusterContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	return c, client
}
