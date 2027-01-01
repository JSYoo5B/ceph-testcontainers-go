package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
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
	image, opts := IntegrationImages(t)
	opts = append(opts, customizers...)
	clusters := make([]*ceph.Container, 2)
	for i := range clusters {
		cluster, err := ceph.Run(ctx, image, opts...)
		cleanupCluster(t, cluster, 3*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		clusters[i] = cluster
	}
	source, destination := clusters[0], clusters[1]
	a, err := ObserveCluster(source).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := ObserveCluster(destination).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sharedIsolatedNetwork := StaticFacts(source).NetworkName == StaticFacts(destination).NetworkName && !(StaticFacts(source).UsesHostNetwork && StaticFacts(destination).UsesHostNetwork)
	if a.FSID == "" || b.FSID == "" || a.FSID == b.FSID || sharedIsolatedNetwork {
		t.Fatal("source and destination are not independent Ceph clusters")
	}
	t.Logf("independent clusters: source FSID=%s OSDs=%d; destination FSID=%s OSDs=%d", a.FSID, a.OSDMap.NumOSDs, b.FSID, b.OSDMap.NumOSDs)
	clients := make([]testcontainers.Container, 2)
	for i, cluster := range clusters {
		client, err := testcontainers.Run(ctx, NativeClientImage(t, image), cluster.WithClient(),
			ceph.WithIdleEntrypoint(),
			clusterutil.WaitReady(servicehook.StartupTimeout(cluster), wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
		)
		if client != nil {
			CleanupMultiClusterContainer(t, client)
		}
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = client
		var status ceph.Status
		if err := json.Unmarshal(MultiClusterExecOutput(t, ctx, client, "ceph", "status", "--format", "json"), &status); err != nil {
			t.Fatal(err)
		}
		expected := []string{a.FSID, b.FSID}[i]
		if status.FSID != expected {
			t.Fatalf("client %d connected to FSID %s instead of %s", i, status.FSID, expected)
		}
	}
	if bytes.Equal(MultiClusterReadFile(t, ctx, clients[0], "/etc/ceph/ceph.client.admin.keyring"),
		MultiClusterReadFile(t, ctx, clients[1], "/etc/ceph/ceph.client.admin.keyring")) {
		t.Fatal("independent clusters unexpectedly share admin credentials")
	}
	return source, destination, clients[0], clients[1]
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
