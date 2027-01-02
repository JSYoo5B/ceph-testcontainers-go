package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func ownRoleCluster(t *testing.T, c *ceph.Container) {
	t.Helper()
	if c != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := c.Terminate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
}

// The ordinary RBD fixture has neither an auxiliary nor an RGW image to fall
// back to. Its toolkit executor survives MON membership changes independently.
func TestRoleImagesOrdinaryRBD(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	roles := harness.SeparateRoleImages(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	images := ceph.ImageSet{Essential: roles.Essential, Client: roles.Client}
	c, err := ceph.Run(ctx, "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	ownRoleCluster(t, c)
	if err != nil {
		t.Fatal(err)
	}
	client, err := c.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if client == clusteraccess.ControlContainer(t, c) {
		t.Fatal("toolkit silently uses core")
	}
	code, _, err := client.Exec(ctx, []string{"sh", "-c", "! command -v radosgw-admin && ! command -v rbd-mirror && ! command -v ceph-mon"})
	if err != nil || code != 0 {
		t.Fatalf("client is not a constrained toolkit: exit %d %v", code, err)
	}
	if _, err := c.CreatePool(ctx, ceph.PoolConfig{Name: "role-rbd", PGNum: 1, Replicas: 1, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, c, "role-rbd"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddMonitor(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddMonitor(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	if err := c.Container.Stop(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := rbd.CreateNamespace(ctx, c, "role-rbd", "after-mon-stop"); err != nil {
		t.Fatal(err)
	}
	if again, err := c.ClientContainer(ctx); err != nil || again != client {
		t.Fatalf("executor was replaced: %v", err)
	}
}

// No generic client image is supplied. Multisite setup must select the RGW
// administration runtime, while Gateway.Admin retains gateway-local scope.
func TestMultiClusterRoleImagesRGWWithoutClient(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	roles := harness.SeparateRoleImages(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	images := ceph.ImageSet{Essential: roles.Essential, RGW: roles.RGW}
	source, err := ceph.Run(ctx, "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
	ownRoleCluster(t, source)
	if err != nil {
		t.Fatal(err)
	}
	destination, err := ceph.Run(ctx, "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
	ownRoleCluster(t, destination)
	if err != nil {
		t.Fatal(err)
	}
	f, err := multisite.Run(ctx, images.RGW, multisite.WithConfig(multisite.Config{Source: source, Destination: destination}))
	if f != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := f.Terminate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Source.Admin(ctx, "user", "list"); err != nil {
		t.Fatal(err)
	}
}
