package integration_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

func explicitRoleImage(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required for roles native tests", name)
	}
	return value
}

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
	testgate.Manual(t)
	images := ceph.ImageSet{Essential: explicitRoleImage(t, "CEPH_TEST_ESSENTIAL_IMAGE"), Client: explicitRoleImage(t, "CEPH_TEST_CLIENT_IMAGE")}
	c, err := ceph.Run(t.Context(), "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	ownRoleCluster(t, c)
	if err != nil {
		t.Fatal(err)
	}
	client, err := c.ClientContainer(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if client == clusteraccess.ControlContainer(t, c) {
		t.Fatal("toolkit silently uses core")
	}
	code, _, err := client.Exec(t.Context(), []string{"sh", "-c", "! command -v radosgw-admin && ! command -v rbd-mirror && ! command -v ceph-mon"})
	if err != nil || code != 0 {
		t.Fatalf("client is not a constrained toolkit: exit %d %v", code, err)
	}
	if _, err := c.CreatePool(t.Context(), ceph.PoolConfig{Name: "role-rbd", PGNum: 1, Replicas: 1, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(t.Context(), c, "role-rbd"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddMonitor(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddMonitor(t.Context(), "c"); err != nil {
		t.Fatal(err)
	}
	if err := c.Container.Stop(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := rbd.CreateNamespace(t.Context(), c, "role-rbd", "after-mon-stop"); err != nil {
		t.Fatal(err)
	}
	if again, err := c.ClientContainer(t.Context()); err != nil || again != client {
		t.Fatalf("executor was replaced: %v", err)
	}
}

// No generic client image is supplied. Multisite setup must select the RGW
// administration runtime, while Gateway.Admin retains gateway-local scope.
func TestRoleImagesRGWWithoutClient(t *testing.T) {
	testgate.Manual(t)
	images := ceph.ImageSet{Essential: explicitRoleImage(t, "CEPH_TEST_ESSENTIAL_IMAGE"), RGW: explicitRoleImage(t, "CEPH_TEST_RGW_IMAGE")}
	source, err := ceph.Run(t.Context(), "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
	ownRoleCluster(t, source)
	if err != nil {
		t.Fatal(err)
	}
	destination, err := ceph.Run(t.Context(), "", ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)), ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
	ownRoleCluster(t, destination)
	if err != nil {
		t.Fatal(err)
	}
	f, err := multisite.Run(t.Context(), images.RGW, multisite.WithConfig(multisite.Config{Source: source, Destination: destination}))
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
	if _, err := f.Source.Admin(t.Context(), "user", "list"); err != nil {
		t.Fatal(err)
	}
}
