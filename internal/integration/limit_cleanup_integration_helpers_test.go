//go:build all || integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Restart invalidates the lease. The first Terminate must still sweep the
// privileged helper even though it cannot restore the old cgroup.
func checkLimitHelperRemoval(t *testing.T, ctx context.Context, c *ceph.Container, client testcontainers.Container, osd *ceph.OSDContainer, role string) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	target, err := docker.ContainerInspect(ctx, osd.GetContainerID(), mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const label = "org.testcontainers.ceph.cluster"
	owner := target.Container.Config.Labels[label]
	filters := make(mobycl.Filters).Add("label", label+"="+owner).Add("label", "org.testcontainers.ceph.role="+role)
	helpers, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: filters})
	if err != nil || owner == "" || len(helpers.Items) != 1 {
		t.Fatalf("expected one owned %s: count=%d err=%v", role, len(helpers.Items), err)
	}
	if err := client.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := osd.Stop(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := osd.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Terminate(ctx); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "restarted") {
		t.Fatalf("expected refused restore, got %v", err)
	}
	if _, err := docker.ContainerInspect(ctx, helpers.Items[0].ID, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("%s removal unconfirmed: %v", role, err)
	}
}
