//go:build all || integration

package integration_test

import (
	"context"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	cerrdefs "github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// A failed pull has no MON to inspect. Use the same owner as finalization.
func checkPartialCleanup(t *testing.T, ctx context.Context, cluster *ceph.Container, missingImage bool) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	owner := hookreg.Evidence.(interface{ Owner(*ceph.Container) string }).Owner(cluster)
	if owner == "" {
		t.Fatal("missing bootstrap owner")
	}
	network := isolationNetworkID(t, ctx, docker, cluster)
	if network == "" {
		t.Fatal("missing bootstrap bridge")
	}
	checkEmpty := func() {
		t.Helper()
		if left := isolationOwnedContainers(t, ctx, docker, owner); len(left) != 0 {
			t.Fatalf("unexpected bootstrap containers: %v", left)
		}
	}
	if missingImage {
		checkEmpty()
	}
	for i := 1; i <= 2; i++ {
		if err := cluster.Terminate(ctx); err != nil {
			t.Fatalf("Terminate call %d: %v", i, err)
		}
		checkEmpty()
		requireNetworkRemoved(t, ctx, docker, "partial cluster", network)
	}
}

// requireNetworkRemoved fails unless Docker reports the network as not found.
// Any other inspection error is no evidence of removal.
func requireNetworkRemoved(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient, who, network string) {
	t.Helper()
	if network == "" {
		return
	}
	_, err := docker.NetworkInspect(ctx, network, mobycl.NetworkInspectOptions{})
	switch {
	case err == nil:
		t.Fatalf("%s's network %.12s remains after Terminate", who, network)
	case !cerrdefs.IsNotFound(err):
		t.Fatalf("%s's network %.12s: inspection failed, so its removal is unproven: %v", who, network, err)
	}
}

// isolationOwnedContainers lists the IDs of every container, running or not,
// that carries owner, sorted.
func isolationOwnedContainers(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient, owner string) []string {
	t.Helper()
	list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("label", clusterutil.OwnerLabel+"="+owner)})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(list.Items))
	for _, ctr := range list.Items {
		ids = append(ids, ctr.ID)
	}
	slices.Sort(ids)
	return ids
}

// isolationNetworkID returns the ID of the cluster's public bridge.
func isolationNetworkID(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient, cluster *ceph.Container) string {
	t.Helper()
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	network, err := docker.NetworkInspect(ctx, facts.NetworkName, mobycl.NetworkInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return network.Network.ID
}
