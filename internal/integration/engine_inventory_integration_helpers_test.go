//go:build integration && ci_optional && (ci_batch_desktop_kernel_clients || ci_batch_block_io)

package integration_test

import (
	"context"
	"slices"
	"testing"

	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// engineInventory lists the engine's containers and images.
func engineInventory(ctx context.Context, t *testing.T, docker *testcontainers.DockerClient) (containers, images []string) {
	t.Helper()
	list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range list.Items {
		containers = append(containers, c.ID+" "+string(c.State))
	}
	imageList, err := docker.ImageList(ctx, mobycl.ImageListOptions{All: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, image := range imageList.Items {
		images = append(images, image.ID)
	}
	slices.Sort(containers)
	slices.Sort(images)
	return containers, images
}
