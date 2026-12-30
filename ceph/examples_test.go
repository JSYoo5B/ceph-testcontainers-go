package ceph_test

import (
	"context"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// A failed startup may still return a cluster. Register cleanup before
// checking err so a partially started cluster cannot escape the test.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	osd, err := cluster.AddOSD(ctx)
	if err != nil {
		panic(err)
	}
	if err := osd.Remove(ctx); err != nil {
		panic(err)
	}
}

// A conflicting Run image is rejected when WithImageSet selects the role
// images. Leave that argument empty and supply your own registry references.
func ExampleWithImageOptions() {
	ctx := context.Background()
	images := ceph.ImageSet{Essential: "registry.example.com/ceph-core:20.2.6", Client: "registry.example.com/ceph-client:20.2.6"}
	cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
}

// Repeating a storage field across options is rejected. Build the storage
// value first and pass it to WithOSDStorage once.
func ExampleWithOSDStorage() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	storage := ceph.OSDStorage{}.WithBlockSize(256 << 20).WithObjectStore(ceph.OSDMemStore)
	cluster, err := ceph.Run(ctx, image, ceph.WithOSDStorage(storage), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
}

// NetworkConfig methods return a copy. Discarding the result would leave
// the original network settings in place.
func ExampleWithNetworkConfig() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	network := ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressDualStack).WithSeparateClusterNetwork()
	cluster, err := ceph.Run(ctx, image, ceph.WithNetworkConfig(network), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
}

// Pool defaults must fit the initial OSD count. Provision all three OSDs
// at startup when requesting three replicas.
func ExampleWithClusterConfig() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	topology := ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3).WithPoolDefaults(3, 2)
	cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(topology))
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
}

// A clean cluster can still have a stopped service. Use the inventory to
// locate a service and check readiness separately.
func ExampleObserver() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "app"})),
	)
	defer func() { _ = testcontainers.TerminateContainer(cluster) }()
	if err != nil {
		panic(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		panic(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		panic(err)
	}
	services, err := observer.ServiceContainers(ctx)
	if err != nil {
		panic(err)
	}
	_ = services // Tracked optional-service handles; no liveness claim.
}

// A creation snapshot can still list retired MONs. Request fresh files
// before launching the local Ceph CLI on the Linux Docker host. Override
// the keyring path because this process uses a private directory.
func ExampleClientConfig_CurrentConnectionConfig() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.6", ceph.WithHostNetwork())
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	client, err := cluster.CreateClient(ctx, "reader", ceph.ClientCaps{Mon: "allow r"})
	if err != nil {
		panic(err)
	}
	if _, err := cluster.AddMonitor(ctx, "b"); err != nil {
		panic(err)
	}
	files, err := client.CurrentConnectionConfig(ctx)
	if err != nil {
		panic(err)
	}
	dir, err := os.MkdirTemp("", "ceph-reader-")
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Print("failed to remove private client files")
		}
	}()
	conf, keyring := filepath.Join(dir, "ceph.conf"), filepath.Join(dir, "reader.keyring")
	if err := os.WriteFile(conf, files.Conf, 0o600); err != nil {
		panic(err)
	}
	if err := os.WriteFile(keyring, files.Keyring, 0o600); err != nil {
		panic(err)
	}
	cmd := exec.CommandContext(ctx, "ceph", "--conf", conf, "--keyring", keyring, "--id", client.User(), "mon", "stat")
	if err := cmd.Run(); err != nil {
		panic(err)
	}
}
