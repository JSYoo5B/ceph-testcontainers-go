package rbd_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// WithPools replaces the default pool selection. Wait for PG peering
// before issuing I/O against the selected pool.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	// Without WithPools, Run creates and initializes the replicated pool rbd.
	cluster, err := rbd.Run(ctx, image,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		panic(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		panic(err)
	}
	// Connect the client to volumes, the only selected RBD pool.
}

// The rbd application label alone does not initialize pool metadata.
// Initialize the pool before creating a namespace.
func ExampleInitPool() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "images", Application: "rbd"})),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster, "images"); err != nil {
		panic(err)
	}
	namespace, err := rbd.CreateNamespace(ctx, cluster, "images", "tenant-a")
	if err != nil {
		panic(err)
	}
	// Pass namespace.PoolName() and namespace.Name() to a native RBD client.
	// Images, snapshots and trash must be removed before deleting the namespace.
	if err := namespace.Remove(ctx); err != nil {
		panic(err)
	}
}

// Keep the same child pin for both observations. Looking up the name
// again after flatten could accept an unrelated independent image.
func ExamplePinImage() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cluster, err := rbd.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Print(err)
		}
	}()
	if err != nil {
		panic(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		panic(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		panic(err)
	}
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		panic(err)
	}
	// The native CLI plays the service in this example.
	run := func(args ...string) {
		result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
			Argv: append([]string{"rbd"}, args...), Timeout: time.Minute, MaxStdout: 4096, MaxStderr: 4096,
		})
		if err != nil {
			panic(err)
		}
		if result.ExitCode != 0 {
			panic(string(result.Stderr))
		}
	}
	run("create", "rbd/seed", "--size", "8M", "--image-feature", "layering")
	run("snap", "create", "rbd/seed@base")
	run("snap", "protect", "rbd/seed@base")
	source, err := rbd.PinImage(ctx, cluster.Container, "rbd", "", "seed")
	if err != nil {
		panic(err)
	}
	snap, err := source.Snapshot(ctx, "base")
	if err != nil {
		panic(err)
	}

	run("clone", "rbd/seed@base", "rbd/disk")
	child, err := rbd.PinImage(ctx, cluster.Container, "rbd", "", "disk")
	if err != nil {
		panic(err)
	}
	head, err := child.Head(ctx)
	if err != nil {
		panic(err)
	}
	if head.Parent == nil || *head.Parent != *snap {
		panic("wrong clone source")
	}

	run("flatten", "rbd/disk")
	head, err = child.Head(ctx)
	if err != nil {
		panic(err)
	}
	if head.Parent != nil {
		panic("head still attached")
	}

	run("trash", "mv", "rbd/disk")
	run("create", "rbd/disk", "--size", "8M")
	state, err := child.Membership(ctx)
	if err != nil {
		panic(err)
	}
	if state.TrashName != "disk" || state.OccupantID == "" || state.OccupantID == child.Identity().ImageID {
		panic("expected the original in trash and a new occupant")
	}
}

// A replacement can coexist with an older image in trash. Decide whether
// the service must remove the original from both directories.
func ExampleImageMembership() {
	sample := rbd.ImageMembership{TrashName: "disk", OccupantID: "b2"}
	fmt.Println("absent from both:", sample.ActiveName == "" && sample.TrashName == "")
	fmt.Println("current occupant:", sample.OccupantID)
	// Output:
	// absent from both: false
	// current occupant: b2
}
