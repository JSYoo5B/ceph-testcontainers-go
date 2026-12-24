package cephfs_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Sample rank zero after a client removes files. A brief burst of work can
// advance Executed without ever appearing in an Executing sample.
func ExampleFilesystem_MDSPurgeQueue() {
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	// The SUT removes files here.
	q, err := fs.MDSPurgeQueue(ctx, 0)
	if err != nil {
		panic(err)
	}
	fmt.Printf("fs %d rank %d gid %d: %d executing, %d completed\n", q.FilesystemID, q.Daemon.Rank, q.Daemon.GID, q.Executing, q.Executed)
}
