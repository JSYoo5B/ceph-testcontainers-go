package cephfs_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Compare the boundary with the pin path before interpreting a rank.
func ExampleFilesystem_SubtreeAuthority() {
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.5")
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	// The service creates /data here.
	sample, err := fs.SubtreeAuthority(ctx, "/data")
	if err != nil {
		panic(err)
	}
	for _, frag := range sample.Fragments {
		fmt.Printf("%s covers inode %x: %s on rank %d gid %d\n", sample.Boundary, sample.Inode, frag.Dirfrag, frag.Daemon.Rank, frag.Daemon.GID)
	}
}
