package cephfs_test

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Compare the boundary with the pin path before interpreting a rank.
func ExampleFilesystem_SubtreeAuthority() {
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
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
	// Inode belongs to Path. The fragments belong to the boundary, which is
	// Path itself or the ancestor that covers it.
	fmt.Printf("%s (inode %x) is covered by boundary %s\n", sample.Path, sample.Inode, sample.Boundary)
	for _, frag := range sample.Fragments {
		fmt.Printf("boundary %s fragment %s: rank %d gid %d\n", sample.Boundary, frag.Dirfrag, frag.Daemon.Rank, frag.Daemon.GID)
	}
}
