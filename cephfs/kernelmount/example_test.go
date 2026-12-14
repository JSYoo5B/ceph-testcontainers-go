package kernelmount_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// A separate SUT container receives a restricted subvolume mounted by the
// kernel client at /data, writes a file, flushes it and reads it back. The SUT
// needs no Ceph tool, configuration, credential or privilege. The engine
// kernel must register the ceph filesystem type. This example is compiled,
// not run.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, image, ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant", SizeBytes: 64 << 20, NamespaceIsolated: true})
	if err != nil {
		panic(err)
	}
	grant, err := volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "writer", Access: "rw"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}

	mounted, err := kernelmount.Run(ctx, facts.Images.Client, kernelmount.WithConfig(kernelmount.Config{
		Filesystem: fs, Client: grant.Client, Root: volume.Path,
	}))
	if mounted != nil {
		// After the SUT's Terminate below: a held mount stays mounted.
		defer func() { _ = mounted.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mounted.WithMount("/data"))
	if sut != nil {
		defer func() { _ = sut.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	code, out, err := sut.Exec(ctx, []string{"sh", "-c",
		"head -c 1048576 /dev/urandom > /tmp/p && dd if=/tmp/p of=/data/payload bs=1048576 conv=fsync 2>/dev/null && sha256sum /tmp/p /data/payload"}, tcexec.Multiplexed())
	if err != nil || code != 0 {
		panic(fmt.Sprint(code, err))
	}
	data, _ := io.ReadAll(out)
	sums := strings.Fields(string(data))
	fmt.Println(len(sums) == 4 && sums[0] == sums[2], mounted.Mount.Type, mounted.Mount.SessionID != 0)
}

// tenantCluster starts a CephFS cluster whose keys an older kernel client
// can decode and returns its filesystem and client image.
func tenantCluster(ctx context.Context) (*cephfs.Container, *cephfs.Filesystem, string) {
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.5", ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}
	return cluster, cephfs.Filesystems(cluster.Container)[0], facts.Images.Client
}

// sutWith starts an ordinary SUT with the mounted tree at /data.
func sutWith(ctx context.Context, mounted *kernelmount.Container) testcontainers.Container {
	sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mounted.WithMount("/data"))
	if err != nil {
		panic(err)
	}
	return sut
}

func shell(ctx context.Context, sut testcontainers.Container, script string) (int, string) {
	code, out, err := sut.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		panic(err)
	}
	data, _ := io.ReadAll(out)
	return code, strings.TrimSpace(string(data))
}

// A tenant's read-only identity mounted read-write: reads succeed, and the
// MDS refuses the SUT's create (EACCES). A read-only mount with the writer's
// identity refuses writes in the kernel instead (EROFS), without reaching
// the server. Another tenant's root is refused at mount time. Cleanup
// (SUTs, then mounts, then the cluster) is left out. This example is
// compiled, not run.
func Example_tenantAccess() {
	ctx := context.Background()
	cluster, fs, clientImage := tenantCluster(ctx)
	defer func() { _ = cluster.Terminate(context.Background()) }()
	a, _ := subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant-a", SizeBytes: 64 << 20, NamespaceIsolated: true})
	b, _ := subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant-b", SizeBytes: 64 << 20, NamespaceIsolated: true})
	writer, _ := a.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "a-writer", Access: "rw"})
	reader, _ := a.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "a-reader", Access: "r"})

	restricted, _ := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: reader.Client, Root: a.Path}))
	code, out := shell(ctx, sutWith(ctx, restricted), "echo x > /data/new")
	fmt.Println(code != 0, strings.Contains(out, "Permission denied"))

	frozen, _ := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: writer.Client, Root: a.Path, ReadOnly: true}))
	code, out = shell(ctx, sutWith(ctx, frozen), "echo x > /data/new")
	fmt.Println(code != 0, strings.Contains(out, "Read-only file system"))

	refused, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: writer.Client, Root: b.Path}))
	if refused != nil {
		_ = refused.Terminate(ctx)
	}
	fmt.Println(errors.Is(err, ceph.ErrNativeFailure))
}

// The subvolume's byte quota is lowered under a SUT that keeps writing, and
// raised again. The kernel client enforces the quota against the recursive
// byte count the MDS last sent it, so EDQUOT can come some chunks after the
// limit; wait until the mount reports the new limit before writing. Cleanup is left out. This example is
// compiled, not run.
func Example_byteQuota() {
	ctx := context.Background()
	cluster, fs, clientImage := tenantCluster(ctx)
	defer func() { _ = cluster.Terminate(context.Background()) }()
	volume, _ := subvolume.Create(ctx, fs, subvolume.Config{Name: "quota", SizeBytes: 64 << 20, NamespaceIsolated: true})
	grant, _ := volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "writer", Access: "rw"})
	mounted, _ := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}))
	sut := sutWith(ctx, mounted)

	_ = volume.Resize(ctx, 8<<20)
	// The writes stop at the first failure; dd reports "Disk quota exceeded".
	// A mount whose root carries the quota reports it as the filesystem size.
	_, out := shell(ctx, sut, "until [ \"$(df -kP /data | awk 'NR==2{print $2}')\" = 8192 ]; do sleep 1; done; "+
		"i=0; while dd if=/dev/zero of=/data/file bs=65536 count=1 seek=$i conv=notrunc,fsync 2>/tmp/err; do i=$((i+1)); done; cat /tmp/err")
	fmt.Println(strings.Contains(out, "Disk quota exceeded"))
	_ = volume.Resize(ctx, 64<<20)
}

// A seed written through a kernel mount is snapshotted and cloned, and the
// completed clone is mounted for a separate SUT. A snapshot is not an
// application transaction: let the writers flush and close first. Cleanup
// (SUTs, mounts, the clone's grant, the clone, the snapshot) is left out.
// This example is compiled, not run.
func Example_seededClone() {
	ctx := context.Background()
	cluster, fs, clientImage := tenantCluster(ctx)
	defer func() { _ = cluster.Terminate(context.Background()) }()
	source, _ := subvolume.Create(ctx, fs, subvolume.Config{Name: "source", SizeBytes: 64 << 20, NamespaceIsolated: true})
	grant, _ := source.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "seeder", Access: "rw"})
	seeding, _ := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: source.Path}))
	shell(ctx, sutWith(ctx, seeding), "echo seed > /tmp/s && dd if=/tmp/s of=/data/seed conv=fsync 2>/dev/null")

	snapshot, _ := source.CreateSnapshot(ctx, "seed")
	clone, _ := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "copy"})
	copied, _ := clone.Wait(ctx)
	cloneGrant, _ := copied.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "clone-user", Access: "rw"})
	mounted, _ := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: cloneGrant.Client, Root: copied.Path}))
	_, out := shell(ctx, sutWith(ctx, mounted), "cat /data/seed")
	fmt.Println(out)
}
