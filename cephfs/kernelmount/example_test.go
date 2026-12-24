package kernelmount_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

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
	// A consumer bind holds the mount. Register all non-nil handles,
	// including partial starts, so the SUT is removed first.
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, image, ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	var mounts mountCleanup
	if cluster != nil {
		defer mounts.finish(cluster)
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
		Filesystem: fs, Client: grant.Client, Root: volume.Path, RecoverSession: "clean",
	}))
	var sut testcontainers.Container
	if mounted != nil {
		defer func() { mounts.unmount(mounted, sut) }()
	}
	if err != nil {
		panic(err)
	}
	sut, err = sutWith(ctx, mounted)
	if err != nil {
		panic(err)
	}
	code, out, err := sut.Exec(ctx, []string{"sh", "-c",
		"head -c 1048576 /dev/urandom > /tmp/p && dd if=/tmp/p of=/data/payload bs=1048576 conv=fsync 2>/dev/null && sha256sum /tmp/p /data/payload"}, tcexec.Multiplexed())
	if err != nil || code != 0 {
		panic(fmt.Sprint(code, err))
	}
	data := must(io.ReadAll(out))
	sums := strings.Fields(string(data))
	fmt.Println(len(sums) == 4 && sums[0] == sums[2], mounted.Mount.Type, mounted.Mount.SessionID != 0)
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

// A retained mount needs the live cluster for a retry. Still attempt to
// release the other mounts, even when one consumer keeps its bind.
type mountCleanup struct {
	retained bool
}

func (m *mountCleanup) unmount(mounted *kernelmount.Container, sut testcontainers.Container) {
	// A stopped consumer can still need removal. Keep its mount for retry.
	if sut != nil && !release(sut) {
		m.retained = true
		return
	}
	if !release(mounted) {
		m.retained = true
	}
}

func (m *mountCleanup) finish(cluster *cephfs.Container) {
	if !m.retained {
		release(cluster)
	}
}

func release(c testcontainers.Container) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := c.Terminate(ctx); err != nil {
		log.Printf("cleanup failed: %v", err)
		return false
	}
	return true
}

// tenantCluster starts a CephFS cluster with AES keys, which a kernel client
// without aes256k support can decode, and returns its filesystem and client
// image.
func tenantCluster(ctx context.Context) (*cephfs.Container, *cephfs.Filesystem, string) {
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.6", ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if err != nil {
		if cluster != nil {
			release(cluster)
		}
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		release(cluster)
		panic(err)
	}
	return cluster, cephfs.Filesystems(cluster.Container)[0], facts.Images.Client
}

// Return partial starts too so the same cleanup handles every consumer.
func sutWith(ctx context.Context, mounted *kernelmount.Container) (testcontainers.Container, error) {
	return testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mounted.WithMount("/data"))
}

func shell(ctx context.Context, sut testcontainers.Container, script string) (int, string) {
	code, out, err := sut.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		panic(err)
	}
	data := must(io.ReadAll(out))
	return code, strings.TrimSpace(string(data))
}

// A tenant's read-only identity mounted read-write: reads succeed, and the
// MDS refuses the SUT's create (EACCES). A read-only mount with the writer's
// identity refuses writes in the kernel instead (EROFS), without reaching
// the server. Another tenant's root is refused at mount time.
func Example_tenantAccess() {
	ctx := context.Background()
	cluster, fs, clientImage := tenantCluster(ctx)
	var mounts mountCleanup
	defer mounts.finish(cluster)
	a := must(subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant-a", SizeBytes: 64 << 20, NamespaceIsolated: true}))
	b := must(subvolume.Create(ctx, fs, subvolume.Config{Name: "tenant-b", SizeBytes: 64 << 20, NamespaceIsolated: true}))
	writer := must(a.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "a-writer", Access: "rw"}))
	reader := must(a.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "a-reader", Access: "r"}))

	restricted, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: reader.Client, Root: a.Path}))
	var first testcontainers.Container
	if restricted != nil {
		defer func() { mounts.unmount(restricted, first) }()
	}
	if err != nil {
		panic(err)
	}
	first, err = sutWith(ctx, restricted)
	if err != nil {
		panic(err)
	}
	code, out := shell(ctx, first, "echo x > /data/new")
	fmt.Println(code != 0, strings.Contains(out, "Permission denied"))

	frozen, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: writer.Client, Root: a.Path, ReadOnly: true}))
	var second testcontainers.Container
	if frozen != nil {
		defer func() { mounts.unmount(frozen, second) }()
	}
	if err != nil {
		panic(err)
	}
	second, err = sutWith(ctx, frozen)
	if err != nil {
		panic(err)
	}
	code, out = shell(ctx, second, "echo x > /data/new")
	fmt.Println(code != 0, strings.Contains(out, "Read-only file system"))

	refused, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: writer.Client, Root: b.Path}))
	if refused != nil {
		defer mounts.unmount(refused, nil)
	}
	fmt.Println(errors.Is(err, ceph.ErrNativeFailure))
}

// The subvolume's byte quota is lowered under a SUT that keeps writing, and
// raised again. The kernel client enforces the quota against the recursive
// byte count the MDS last sent it, so EDQUOT can come some chunks after the
// limit; wait until the mount reports the new limit before writing.
func Example_byteQuota() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cluster, fs, clientImage := tenantCluster(ctx)
	var mounts mountCleanup
	defer mounts.finish(cluster)
	volume := must(subvolume.Create(ctx, fs, subvolume.Config{Name: "quota", SizeBytes: 64 << 20, NamespaceIsolated: true}))
	grant := must(volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "writer", Access: "rw"}))
	mounted, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: volume.Path}))
	var sut testcontainers.Container
	if mounted != nil {
		defer func() { mounts.unmount(mounted, sut) }()
	}
	if err != nil {
		panic(err)
	}
	sut, err = sutWith(ctx, mounted)
	if err != nil {
		panic(err)
	}

	if err := volume.Resize(ctx, 8<<20); err != nil {
		panic(err)
	}
	// The writes stop at the first failure; dd reports "Disk quota exceeded".
	// A mount whose root carries the quota reports it as the filesystem size.
	code, out := shell(ctx, sut, "until [ \"$(df -kP /data | awk 'NR==2{print $2}')\" = 8192 ]; do sleep 1; done; "+
		"i=0; while dd if=/dev/zero of=/data/file bs=65536 count=1 seek=$i conv=notrunc,fsync 2>/tmp/err; do i=$((i+1)); done; cat /tmp/err")
	if code != 0 {
		panic(out)
	}
	fmt.Println(strings.Contains(out, "Disk quota exceeded"))
	if err := volume.Resize(ctx, 64<<20); err != nil {
		panic(err)
	}
}

// A seed written through a kernel mount is snapshotted and cloned, and the
// completed clone is mounted for a separate SUT. A snapshot is not an
// application transaction: let the writers flush and close first.
// This example is compiled, not run.
func Example_seededClone() {
	ctx := context.Background()
	cluster, fs, clientImage := tenantCluster(ctx)
	var mounts mountCleanup
	defer mounts.finish(cluster)
	source := must(subvolume.Create(ctx, fs, subvolume.Config{Name: "source", SizeBytes: 64 << 20, NamespaceIsolated: true}))
	grant := must(source.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "seeder", Access: "rw"}))
	seeding, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: grant.Client, Root: source.Path}))
	var writer testcontainers.Container
	if seeding != nil {
		defer func() { mounts.unmount(seeding, writer) }()
	}
	if err != nil {
		panic(err)
	}
	writer, err = sutWith(ctx, seeding)
	if err != nil {
		panic(err)
	}
	if code, out := shell(ctx, writer, "echo seed > /tmp/s && dd if=/tmp/s of=/data/seed conv=fsync 2>/dev/null"); code != 0 {
		panic(out)
	}

	snapshot := must(source.CreateSnapshot(ctx, "seed"))
	clone := must(snapshot.Clone(ctx, subvolume.CloneConfig{Name: "copy"}))
	copied := must(clone.Wait(ctx))
	cloneGrant := must(copied.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "clone-user", Access: "rw"}))
	mounted, err := kernelmount.Run(ctx, clientImage, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: cloneGrant.Client, Root: copied.Path}))
	var reader testcontainers.Container
	if mounted != nil {
		defer func() { mounts.unmount(mounted, reader) }()
	}
	if err != nil {
		panic(err)
	}
	reader, err = sutWith(ctx, mounted)
	if err != nil {
		panic(err)
	}
	code, out := shell(ctx, reader, "cat /data/seed")
	if code != 0 {
		panic(out)
	}
	fmt.Println(out)
}
