package krbd_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// A separate SUT container receives the mapped image as /dev/xvdb, writes a
// bounded payload and flushes it; librbd then reads the same bytes. The SUT
// needs no Ceph tool, configuration or credential. The engine kernel must
// register the RBD driver. This example is compiled, not run.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	var mapping *krbd.Container
	var sut testcontainers.Container
	defer func() {
		if sut != nil && !cleanup(sut) {
			return
		}
		if mapping != nil && !cleanup(mapping) {
			return
		}
		if cluster != nil {
			cleanup(cluster)
		}
	}()
	if err != nil {
		panic(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "krbd", Application: "rbd"}); err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster.Container, "krbd"); err != nil {
		panic(err)
	}
	admin, err := cluster.ClientContainer(ctx)
	if err != nil {
		panic(err)
	}
	run(ctx, admin, "rbd create krbd/volume --size 64")
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}

	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}
	mapping, err = krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume",
	}))
	if err != nil {
		panic(err)
	}
	sut, err = testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mapping.WithDevice("/dev/xvdb"))
	if err != nil {
		panic(err)
	}
	written := run(ctx, sut, "head -c 1048576 /dev/urandom > /tmp/p && dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null && sha256sum < /tmp/p")
	read := run(ctx, admin, "rbd export krbd/volume - 2>/dev/null | head -c 1048576 | sha256sum")
	fmt.Println(written == read, mapping.Device.Path, mapping.Device.ClientID)
}

// A fresh ext4 filesystem on an image that Run creates is handed to a
// separate SUT container that runs as UID 1000 and has neither Ceph nor
// filesystem tools, credentials or privileges. The SUT writes and flushes a
// file; after Remount, debugfs reads the same bytes from a read-only mapping
// of a snapshot, without the kernel's ext4. The fs helper is an
// image with e2fsprogs. The engine kernel must register the RBD
// driver and ext4. This example is compiled, not run.
func ExampleRun_filesystem() {
	// A live consumer prevents Remount. Remove it before remounting.
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	var volume, snapshot *krbd.Container
	var sut, reader, admin testcontainers.Container
	var snapshotAttempted bool
	// A failed release can leave the snapshot in use. Keep the image and
	// cluster available for recovery and preserve the original failure.
	defer func() {
		if sut != nil && !cleanup(sut) {
			return
		}
		if reader != nil && !cleanup(reader) {
			return
		}
		if snapshot != nil && !cleanup(snapshot) {
			return
		}
		if snapshotAttempted && !removeSnapshot(admin) {
			return
		}
		if volume != nil && !cleanup(volume) {
			return
		}
		if cluster != nil {
			cleanup(cluster)
		}
	}()
	if err != nil {
		panic(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "krbd", Application: "rbd"}); err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster.Container, "krbd"); err != nil {
		panic(err)
	}
	admin, err = cluster.ClientContainer(ctx)
	if err != nil {
		panic(err)
	}
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}

	volume, err = krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume",
		Filesystem: krbd.Ext4{SizeMiB: 64, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", UID: 1000, GID: 1000, Mode: 0o750},
	}))
	if err != nil {
		panic(err)
	}
	sut, err = testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), volume.WithMount("/data"),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "1000:1000" }))
	if err != nil {
		panic(err)
	}
	written := run(ctx, sut, "head -c 1048576 /dev/urandom > /tmp/p && dd if=/tmp/p of=/data/payload bs=1048576 conv=fsync 2>/dev/null && sha256sum < /tmp/p")
	if err := sut.Terminate(ctx); err != nil {
		panic(err)
	}
	sut = nil
	if err := volume.Remount(ctx); err != nil {
		panic(err)
	}

	// A lost reply can leave @check on this fresh, exclusively owned image.
	// Even then, require confirmed removal before releasing the volume.
	snapshotAttempted = true
	run(ctx, admin, "rbd snap create krbd/volume@check")
	snapshot, err = krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume", Snapshot: "check", ReadOnly: true,
	}))
	if err != nil {
		panic(err)
	}
	reader, err = testcontainers.Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", testcontainers.WithEntrypoint("sleep", "infinity"), snapshot.WithDevice("/dev/xvdb"))
	if err != nil {
		panic(err)
	}
	read := run(ctx, reader, `debugfs -R "cat /payload" /dev/xvdb 2>/dev/null | sha256sum`)
	fmt.Println(written == read, volume.Prepared.ID == volume.Device.ImageID, volume.Mount.Type, volume.Mount.UUID)
}

func removeSnapshot(admin testcontainers.Container) bool {
	// Only a successful removal settles the attempt. Even a missing snapshot
	// could mean the create is still in flight, so retain the volume on error.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	code, _, err := admin.Exec(ctx, []string{"rbd", "snap", "rm", "krbd/volume@check"})
	if err != nil {
		log.Printf("snapshot removal failed: %v", err)
		return false
	}
	if code != 0 {
		log.Printf("rbd snap rm exited %d", code)
		return false
	}
	return true
}

// A prepared ext4, Btrfs or XFS snapshot seeds two independent filesystem fixtures: each
// clones the snapshot into its own image and mounts the clone without
// formatting it, so a SUT's write to one leaves the other and the snapshot
// unchanged. The caller seeds the source through a raw mapping and a tool
// container (the formatters populate the filesystem offline),
// snapshots and protects it, and keeps it until the clones are gone. This
// example is compiled, not run.
func ExampleRun_clone() {
	// Choose ext4, xfs or btrfs ; the fs helper formats all three.
	const kind = "btrfs"
	source := &krbd.SnapshotSource{Pool: "krbd", Image: "seed", Snapshot: "base"}
	var filesystem krbd.Filesystem = krbd.Ext4{Source: source}
	formatter, size := "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", "64"
	populate := "mke2fs -q -t ext4 -d /seed /dev/xvdb </dev/null"
	switch kind {
	case "btrfs":
		filesystem = krbd.Btrfs{Source: source}
		formatter, size = "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", "512"
		populate = "mkfs.btrfs -K -r /seed /dev/xvdb </dev/null"
	case "xfs":
		filesystem = krbd.XFS{Source: source}
		formatter, size = "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", "512"
		populate = `printf '%s\n' ignored '0 0' 'd--755 0 0' 'data ---644 0 0 /seed/data' '$' >/tmp/proto && mkfs.xfs -q -K -p /tmp/proto -d file=1,name=/tmp/xfs-seed,size=512m && dd if=/tmp/xfs-seed of=/dev/xvdb bs=1M conv=sparse,fsync`
	}

	// Finish seeding and unmap before taking the shared base snapshot.
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	var retained bool
	var raw *krbd.Container
	var writer testcontainers.Container
	defer func() {
		if writer != nil && !cleanup(writer) {
			return
		}
		if raw != nil && !cleanup(raw) {
			return
		}
		if cluster != nil && !retained {
			cleanup(cluster)
		}
	}()
	if err != nil {
		panic(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "krbd", Application: "rbd"}); err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster.Container, "krbd"); err != nil {
		panic(err)
	}
	admin, err := cluster.ClientContainer(ctx)
	if err != nil {
		panic(err)
	}
	run(ctx, admin, "rbd create krbd/seed --size "+size)
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}
	raw, err = krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "seed"}))
	if err != nil {
		panic(err)
	}
	writer, err = testcontainers.Run(ctx, formatter, testcontainers.WithEntrypoint("sleep", "infinity"), raw.WithDevice("/dev/xvdb"))
	if err != nil {
		panic(err)
	}
	seed := run(ctx, writer, "mkdir /seed && echo seed > /seed/data && "+populate+" && sync && sha256sum < /seed/data")
	if err := writer.Terminate(ctx); err != nil {
		panic(err)
	}
	writer = nil
	if err := raw.Terminate(ctx); err != nil {
		panic(err)
	}
	raw = nil
	run(ctx, admin, "rbd snap create krbd/seed@base && rbd snap protect krbd/seed@base")

	var reads []string
	for _, name := range []string{"child-a", "child-b"} {
		child, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
			Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: name,
			Filesystem: filesystem,
		}))
		// Release each clone independently. A retained clone still needs the cluster.
		var sut testcontainers.Container
		defer func() {
			if sut != nil && !cleanup(sut) {
				retained = true
				return
			}
			if child != nil && !cleanup(child) {
				retained = true
			}
		}()
		if err != nil {
			panic(err)
		}
		sut, err = testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), child.WithMount("/data"))
		if err != nil {
			panic(err)
		}
		reads = append(reads, run(ctx, sut, "sha256sum < /data/data"))
		run(ctx, sut, "echo "+name+" > /data/data && sync")
		fmt.Println(child.Prepared.Parent.ImageID != child.Prepared.ID, child.Prepared.Parent.SnapshotID)
	}
	fmt.Println(reads[0] == seed, reads[1] == seed)
}

// cleanup reports whether a dependent cleanup can proceed.
func cleanup(c testcontainers.Container) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := c.Terminate(ctx); err != nil {
		log.Printf("cleanup failed: %v", err)
		return false
	}
	return true
}

// run runs a shell command in ctr and returns its first output field.
func run(ctx context.Context, ctr testcontainers.Container, script string) string {
	code, out, err := ctr.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		panic(err)
	}
	data, err := io.ReadAll(out)
	if err != nil {
		panic(err)
	}
	if code != 0 {
		panic(fmt.Sprintf("%s exited %d: %s", script, code, data))
	}
	return strings.Fields(string(data) + " -")[0]
}

// The file consumer uses the same mount handoff for ext4 and XFS.
func ExampleXFS() {
	exampleFilesystem(krbd.XFS{SizeMiB: 512, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", UID: 1000, GID: 1000, Mode: 0o750})
}

func ExampleBtrfs() {
	exampleFilesystem(krbd.Btrfs{SizeMiB: 512, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", UID: 1000, GID: 1000, Mode: 0o750})
}

// ExampleFormatterMode prepares a volume whose format reports a failure after
// the whole filesystem was written, as a formatter that lost its last reply
// does. The test can then check how its own recovery treats that device.
func ExampleFormatterMode() {
	var cluster *ceph.Container   // a running cluster with the pool krbd
	var client *ceph.ClientConfig // an identity that may use it
	ctx, clientImage := context.Background(), "quay.io/ceph/ceph:v20.2.6"
	volume, err := krbd.Run(ctx, clientImage, krbd.WithConfig(krbd.Config{
		Cluster: cluster, Client: client, Pool: "krbd", Image: "faulted",
		Filesystem: krbd.XFS{SizeMiB: 512, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", FormatterMode: krbd.FormatterFailAfter},
	}))
	if volume != nil {
		defer cleanup(volume)
	}
	// fs-format exits 70 for an injected failure only. Any other code means
	// that the format itself failed, so the device holds no filesystem to rely on.
	var failure *ceph.NativeFailure
	if !errors.As(err, &failure) || failure.Program != "fs-format" || failure.ExitCode != 70 || volume == nil {
		panic(fmt.Sprintf("want the injected failure, got %v", err))
	}
	fmt.Println("formatted but reported as failed:", volume.Device.Path)
}

func exampleFilesystem(filesystem krbd.Filesystem) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cluster, err := rbd.Run(ctx, "quay.io/ceph/ceph:v20.2.6", ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	var volume *krbd.Container
	var sut testcontainers.Container
	defer func() {
		if sut != nil && !cleanup(sut) {
			return
		}
		if volume != nil && !cleanup(volume) {
			return
		}
		if cluster != nil {
			cleanup(cluster)
		}
	}()
	if err != nil {
		panic(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "krbd", Application: "rbd"}); err != nil {
		panic(err)
	}
	if err := rbd.InitPool(ctx, cluster.Container, "krbd"); err != nil {
		panic(err)
	}
	client, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}
	volume, err = krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: client, Pool: "krbd", Image: "work",
		Filesystem: filesystem,
	}))
	if err != nil {
		panic(err)
	}
	sut, err = testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), volume.WithMount("/data"),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "1000:1000" }))
	if err != nil {
		panic(err)
	}
	fmt.Println(run(ctx, sut, "echo ready > /data/state && sync && cat /data/state"))
}
