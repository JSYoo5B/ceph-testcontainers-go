package krbd_test

import (
	"context"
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
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if cluster != nil {
		defer cleanup(cluster)
	}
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
	mapping, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume",
	}))
	if mapping != nil {
		// After the SUT's Terminate below: a device held open stays mapped.
		defer cleanup(mapping)
	}
	if err != nil {
		panic(err)
	}
	sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mapping.WithDevice("/dev/xvdb"))
	if sut != nil {
		defer cleanup(sut)
	}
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
// of a snapshot, without the kernel's ext4. debian:bookworm-slim is an
// ordinary image with e2fsprogs. The engine kernel must register the RBD
// driver and ext4. This example is compiled, not run.
func ExampleRun_filesystem() {
	// A live consumer prevents Remount. Remove it before remounting.
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if cluster != nil {
		defer cleanup(cluster)
	}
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
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}

	volume, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume",
		Filesystem: &krbd.Filesystem{SizeMiB: 64, FormatImage: "debian:bookworm-slim", UID: 1000, GID: 1000, Mode: 0o750},
	}))
	if volume != nil {
		// The deferred calls run in reverse: every consumer goes before the
		// filesystem, whose mount a consumer's bind holds.
		defer cleanup(volume)
	}
	if err != nil {
		panic(err)
	}
	sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), volume.WithMount("/data"),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "1000:1000" }))
	if sut != nil {
		defer func() {
			if sut != nil {
				cleanup(sut)
			}
		}()
	}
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

	run(ctx, admin, "rbd snap create krbd/volume@check")
	var reader testcontainers.Container
	snapshot, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
		Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "volume", Snapshot: "check", ReadOnly: true,
	}))
	// A failed release can leave the snapshot in use. Stop at the first
	// failure and report it without replacing the original read error.
	defer func() {
		if reader != nil && !cleanup(reader) {
			return
		}
		if snapshot != nil && !cleanup(snapshot) {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		code, _, err := admin.Exec(cleanupCtx, []string{"rbd", "snap", "rm", "krbd/volume@check"})
		if err != nil {
			log.Printf("snapshot removal failed: %v", err)
		} else if code != 0 {
			log.Printf("rbd snap rm exited %d", code)
		}
	}()
	if err != nil {
		panic(err)
	}
	reader, err = testcontainers.Run(ctx, "debian:bookworm-slim", testcontainers.WithEntrypoint("sleep", "infinity"), snapshot.WithDevice("/dev/xvdb"))
	if err != nil {
		panic(err)
	}
	read := run(ctx, reader, `debugfs -R "cat /payload" /dev/xvdb 2>/dev/null | sha256sum`)
	fmt.Println(written == read, volume.Prepared.ID == volume.Device.ImageID, volume.Mount.Type, volume.Mount.UUID)
}

// A prepared ext4 snapshot seeds two independent filesystem fixtures: each
// clones the snapshot into its own image and mounts the clone without
// formatting it, so a SUT's write to one leaves the other and the snapshot
// unchanged. The caller seeds the source through a raw mapping and a tool
// container (mke2fs -d writes a populated filesystem without mounting it),
// snapshots and protects it, and keeps it until the clones are gone. This
// example is compiled, not run.
func ExampleRun_clone() {
	// Finish seeding and unmap before taking the shared base snapshot.
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if cluster != nil {
		defer cleanup(cluster)
	}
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
	run(ctx, admin, "rbd create krbd/seed --size 64")
	identity, err := cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd", OSD: "profile rbd pool=krbd"})
	if err != nil {
		panic(err)
	}
	facts, err := ceph.FactsOf(cluster.Container)
	if err != nil {
		panic(err)
	}
	raw, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster.Container, Client: identity, Pool: "krbd", Image: "seed"}))
	if raw != nil {
		defer func() {
			if raw != nil {
				cleanup(raw)
			}
		}()
	}
	if err != nil {
		panic(err)
	}
	writer, err := testcontainers.Run(ctx, "debian:bookworm-slim", testcontainers.WithEntrypoint("sleep", "infinity"), raw.WithDevice("/dev/xvdb"))
	if writer != nil {
		defer func() {
			if writer != nil {
				cleanup(writer)
			}
		}()
	}
	if err != nil {
		panic(err)
	}
	seed := run(ctx, writer, "mkdir /seed && echo seed > /seed/data && mke2fs -q -t ext4 -d /seed /dev/xvdb </dev/null && sha256sum < /seed/data")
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
			Filesystem: &krbd.Filesystem{Source: &krbd.SnapshotSource{Pool: "krbd", Image: "seed", Snapshot: "base"}},
		}))
		if child != nil {
			defer cleanup(child)
		}
		if err != nil {
			panic(err)
		}
		sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), child.WithMount("/data"))
		if sut != nil {
			defer cleanup(sut)
		}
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
