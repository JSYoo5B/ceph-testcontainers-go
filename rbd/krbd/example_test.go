package krbd_test

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// A separate SUT container receives the mapped image as /dev/xvdb, writes a
// bounded payload and flushes it; librbd then reads the same bytes. The SUT
// needs no Ceph tool, configuration or credential. The engine kernel must
// register the RBD driver. This example is compiled, not run.
func ExampleRun() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := rbd.Run(ctx, image, ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}))
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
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
		defer func() { _ = mapping.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mapping.WithDevice("/dev/xvdb"))
	if sut != nil {
		defer func() { _ = sut.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	written := run(ctx, sut, "head -c 1048576 /dev/urandom > /tmp/p && dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null && sha256sum < /tmp/p")
	read := run(ctx, admin, "rbd export krbd/volume - 2>/dev/null | head -c 1048576 | sha256sum")
	fmt.Println(written == read, mapping.Device.Path, mapping.Device.ClientID)
}

// run runs a shell command in ctr and returns its first output field.
func run(ctx context.Context, ctr testcontainers.Container, script string) string {
	code, out, err := ctr.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		panic(err)
	}
	data, _ := io.ReadAll(out)
	if code != 0 {
		panic(fmt.Sprintf("%s exited %d: %s", script, code, data))
	}
	return strings.Fields(string(data) + " -")[0]
}
