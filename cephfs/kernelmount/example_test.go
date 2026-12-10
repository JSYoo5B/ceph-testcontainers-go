package kernelmount_test

import (
	"context"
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
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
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
