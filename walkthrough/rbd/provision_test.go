//go:build linux && cgo

// Package rbd tests an RBD volume provisioner against a disposable Ceph cluster.
package rbd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/ceph/go-ceph/rados"
	librbd "github.com/ceph/go-ceph/rbd"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestProvision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach, with two RBD pools.
	// The second one is where a provisioner that ignores the requested pool
	// could succeed without anyone noticing.
	cluster, err := rbd.Run(ctx, image,
		ceph.WithHostNetwork(),
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}, ceph.PoolConfig{Name: "rbd"}),
	)
	// Register cleanup before checking the error: a failed start can leave
	// containers behind.
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	// Write the connection settings to private files. The client reads these
	// and never the Ceph configuration of this machine.
	files, err := cluster.ConnectionConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	confPath := filepath.Join(dir, "ceph.conf")
	keyringPath := filepath.Join(dir, "keyring")
	if err := os.WriteFile(confPath, files.Conf, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyringPath, files.Keyring, 0o600); err != nil {
		t.Fatal(err)
	}
	conn, err := rados.NewConn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Shutdown()
	if err := conn.ReadConfigFile(confPath); err != nil {
		t.Fatal(err)
	}
	// go-ceph calls do not take a context, so bound them in seconds here.
	for option, value := range map[string]string{
		"keyring":              keyringPath,
		"client_mount_timeout": "30",
		"rados_mon_op_timeout": "30",
		"rados_osd_op_timeout": "30",
	} {
		if err := conn.SetConfigOption(option, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.Connect(); err != nil {
		t.Fatal(err)
	}

	// This is the request. The check below uses these values and nothing that
	// the provisioner returns.
	const (
		wantPool  = "volumes"
		wantName  = "disk"
		wantBytes = uint64(32 << 20) // 32 MiB
	)

	// ---- Your application code goes here. ----
	// Replace these calls with your provisioner. Give it the two files above
	// and the request.
	ioctx, err := conn.OpenIOContext(wantPool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	// The size is in bytes. Passing 32 here would create a 32-byte disk.
	_, err = librbd.Create2(ioctx, wantName, wantBytes, librbd.FeatureLayering, 22)
	// ------------------------------------------
	if err != nil {
		t.Fatal(err)
	}

	// Ask Ceph for the requested disk through a client that the fixture owns.
	// This reads the logical size, which is what a consumer of the disk sees.
	// It says nothing about allocated bytes, because RBD images are thin
	// provisioned, or about whether data written to the disk survives.
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:      []string{"rbd", "info", wantPool + "/" + wantName, "--format", "json"},
		Timeout:   30 * time.Second,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "rbd info",
	})
	if err != nil {
		t.Fatal(err)
	}
	// A nonzero exit is not an error of RunNativeCommand.
	if result.ExitCode != 0 {
		t.Fatalf("no usable disk at %s/%s: rbd info exited with %d: %s", wantPool, wantName, result.ExitCode, result.Stderr)
	}
	var info struct {
		Size uint64 `json:"size"`
	}
	if err := json.Unmarshal(result.Stdout, &info); err != nil {
		t.Fatal(err)
	}
	if info.Size != wantBytes {
		t.Fatalf("disk %s/%s has %d bytes, want %d", wantPool, wantName, info.Size, wantBytes)
	}
	t.Logf("Ceph reports %d bytes for %s/%s", info.Size, wantPool, wantName)
}
