//go:build linux && cgo

// Package rbdcheckpoint tests which write of an application a mirrored RBD
// image holds at the recovery site.
package rbdcheckpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/ceph/go-ceph/rados"
	librbd "github.com/ceph/go-ceph/rbd"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestRecoverableWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()

	const (
		pool   = "volumes"
		disk   = "ledger"
		spec   = pool + "/" + disk
		size   = 4 << 20
		offset = 1 << 20
	)

	// Start two independent clusters that this process can reach.
	startCluster := func() *rbd.Container {
		t.Helper()
		cluster, err := rbd.Run(ctx, image, ceph.WithHostNetwork(), rbd.WithPools(ceph.PoolConfig{Name: pool}))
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
		return cluster
	}
	source, destination := startCluster(), startCluster()

	// Replicate from source to destination in snapshot mode. Cleanup runs in
	// reverse order, so the link goes away before the clusters.
	facts, err := ceph.FactsOf(destination.Container)
	if err != nil {
		t.Fatal(err)
	}
	link, err := rbdmirror.Run(ctx, facts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
		Source: source.Container, Destination: destination.Container, Pool: pool,
		Mode: rbdmirror.ModeSnapshot, SourceSite: "source", DestinationSite: "destination",
	}))
	testcontainers.CleanupContainer(t, link)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitReceiverReady(ctx); err != nil {
		t.Fatal(err)
	}

	// A mirror snapshot is kept for the peers that the source knows when it is
	// taken. Wait until the destination is one of them.
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
		out, err := link.SourceRBD(ctx, "mirror", "pool", "info", pool, "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var info struct {
			Peers []struct {
				SiteName   string `json:"site_name"`
				MirrorUUID string `json:"mirror_uuid"`
				Direction  string `json:"direction"`
			} `json:"peers"`
		}
		if err := json.Unmarshal(out, &info); err != nil {
			t.Fatal(err)
		}
		listed := false
		for _, peer := range info.Peers {
			listed = listed || peer.SiteName == "destination" && peer.MirrorUUID != "" &&
				(peer.Direction == "tx-only" || peer.Direction == "rx-tx")
		}
		if listed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the source does not list the destination as a transmit peer: %s", out)
		}
	}

	// Create an empty disk and wait until both sides have it enrolled.
	if _, err := link.SourceRBD(ctx, "create", "--size", fmt.Sprintf("%dB", size),
		"--image-feature", "layering,exclusive-lock", spec); err != nil {
		t.Fatal(err)
	}
	if err := link.EnableImage(ctx, disk); err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitReplayReady(ctx, disk); err != nil {
		t.Fatal(err)
	}

	// Write the connection settings of the source to private files. The
	// application reads these and never the Ceph configuration of this machine.
	files, err := source.ConnectionConfig(ctx)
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

	// ---- Your application code goes here. ----
	// Replace the body of this function with the code that stores a record.
	// Give it the two files above and the source image. When it returns nil,
	// the write must be acknowledged and flushed.
	write := func(record []byte) (err error) {
		conn, err := rados.NewConn()
		if err != nil {
			return err
		}
		defer conn.Shutdown()
		if err := conn.ReadConfigFile(confPath); err != nil {
			return err
		}
		// go-ceph calls do not take a context, so bound them in seconds here.
		for option, value := range map[string]string{
			"keyring":              keyringPath,
			"client_mount_timeout": "30",
			"rados_mon_op_timeout": "30",
			"rados_osd_op_timeout": "30",
		} {
			if err := conn.SetConfigOption(option, value); err != nil {
				return err
			}
		}
		if err := conn.Connect(); err != nil {
			return err
		}
		ioctx, err := conn.OpenIOContext(pool)
		if err != nil {
			return err
		}
		defer ioctx.Destroy()
		volume, err := librbd.OpenImage(ioctx, disk, librbd.NoSnapshot)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, volume.Close()) }()
		if _, err := volume.WriteAt(record, offset); err != nil {
			return err
		}
		return volume.Flush()
	}
	// ------------------------------------------

	// expectRecord reads the image at one site with a new rbd process and
	// compares the record. It looks at bytes only, never at replay status.
	// The destination stays a read-only secondary.
	expectRecord := func(site string, rbdCLI func(context.Context, ...string) ([]byte, error), want []byte) {
		t.Helper()
		data, err := rbdCLI(ctx, "export", "--no-progress", spec, "-")
		if err != nil {
			t.Fatalf("read the %s: %v", site, err)
		}
		if len(data) != size {
			t.Fatalf("read %d bytes from the %s, want %d", len(data), site, size)
		}
		got := data[offset : offset+len(want)]
		switch {
		case bytes.Equal(got, want):
			t.Logf("The %s reads %q", site, got)
		case bytes.Equal(got, make([]byte, len(want))):
			t.Fatalf("missing bytes: the %s has no record, want %q", site, want)
		default:
			t.Fatalf("incorrect bytes: the %s reads %q, want %q", site, got, want)
		}
	}

	// checkpoint takes one mirror snapshot of the source and reads its identity
	// once. The number belongs to the source; the destination numbers its own.
	checkpoint := func() rbdmirror.SnapshotCheckpoint {
		t.Helper()
		out, err := link.SourceRBD(ctx, "mirror", "image", "snapshot", spec)
		if err != nil {
			t.Fatal(err)
		}
		var id uint64
		if _, err := fmt.Sscanf(string(out), "Snapshot ID: %d", &id); err != nil {
			t.Fatalf("unexpected output %q: %v", out, err)
		}
		selected, err := link.SnapshotCheckpoint(ctx, disk, id)
		if err != nil {
			t.Fatal(err)
		}
		return selected
	}

	// waitCopied waits until the destination has all of that snapshot. A
	// healthy replay status would not tell which snapshot has arrived.
	waitCopied := func(selected rbdmirror.SnapshotCheckpoint) {
		t.Helper()
		want := expect.MirrorSnapshot{Checkpoint: selected, Complete: true}
		for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
			observed, err := link.SnapshotCopy(ctx, selected)
			if err != nil {
				t.Fatal(err)
			}
			result, err := want.Evaluate(observed)
			if err != nil {
				t.Fatal(err)
			}
			if result.Matched {
				t.Logf("Source snapshot %d is complete at the destination", selected.SnapshotID)
				return
			}
			if time.Now().After(deadline) {
				t.Fatal(result)
			}
		}
	}

	recordA, recordB := []byte("balance=100"), []byte("balance=250")

	// A is written before the first snapshot, so the snapshot covers it.
	if err := write(recordA); err != nil {
		t.Fatal(err)
	}
	first := checkpoint()
	waitCopied(first)
	expectRecord("destination", link.DestinationRBD, recordA)

	// B overwrites A after that snapshot. The source has acknowledged it, and
	// the mirror is healthy, but no snapshot covers it: this test takes
	// snapshots only by hand. Wait a little, so that a copy of B would show.
	if err := write(recordB); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Second)
	status, err := link.WaitReplayReady(ctx, disk)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("The mirror reports %s", status.State)
	expectRecord("source", link.SourceRBD, recordB)
	expectRecord("destination", link.DestinationRBD, recordA)

	// The second snapshot covers B.
	second := checkpoint()
	waitCopied(second)
	expectRecord("destination", link.DestinationRBD, recordB)
}
