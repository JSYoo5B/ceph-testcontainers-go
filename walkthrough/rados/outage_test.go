//go:build linux && cgo

// Package rados tests a RADOS read while one OSD of a disposable Ceph cluster
// is stopped.
package rados

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/ceph/go-ceph/rados"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestReadDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach. The pool keeps three
	// copies, one on each OSD, and serves I/O while at least two of them are
	// available. One stopped OSD therefore leaves the data degraded but
	// readable. With MinSize 3 the same outage would block the read.
	cluster, err := ceph.Run(ctx, image,
		ceph.WithHostNetwork(),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.
			WithOSDCount(3).
			WithPools(ceph.PoolConfig{Name: "app", Application: "rados", Replicas: 3, MinSize: 2})),
	)
	// Register cleanup before checking the error: a failed start can leave
	// containers behind.
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster)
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
	// go-ceph calls do not take a context, so bound them in seconds here. A
	// read that the outage blocks then fails instead of waiting for recovery.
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
	ioctx, err := conn.OpenIOContext("app")
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()

	object := "greeting"
	payload := []byte("written while every replica was online\n")
	if err := ioctx.WriteFull(object, payload); err != nil {
		t.Fatal(err)
	}

	// Find the OSD that serves the object. Clients read from the primary, so
	// stopping it forces another replica to take over.
	pool, err := cluster.Pool(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	placement, err := pool.ObjectPlacement(ctx, "", object)
	if err != nil {
		t.Fatal(err)
	}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(osds, func(osd *ceph.OSDContainer) bool { return osd.ID == placement.ActingPrimary })
	if index < 0 {
		t.Fatalf("no OSD serves %q: %+v", object, placement)
	}
	target := osds[index]

	// Restart the OSD even when the test fails halfway.
	restarted := false
	defer func() {
		if restarted {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := target.Start(ctx); err != nil {
			t.Errorf("restart osd.%d: %v", target.ID, err)
		}
	}()
	grace := 10 * time.Second
	if err := target.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}

	// isDown asks Ceph whether the stopped OSD is down.
	isDown := func() bool {
		states, err := observer.OSDStates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(states, func(state ceph.OSDState) bool {
			return state.ID == target.ID && !state.Up
		})
	}
	// A stopped container is not enough: wait until Ceph has noticed, and the
	// placement group of the object serves I/O without its third copy.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		down := isDown()
		snapshot, err := pool.PGs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		state := "not reported"
		for _, pg := range snapshot.PGs {
			if pg.PGID == placement.PGID {
				state = pg.State
			}
		}
		flags := strings.Split(state, "+")
		if down && slices.Contains(flags, "active") && slices.Contains(flags, "degraded") {
			t.Logf("Outage: osd.%d is down, PG %s is %s", target.ID, placement.PGID, state)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no degraded service: osd.%d down is %t, PG %s is %s", target.ID, down, placement.PGID, state)
		}
		time.Sleep(time.Second)
	}

	// One spare byte shows an object that is longer than expected.
	got := make([]byte, len(payload)+1)

	// ---- Your application code goes here. ----
	// Replace this call with the read path you want to test. Give it the two
	// files above, or the connection.
	n, err := ioctx.Read(object, got, 0)
	// ------------------------------------------
	if err != nil {
		t.Fatalf("read during the outage: %v", err)
	}
	if !bytes.Equal(got[:n], payload) {
		t.Fatalf("read %q during the outage, want %q", got[:n], payload)
	}
	// The OSD is still down, so the read did not wait for its return.
	if !isDown() {
		t.Fatalf("osd.%d came back before the read finished", target.ID)
	}
	t.Logf("Read all %d bytes while osd.%d was down", n, target.ID)

	// Recovery is a separate question with its own check. One good read says
	// that this object was available during this outage. It does not cover
	// other objects, writes or the moment at which the OSD fails.
	if err := target.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = true
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("Recovered: osd.%d is back and every PG is active+clean", target.ID)
}
