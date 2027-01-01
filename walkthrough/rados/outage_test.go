//go:build linux && cgo

// Package rados tests RADOS reads and writes while one OSD of a disposable Ceph
// cluster is stopped.
package rados

import (
	"bytes"
	"context"
	"fmt"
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

func TestReadWriteDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach. The pool keeps three
	// copies, one on each OSD, and serves I/O while at least two of them are
	// available. One stopped OSD therefore leaves the data degraded but
	// usable. With MinSize 3 the same outage would block reads and writes.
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
	// call that the outage blocks then fails instead of waiting for recovery.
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

	// outage asks Ceph whether the stopped OSD is down and the placement group
	// of the object serves I/O without its third copy. It also returns what it
	// saw.
	outage := func() (bool, string) {
		states, err := observer.OSDStates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		down := slices.ContainsFunc(states, func(state ceph.OSDState) bool {
			return state.ID == target.ID && !state.Up
		})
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
		degraded := slices.Contains(flags, "active") && slices.Contains(flags, "degraded")
		return down && degraded, fmt.Sprintf("osd.%d down is %t, PG %s is %s", target.ID, down, placement.PGID, state)
	}
	// A stopped container is not enough: wait until Ceph has noticed.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		ok, seen := outage()
		if ok {
			t.Logf("Outage: %s", seen)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no degraded service: %s", seen)
		}
		time.Sleep(time.Second)
	}

	expectObject := func(when string, want []byte) {
		t.Helper()
		// One spare byte shows an object that is longer than expected.
		got := make([]byte, len(want)+1)
		n, err := ioctx.Read(object, got, 0)
		if err != nil {
			t.Fatalf("read %s: %v", when, err)
		}
		if !bytes.Equal(got[:n], want) {
			t.Fatalf("read %q %s, want %q", got[:n], when, want)
		}
	}
	updated := []byte("updated with one replica offline\n")

	// ---- Your application code goes here. ----
	// Replace these calls with the reads and writes you want to test. Give your
	// code the two files above, or the connection.
	expectObject("during the outage", payload)
	if err := ioctx.WriteFull(object, updated); err != nil {
		t.Fatalf("write during the outage: %v", err)
	}
	expectObject("after the write during the outage", updated)
	// ------------------------------------------

	// The OSD is still down, so nothing above waited for its return.
	if ok, seen := outage(); !ok {
		t.Fatalf("the outage ended before the client finished: %s", seen)
	}
	t.Logf("Read %d bytes, then wrote and read back %d while osd.%d was down", len(payload), len(updated), target.ID)

	// Recovery is a separate question with its own check. The calls above say
	// that this object was available once Ceph had noticed this outage. They do
	// not cover other objects or a request at the moment the OSD fails.
	if err := target.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = true
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	expectObject("after the recovery", updated)
	t.Logf("Recovered: osd.%d is back, every PG is active+clean and the update is intact", target.ID)
}
