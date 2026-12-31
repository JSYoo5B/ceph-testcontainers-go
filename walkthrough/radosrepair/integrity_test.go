//go:build linux && cgo

// Package radosrepair tests that a bad replica is found and repaired although
// clients read the object without an error.
package radosrepair

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/ceph/go-ceph/rados"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestRepairBadReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach. The pool keeps two
	// copies, one on each OSD. The OSDs use BlueStore, the default, which the
	// read error below needs.
	cluster, err := ceph.Run(ctx, image,
		ceph.WithHostNetwork(),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.
			WithOSDCount(2).
			WithPools(ceph.PoolConfig{Name: "app", Application: "rados", PGNum: 1, Replicas: 2})),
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
	ioctx, err := conn.OpenIOContext("app")
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()

	const object = "invoice"
	payload := []byte("two copies of this must stay readable\n")
	if err := ioctx.WriteFull(object, payload); err != nil {
		t.Fatal(err)
	}

	// ---- Your application code goes here. ----
	// Replace the body of this function with the way your service reads the
	// object. Give it the two files above, or the connection.
	read := func() ([]byte, error) {
		// One spare byte shows an object that is longer than expected.
		got := make([]byte, len(payload)+1)
		n, err := ioctx.Read(object, got, 0)
		if err != nil {
			return nil, err
		}
		return got[:n], nil
	}
	// ------------------------------------------

	// Find the placement group (PG) of the object and its second copy. Clients
	// read from the primary, so an error on the other OSD stays hidden.
	pool, err := cluster.Pool(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	placement, err := pool.ObjectPlacement(ctx, "", object)
	if err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(placement.Acting, func(id int) bool { return id != placement.ActingPrimary })
	if index < 0 {
		t.Fatalf("%q has no second copy: %+v", object, placement)
	}
	replica := placement.Acting[index]

	// Make that OSD fail to read its copy. This only sets a flag in the memory
	// of the OSD process: the bytes on the disk stay as they are. The flag goes
	// away when the copy is written again or the OSD restarts.
	if err := fault.InjectObjectDataError(ctx, cluster, "app", object, replica); err != nil {
		t.Fatal(err)
	}

	// The service notices nothing.
	got, err := read()
	if err != nil {
		t.Fatalf("read with a bad replica: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %q with a bad replica, want %q", got, payload)
	}
	t.Logf("The client read all %d bytes while the copy on osd.%d was bad", len(got), replica)

	// inconsistencies reads every copy in a new deep scrub and returns what
	// that scrub found. PGInconsistencies alone only repeats the last result.
	inconsistencies := func() []ceph.InconsistentObject {
		t.Helper()
		if err := cluster.DeepScrubPG(ctx, placement.PGID); err != nil {
			t.Fatal(err)
		}
		objects, err := observer.PGInconsistencies(ctx, placement.PGID)
		if err != nil {
			t.Fatal(err) // no answer is not the same as no problem
		}
		return objects
	}
	found := inconsistencies()
	if !slices.ContainsFunc(found, func(o ceph.InconsistentObject) bool {
		return o.Namespace == "" && o.Name == object && slices.ContainsFunc(o.Shards, func(shard ceph.InconsistentShard) bool {
			return shard.OSD == replica && slices.Contains(shard.Errors, "read_error")
		})
	}) {
		t.Fatalf("the deep scrub found no read_error for %q on osd.%d: %+v", object, replica, found)
	}
	t.Logf("Deep scrub of PG %s: read_error for %q on osd.%d", placement.PGID, object, replica)

	// Repair writes the bad copy again from the good one. A new deep scrub
	// then shows whether every copy is readable.
	if err := cluster.RepairPG(ctx, placement.PGID); err != nil {
		t.Fatal(err)
	}
	if left := inconsistencies(); len(left) != 0 {
		t.Fatalf("PG %s is still inconsistent: %+v", placement.PGID, left)
	}
	got, err = read()
	if err != nil {
		t.Fatalf("read after the repair: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %q after the repair, want %q", got, payload)
	}
	t.Logf("Repaired: a new deep scrub of PG %s found nothing, and the client read all %d bytes", placement.PGID, len(got))
}
