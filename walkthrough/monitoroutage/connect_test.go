//go:build linux && cgo

// Package monitoroutage tests that a new RADOS client can connect while one
// of three monitors of a disposable Ceph cluster is stopped.
package monitoroutage

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/ceph/go-ceph/rados"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestConnectDuringMonitorOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach. Two of its three
	// monitors are a majority, so the cluster keeps working without one. With
	// a single monitor, nobody could connect during the same outage.
	cluster, err := ceph.Run(ctx, image,
		ceph.WithHostNetwork(),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.
			WithMonitorCount(3).
			WithPools(ceph.PoolConfig{Name: "jobs", Application: "rados"})),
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

	// Write the connection settings to private files, once. They name all
	// three monitors, and every client below uses them unchanged. None reads
	// the Ceph configuration of this machine.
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
	// withClient runs use with a new client, which starts from nothing but the
	// two files, and disconnects it, also when use fails the test. A client that
	// is already connected has a copy of the cluster map, a new one does not.
	withClient := func(use func(*rados.IOContext)) {
		t.Helper()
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
			t.Fatalf("connect: %v", err)
		}
		ioctx, err := conn.OpenIOContext("jobs")
		if err != nil {
			t.Fatal(err)
		}
		defer ioctx.Destroy()
		use(ioctx)
	}
	expectRecord := func(ioctx *rados.IOContext, object string, want []byte) {
		t.Helper()
		// One spare byte shows an object that is longer than expected.
		got := make([]byte, len(want)+1)
		n, err := ioctx.Read(object, got, 0)
		if err != nil {
			t.Fatalf("read %s: %v", object, err)
		}
		if !bytes.Equal(got[:n], want) {
			t.Fatalf("%s holds %q, want %q", object, got[:n], want)
		}
	}

	// The first client leaves a record and disconnects.
	queued, done := []byte("queued"), []byte("done")
	withClient(func(ioctx *rados.IOContext) {
		if err := ioctx.WriteFull("job-1", queued); err != nil {
			t.Fatal(err)
		}
	})

	// Stop the monitor that leads the quorum.
	quorum, err := observer.QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	monitors, err := cluster.Monitors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var target *ceph.MonitorContainer
	var all, others []string
	for _, monitor := range monitors {
		all = append(all, monitor.DaemonName)
		if monitor.DaemonName == quorum.Leader {
			target = monitor
		} else {
			others = append(others, monitor.DaemonName)
		}
	}
	if target == nil || len(others) != 2 {
		t.Fatalf("leader %q of monitors %v, want one of three", quorum.Leader, all)
	}
	// Restart the monitor even when the test fails halfway.
	restarted := false
	defer func() {
		if restarted {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := target.Start(ctx); err != nil {
			t.Errorf("restart mon.%s: %v", target.DaemonName, err)
		}
	}()
	grace := 10 * time.Second
	if err := target.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}

	// waitForMembers waits until exactly these monitors form the quorum.
	// observer.WaitForQuorum accepts any majority, so it cannot tell two
	// monitors from three. Ceph can refuse to answer during an election.
	waitForMembers := func(want []string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			status, err := observer.QuorumStatus(ctx)
			names := slices.Sorted(slices.Values(status.QuorumNames))
			if err == nil && slices.Equal(names, want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("monitors %v have quorum, want %v: %v", names, want, err)
			}
			time.Sleep(time.Second)
		}
	}
	waitForMembers(others)
	t.Logf("Outage: mon.%s is stopped, monitors %v have quorum", target.DaemonName, others)

	// ---- Your application code goes here. ----
	// Replace this with what your service does first after it starts. Give it
	// the two files above.
	withClient(func(ioctx *rados.IOContext) {
		expectRecord(ioctx, "job-1", queued)
		if err := ioctx.WriteFull("job-2", done); err != nil {
			t.Fatalf("write job-2: %v", err)
		}
	})
	// ------------------------------------------

	// The monitor is still stopped, so the client did not wait for its return.
	state, err := target.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Running {
		t.Fatalf("mon.%s came back before the client finished", target.DaemonName)
	}
	t.Logf("A new client connected, read job-1 and wrote job-2 without mon.%s", target.DaemonName)

	// Recovery is a separate question with its own check.
	if err := target.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = true
	waitForMembers(all)
	withClient(func(ioctx *rados.IOContext) {
		expectRecord(ioctx, "job-1", queued)
		expectRecord(ioctx, "job-2", done)
	})
	t.Logf("Recovered: monitors %v have quorum and both records are intact", all)
}
