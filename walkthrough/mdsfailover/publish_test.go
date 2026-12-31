//go:build linux && cgo

// Package mdsfailover tests a CephFS writer that keeps its mount and its open
// file while another metadata server takes over.
package mdsfailover

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	libcephfs "github.com/ceph/go-ceph/cephfs"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

// readFile is an independent reader: a new process with its own CephFS session
// that prints one file. It uses libcephfs, so nothing is mounted on a host.
const readFile = `import cephfs, os, sys
filesystem, path = sys.argv[1], sys.argv[2]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())
try:
    fd = fs.open(path.encode(), os.O_RDONLY)
    offset = 0
    while chunk := fs.read(fd, offset, 65536):
        sys.stdout.buffer.write(chunk)
        offset += len(chunk)
    fs.close(fd)
finally:
    fs.shutdown()
`

// giveAway makes a user the owner of directories. A new subvolume belongs to
// root, and the admin key of the cluster does not override file permissions.
const giveAway = `import cephfs, sys
filesystem, uid, gid = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())
try:
    for path in sys.argv[4:]:
        fs.chown(path.encode(), uid, gid)
finally:
    fs.shutdown()
`

func TestPublishAcrossFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach. One metadata server
	// (MDS) serves the filesystem and another one waits to replace it.
	cluster, err := cephfs.Run(ctx, image,
		ceph.WithHostNetwork(),
		cephfs.WithFilesystems(cephfs.Config{Name: "jobs", ActiveMDS: 1, StandbyMDS: 1}),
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
	filesystem := cephfs.Filesystems(cluster.Container)[0]
	if err := filesystem.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}

	// Create the directory for the result and let the user that runs this test
	// write to it. The client container belongs to the fixture and runs as
	// root.
	volume, err := subvolume.Create(ctx, filesystem, subvolume.Config{Name: "results"})
	if err != nil {
		t.Fatal(err)
	}
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", giveAway, filesystem.FilesystemName,
			strconv.Itoa(os.Geteuid()), strconv.Itoa(os.Getegid()), volume.Path},
		Timeout:   time.Minute,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "change the owner of the directory",
	})
	if err != nil {
		t.Fatal(err)
	}
	// A nonzero exit is not an error of RunNativeCommand.
	if owned.ExitCode != 0 {
		t.Fatalf("change the owner of the directory: exit %d: %s", owned.ExitCode, owned.Stderr)
	}

	// Give the writer an identity of its own, so that its session can be told
	// from every other client of the filesystem.
	writer, err := cluster.CreateClient(ctx, "writer", ceph.ClientCaps{
		Mon: "allow r",
		MDS: "allow rw fsname=" + filesystem.FilesystemName,
		OSD: "allow rw tag cephfs data=" + filesystem.FilesystemName,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Write its connection settings to private files. The writer reads these
	// and never the Ceph configuration of this machine.
	files, err := writer.ConnectionConfig()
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
	mount, err := libcephfs.CreateMountWithId(writer.User())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mount.Release(); err != nil {
			t.Errorf("release the writer: %v", err)
		}
	}()
	if err := mount.ReadConfigFile(confPath); err != nil {
		t.Fatal(err)
	}
	// These options bound the mount and the requests to MONs and OSDs, in
	// seconds. A request that no MDS answers has no such limit, and go-ceph
	// calls do not take a context: only the timeout of go test ends it.
	for option, value := range map[string]string{
		"keyring":              keyringPath,
		"client_mount_timeout": "30",
		"rados_mon_op_timeout": "30",
		"rados_osd_op_timeout": "30",
	} {
		if err := mount.SetConfigOption(option, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := mount.SelectFilesystem(filesystem.FilesystemName); err != nil {
		t.Fatal(err)
	}
	if err := mount.Mount(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mount.Unmount(); err != nil {
			t.Errorf("unmount the writer: %v", err)
		}
	}()

	// The consumer looks only for the final name.
	final := path.Join(volume.Path, "result.csv")
	temporary := final + ".partial"
	prefix := []byte("disk,state\nd1,healthy\n")
	suffix := []byte("d2,replaced\n")

	// ---- Your application code goes here, part 1 of 2. ----
	// Replace this with the first half of your job: everything it does before
	// the metadata server fails. Keep its mount and its file open.
	file, err := mount.Open(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
	}()
	if n, err := file.Write(prefix); err != nil || n != len(prefix) {
		t.Fatalf("wrote %d of %d bytes: %v", n, len(prefix), err)
	}
	// --------------------------------------------------------

	// Record which MDS serves the filesystem, and find the writer's session on
	// it. Other clients, such as the fixture's own probes, can be listed too.
	before, err := filesystem.MDSStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Active) != 1 {
		t.Fatalf("want one active MDS: %+v", before.Active)
	}
	old := before.Active[0]
	sessions, err := session.List(ctx, filesystem)
	if err != nil {
		t.Fatal(err)
	}
	sessions = slices.DeleteFunc(sessions, func(s session.Session) bool {
		return s.Rank != old.Rank || s.State != "open" || s.EntityID != writer.User() || s.PID != strconv.Itoa(os.Getpid())
	})
	if len(sessions) != 1 {
		t.Fatalf("want one open session of the writer: %+v", sessions)
	}
	original := sessions[0]
	t.Logf("Before: mds.%s (GID %d) holds rank %d, the writer is client.%d at %s",
		old.Name, old.GID, old.Rank, original.ID, original.Address)

	// Watch that session. The first event is the state before the failure.
	watch, err := session.Watch(ctx, filesystem, ceph.WatchConfig{Buffer: 256}, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := watch.Stop(); err != nil {
			t.Errorf("session watch: %v", err)
		}
	}()
	want := expect.ClientSessions{
		Holders: []session.RankHolder{{Rank: old.Rank, Name: old.Name, GID: old.GID}},
		Open:    []expect.ClientSession{{Rank: original.Rank, ID: original.ID, Address: original.Address}},
	}
	baseline, err := want.Evaluate(<-watch.Events())
	if err != nil {
		t.Fatal(err)
	}
	if !baseline.Matched {
		t.Fatal(baseline)
	}

	// Kill the active MDS. It gets no chance to hand over its work.
	daemons := filesystem.MDSs()
	index := slices.IndexFunc(daemons, func(mds *cephfs.MDS) bool { return mds.DaemonName == old.Name })
	if index < 0 {
		t.Fatalf("the cluster does not own mds.%s", old.Name)
	}
	target := daemons[index]
	// Restart it even when the test fails halfway. This runs before the writer
	// closes its file and unmounts, which need an MDS.
	restored := false
	restore := func() {
		if restored {
			return
		}
		restored = true
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := target.Start(ctx); err != nil {
			t.Errorf("restart mds.%s: %v", old.Name, err)
			return
		}
		if err := filesystem.WaitReady(ctx); err != nil {
			t.Errorf("wait for mds.%s to return as a standby: %v", old.Name, err)
		}
	}
	defer restore()
	var grace time.Duration
	if err := target.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}

	// Wait until another daemon holds the same rank. Its GID tells it from the
	// old daemon, even if that one came back under the same name.
	takeover := expect.MDSs{
		FilesystemID: before.FilesystemID,
		Ranks:        []expect.MDSRank{{Rank: old.Rank, NotGID: old.GID}},
		Owned:        true,
	}
	var successor cephfs.MDSDaemonStatus
	deadline := time.Now().Add(2 * time.Minute)
	for {
		status, err := filesystem.MDSStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		result, err := takeover.Evaluate(*status)
		if err != nil {
			t.Fatal(err)
		}
		if result.Matched {
			successor = status.Active[slices.IndexFunc(status.Active, func(mds cephfs.MDSDaemonStatus) bool { return mds.Rank == old.Rank })]
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no takeover: %v", result)
		}
		time.Sleep(time.Second)
	}

	// The same session, with the same ID and address, must be open on the
	// successor. A writer that mounted again would have another one.
	//
	// While the rank changes hands the watch reports gaps. A gap means that
	// nothing was observed, so it shows neither that the session survived nor
	// that it was lost. Even without gaps, the watch only samples. Whether the
	// open file still works is for the writer to show, below.
	want.Holders = []session.RankHolder{{Rank: successor.Rank, Name: successor.Name, GID: successor.GID}}
	var after expect.ClientSessionsEvaluation
	timeout := time.After(time.Minute)
	for !after.Matched {
		select {
		case event, ok := <-watch.Events():
			if !ok {
				t.Fatalf("the session watch ended: %v", watch.Stop())
			}
			if event.Kind == ceph.WatchGap {
				continue
			}
			if after, err = want.Evaluate(event); err != nil {
				t.Fatal(err)
			}
		case <-timeout:
			t.Fatalf("the original session is not open on mds.%s: %v", successor.Name, after)
		}
	}
	t.Logf("After: mds.%s (GID %d) holds rank %d, client.%d at %s is still open",
		successor.Name, successor.GID, successor.Rank, original.ID, original.Address)

	// ---- Your application code goes here, part 2 of 2. ----
	// Replace this with the rest of your job. It continues with the mount and
	// the file from part 1. Opening either of them again would hide a job that
	// cannot survive the failure.
	err = func() error {
		n, err := file.Write(suffix)
		if err == nil && n != len(suffix) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = file.Sync()
		}
		closed = true
		if err := errors.Join(err, file.Close()); err != nil {
			return err
		}
		return mount.Rename(temporary, final)
	}()
	// --------------------------------------------------------
	if err != nil {
		t.Fatalf("publish after the takeover: %v", err)
	}

	// Read the result from another client. The writer's own view could come
	// from its cache.
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:      []string{"python3", "-c", readFile, filesystem.FilesystemName, final},
		Timeout:   time.Minute,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "read the result",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("the second client cannot read %s: exit %d: %s", final, result.ExitCode, result.Stderr)
	}
	if content := slices.Concat(prefix, suffix); !bytes.Equal(result.Stdout, content) {
		t.Fatalf("the second client read %q, want %q", result.Stdout, content)
	}
	t.Logf("A second client read all %d bytes of %s", len(result.Stdout), path.Base(final))

	restore()
}
