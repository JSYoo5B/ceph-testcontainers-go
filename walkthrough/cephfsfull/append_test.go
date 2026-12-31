//go:build linux && cgo

// Package cephfsfull tests how a CephFS log writer handles a cluster that
// reports itself full, without filling a disk.
package cephfsfull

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
	"syscall"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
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

// isNoSpace reports whether a go-ceph call failed with ENOSPC. go-ceph errors
// carry the negative errno and do not match syscall.ENOSPC in errors.Is.
func isNoSpace(err error) bool {
	var coded interface{ ErrorCode() int }
	return errors.As(err, &coded) && coded.ErrorCode() == -int(syscall.ENOSPC)
}

func TestAppendAfterNoSpace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	// Start a Ceph cluster that this process can reach, with one filesystem.
	cluster, err := cephfs.Run(ctx, image, ceph.WithHostNetwork())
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

	// Create the directory for the log and let the user that runs this test
	// write to it. The client container belongs to the fixture and runs as
	// root.
	volume, err := subvolume.Create(ctx, filesystem, subvolume.Config{Name: "logs"})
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

	// Write the connection settings to private files. The writer reads these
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
	mount, err := libcephfs.CreateMount()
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
	// go-ceph calls do not take a context, so bound them in seconds here. A
	// write that hits such a limit fails with ETIMEDOUT, not with ENOSPC.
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

	// Open both files while there is room: a full cluster refuses to create
	// files too. The probe shows what this client knows about the free space,
	// so that no attempt on the log is needed to find out.
	logPath := path.Join(volume.Path, "events.log")
	const flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL | os.O_APPEND
	log, err := mount.Open(logPath, flags, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	logClosed := false
	defer func() {
		if !logClosed {
			_ = log.Close()
		}
	}()
	probe, err := mount.Open(path.Join(volume.Path, "probe"), flags, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Its content does not matter, and neither does an error from the time
	// without space that Close can report again.
	defer func() { _ = probe.Close() }()

	// ---- Your application code goes here. ----
	// Replace the body of this function with your log writer. It appends one
	// record to the open file and returns nil only when Ceph has stored it.
	appendRecord := func(record []byte) error {
		n, err := log.Write(record)
		if err != nil {
			return err
		}
		if n != len(record) {
			return io.ErrShortWrite
		}
		return log.Sync()
	}
	// ------------------------------------------

	first := []byte("1 disk d1 is healthy\n")
	second := []byte("2 disk d2 was replaced\n")
	if err := appendRecord(first); err != nil {
		t.Fatalf("append the first record: %v", err)
	}

	// Make the cluster report itself full. An OSD is full when it uses more
	// than a fixed share of its device, normally 95%. Lowering that share
	// below what the empty cluster already uses has the same effect on
	// clients. This changes the policy of this cluster only: no disk fills up,
	// and other programs on this machine keep their free space.
	ratios, err := override.SetFullRatios(ctx, cluster.Container, ceph.FullRatios{
		NearFull: 0.0001, BackfillFull: 0.0002, Full: 0.0003,
	})
	// Register the restoration before checking the error: a call that failed
	// can have changed some of the ratios. This runs before the writer closes
	// its files, and does nothing after a successful Restore.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := ratios.Restore(ctx); err != nil {
			t.Errorf("restore the full ratios: %v", err)
		}
	}()
	if err != nil {
		t.Fatal(err)
	}

	// waitForFull waits until Ceph reports OSD_FULL, or no longer does.
	waitForFull := func(want bool) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			health, err := observer.HealthDetails(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, full := health.Checks["OSD_FULL"]; full == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("OSD_FULL reported is %t, want %t", !want, want)
			}
			time.Sleep(time.Second)
		}
	}
	// waitForClient waits until the writer's client has learned the same. It
	// gets the news from the cluster a little later than the health report.
	waitForClient := func(wantFull bool) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			_, err := probe.Write([]byte("."))
			full := isNoSpace(err)
			if err == nil {
				// Sending the byte to an OSD brings this client up to date. It
				// can also report that earlier probes were lost.
				err = probe.Sync()
			}
			if err != nil && !isNoSpace(err) {
				t.Fatalf("probe: %v", err)
			}
			if full == wantFull && (wantFull || err == nil) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the client sees a full cluster is %t, want %t", full, wantFull)
			}
			time.Sleep(time.Second)
		}
	}
	waitForFull(true)
	waitForClient(true)

	// Only this result counts. The health report, a quota or a timeout does
	// not show how the writer handles ENOSPC.
	err = appendRecord(second)
	if !isNoSpace(err) {
		t.Fatalf("append to a full cluster returned %v, want ENOSPC", err)
	}
	t.Logf("The writer got ENOSPC: %v", err)

	// Make room again, and retry the failed record on the same open file.
	if err := ratios.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	waitForFull(false)
	waitForClient(false)
	if err := appendRecord(second); err != nil {
		t.Fatalf("retry the second record: %v", err)
	}
	logClosed = true
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// Read the log from another client. It must hold both records once and in
	// order: a lost retry makes it shorter, a doubled one longer.
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:      []string{"python3", "-c", readFile, filesystem.FilesystemName, logPath},
		Timeout:   time.Minute,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "read the log",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("the second client cannot read %s: exit %d: %s", logPath, result.ExitCode, result.Stderr)
	}
	if want := slices.Concat(first, second); !bytes.Equal(result.Stdout, want) {
		t.Fatalf("the second client read %q, want %q", result.Stdout, want)
	}
	t.Logf("A second client read both records once, %d bytes", len(result.Stdout))
}
