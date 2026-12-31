//go:build linux && cgo

// Package cephfs tests a CephFS file export against a disposable Ceph cluster.
package cephfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	libcephfs "github.com/ceph/go-ceph/cephfs"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

// readFile is the worker: a new process with its own CephFS session that
// prints one file. It uses libcephfs, so nothing is mounted on a host.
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

func TestExport(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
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

	// Create the directory that the exporter and the worker share, and another
	// one where an exporter with a wrong setting could succeed without anyone
	// noticing.
	filesystem := cephfs.Filesystems(cluster.Container)[0]
	volume, err := subvolume.Create(ctx, filesystem, subvolume.Config{Name: "reports"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := subvolume.Create(ctx, filesystem, subvolume.Config{Name: "drafts"})
	if err != nil {
		t.Fatal(err)
	}
	// Let the user that runs this test write to both. The client container
	// belongs to the fixture and runs as root.
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", giveAway, filesystem.FilesystemName,
			strconv.Itoa(os.Geteuid()), strconv.Itoa(os.Getegid()), volume.Path, other.Path},
		Timeout:   time.Minute,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "change the owner of the directories",
	})
	if err != nil {
		t.Fatal(err)
	}
	// A nonzero exit is not an error of RunNativeCommand.
	if owned.ExitCode != 0 {
		t.Fatalf("change the owner of the directories: exit %d: %s", owned.ExitCode, owned.Stderr)
	}

	// Write the connection settings to private files. The exporter reads these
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

	// The exporter and the worker agree on the file name in advance.
	const name = "2027-01.csv"
	report := []byte("disk,state\nd1,healthy\nd2,replaced\n")

	// ---- Your application code goes here. ----
	// Replace the body of this function with your exporter. Give it the two
	// files above, filesystem.FilesystemName and the directory volume.Path.
	// It must close its client before it returns, so that the worker cannot
	// depend on anything the exporter still holds.
	err = func() (err error) {
		mount, err := libcephfs.CreateMount()
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, mount.Release()) }()
		if err := mount.ReadConfigFile(confPath); err != nil {
			return err
		}
		// go-ceph calls do not take a context, so bound them in seconds here.
		for option, value := range map[string]string{
			"keyring":              keyringPath,
			"client_mount_timeout": "30",
			"rados_mon_op_timeout": "30",
			"rados_osd_op_timeout": "30",
		} {
			if err := mount.SetConfigOption(option, value); err != nil {
				return err
			}
		}
		if err := mount.SelectFilesystem(filesystem.FilesystemName); err != nil {
			return err
		}
		if err := mount.Mount(); err != nil {
			return err
		}
		defer func() { err = errors.Join(err, mount.Unmount()) }()
		file, err := mount.Open(path.Join(volume.Path, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return err
		}
		_, err = file.Write(report)
		return errors.Join(err, file.Close())
	}()
	// ------------------------------------------
	if err != nil {
		t.Fatal(err)
	}

	// Read the report as the worker would, from another client. The path comes
	// from the fixture and the agreed name, not from the exporter.
	want := path.Join(volume.Path, name)
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:      []string{"python3", "-c", readFile, filesystem.FilesystemName, want},
		Timeout:   time.Minute,
		MaxStdout: 64 << 10,
		MaxStderr: 64 << 10,
		Label:     "read the report",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("the second client cannot read %s: exit %d: %s", want, result.ExitCode, result.Stderr)
	}
	if !bytes.Equal(result.Stdout, report) {
		t.Fatalf("the second client read %q, want %q", result.Stdout, report)
	}
	t.Logf("A second client read all %d bytes of %s", len(report), name)
}
