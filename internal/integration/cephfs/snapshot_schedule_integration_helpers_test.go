package cephfs_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// scheduledBackup writes a marker file in a directory and reads it back
// through every snapshot of the directory, each time with a new libcephfs
// client that does not use the snapschedule package.
type scheduledBackup struct {
	t                     *testing.T
	cluster               *ceph.Container
	filesystem, directory string
}

// create makes the directory with marker and takes the snapshot name of it.
func (b scheduledBackup) create(ctx context.Context, name, marker string) {
	b.t.Helper()
	b.run(ctx, "create", marker, name)
}

func (b scheduledBackup) write(ctx context.Context, marker string) {
	b.t.Helper()
	b.run(ctx, "write", marker)
}

// read returns the marker in each snapshot by the snapshot's name.
func (b scheduledBackup) read(ctx context.Context) map[string]string {
	b.t.Helper()
	var markers map[string]string
	if err := json.Unmarshal([]byte(harness.LastJSONLine(b.run(ctx, "read"))), &markers); err != nil {
		b.t.Fatal(err)
	}
	return markers
}

func (b scheduledBackup) run(ctx context.Context, args ...string) string {
	b.t.Helper()
	result, err := b.cluster.RunNativeCommand(ctx, harness.ToolkitContainer(b.t, b.cluster), ceph.NativeCommand{
		Argv: append([]string{"python3", "-c", scheduledBackupScript, b.filesystem, b.directory}, args...), Timeout: time.Minute,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "scheduled backup client",
	})
	if err != nil || result.ExitCode != 0 || !result.Complete() {
		b.t.Fatalf("backup client %v: exit=%d err=%v stderr=%.2048s", args, result.ExitCode, err, result.Stderr)
	}
	return string(result.Stdout)
}

const scheduledBackupScript = `import cephfs, json, os, sys
filesystem, directory, action = sys.argv[1:4]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())
try:
    if action == 'create':
        fs.mkdir(directory, 0o755)
    if action in ('create', 'write'):
        data = sys.argv[4].encode()
        fd = fs.open(directory + '/marker', os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
        try:
            assert fs.write(fd, data, 0) == len(data), 'short write'
            fs.fsync(fd, False)
        finally:
            fs.close(fd)
    if action == 'create':
        fs.mkdir(directory + '/.snap/' + sys.argv[5], 0o755)
    if action == 'read':
        handle = fs.opendir((directory + '/.snap').encode())
        names = []
        entry = fs.readdir(handle)
        while entry:
            if entry.d_name not in (b'.', b'..'):
                names.append(entry.d_name.decode())
            entry = fs.readdir(handle)
        fs.closedir(handle)
        markers = {}
        for name in names:
            fd = fs.open(directory + '/.snap/' + name + '/marker', os.O_RDONLY, 0)
            try:
                markers[name] = fs.read(fd, 0, 4096).decode()
            finally:
                fs.close(fd)
        print(json.dumps(markers))
finally:
    fs.unmount()
    fs.shutdown()
`
