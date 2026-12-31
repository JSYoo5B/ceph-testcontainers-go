package cephfs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// scheduleSettled reports a matched listing whose schedule also counted the
// prunings. The module counts them after it removed the names, so the names
// alone can match while the counter still lags. The directory never had another
// schedule, so all but the newest two of its snapshots must be counted.
func scheduleSettled(e expect.SnapshotRetentionEvaluation) bool {
	return e.Matched && e.Observed.Status.Pruned == e.Observed.Status.Created-2
}

// scheduledName returns the one name of the snapshot taken at the time at. The
// module adds "_UTC" to it on all but the oldest releases.
func scheduledName(names []string, at time.Time) (string, error) {
	base := "scheduled-" + at.UTC().Format("2006-01-02-15_04_05")
	var found []string
	for _, name := range []string{base, base + "_UTC"} {
		if slices.Contains(names, name) {
			found = append(found, name)
		}
	}
	if len(found) != 1 {
		return "", fmt.Errorf("the snapshot of %s has the names %v among %v, want one", at.Format(time.RFC3339), found, names)
	}
	return found[0], nil
}

// enableSnapSchedule enables the snap_schedule module until the test ends and
// waits for its commands. It returns false in the build for images whose MGR
// aborts when a module opens its database: schedules are unsupported there, so
// the test ends once requireSnapScheduleAbort confirmed the abort.
func enableSnapSchedule(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) bool {
	t.Helper()
	if harness.ManagerDatabaseAborts {
		requireSnapScheduleAbort(t, ctx, cluster)
		return false
	}
	module, err := override.SetMGRModule(ctx, cluster, "snap_schedule", true)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		if err := module.Restore(cleanup); err != nil {
			t.Errorf("restore snap_schedule: %v", err)
		}
	})
	if err != nil {
		t.Fatal("enable snap_schedule: ", err)
	}
	// SetMGRModule waited for the MGR, not for the module's commands.
	var last error
	if _, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (struct{}, bool, error) {
		_, err := cluster.Ceph(probe, "fs", "snap-schedule", "list", "/", "--fs", fs.FilesystemName, "--format", "json")
		if err != nil {
			last = err
		}
		return struct{}{}, err == nil, nil
	}); err != nil {
		t.Fatalf("snap_schedule did not answer: %v; last command failure: %v", err, last)
	}
	return true
}

// requireSnapScheduleAbort enables snap_schedule and requires the MGR to exit
// with the libcephsqlite abort. The module opens the database of every
// filesystem when it loads, whatever mgr_pool says, so a restarted MGR aborts
// again until the MON has the module disabled. The MGR must then run again and
// Restore must find the original membership.
func requireSnapScheduleAbort(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	managers := clusteraccess.Managers(t, cluster)
	if len(managers) != 1 {
		t.Fatalf("%d MGRs, want one", len(managers))
	}
	manager := managers[0]
	// The MGR can be reported available shortly before the module loads, so
	// the call may return either way.
	enableCtx, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	module, enableErr := override.SetMGRModule(enableCtx, cluster, "snap_schedule", true)
	exited, err := harness.Observe(ctx, time.Minute, 10*time.Second, time.Second, func(probe context.Context) (int, bool, error) {
		state, err := manager.State(probe)
		if err != nil {
			return 0, false, err
		}
		return state.ExitCode, !state.Running, nil
	})
	if err != nil {
		t.Fatalf("the MGR runs with snap_schedule in the ceph_bug_55304 build (enable error %v): %v", enableErr, err)
	}
	logs, err := manager.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(logs)
	_ = logs.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"terminate called after throwing an instance of 'std::regex_error'", "libcephsqlite.so"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("the MGR exited with %d without %q in its log (enable error %v)", exited.Value, want, enableErr)
		}
	}
	// Restore needs an active MGR, which the enabled module prevents.
	if _, err := cluster.Ceph(ctx, "mgr", "module", "disable", "snap_schedule"); err != nil {
		t.Fatal("disable snap_schedule without a MGR: ", err)
	}
	if err := manager.Start(ctx); err != nil {
		t.Fatal("restart the MGR: ", err)
	}
	restoreCtx, stopRestore := context.WithTimeout(ctx, 2*time.Minute)
	defer stopRestore()
	if err := module.Restore(restoreCtx); err != nil {
		t.Fatal("restore snap_schedule after the restart: ", err)
	}
	t.Logf("CEPH_BUG_55304 confirmed known failure: snapshot schedules are unsupported, loading snap_schedule aborted the MGR in libcephsqlite (exit %d, enable error %v); the MGR runs again without the module", exited.Value, enableErr)
}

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
