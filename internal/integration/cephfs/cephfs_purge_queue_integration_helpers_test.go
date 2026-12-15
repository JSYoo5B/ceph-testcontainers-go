//go:build all || integration

package cephfs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

const removePurgeFiles = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=sys.argv[1].encode())
try:
    paths = [('/purge-%d' % i).encode() for i in range(16)]
    payload = b'data' * 16384
    for path in paths:
        fd = fs.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        try:
            assert fs.write(fd, payload, 0) == len(payload)
            fs.fsync(fd, False)
            assert fs.read(fd, 0, len(payload)) == payload
        finally:
            fs.close(fd)
    for path in paths:
        fs.unlink(path)
        try:
            fs.stat(path)
        except cephfs.ObjectNotFound:
            continue
        raise AssertionError(path)
finally:
    fs.shutdown()
`

func nativePurgeQueue(ctx context.Context, m *cephFSStandbyFailover, daemon cephfs.MDSDaemonStatus) (map[string]uint64, error) {
	data, err := m.Cluster.Ceph(ctx, "tell", "mds."+strconv.FormatUint(daemon.GID, 10), "perf", "dump")
	if err != nil {
		return nil, err
	}
	var dump struct {
		Queue map[string]uint64 `json:"purge_queue"`
	}
	if err := json.Unmarshal(data, &dump); err != nil {
		return nil, err
	}
	return dump.Queue, nil
}

// Bracket cumulative counters even when a short burst escapes the gauges.
// Equal endpoints during quiescence allow a separate gauge comparison.
func comparePurgeQueue(ctx context.Context, m *cephFSStandbyFailover, daemon cephfs.MDSDaemonStatus, quiet bool) (*cephfs.MDSPurgeQueue, bool, error) {
	before, err := nativePurgeQueue(ctx, m, daemon)
	if err != nil {
		return nil, false, err
	}
	q, err := m.FS.MDSPurgeQueue(ctx, 0)
	if err != nil {
		return nil, false, err
	}
	after, err := nativePurgeQueue(ctx, m, daemon)
	if err != nil {
		return nil, false, err
	}
	if q.Daemon != daemon || q.ExecutedOps == nil || q.ExecutingHighWater == nil || q.ExecutingOpsHighWater == nil {
		return q, false, fmt.Errorf("incomplete or unexpected rank sample %+v for %+v", q, daemon)
	}
	counters := map[string]uint64{"pq_executed": q.Executed, "pq_executed_ops": *q.ExecutedOps, "pq_executing_high_water": *q.ExecutingHighWater, "pq_executing_ops_high_water": *q.ExecutingOpsHighWater}
	for name, v := range counters {
		a, okA := before[name]
		b, okB := after[name]
		if !okA || !okB || a > v || v > b {
			return q, false, fmt.Errorf("%s=%d outside %v .. %v", name, v, before, after)
		}
		if quiet && a != b {
			return q, false, nil
		}
	}
	if quiet {
		for name, v := range map[string]uint64{"pq_item_in_journal": q.ItemsInJournal, "pq_executing": q.Executing, "pq_executing_ops": q.ExecutingOps} {
			a, okA := before[name]
			b, okB := after[name]
			if !okA || !okB {
				return q, false, fmt.Errorf("missing %s from %v .. %v", name, before, after)
			}
			if a != 0 || b != 0 || v != 0 {
				return q, false, nil
			}
		}
	}
	return q, true, nil
}

func checkMDSPurgeQueue(t *testing.T, ctx context.Context, m *cephFSStandbyFailover) {
	t.Helper()
	initial, _, err := comparePurgeQueue(ctx, m, m.MDS, false)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		harness.ExecCommand(t, ctx, m.Client, "python3", "-c", removePurgeFiles, m.FS.FilesystemName)
		burst, _, err := comparePurgeQueue(ctx, m, m.MDS, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("after unlink: %+v", burst)
	}
	seen, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (*cephfs.MDSPurgeQueue, bool, error) {
		q, quiet, err := comparePurgeQueue(probe, m, m.MDS, true)
		return q, quiet && q.Executed > initial.Executed, err
	})
	if err != nil {
		t.Fatalf("purge counters from %+v to %+v: %v", initial, seen.Value, err)
	}
	q := seen.Value
	t.Logf("quiet rank %d gid %d: executed %d -> %d, high water %d tasks / %d ops", q.Daemon.Rank, q.Daemon.GID, initial.Executed, q.Executed, *q.ExecutingHighWater, *q.ExecutingOpsHighWater)
}
