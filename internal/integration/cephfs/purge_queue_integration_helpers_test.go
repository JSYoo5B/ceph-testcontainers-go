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

// Keep null distinct from a reported zero in both native reads.
type purgeQueueDump map[string]*uint64

func nativePurgeQueue(ctx context.Context, m *cephFSStandbyFailover, daemon cephfs.MDSDaemonStatus) (purgeQueueDump, error) {
	data, err := m.Cluster.Ceph(ctx, "tell", "mds."+strconv.FormatUint(daemon.GID, 10), "perf", "dump")
	if err != nil {
		return nil, err
	}
	var dump struct {
		Queue purgeQueueDump `json:"purge_queue"`
	}
	if err := json.Unmarshal(data, &dump); err != nil {
		return nil, err
	}
	return dump.Queue, nil
}

// Bracket cumulative counters even when a short burst escapes the gauges.
// Equal endpoints during quiescence allow a separate gauge comparison.
func comparePurgeQueue(t *testing.T, ctx context.Context, m *cephFSStandbyFailover, daemon cephfs.MDSDaemonStatus, quiet bool) (*cephfs.MDSPurgeQueue, bool, error) {
	t.Helper()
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
	ok, err := checkPurgeQueueSample(daemon, before, q, after, quiet)
	// Log only the queue, not the full perf dumps or every quiescence poll.
	// JSON renders pointer counters as numbers or null.
	if !quiet || err != nil {
		window, marshalErr := json.Marshal(struct {
			Before purgeQueueDump
			Sample *cephfs.MDSPurgeQueue
			After  purgeQueueDump
		}{before, q, after})
		if marshalErr != nil {
			return q, false, marshalErr
		}
		t.Logf("purge_queue: %s", window)
	}
	return q, ok, err
}

func checkPurgeQueueSample(daemon cephfs.MDSDaemonStatus, before purgeQueueDump, q *cephfs.MDSPurgeQueue, after purgeQueueDump, quiet bool) (bool, error) {
	if q == nil || q.Daemon != daemon {
		return false, fmt.Errorf("missing or unexpected rank sample for %+v", daemon)
	}
	// A moving counter can delay quiescence, but it must not mask a
	// missing field or an out-of-bounds value elsewhere in the sample.
	ready := true
	counters := map[string]*uint64{
		"pq_executed":                 &q.Executed,
		"pq_executed_ops":             q.ExecutedOps,
		"pq_executing_high_water":     q.ExecutingHighWater,
		"pq_executing_ops_high_water": q.ExecutingOpsHighWater,
	}
	for name, v := range counters {
		a, b := before[name], after[name]
		// Only optional counters can have a nil sample. A reported zero
		// is a value and must still be checked against both native reads.
		if a == nil && v == nil && b == nil {
			continue
		}
		if a == nil || v == nil || b == nil {
			return false, fmt.Errorf("inconsistent availability of %s", name)
		}
		if *a > *v || *v > *b {
			return false, fmt.Errorf("%s=%d outside native bounds", name, *v)
		}
		if quiet && *a != *b {
			ready = false
		}
	}
	gauges := map[string]uint64{
		"pq_item_in_journal": q.ItemsInJournal,
		"pq_executing":       q.Executing,
		"pq_executing_ops":   q.ExecutingOps,
	}
	for name, v := range gauges {
		a, b := before[name], after[name]
		if a == nil || b == nil {
			return false, fmt.Errorf("missing native %s", name)
		}
		if quiet && (*a != 0 || *b != 0 || v != 0) {
			ready = false
		}
	}
	return ready, nil
}

func purgeQueueCount(v *uint64) string {
	if v == nil {
		return "unreported"
	}
	return strconv.FormatUint(*v, 10)
}

func checkMDSPurgeQueue(t *testing.T, ctx context.Context, m *cephFSStandbyFailover) {
	t.Helper()
	initial, _, err := comparePurgeQueue(t, ctx, m, m.MDS, false)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		harness.ExecCommand(t, ctx, m.Client, "python3", "-c", removePurgeFiles, m.FS.FilesystemName)
		_, _, err := comparePurgeQueue(t, ctx, m, m.MDS, false)
		if err != nil {
			t.Fatal(err)
		}
	}
	seen, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (*cephfs.MDSPurgeQueue, bool, error) {
		q, quiet, err := comparePurgeQueue(t, probe, m, m.MDS, true)
		return q, quiet && q.Executed > initial.Executed, err
	})
	if err != nil {
		t.Fatalf("purge counters from %+v to %+v: %v", initial, seen.Value, err)
	}
	q := seen.Value
	t.Logf("quiet rank %d gid %d: executed %d -> %d, high water %s tasks / %s ops",
		q.Daemon.Rank, q.Daemon.GID, initial.Executed, q.Executed,
		purgeQueueCount(q.ExecutingHighWater), purgeQueueCount(q.ExecutingOpsHighWater))
}
