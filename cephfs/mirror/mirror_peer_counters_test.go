package mirror

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// counterCommandFailure is the draft daemon with a counter command that exits
// with code and reason. Every other command keeps the draft's answer.
type counterCommandFailure struct {
	*cephFSObserverDraftDaemon
	code   int
	reason string
}

func (d *counterCommandFailure) GetContainerID() string { return "owned" }

func (d *counterCommandFailure) State(context.Context) (*container.State, error) {
	return &container.State{Running: true, StartedAt: "2026-12-28T00:00:00Z"}, nil
}

func (d *counterCommandFailure) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, d.Exec)
	}
	if len(args) > 1 && args[len(args)-2] == "counter" {
		raw, err := io.ReadAll(cephFSObserverDraftStream(d.reason))
		raw[0] = byte(stdcopy.Stderr)
		return d.code, bytes.NewReader(raw), err
	}
	return d.cephFSObserverDraftDaemon.Exec(ctx, args, opts...)
}

func TestPeerCountersWithoutCounterCommand(t *testing.T) {
	for _, tc := range []struct {
		reason string
		want   error
		not    error
	}{
		{"no valid command found; 10 closest matches:", ceph.ErrUnsupported, ceph.ErrNativeFailure},
		{"invalid command json", ceph.ErrNativeFailure, ceph.ErrUnsupported},
	} {
		m, _, _, process, _ := newCephFSObserverDraft()
		d := m.roster.daemons[0]
		d.owner, d.registeredName, d.registeredID = m, d.DaemonName, "owned"
		d.Container = &counterCommandFailure{process, 22, tc.reason}
		if _, err := d.PeerCounters(t.Context(), cephFSObserverDraftPeer); !errors.Is(err, tc.want) || errors.Is(err, tc.not) {
			t.Errorf("PeerCounters after %q: %v", tc.reason, err)
		}
		if _, err := d.Counters(t.Context(), peerCounterGroup); !errors.Is(err, tc.want) || errors.Is(err, tc.not) {
			t.Errorf("Counters after %q: %v", tc.reason, err)
		}
	}
}

func TestPeerCounterBinding(t *testing.T) {
	p := cephFSMirrorPair{sourceFilesystemID: 7, sourceFilesystem: "local", destinationSite: "site", destinationFilesystem: "backup"}
	zero, high := uint64(0), ^uint64(0)
	row := ceph.CounterRow{Labels: map[string]string{"source_fscid": "7", "source_filesystem": "local", "peer_cluster_name": "site", "peer_cluster_filesystem": "backup"}, Values: map[string]ceph.CounterValue{
		"snaps_synced": {Integer: &high}, "snaps_deleted": {Integer: &zero}, "snaps_renamed": {Integer: &zero}, "sync_failures": {Integer: &zero}, "sync_bytes": {Integer: &high}, "avg_sync_time": {Average: &ceph.CounterAverage{Count: 2, Sum: "0.123456789"}},
	}}
	read := func(rows ...ceph.CounterRow) (PeerCounters, error) {
		return p.peerCounters("session", "session", rows)
	}
	for key := range row.Labels {
		other := ceph.CounterRow{Labels: maps.Clone(row.Labels)}
		other.Labels[key] = "other"
		got, err := read(other, row)
		if err != nil || got.SnapshotsSynced != high || got.SyncBytes != high || got.SyncFailures != 0 || got.AverageSyncTime == nil || got.AverageSyncTime.Count != 2 || got.AverageSyncTime.Sum != "0.123456789" {
			t.Fatalf("control %s: %+v, %v", key, got, err)
		}
		if _, err := read(other); !errors.Is(err, ceph.ErrCounterMissing) || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("unrelated %s: %v", key, err)
		}
	}
	if _, err := read(row, row); !errors.Is(err, ceph.ErrCounterMalformed) || !errors.Is(err, errCephFSObservationGuard) || !strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("duplicate rows: %v", err)
	}
	wrongType := row.Values["avg_sync_time"]
	integerPair := "integer-integer-pair"
	wrongType.Schema.ValueType = &integerPair
	badAverage := ceph.CounterRow{Labels: row.Labels, Values: maps.Clone(row.Values)}
	badAverage.Values["avg_sync_time"] = wrongType
	if _, err := read(badAverage); !errors.Is(err, ceph.ErrCounterMalformed) || !errors.Is(err, errCephFSObservationGuard) {
		t.Errorf("invalid time schema: %v", err)
	}
	for key := range row.Values {
		bad := ceph.CounterRow{Labels: row.Labels, Values: maps.Clone(row.Values)}
		bad.Values[key] = ceph.CounterValue{}
		if _, err := read(bad); !errors.Is(err, ceph.ErrCounterMalformed) {
			t.Errorf("malformed %s: %v", key, err)
		}
		delete(bad.Values, key)
		got, err := read(bad)
		want := ceph.ErrCounterMalformed
		if key == "avg_sync_time" {
			want = nil
		}
		if !errors.Is(err, want) || got.AverageSyncTime != nil {
			t.Errorf("missing %s: %+v, %v", key, got, err)
		}
	}
}

func TestPeerCounterSessionChange(t *testing.T) {
	var pair cephFSMirrorPair
	// A different watcher invalidates the entire sample before row selection.
	_, err := pair.peerCounters("old", "new", nil)
	if !errors.Is(err, ceph.ErrSampleChanged) || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("session change: %v", err)
	}
}

func TestCounterSourceRequiresOriginalDaemon(t *testing.T) {
	m := &Container{}
	d := m.registerDaemonContainer(&cephFSMirrorDaemonFake{id: "original"}, "first")
	if _, err := d.PeerCounters(t.Context(), "foreign"); err == nil {
		t.Fatal("accepted foreign peer")
	}
	d.DaemonName = "different"
	if _, err := d.Counters(t.Context(), peerCounterGroup); err == nil {
		t.Fatal("accepted renamed daemon")
	}
	d.DaemonName = "first"
	d.Container = &cephFSMirrorDaemonFake{id: "replacement"}
	if _, err := d.Counters(t.Context(), peerCounterGroup); err == nil {
		t.Fatal("accepted replacement")
	}
	m.roster.remove(d)
	d.Container = &cephFSMirrorDaemonFake{id: "original"}
	if _, err := d.Counters(t.Context(), peerCounterGroup); err == nil {
		t.Fatal("accepted former member")
	}
}

func TestPeerCounterSessionRejectsReplacedBinding(t *testing.T) {
	m, source, _, process, _ := newCephFSObserverDraft()
	d := m.roster.daemons[0]
	d.owner = m
	if address, err := d.counterSession(t.Context()); err != nil || address == "" {
		t.Fatalf("valid session: %s, %v", address, err)
	}
	source.filesystemID++
	if _, err := d.counterSession(t.Context()); err == nil {
		t.Fatal("accepted replacement filesystem")
	}
	source.filesystemID--
	process.session = strings.Replace(process.session, cephFSObserverDraftPeer, "ee117353-8cd1-44db-976b-eb20609aa160", 1)
	if _, err := d.counterSession(t.Context()); err == nil {
		t.Fatal("accepted same destination under another peer UUID")
	}
}

func TestDaemonCountersWaitsForCallerAtFixtureGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &Daemon{owner: &Container{}}
		d.owner.mu.Lock()
		defer d.owner.mu.Unlock()
		const budget = 40 * time.Second
		ctx, cancel := context.WithTimeout(t.Context(), budget)
		defer cancel()
		start := time.Now()
		_, err := d.Counters(ctx, "group")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != budget {
			t.Fatalf("gate wait %s: %v", time.Since(start), err)
		}
	})
}
