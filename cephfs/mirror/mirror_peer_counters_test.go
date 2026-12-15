package mirror

import (
	"maps"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestPeerCounterBinding(t *testing.T) {
	p := cephFSMirrorPair{sourceFilesystemID: 7, sourceFilesystem: "local", destinationSite: "site", destinationFilesystem: "backup"}
	zero, high := uint64(0), ^uint64(0)
	row := ceph.CounterRow{Labels: map[string]string{"source_fscid": "7", "source_filesystem": "local", "peer_cluster_name": "site", "peer_cluster_filesystem": "backup"}, Values: map[string]ceph.CounterValue{
		"snaps_synced": {Integer: &high}, "snaps_deleted": {Integer: &zero}, "snaps_renamed": {Integer: &zero}, "sync_failures": {Integer: &zero}, "sync_bytes": {Integer: &high}, "avg_sync_time": {Average: &ceph.CounterAverage{Count: 2, Sum: "0.123456789"}},
	}}
	for key := range row.Labels {
		other := ceph.CounterRow{Labels: maps.Clone(row.Labels)}
		other.Labels[key] = "other"
		got, err := p.peerCounters([]ceph.CounterRow{other, row})
		if err != nil || got.SnapshotsSynced != high || got.SyncBytes != high || got.SyncFailures != 0 || got.AverageSyncTime == nil || got.AverageSyncTime.Count != 2 || got.AverageSyncTime.Sum != "0.123456789" {
			t.Fatalf("control %s: %+v, %v", key, got, err)
		}
		if _, err := p.peerCounters([]ceph.CounterRow{other}); err == nil || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("unrelated %s: %v", key, err)
		}
	}
	if _, err := p.peerCounters([]ceph.CounterRow{row, row}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("duplicate rows: %v", err)
	}
	for key := range row.Values {
		bad := ceph.CounterRow{Labels: row.Labels, Values: maps.Clone(row.Values)}
		bad.Values[key] = ceph.CounterValue{}
		if _, err := p.peerCounters([]ceph.CounterRow{bad}); err == nil {
			t.Fatalf("accepted malformed %s", key)
		}
		delete(bad.Values, key)
		got, err := p.peerCounters([]ceph.CounterRow{bad})
		if (err == nil) != (key == "avg_sync_time") || got.AverageSyncTime != nil {
			t.Fatalf("missing %s: %+v, %v", key, got, err)
		}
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
