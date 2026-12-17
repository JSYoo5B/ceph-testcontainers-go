package mirror

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestImageCountersSelection(t *testing.T) {
	status := ImageStatus{Pool: "p", Name: "volume", SourceNamespace: "remote", DestinationNamespace: "local", Mode: ModeJournal, GlobalID: "g", SourceImageID: "a", DestinationImageID: "b", DaemonName: "receiver", InstanceID: "12", ReplayReady: true}
	zero := uint64(0)
	total := uint64(1<<60 + 17)
	avg := &ceph.CounterAverage{Count: 2, Sum: "0.000000002"}
	control := ceph.CounterRow{Labels: map[string]string{"pool": "p", "namespace": "remote", "image": "volume"}}
	row := ceph.CounterRow{Labels: map[string]string{"pool": "p", "namespace": "local", "image": "volume"}, Values: map[string]ceph.CounterValue{"entries": {Integer: &zero}, "replay_bytes": {Integer: &total}, "replay_latency": {Average: avg}}}
	snapshot := ceph.CounterSnapshot{Rows: []ceph.CounterRow{control, row}}
	got, err := selectImageCounters(status, status, snapshot)
	if err != nil || got.Entries == nil || *got.Entries != 0 || *got.ReplayBytes != total || *got.ReplayLatency != *avg || got.SyncTime != nil {
		t.Fatalf("journal: %+v %v", got, err)
	}
	for _, change := range []func(*ImageStatus){
		func(s *ImageStatus) { s.InstanceID = "13" }, func(s *ImageStatus) { s.DaemonName = "other" }, func(s *ImageStatus) { s.GlobalID = "g2" }, func(s *ImageStatus) { s.DestinationImageID = "b2" }, func(s *ImageStatus) { s.SourceImageID = "a2" }, func(s *ImageStatus) { s.ReplayReady = false },
	} {
		after := status
		change(&after)
		if _, err := selectImageCounters(status, after, snapshot); !errors.Is(err, ceph.ErrCounterChanged) {
			t.Fatalf("accepted changed status %+v: %v", after, err)
		}
	}
	for _, rows := range [][]ceph.CounterRow{{control}, {row, row}, {{Labels: row.Labels}}} {
		if _, err := selectImageCounters(status, status, ceph.CounterSnapshot{Rows: rows}); err == nil {
			t.Fatalf("accepted invalid rows %+v", rows)
		}
	}
	status.Mode = ModeSnapshot
	seconds := 1.25
	snapshot.Rows[1].Values = map[string]ceph.CounterValue{"snapshots": {Integer: &total}, "sync_bytes": {Integer: &zero}, "sync_time": {Average: avg}, "last_sync_time": {Real: &seconds}, "remote_timestamp": {Real: &seconds}, "last_sync_bytes": {Integer: &zero}}
	got, err = selectImageCounters(status, status, snapshot)
	if err != nil || *got.Snapshots != total || *got.SyncBytes != 0 || *got.SyncTime != *avg || *got.LastSyncTime != seconds || *got.LastSyncBytes != 0 || *got.RemoteTimestamp != seconds || got.LocalTimestamp != nil || got.Entries != nil {
		t.Fatalf("snapshot: %+v %v", got, err)
	}
	snapshot.Rows[1].Values["local_timestamp"] = ceph.CounterValue{Integer: &zero}
	if _, err := selectImageCounters(status, status, snapshot); !errors.Is(err, ceph.ErrCounterMalformed) {
		t.Fatalf("accepted invalid timestamp: %v", err)
	}
}

func TestImageCountersRejectUnownedReceiver(t *testing.T) {
	link, _, _, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	daemon := link.Daemons()[0]
	daemon.ClientName = "foreign"
	if _, err := daemon.Counters(t.Context(), "rbd_mirror_snapshot_image"); err == nil {
		t.Fatal("accepted foreign daemon")
	}
	if _, err := link.ImageCounters(t.Context(), "volume"); err == nil {
		t.Fatal("accepted foreign replayer")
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
