package mirror

import (
	"context"
	"errors"
	"strings"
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
		if _, err := selectImageCounters(status, after, snapshot); !errors.Is(err, ceph.ErrSampleChanged) {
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
	const group = "rbd_mirror_snapshot_image"
	const row = `{"labels":{"pool":"images","namespace":"","image":"volume"},"counters":`
	counters := map[string]string{
		"schema": `{"` + group + `":[` + row + `{"snapshots":{"type":10},"sync_bytes":{"type":10},"sync_time":{"type":5}}}]}`,
		"dump":   `{"` + group + `":[` + row + `{"snapshots":3,"sync_bytes":4096,"sync_time":{"avgcount":3,"sum":0.5}}}]}`,
	}
	// The control serves counter output, so the reads succeed and a refusal
	// below can come only from the ownership guard.
	link, _, _, fake := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	fake.counters = counters
	daemon := link.Daemons()[0]
	daemon.owner = link
	if snapshot, err := daemon.Counters(t.Context(), group); err != nil || len(snapshot.Rows) != 1 || snapshot.ContainerID != fake.cid {
		t.Fatalf("owned daemon: %+v %v", snapshot, err)
	}
	if sample, err := link.ImageCounters(t.Context(), "volume"); err != nil || sample.Snapshots == nil || *sample.Snapshots != 3 {
		t.Fatalf("owned replayer: %+v %v", sample, err)
	}
	daemon.ClientName = "foreign"
	const guard = "RBD original owned receiver handle or identity is unavailable or substituted"
	if _, err := daemon.Counters(t.Context(), group); !IsObservationGuard(err) || !strings.Contains(err.Error(), guard) {
		t.Fatalf("accepted foreign daemon: %v", err)
	}
	if _, err := link.ImageCounters(t.Context(), "volume"); !IsObservationGuard(err) || !strings.Contains(err.Error(), guard) {
		t.Fatalf("accepted foreign replayer: %v", err)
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

func TestImageCountersReadsLegacyCollections(t *testing.T) {
	for _, mode := range []Mode{ModeJournal, ModeSnapshot} {
		for _, ns := range []string{"", "local"} {
			link, _, _, fake := newRBDImageStatusFixture(t, mode, ns, ns)
			daemon := link.Daemons()[0]
			daemon.owner = link
			prefix, count, avg := "rbd_mirror_image_", "replay", "replay_latency"
			if mode == ModeSnapshot {
				prefix, count, avg = "rbd_mirror_snapshot_image_", "snapshots", "snapshots_time"
			}
			name := prefix + "images/" + map[bool]string{true: "local/"}[ns != ""] + "volume"
			schema := `{"other":{},"` + name + `":{"` + count + `":{"type":10},"replay_bytes":{"type":10},"` + avg + `":{"type":5}}}`
			dump := `{"other":{},"` + name + `":{"` + count + `":3,"replay_bytes":4096,"` + avg + `":{"avgcount":3,"sum":0.5}}}`
			fake.counters = map[string]string{"perf schema": schema, "perf dump": dump}
			if _, err := daemon.Counters(t.Context(), "rbd_mirror_"+string(mode)+"_image"); !errors.Is(err, ceph.ErrNotImplemented) {
				t.Fatal(err)
			}
			got, err := link.ImageCounters(t.Context(), "volume")
			if err != nil || got.LastSyncTime != nil || got.LastSyncBytes != nil || got.LocalTimestamp != nil || got.RemoteTimestamp != nil {
				t.Fatalf("%s/%s: %+v %v", mode, ns, got, err)
			}
			n, size, duration := got.Entries, got.ReplayBytes, got.ReplayLatency
			if mode == ModeSnapshot {
				n, size, duration = got.Snapshots, got.SyncBytes, got.SyncTime
			}
			if *n != 3 || *size != 4096 || duration.Count != 3 || duration.Sum != "0.5" {
				t.Fatal(got)
			}
			for suffix, want := range map[string]error{"-0xff": ceph.ErrCounterMalformed, "-other": ceph.ErrCounterMissing} {
				fake.counters["perf schema"] = strings.ReplaceAll(schema, name, name+suffix)
				fake.counters["perf dump"] = strings.ReplaceAll(dump, name, name+suffix)
				if sample, err := link.ImageCounters(t.Context(), "volume"); !errors.Is(err, want) || sample.ContainerID != "" {
					t.Fatalf("%+v %v", sample, err)
				}
			}
		}
	}
}

func TestImageCountersRetriesReplaySetup(t *testing.T) {
	link, _, _, fake := newRBDImageStatusFixture(t, ModeJournal, "", "")
	fake.running = false
	if _, err := link.ImageCounters(t.Context(), "volume"); !errors.Is(err, ceph.ErrSampleChanged) || IsObservationGuard(err) {
		t.Fatalf("replay setup: %v", err)
	}
}
