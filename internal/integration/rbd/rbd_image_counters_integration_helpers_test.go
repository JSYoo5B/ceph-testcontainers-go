//go:build all || (integration && multicluster)

package rbd_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// These scenarios use one image on one receiver. Compare its settled totals
// with a separate socket read, without relying on the fixture's JSON decoder.
func rbdImageWork(t *testing.T, ctx context.Context, link *rbdmirror.Container, name string, previous *rbdmirror.ImageCounters) rbdmirror.ImageCounters {
	t.Helper()
	observed, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (rbdmirror.ImageCounters, bool, error) {
		sample, err := link.ImageCounters(probe, name)
		if errors.Is(err, ceph.ErrCounterMissing) {
			return sample, false, nil
		}
		if err != nil || previous == nil {
			return sample, err == nil, err
		}
		if sample.StartedAt != previous.StartedAt || sample.ContainerID != previous.ContainerID || sample.Image.InstanceID != previous.Image.InstanceID || sample.Image.GlobalID != previous.Image.GlobalID || sample.Image.SourceImageID != previous.Image.SourceImageID || sample.Image.DestinationImageID != previous.Image.DestinationImageID {
			t.Fatal("image or process changed during controlled write")
		}
		if sample.Image.Mode == rbdmirror.ModeJournal {
			return sample, *sample.Entries > *previous.Entries && *sample.ReplayBytes > *previous.ReplayBytes, nil
		}
		return sample, *sample.Snapshots > *previous.Snapshots && *sample.SyncBytes > *previous.SyncBytes, nil
	})
	if err != nil {
		t.Fatalf("observe %s replay work: %v", name, err)
	}
	sample := observed.Value
	receiver := link.Daemons()[0]
	group := "rbd_mirror_" + string(sample.Image.Mode) + "_image"
	snapshot, err := receiver.Counters(ctx, group)
	command := "counter"
	legacy := errors.Is(err, ceph.ErrNotImplemented)
	if legacy {
		command = "perf"
		state, stateErr := receiver.State(ctx)
		if stateErr != nil || state == nil || state.StartedAt != sample.StartedAt || receiver.GetContainerID() != sample.ContainerID || sample.Image.DaemonName != receiver.DaemonName {
			t.Fatalf("legacy receiver identity changed: %v", stateErr)
		}
	} else if err != nil || snapshot.ContainerID != receiver.GetContainerID() || snapshot.ContainerID != sample.ContainerID || snapshot.StartedAt != sample.StartedAt || sample.Image.DaemonName != receiver.DaemonName || len(snapshot.Rows) != 1 {
		t.Fatalf("receiver counter identity differs: %+v %v", snapshot, err)
	}
	raw := harness.MultiClusterExecOutput(t, ctx, receiver, "ceph", "--admin-daemon", "/tmp/rbd-mirror.asok", command, "dump")
	var native map[string]json.RawMessage
	if err := json.Unmarshal(raw, &native); err != nil {
		t.Fatal(err)
	}
	type duration struct {
		Count uint64      `json:"avgcount"`
		Sum   json.Number `json:"sum"`
	}
	type counterRow struct {
		Labels   map[string]string
		Counters struct {
			Entries, Snapshots *uint64
			LegacyEntries      *uint64   `json:"replay"`
			LegacyTime         *duration `json:"snapshots_time"`
			Sync               *uint64   `json:"sync_bytes"`
			Replay             *uint64   `json:"replay_bytes"`
			SyncTime           *duration `json:"sync_time"`
			Latency            *duration `json:"replay_latency"`
			LastBytes          *uint64   `json:"last_sync_bytes"`
			LastTime           *float64  `json:"last_sync_time"`
			Local              *float64  `json:"local_timestamp"`
			Remote             *float64  `json:"remote_timestamp"`
		}
	}
	labels := map[string]string{"pool": sample.Image.Pool, "namespace": sample.Image.DestinationNamespace, "image": name}
	var row counterRow
	if legacy {
		spec := sample.Image.Pool + "/"
		if sample.Image.DestinationNamespace != "" {
			spec += sample.Image.DestinationNamespace + "/"
		}
		group = "rbd_mirror_snapshot_image_" + spec + name
		if sample.Image.Mode == rbdmirror.ModeJournal {
			group = "rbd_mirror_image_" + spec + name
		}
		if err := json.Unmarshal(native[group], &row.Counters); err != nil {
			t.Fatalf("native perf %s: %v", group, err)
		}
		row.Counters.Entries = row.Counters.LegacyEntries
		row.Counters.SyncTime = row.Counters.LegacyTime
		row.Counters.Sync = row.Counters.Replay
	} else {
		var rows []counterRow
		if err := json.Unmarshal(native[group], &rows); err != nil || len(rows) != 1 {
			t.Fatalf("native %s: %s, %v", group, native[group], err)
		}
		row = rows[0]
		if !maps.Equal(labels, row.Labels) || !maps.Equal(labels, snapshot.Rows[0].Labels) {
			t.Fatalf("unexpected labels %v or %v", row.Labels, snapshot.Rows[0].Labels)
		}
	}
	count, size := sample.Snapshots, sample.SyncBytes
	average, nativeAverage := sample.SyncTime, row.Counters.SyncTime
	nativeCount, nativeSize := row.Counters.Snapshots, row.Counters.Sync
	if sample.Image.Mode == rbdmirror.ModeJournal {
		count, size = sample.Entries, sample.ReplayBytes
		average, nativeAverage = sample.ReplayLatency, row.Counters.Latency
		nativeCount, nativeSize = row.Counters.Entries, row.Counters.Replay
	}
	if nativeAverage == nil || nativeAverage.Count != average.Count || nativeAverage.Sum != average.Sum ||
		!reflect.DeepEqual(row.Counters.LastBytes, sample.LastSyncBytes) || !reflect.DeepEqual(row.Counters.LastTime, sample.LastSyncTime) || !reflect.DeepEqual(row.Counters.Local, sample.LocalTimestamp) || !reflect.DeepEqual(row.Counters.Remote, sample.RemoteTimestamp) {
		t.Fatalf("sample %+v differs from native %s", sample, native[group])
	}
	if nativeCount == nil || nativeSize == nil || *count != *nativeCount || *size != *nativeSize {
		t.Fatalf("sample count=%d bytes=%d differs from %+v", *count, *size, row)
	}
	t.Logf("%s %v count=%d bytes=%d", group, labels, *count, *size)
	return sample
}
