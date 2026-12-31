package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// A one-minute snapshot schedule on a directory of its own takes scheduled
// snapshots, its retention prunes all but the newest two, and Restore removes
// the schedule while the snapshots stay. expect.SnapshotRetention judges the
// names, and an independent client reads the data that each snapshot kept,
// including that of a manual snapshot. It needs the MGR snap_schedule
// module and, for minutes, its allow_m_granularity setting; the call sets
// neither.
func TestCephFSSnapshotSchedule(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		var opts []testcontainers.ContainerCustomizer
		if mode.Host {
			opts = append(opts, ceph.WithHostNetwork())
		}
		t.Run(mode.Name, func(t *testing.T) { testSnapshotSchedule(t, opts...) })
	}
}

func testSnapshotSchedule(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, imageOpts := harness.IntegrationImages(t)
	imageOpts = append(imageOpts, opts...)
	cluster, _ := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, append(imageOpts, ceph.WithOSDStorage(ceph.OSDStorage{}.WithBlockSize(1<<30).WithStartupBenchmark(ceph.OSDBenchmarkSkip)))...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	const directory = "/backup"
	backup := scheduledBackup{t: t, cluster: cluster, filesystem: fs.FilesystemName, directory: directory}
	backup.create(ctx, "manual", "marker-manual")
	request := snapschedule.Config{Path: directory, Repeat: "1m", Retention: map[string]int{"n": 2}}
	if lease, err := snapschedule.Add(ctx, fs, request); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
		t.Fatalf("a schedule without the module: %v, %v", lease, err)
	}
	module, err := override.SetMGRModule(ctx, cluster, "snap_schedule", true)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		if err := module.Restore(cleanup); err != nil {
			t.Errorf("restore snap_schedule: %v", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// Enabling a module restarts the active MGR; its commands answer again
	// once it is back.
	for {
		status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
		if err == nil && status.Available {
			if _, err := cluster.Ceph(ctx, "fs", "snap-schedule", "list", "/", "--fs", fs.FilesystemName, "--format", "json"); err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("snap_schedule did not answer: %v", err)
		case <-time.After(time.Second):
		}
	}
	// Minutes need the module's allow_m_granularity, which the call never
	// sets.
	if lease, err := snapschedule.Add(ctx, fs, request); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
		t.Fatalf("a minute schedule without allow_m_granularity: %v, %v", lease, err)
	}
	granularity, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/snap_schedule/allow_m_granularity", Value: "true"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		if err := granularity.Restore(cleanup); err != nil {
			t.Errorf("restore allow_m_granularity: %v", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := snapschedule.Add(ctx, fs, request)
	if lease != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore the schedule: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if second, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: directory, Repeat: "1h"}); !errors.Is(err, ceph.ErrInvalidRequest) || second != nil {
		t.Fatalf("a second schedule of the same directory: %v, %v", second, err)
	}
	// The watch reports the module's aggregate progress: every event differs
	// from the one before it, and the counters only grow.
	progress, err := lease.Watch(ctx, ceph.WatchConfig{Interval: 5 * time.Second, Buffer: 64})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = progress.Stop() })
	var status snapschedule.Status
	var trace []string
	var history []snapschedule.Status
	// contents are the markers that the directory held when the snapshots were
	// taken, by the schedule's Created count.
	contents := map[int]string{}
	marker := "marker-0"
	backup.write(ctx, marker)
	retentionCtx, endRetention := context.WithTimeout(ctx, 8*time.Minute)
	defer endRetention()
	var retained expect.SnapshotRetentionEvaluation
	for previous := (*snapschedule.Status)(nil); !scheduleSettled(retained); {
		var event snapschedule.LeaseWatchEvent
		select {
		case received, ok := <-progress.Events():
			if !ok {
				t.Fatalf("the schedule watch ended: %v after %v", progress.Stop(), trace)
			}
			event = received
		case <-retentionCtx.Done():
			t.Fatalf("the schedule took %d and pruned %d snapshots: %s; last evaluation %v; events %v", status.Created, status.Pruned, status.Raw, retained, trace)
		}
		if event.Kind == ceph.WatchGap {
			trace = append(trace, "gap: "+event.Err.Error())
			continue
		}
		current := event.Payload
		trace = append(trace, fmt.Sprintf("%d:%s active=%t %d/%d", event.Sequence, event.Kind, current.Active, current.Created, current.Pruned))
		if !current.Active {
			t.Fatalf("the module deactivated the schedule: %s; events %v", current.Raw, trace)
		}
		if previous != nil {
			if current.Created < previous.Created || current.Pruned < previous.Pruned {
				t.Fatalf("the schedule counters went back: %v", trace)
			}
			if event.Kind == ceph.WatchChanged && current.Created == previous.Created && current.Pruned == previous.Pruned &&
				current.First.Equal(previous.First) && current.Last.Equal(previous.Last) {
				t.Fatalf("an unchanged status was an event: %v", trace)
			}
		}
		history = append(history, *current)
		created := current.Created > status.Created
		previous, status = current, *current
		if created {
			// The snapshot has the old marker, and the next one gets a new
			// marker unless the module took it while the marker was written.
			if marker != "" {
				contents[status.Created] = marker
			}
			marker = fmt.Sprintf("marker-%d", status.Created)
			backup.write(ctx, marker)
			if now, err := lease.Status(ctx); err != nil {
				t.Fatal(err)
			} else if now.Created != status.Created {
				marker = ""
			}
		}
		if status.Created < 3 || contents[status.Created] == "" || contents[status.Created-1] == "" {
			continue
		}
		listing, err := lease.SnapshotListing(ctx)
		if errors.Is(err, ceph.ErrSampleChanged) {
			trace = append(trace, "crossed listing")
			continue // the change is another event
		}
		if err != nil {
			t.Fatal(err)
		}
		// A pending pruning, its count or a skipped creation resolves with a
		// later event.
		if retained, err = (expect.SnapshotRetention{Count: 2, History: history}).Evaluate(*listing); err != nil {
			t.Fatal(err)
		}
		trace = append(trace, retained.String())
	}
	if err := progress.Stop(); err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_SNAP_SCHEDULE_WATCH %v", trace)
	// Another client lists the same names and reads the markers through them.
	snapshots, last := retained.Observed.Names, retained.Observed.Status.Created
	want := map[string]string{"manual": "marker-manual"}
	for ordinal := last - 1; ordinal <= last; ordinal++ {
		name, err := scheduledName(snapshots, retained.Creations[ordinal])
		if err != nil {
			t.Fatal(err)
		}
		want[name] = contents[ordinal]
	}
	if got := backup.read(ctx); !maps.Equal(got, want) || !slices.Equal(slices.Sorted(maps.Keys(got)), snapshots) {
		t.Fatalf("an independent client read %v, want %v; listed %v", got, want, snapshots)
	}
	// The same listing does not show another count.
	if other, err := (expect.SnapshotRetention{Count: 1, History: history}).Evaluate(retained.Observed); err != nil || len(other.Mismatches) != 1 || other.Mismatches[0].Reason != expect.SnapshotRetentionMismatchRule {
		t.Fatalf("retention of one: %v, %v", other, err)
	}
	// Restore ends a running watch: the schedule is no longer the lease's.
	restored, err := lease.Watch(ctx, ceph.WatchConfig{Interval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restored.Stop() })
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if after := backup.read(ctx); !maps.Equal(after, want) {
		t.Fatalf("snapshots immediately after Restore: %v, before %v", after, want)
	}
	if listing, err := lease.SnapshotListing(ctx); listing != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("listing of a restored lease: %+v, %v", listing, err)
	}
	for range restored.Events() {
	}
	if err := restored.Stop(); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("the watch of a restored lease ended with %v", err)
	}
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(time.Minute + 5*time.Second):
	}
	if later := backup.read(ctx); !maps.Equal(later, want) {
		t.Fatalf("snapshots one repeat after Restore: %v, before %v", later, want)
	}
	if scheduled, err := lease.Snapshots(ctx); err != nil || len(scheduled) != 2 {
		t.Fatalf("scheduled snapshots one repeat after Restore: %v, %v", scheduled, err)
	}
	// The module prints {} or, after a removal, nothing.
	if out, err := cluster.Ceph(ctx, "fs", "snap-schedule", "list", directory, "--fs", fs.FilesystemName, "--format", "json"); err != nil || (strings.TrimSpace(string(out)) != "{}" && strings.TrimSpace(string(out)) != "") {
		t.Fatalf("schedules after Restore: %s, %v", out, err)
	}
	t.Logf("CEPHFS_SNAP_SCHEDULE %s every 1m keeping 2: created %d, pruned %d, first %s, last %s; contents %v kept after Restore",
		status.Path, status.Created, status.Pruned, status.First.Format(time.RFC3339), status.Last.Format(time.RFC3339), want)
	testSnapshotScheduleOwnership(t, ctx, cluster, fs)
	testSnapshotScheduleLetters(t, ctx, cluster, fs)
}

// testSnapshotScheduleLetters checks that m is minutes and M is months in a
// lease on every release. The module's own status shows the letters it got:
// an older module swaps the two and has no repeat in months.
func testSnapshotScheduleLetters(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) {
	months := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSScheduleMonths)
	retention := map[string]int{"m": 5, "M": 7}
	native := map[string]int{"m": 5, "M": 7}
	if !months {
		native = map[string]int{"m": 7, "M": 5}
	}
	lease, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: "/", Repeat: "7h", Start: time.Date(2030, 8, 1, 0, 0, 0, 0, time.UTC), Retention: retention})
	if err != nil {
		t.Fatal(err)
	}
	status, err := lease.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Retention map[string]int `json:"retention"`
	}
	if err := json.Unmarshal(status.Raw, &raw); err != nil || !maps.Equal(raw.Retention, native) || !maps.Equal(status.Retention, retention) {
		t.Fatalf("retention %v, native %s, want %v and %v: %v", status.Retention, status.Raw, retention, native, err)
	}
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	monthly, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: "/", Repeat: "1M", Start: time.Date(2030, 9, 1, 0, 0, 0, 0, time.UTC)})
	if !months {
		_ = harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityCephFSScheduleMonths, "every 1M")
		if monthly != nil {
			t.Fatal("the refused schedule returned a lease")
		}
	} else if err != nil {
		t.Fatal(err)
	} else if err := monthly.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := cluster.Ceph(ctx, "fs", "snap-schedule", "status", "/", "--fs", fs.FilesystemName, "--format", "json"); err != nil || strings.TrimSpace(string(out)) != "[]" {
		t.Fatalf("schedules left: %s, %v", out, err)
	}
	t.Logf("CEPHFS_SNAP_SCHEDULE_LETTERS requested %v, native %v, repeat in months supported %t", retention, raw.Retention, months)
}

// testSnapshotScheduleOwnership changes a lease's schedule and retention as
// another client would, with hourly schedules that start in the future.
func testSnapshotScheduleOwnership(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem) {
	native := func(args ...string) string {
		t.Helper()
		out, err := cluster.Ceph(ctx, append(args, "--fs", fs.FilesystemName)...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return string(out)
	}
	statusJSON := func() string {
		return strings.TrimSpace(native("fs", "snap-schedule", "status", "/", "--format", "json"))
	}
	lease := func(schedule snapschedule.Config) *snapschedule.Lease {
		t.Helper()
		lease, err := snapschedule.Add(ctx, fs, schedule)
		if err != nil {
			t.Fatal(err)
		}
		return lease
	}

	// A schedule with the lease's path and repeat that replaced the lease's.
	replaced := lease(snapschedule.Config{Path: "/", Repeat: "1h", Start: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)})
	native("fs", "snap-schedule", "remove", "/", "1h", "2030-01-01T00:00:00")
	native("fs", "snap-schedule", "add", "/", "1h", "2030-02-01T00:00:00")
	if err := replaced.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore of a replaced schedule: %v", err)
	}
	if status := statusJSON(); !strings.Contains(status, `"start": "2030-02-01T00:00:00"`) {
		t.Fatalf("the refused Restore changed the replacement: %s", status)
	}
	native("fs", "snap-schedule", "remove", "/", "1h", "2030-02-01T00:00:00")
	if err := replaced.Restore(ctx); err != nil {
		t.Fatalf("Restore after the replacement was removed: %v", err)
	}

	// A retention rule that is already gone.
	partial := lease(snapschedule.Config{Path: "/", Repeat: "2h", Start: time.Date(2030, 3, 1, 0, 0, 0, 0, time.UTC), Retention: map[string]int{"d": 1, "n": 2}})
	native("fs", "snap-schedule", "retention", "remove", "/", "d", "1")
	if err := partial.Restore(ctx); err != nil {
		t.Fatalf("Restore after a rule was removed: %v", err)
	}
	if status := statusJSON(); status != "[]" {
		t.Fatalf("schedules after Restore: %s", status)
	}
	// The module keeps retention per directory, also without schedules: a new
	// schedule shows what is left.
	native("fs", "snap-schedule", "add", "/", "3h", "2030-04-01T00:00:00")
	if status := statusJSON(); !strings.Contains(status, `"retention": {}`) {
		t.Fatalf("retention left after Restore: %s", status)
	}

	// Another repeat's schedule shares the lease's rule: refused, both kept,
	// then restored once that schedule is gone.
	native("fs", "snap-schedule", "remove", "/", "3h")
	shared := lease(snapschedule.Config{Path: "/", Repeat: "5h", Start: time.Date(2030, 5, 1, 0, 0, 0, 0, time.UTC), Retention: map[string]int{"n": 2}})
	native("fs", "snap-schedule", "add", "/", "6h", "2030-06-01T00:00:00")
	if listing, err := shared.SnapshotListing(ctx); listing != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("listing beside another repeat's schedule: %+v, %v", listing, err)
	}
	if err := shared.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore beside another repeat's schedule: %v", err)
	}
	if status := statusJSON(); !strings.Contains(status, `"schedule": "5h"`) || !strings.Contains(status, `"schedule": "6h"`) || !strings.Contains(status, `"retention": {"n": 2}`) {
		t.Fatalf("the refused Restore changed the directory: %s", status)
	}
	native("fs", "snap-schedule", "remove", "/", "6h")
	if err := shared.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	// A schedule removed by another client leaves the lease's rule in the
	// directory; Restore still removes it.
	orphan := lease(snapschedule.Config{Path: "/", Repeat: "4h", Start: time.Date(2030, 7, 1, 0, 0, 0, 0, time.UTC), Retention: map[string]int{"n": 2}})
	native("fs", "snap-schedule", "remove", "/", "4h")
	if err := orphan.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	native("fs", "snap-schedule", "add", "/", "3h", "2030-04-01T00:00:00")
	if status := statusJSON(); !strings.Contains(status, `"retention": {}`) {
		t.Fatalf("retention left after the schedule was removed natively: %s", status)
	}

	// An existing schedule, and retention that a new schedule would inherit.
	if refused, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: "/", Repeat: "4h"}); !errors.Is(err, ceph.ErrInvalidRequest) || refused != nil {
		t.Fatalf("a lease of a directory with a schedule: %v, %v", refused, err)
	}
	native("fs", "snap-schedule", "retention", "add", "/", "n", "3")
	native("fs", "snap-schedule", "remove", "/", "3h")
	inherited, err := snapschedule.Add(ctx, fs, snapschedule.Config{Path: "/", Repeat: "4h"})
	if !errors.Is(err, ceph.ErrInvalidRequest) || inherited == nil {
		t.Fatalf("a lease of a directory with retention left: %v, %v", inherited, err)
	}
	if err := inherited.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	native("fs", "snap-schedule", "add", "/", "3h", "2030-04-01T00:00:00")
	if status := statusJSON(); !strings.Contains(status, `"retention": {"n": 3}`) {
		t.Fatalf("Restore changed the retention it did not add: %s", status)
	}
	native("fs", "snap-schedule", "retention", "remove", "/", "n", "3")
	native("fs", "snap-schedule", "remove", "/", "3h")
	t.Log("CEPHFS_SNAP_SCHEDULE_OWNERSHIP a replaced schedule was refused and kept; a rule removed by another client was skipped; a rule shared with another repeat's schedule was refused, then removed; a rule outliving its schedule was removed; retention left in the directory was refused on add and kept by Restore")
}
