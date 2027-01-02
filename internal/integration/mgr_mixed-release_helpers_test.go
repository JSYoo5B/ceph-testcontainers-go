package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

func testManagerModulesOnMixedRelease(t *testing.T, older, newer harness.PairRelease) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, opts := harness.PairImages(t, older.Images)
	cluster, err := harness.CEPHFSRun(ctx, image, opts...)
	recorder := &finalizationRecorder{TB: t}
	archives := t.TempDir()
	var finalization *finalize.Finalization
	if cluster != nil {
		var registerErr error
		finalization, registerErr = finalize.TerminateOnCleanup(recorder, cluster, finalize.Config{
			Archive: true, ArchiveDirectory: archives, Scenario: "mixed-release-manager", Diagnostics: upgradeDiagnostics})
		if registerErr != nil {
			harness.TerminateOnCleanup(t, "the cluster", cluster)
			t.Fatal(registerErr)
		}
		t.Cleanup(recorder.finalize)
	}
	if err != nil {
		t.Fatal(err)
	}
	m := &mixedManagerModules{cluster: cluster, fs: cephfs.Filesystems(cluster)[0]}
	if err := m.fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// The module and its setting stay on until the cluster is terminated.
	if _, err := override.SetMGRModule(ctx, cluster, "snap_schedule", true); err != nil {
		t.Fatal(err)
	}
	if _, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/snap_schedule/allow_m_granularity", Value: "true"}); err != nil {
		t.Fatal(err)
	}
	m.use(t, ctx, "before")

	during, err := finalization.Verify(ctx, finalize.VerificationConfig{Name: "during-change"})
	if err != nil {
		t.Fatal(err)
	}
	old := clusteraccess.Managers(t, cluster)[0]
	oldName := "mgr." + old.DaemonName
	manager := replaceManager(t, ctx, cluster, newer)
	m.waitManager(t, ctx, manager.DaemonName)
	m.checkReleases(t, ctx, older, newer)
	// Finish binds the result: what the MGR logs later belongs to the next
	// verification.
	report, err := during.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	logVerification(t, "during the change", report)
	requireManagerGap(t, report, oldName, "mgr."+manager.DaemonName)

	after, err := finalization.Verify(ctx, finalize.VerificationConfig{Name: "after-change"})
	if err != nil {
		t.Fatal(err)
	}
	m.use(t, ctx, "after")
	m.collect(t, ctx, older, newer, manager)
	if report, err = after.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	logVerification(t, "after the change", report)
	if report.Outcome != finalize.VerificationClean {
		t.Fatalf("the verification that started after the change is %s", report.Outcome)
	}

	recorder.finalize()
	if failures := recorder.failures(); len(failures) != 1 || !strings.Contains(failures[0], "verification during-change: incomplete") {
		t.Fatalf("finalization failures %q, want only the gap of during-change", failures)
	}
	requireMixedArchive(t, archives, older, newer, oldName)
}

// mixedManagerModules uses the MGR modules of one filesystem. It keeps its
// schedules to read them again through a later MGR.
type mixedManagerModules struct {
	cluster   *ceph.Container
	fs        *cephfs.Filesystem
	schedules []*snapschedule.Lease
}

// waitManager waits until name is the active MGR and its modules answer.
func (m *mixedManagerModules) waitManager(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	seen, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(probe context.Context) (ceph.ManagerStatus, bool, error) {
		status, err := harness.ObserveCluster(m.cluster).ManagerStatus(probe)
		return status, err == nil && status.Available && status.ActiveName == name, nil
	})
	if err != nil {
		t.Fatalf("mgr.%s is not active: last %+v: %v", name, seen.Value, err)
	}
	harness.WaitSnapSchedule(t, ctx, m.cluster, m.fs.FilesystemName)
}

// checkReleases requires that only the MGR moved.
func (m *mixedManagerModules) checkReleases(t *testing.T, ctx context.Context, older, newer harness.PairRelease) {
	t.Helper()
	want := upgradeCheckpoint{"mon": {older.Release: 1}, "mgr": {newer.Release: 1}, "osd": {older.Release: len(clusteraccess.OSDs(t, m.cluster))}, "mds": {older.Release: 1}}
	bound, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := awaitUpgradeRead(bound, (&upgradeRun{cluster: m.cluster}).readVersions, want.Check); err != nil {
		t.Fatal(err)
	}
}

// use creates a subvolume in a new group, adds two snapshot schedules and
// quiesces the subvolume. It reads the schedules of an earlier phase too.
func (m *mixedManagerModules) use(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	harness.WaitSnapSchedule(t, ctx, m.cluster, m.fs.FilesystemName)
	if _, err := subvolume.CreateGroup(ctx, m.fs, subvolume.GroupConfig{Name: phase}); err != nil {
		t.Fatal(err)
	}
	volume, err := subvolume.Create(ctx, m.fs, subvolume.Config{Name: "data", GroupName: phase})
	if err != nil {
		t.Fatal(err)
	}
	if info, err := subvolume.Info(ctx, m.fs, "data", phase); err != nil || info.Path != volume.Path || info.State != "complete" {
		t.Fatalf("subvolume %s: %+v, %v", volume.Path, info, err)
	}

	minute, month := "/"+phase+"-minute", "/"+phase+"-month"
	harness.ExecCommand(t, ctx, harness.ToolkitContainer(t, m.cluster), "python3", "-c", `import cephfs, sys
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=sys.argv[1].encode())
for path in sys.argv[2:]:
    fs.mkdir(path, 0o755)
fs.shutdown()`, m.fs.FilesystemName, minute, month)
	m.schedule(t, ctx, snapschedule.Config{Path: minute, Repeat: "1m", Retention: map[string]int{"m": 5, "M": 7}})
	monthly := snapschedule.Config{Path: month, Repeat: "1M"}
	if harness.CapabilitySupported(t, ctx, m.cluster, harness.CapabilityCephFSScheduleMonths) {
		m.schedule(t, ctx, monthly)
	} else {
		_, err := snapschedule.Add(ctx, m.fs, monthly)
		_ = harness.RequireCapabilityRefused(t, err, m.cluster, harness.CapabilityCephFSScheduleMonths, "every 1M")
	}
	for _, lease := range m.schedules {
		m.checkSchedule(t, ctx, lease)
	}

	set, err := quiesce.Start(ctx, m.fs, []*subvolume.Subvolume{volume}, quiesce.Config{Timeout: 20 * time.Second, Expiration: time.Minute})
	if !harness.CapabilitySupported(t, ctx, m.cluster, harness.CapabilityCephFSQuiesce) {
		_ = harness.RequireCapabilityRefused(t, err, m.cluster, harness.CapabilityCephFSQuiesce, "fs quiesce")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if state, err := set.Status(ctx); err != nil || state.State != "QUIESCED" {
		t.Fatalf("quiesce set %+v: %v", state, err)
	}
	if err := set.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

// schedule adds a schedule whose first slot is in the future, so that no
// snapshot is taken while the MGR changes.
func (m *mixedManagerModules) schedule(t *testing.T, ctx context.Context, config snapschedule.Config) {
	t.Helper()
	config.Start = time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC)
	lease, err := snapschedule.Add(ctx, m.fs, config)
	if err != nil {
		t.Fatalf("schedule %s every %s: %v", config.Path, config.Repeat, err)
	}
	m.schedules = append(m.schedules, lease)
}

// checkSchedule compares the lease's reading and the module's own output with
// what was requested. The module translates the letters for minutes and months
// in both directions, so its reading alone can hide a wrong one. Every release
// of this test stores them as they are.
func (m *mixedManagerModules) checkSchedule(t *testing.T, ctx context.Context, lease *snapschedule.Lease) {
	t.Helper()
	status, err := lease.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if status.Path != lease.Path || status.Schedule != lease.Repeat || !status.Active || !maps.Equal(status.Retention, lease.Retention) {
		t.Fatalf("schedule of %s every %s keeping %v: %+v", lease.Path, lease.Repeat, lease.Retention, status)
	}
	raw := harness.MustCeph(t, ctx, m.cluster, "fs", "snap-schedule", "status", lease.Path, "--fs", m.fs.FilesystemName, "--format", "json")
	var native []struct {
		Path      string         `json:"path"`
		Schedule  string         `json:"schedule"`
		Retention map[string]int `json:"retention"`
		Active    bool           `json:"active"`
	}
	if err := json.Unmarshal(raw, &native); err != nil || len(native) != 1 || native[0].Path != lease.Path || native[0].Schedule != lease.Repeat ||
		!native[0].Active || !maps.Equal(native[0].Retention, lease.Retention) {
		t.Fatalf("native schedule of %s every %s keeping %v: %s, %v", lease.Path, lease.Repeat, lease.Retention, raw, err)
	}
	t.Logf("MIXED_MANAGER_SCHEDULE %s", bytes.TrimSpace(raw))
}

// collect requires complete diagnostics of the older MON and the newer MGR.
func (m *mixedManagerModules) collect(t *testing.T, ctx context.Context, older, newer harness.PairRelease, manager *ceph.ManagerContainer) {
	t.Helper()
	report, err := diagnostics.Collect(ctx, m.cluster, upgradeDiagnostics)
	if err != nil || !report.Complete {
		for _, artifact := range report.Artifacts {
			if artifact.Error != "" || artifact.Truncated {
				t.Logf("%s %s %s: truncated %v, %s", artifact.Kind, artifact.Role, artifact.Name, artifact.Truncated, artifact.Error)
			}
		}
		t.Fatalf("diagnostics are not complete: %v", err)
	}
	monitor := clusteraccess.Monitors(t, m.cluster)[0]
	monitorLog, err := diagnostics.CollectProcessLog(ctx, m.cluster, monitor, diagnostics.LogConfig{})
	if err != nil || monitorLog.Status != diagnostics.LogComplete || !strings.Contains(monitorLog.Start.Text, "ceph version "+older.Release) {
		t.Fatalf("process log of mon.%s: %+v, %v", monitor.DaemonName, monitorLog, err)
	}
	managerLog, err := diagnostics.CollectProcessLog(ctx, m.cluster, manager, diagnostics.LogConfig{})
	if err != nil || managerLog.Status != diagnostics.LogComplete || !strings.Contains(managerLog.Start.Text, "ceph version "+newer.Release) {
		t.Fatalf("process log of mgr.%s: %+v, %v", manager.DaemonName, managerLog, err)
	}
	refusals, err := diagnostics.CollectManagerRefusals(ctx, m.cluster, manager, diagnostics.LogConfig{})
	if err != nil || refusals.Status != diagnostics.LogComplete || len(refusals.Monitors) != 1 || refusals.Monitors[0].Status != diagnostics.LogComplete {
		t.Fatalf("refusals of mgr.%s: %+v, %v", manager.DaemonName, refusals, err)
	}
	if len(refusals.Refusals) != 0 || len(refusals.Monitors[0].Refusals) != 0 {
		t.Fatalf("mgr.%s was refused: %+v", manager.DaemonName, refusals)
	}
	t.Logf("MIXED_MANAGER_DIAGNOSTICS mon.%s %q, mgr.%s %q", monitor.DaemonName, monitorLog.Start.Text, manager.DaemonName, managerLog.Start.Text)
}

// requireManagerGap requires gaps of both checks for the removed and the added
// MGR, none for another daemon, and no unexpected event.
func requireManagerGap(t *testing.T, report *finalize.VerificationReport, removed, added string) {
	t.Helper()
	if report.Outcome != finalize.VerificationIncomplete {
		t.Fatalf("the verification across the change is %s", report.Outcome)
	}
	for _, check := range []finalize.VerificationCheck{report.Logs, report.Crashes} {
		var sources []string
		for _, gap := range check.Gaps {
			sources = append(sources, gap.Source)
		}
		slices.Sort(sources)
		if want := []string{removed, added}; !slices.Equal(slices.Compact(sources), want) {
			t.Fatalf("gaps of %v, want %v: %+v", sources, want, check.Gaps)
		}
	}
}

// requireMixedArchive checks what the failure archive tells about the releases.
// The manifest holds only the images that the cluster started with. The
// container reports of diagnostics.json hold the image of each daemon, and the
// logs its release.
func requireMixedArchive(t *testing.T, archives string, older, newer harness.PairRelease, removed string) {
	t.Helper()
	directories, err := filepath.Glob(filepath.Join(archives, "*", "ceph-*"))
	if err != nil || len(directories) != 1 {
		t.Fatalf("archives %v %v", directories, err)
	}
	var manifest struct {
		Images  ceph.ImageSet `json:"images"`
		Archive struct {
			Complete bool `json:"complete"`
		} `json:"archive"`
		Termination *struct {
			Error string `json:"error"`
		} `json:"termination"`
		Final bool `json:"final"`
	}
	verificationReadJSON(t, filepath.Join(directories[0], "manifest.json"), &manifest)
	if manifest.Images.Essential != older.Images.Essential || !manifest.Archive.Complete || !manifest.Final || manifest.Termination == nil || manifest.Termination.Error != "" {
		t.Fatalf("manifest %+v", manifest)
	}
	var report diagnostics.Report
	verificationReadJSON(t, filepath.Join(directories[0], "diagnostics.json"), &report)
	images, logs := map[string]string{}, map[string]string{}
	for _, artifact := range report.Artifacts {
		daemon := artifact.Role + "." + artifact.Name
		switch artifact.Kind {
		case "container-inspect":
			images[daemon] = artifact.Data
		case "container-logs":
			logs[daemon] = artifact.Data
		}
	}
	for daemon, want := range map[string]struct {
		release, image string
	}{
		"mon.a":  {older.Release, older.Images.Essential},
		"mgr.u0": {newer.Release, newer.Images.Essential},
		"osd.0":  {older.Release, older.Images.Essential},
		"osd.1":  {older.Release, older.Images.Essential},
	} {
		if !strings.Contains(images[daemon], want.image) || !strings.Contains(logs[daemon], "ceph version "+want.release) {
			t.Fatalf("the archive does not show that %s ran %s: inspect %.512s; log of %d bytes", daemon, want.release, images[daemon], len(logs[daemon]))
		}
	}
	mds := slices.ContainsFunc(slices.Collect(maps.Keys(logs)), func(daemon string) bool {
		return strings.HasPrefix(daemon, "mds.") && strings.Contains(logs[daemon], "ceph version "+older.Release)
	})
	if _, found := logs[removed]; found || !mds {
		t.Fatalf("the archive has logs of %v, want the MDS and not %s", slices.Sorted(maps.Keys(logs)), removed)
	}
}
