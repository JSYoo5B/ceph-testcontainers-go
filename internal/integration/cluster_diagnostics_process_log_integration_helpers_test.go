package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// testDaemonProcessLog runs one MON and one MGR. It reads the MGR's process
// log and refusals while it is healthy, with a bound smaller than the
// process's log, after a container restart, and twice after the MONs' key of
// the MGR was replaced and the MGR was failed. The MGR then respawns, and its
// new process authenticates with the key that the keyring still holds. The
// second time the replaced process does not log its respawn.
func testDaemonProcessLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	manager := harness.ManagerHandle(t, ctx, cluster, "a")
	read := func(what string, config diagnostics.LogConfig) *diagnostics.ProcessLog {
		t.Helper()
		log, err := diagnostics.CollectProcessLog(ctx, cluster, manager, config)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		t.Logf("%s: %s, container started %s, running %t, start %s %q, %d lines", what, log.Status, log.ContainerStartedAt.Format(time.RFC3339Nano),
			log.Running, log.Start.Time.Format(time.RFC3339Nano), log.Start.Text, len(log.Lines))
		return log
	}
	refusals := func(what string) *diagnostics.ManagerRefusals {
		t.Helper()
		result, err := diagnostics.CollectManagerRefusals(ctx, cluster, manager, diagnostics.LogConfig{})
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		data, _ := json.Marshal(result)
		t.Logf("%s: %s", what, data)
		return result
	}

	healthy := read("healthy", diagnostics.LogConfig{})
	if healthy.Status != diagnostics.LogComplete || !healthy.Running || healthy.Start.Text == "" || !strings.Contains(healthy.Start.Text, ", process ceph-mgr, pid ") ||
		healthy.Lines[0] != healthy.Start || healthy.Start.Time.Before(healthy.ContainerStartedAt) {
		t.Fatalf("healthy MGR process log = %+v", healthy.LogSource)
	}
	clean := refusals("healthy refusals")
	if clean.Status != diagnostics.LogComplete || len(clean.Refusals) != 0 || len(clean.Monitors) != 1 || clean.Monitors[0].Name != "a" ||
		clean.Monitors[0].Status != diagnostics.LogComplete || len(clean.Monitors[0].Refusals) != 0 || !clean.Monitors[0].Since.Equal(healthy.Start.Time) {
		t.Fatalf("healthy MGR refusals = %+v", clean)
	}
	bounded := read("bounded", diagnostics.LogConfig{MaxBytes: len(healthy.Start.Text) + 1})
	if bounded.Status != diagnostics.LogTruncated || bounded.Start != healthy.Start || len(bounded.Lines) != 1 {
		t.Fatalf("bounded MGR process log = %+v", bounded.LogSource)
	}

	grace := 10 * time.Second
	if err := manager.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := awaitProcessLog(t, ctx, "restarted", read, func(log *diagnostics.ProcessLog) bool {
		return log.Status == diagnostics.LogComplete && log.ContainerStartedAt.After(healthy.ContainerStartedAt)
	})
	if !restarted.Start.Time.After(healthy.Lines[len(healthy.Lines)-1].Time) || restarted.Lines[0] != restarted.Start {
		t.Fatalf("the restarted MGR's log merged its earlier run: start %+v after %+v", restarted.Start, healthy.Lines[len(healthy.Lines)-1])
	}

	restarted = readAcrossRestarts(t, ctx, cluster, manager)
	legacy := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityManagerDenialWithMethods)
	// awaitActive waits until mgr.a is active in its latest process, whose key
	// change below then fails it. The MgrMap can still name the process before
	// a restart, and activation opens a new MON session: a key replaced before
	// it would be refused in the running process. Read the map after the
	// latest process began to activate.
	awaitActive := func() {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
			activating := slices.ContainsFunc(read("activation", diagnostics.LogConfig{}).Lines, func(line diagnostics.LogLine) bool {
				return strings.HasSuffix(line.Text, " mgr handle_mgr_map I am now activating")
			})
			status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
			if err == nil && activating && status.Available && status.ActiveName == "a" {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("mgr.a is not active again after the restarts: %+v, %v", status, err)
			}
		}
	}
	// refuseRespawn gives the MONs another key for mgr.a, whose keyring keeps
	// the old one, and fails it. The MGR executes itself again and its new
	// process is refused. running is the log of the process that is replaced.
	// It reports whether the respawn marker was logged.
	refuseRespawn := func(what string, running *diagnostics.ProcessLog) bool {
		t.Helper()
		// The respawned process is refused before it can fetch MON config. Set
		// the level that shows its start, and on older releases its denial, in
		// this manager's own copy: the running process does not read it again.
		harness.ExecCommand(t, ctx, manager, "sh", "-c", `printf '\n[mgr.a]\ndebug_monc = 10\n' >> /etc/ceph/ceph.conf`)
		data, err := cluster.Ceph(ctx, "auth", "get", "mgr.a", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var entries []struct {
			Caps map[string]string `json:"caps"`
		}
		if err := json.Unmarshal(data, &entries); err != nil || len(entries) != 1 || len(entries[0].Caps) == 0 {
			t.Fatalf("auth get mgr.a = %d entries, %v", len(entries), err)
		}
		replaced := time.Now()
		harness.CephCommand(t, ctx, cluster, "auth", "rm", "mgr.a")
		add := []string{"auth", "add", "mgr.a"}
		for service, caps := range entries[0].Caps {
			add = append(add, service, caps)
		}
		harness.CephCommand(t, ctx, cluster, add...)
		before, dropped := failFrozenManager(t, ctx, cluster, manager)
		t.Logf("%s: mgr.a failed: %s", what, managerMaps(before, dropped))
		notRespawned := func(reason string, log *diagnostics.ProcessLog) {
			t.Helper()
			reportMissingRespawn(t, ctx, cluster, what, reason, log, replaced, before, dropped)
		}
		// The last lines of the replaced process, with the respawn marker, can be
		// lost with its log thread, so the new process's own lines tell the
		// respawn.
		var bootstrap diagnostics.LogLine
		process, accepted := pollProcessLog(ctx, what, read, func(log *diagnostics.ProcessLog) bool {
			if !log.ContainerStartedAt.Equal(running.ContainerStartedAt) {
				t.Fatalf("mgr.a's container restarted before the refusal was observed: %+v, before %+v", log.LogSource, running.LogSource)
			}
			var found bool
			bootstrap, found = refusedBootstrap(log, replaced)
			if !found && !log.Running && log.Status != diagnostics.LogChanged {
				notRespawned("mgr.a stopped without a respawned process that failed to fetch the MON config", log)
			}
			return found
		})
		if !accepted {
			notRespawned("no accepted read", process)
		}
		// The collector starts the process at the marker, or says that its start
		// is missing from the lines since the replaced process's start.
		marked := process.Status == diagnostics.LogComplete
		if marked && (process.Lines[0] != process.Start || process.Start.Time.Before(replaced) || process.Start.Time.After(bootstrap.Time)) {
			t.Fatalf("%s: the process start %+v is not between the key change at %s and the new process from %s", what, process.Start, replaced, bootstrap.Time)
		}
		if !marked && (process.Start != diagnostics.LogLine{} || process.Lines[0] != running.Start || !process.Since.Equal(running.Start.Time)) {
			t.Fatalf("%s: the log without its respawn marker = %+v, start %+v, first line %+v, want the replaced process from %+v", what, process.LogSource, process.Start, process.Lines[0], running.Start)
		}
		if legacy && !managerDenialWithMethods(process, bootstrap.Time) {
			t.Fatalf("respawned mgr.a logged no explicit MonClient denial since %s", bootstrap.Time)
		}
		refused := awaitRefusals(t, what+" refusals", refusals, read, func(result *diagnostics.ManagerRefusals) bool {
			return result.Status == process.Status && result.Start == process.Start && result.Since.Equal(process.Since) && result.ContainerStartedAt.Equal(process.ContainerStartedAt) &&
				len(result.Monitors) == 1 && result.Monitors[0].Status == process.Status && result.Monitors[0].Since.Equal(result.Since) &&
				slices.ContainsFunc(result.Monitors[0].Refusals, func(r diagnostics.MonitorRefusal) bool { return !r.Line.Time.Before(bootstrap.Time) }) &&
				(legacy || slices.ContainsFunc(result.Refusals, func(line diagnostics.LogLine) bool { return !line.Time.Before(bootstrap.Time) }))
		})
		for _, refusal := range refused.Monitors[0].Refusals {
			if refusal.Reason != "unexpected key" || refusal.Line.Time.Before(refused.Since) {
				t.Fatalf("MON refusal = %+v outside the window from %s", refusal, refused.Since)
			}
		}
		for _, line := range refused.Refusals {
			if line.Time.Before(refused.Since) || !strings.HasSuffix(line.Text, "(13) Permission denied") {
				t.Fatalf("MGR refusal %+v outside the window from %s", line, refused.Since)
			}
		}
		t.Logf("%s: respawned process from %s, marker logged %t, status %s, %d MGR refusals, %d MON refusals", what, bootstrap.Time.Format(time.RFC3339Nano),
			marked, refused.Status, len(refused.Refusals), len(refused.Monitors[0].Refusals))
		return marked
	}

	awaitActive()
	control := clusteraccess.ControlContainer(t, cluster)
	harness.ExecCommand(t, ctx, control, "ceph", "auth", "export", "mgr.a", "-o", "/tmp/mgr.a.keyring")
	refuseRespawn("refused respawn", restarted)

	// The refused process exited, and its container with it. Give the MONs the
	// key of its keyring again, and replace it once more in a process that does
	// not log its respawn, so the marker is missing every time.
	harness.ExecCommand(t, ctx, control, "ceph", "auth", "import", "-i", "/tmp/mgr.a.keyring")
	if err := manager.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	awaitActive()
	silent := read("before the silent respawn", diagnostics.LogConfig{})
	if silent.Status != diagnostics.LogComplete || !silent.ContainerStartedAt.After(restarted.ContainerStartedAt) {
		t.Fatalf("mgr.a process log after its key was restored = %+v", silent.LogSource)
	}
	harness.CephCommand(t, ctx, cluster, "tell", "mgr.a", "config", "set", "debug_mgr", "0/0")
	if refuseRespawn("silent respawn", silent) {
		t.Fatal("mgr.a logged a respawn marker with debug_mgr 0")
	}
}

// readAcrossRestarts reads manager's process log back to back while it
// restarts the container, up to ten times, until one read spans a change of
// the container's run and reports LogChanged. Every read reports a status
// that matches what it covered: a read inside one run is complete, or has no
// start yet right after the container started. It returns a complete read
// after the last restart.
func readAcrossRestarts(t *testing.T, ctx context.Context, cluster *ceph.Container, manager *ceph.ManagerContainer) *diagnostics.ProcessLog {
	t.Helper()
	statuses := map[diagnostics.LogStatus]int{}
	for cycle := 1; ; cycle++ {
		done := make(chan struct{})
		reads := make(chan []*diagnostics.ProcessLog, 1)
		go func() {
			var logs []*diagnostics.ProcessLog
			defer func() { reads <- logs }()
			for {
				select {
				case <-done:
					return
				default:
				}
				log, err := diagnostics.CollectProcessLog(ctx, cluster, manager, diagnostics.LogConfig{})
				if err != nil {
					t.Errorf("read during the restart: %v", err)
					return
				}
				logs = append(logs, log)
			}
		}()
		grace := 10 * time.Second
		stopErr := manager.Stop(ctx, &grace)
		startErr := manager.Start(ctx)
		close(done)
		logs := <-reads
		if stopErr != nil || startErr != nil || t.Failed() {
			t.Fatalf("restart %d: stop %v, start %v", cycle, stopErr, startErr)
		}
		changed := 0
		for _, log := range logs {
			statuses[log.Status]++
			switch log.Status {
			case diagnostics.LogChanged:
				changed++
			case diagnostics.LogComplete:
				if log.Start.Time.Before(log.ContainerStartedAt) || log.Lines[0] != log.Start {
					t.Fatalf("restart %d: a complete read outside its run: %+v start %+v", cycle, log.LogSource, log.Start)
				}
			case diagnostics.LogStartNotFound:
				// Only a container that has just started has not logged it yet.
				if !log.Running {
					t.Fatalf("restart %d: a stopped run without a process start: %+v", cycle, log.LogSource)
				}
			default:
				t.Fatalf("restart %d: read status %s: %+v", cycle, log.Status, log.LogSource)
			}
		}
		t.Logf("restart %d: %d reads, %d changed", cycle, len(logs), changed)
		if changed > 0 {
			break
		}
		if cycle == 10 {
			t.Fatalf("no read of %d restarts reported a changed run: %v", cycle, statuses)
		}
	}
	var after *diagnostics.ProcessLog
	deadline := time.Now().Add(time.Minute)
	for {
		log, err := diagnostics.CollectProcessLog(ctx, cluster, manager, diagnostics.LogConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if log.Status == diagnostics.LogComplete && log.Running {
			after = log
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no complete read after the restarts: %+v", log.LogSource)
		}
		time.Sleep(time.Second)
	}
	t.Logf("reads across restarts: %v", statuses)
	return after
}

// awaitRefusals reads until accept takes a read or two minutes pass, and
// logs the MGR's process log when none does.
func awaitRefusals(t *testing.T, what string, read func(string) *diagnostics.ManagerRefusals, processLog func(string, diagnostics.LogConfig) *diagnostics.ProcessLog, accept func(*diagnostics.ManagerRefusals) bool) *diagnostics.ManagerRefusals {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		result := read(what)
		if accept(result) {
			return result
		}
		if time.Now().After(deadline) {
			for _, line := range processLog(what+" process log", diagnostics.LogConfig{}).Lines {
				t.Log(line.Time.Format(time.RFC3339Nano), line.Text)
			}
			t.Fatalf("%s: no accepted read", what)
		}
		time.Sleep(2 * time.Second)
	}
}

// failFrozenManager fails mgr.a once while its process is frozen and resumes
// it after the MgrMap dropped its GID. Before Quincy 17.2.7 the MONs commit
// mgr fail with a delay, and a beacon of the running process that arrives
// first registers it again under the same GID: the process then never learns
// that it was failed and does not respawn. It returns the MgrMap read before
// the failure and the first one after it.
func failFrozenManager(t *testing.T, ctx context.Context, cluster *ceph.Container, manager *ceph.ManagerContainer) (before, dropped ceph.ManagerStatus) {
	t.Helper()
	observer := harness.ObserveCluster(cluster)
	before, err := observer.ManagerStatus(ctx)
	if err != nil || before.ActiveName != "a" || before.ActiveGID == 0 {
		t.Fatalf("manager status before the failure = %+v, %v", before, err)
	}
	pause, err := fault.Pause(ctx, cluster, manager)
	if err != nil {
		t.Fatal(err)
	}
	harness.CephCommand(t, ctx, cluster, "mgr", "fail", "a")
	dropped, err = observer.ManagerStatus(ctx)
	if resumeErr := pause.Resume(ctx); err != nil || resumeErr != nil {
		t.Fatalf("manager status after the failure: %v, resume: %v", err, resumeErr)
	}
	if dropped.Epoch <= before.Epoch || dropped.ActiveGID == before.ActiveGID {
		t.Fatalf("mgr fail did not drop the frozen mgr.a: %s", managerMaps(before, dropped))
	}
	return before, dropped
}

func managerMaps(maps ...ceph.ManagerStatus) string {
	var text []string
	for _, m := range maps {
		text = append(text, fmt.Sprintf("e%d active %q GID %d available %t", m.Epoch, m.ActiveName, m.ActiveGID, m.Available))
	}
	return strings.Join(text, ", then ")
}

// missingRespawn says what log and the MgrMap show about a respawn of the
// process with failed's GID whose refused bootstrap was not found in log.
func missingRespawn(log *diagnostics.ProcessLog, since time.Time, failed, last ceph.ManagerStatus) string {
	started := slices.ContainsFunc(log.Lines, func(line diagnostics.LogLine) bool {
		return !line.Time.Before(since) && (strings.HasSuffix(line.Text, " monclient: get_monmap_and_config") ||
			line.Text == "failed to fetch mon config (--no-mon-config to skip)" || strings.Contains(line.Text, ", process ceph-mgr, pid "))
	})
	switch {
	case started:
		return "a new process started, but its refused bootstrap is incomplete or was not recognized"
	case last.ActiveGID == failed.ActiveGID:
		return "the process did not respawn: its GID is still active"
	case last.ActiveGID != 0:
		return "another GID is active, but the log shows no new process"
	default:
		return "the GID left the MgrMap, but neither the map nor the log shows a new process"
	}
}

// reportMissingRespawn fails the test with the MgrMaps around the failure and
// the last lines since then of the MGR's log and of the MON's about mgr.a,
// without the periodic pgmap reports. The collector redacts them.
func reportMissingRespawn(t *testing.T, ctx context.Context, cluster *ceph.Container, what, reason string, log *diagnostics.ProcessLog, since time.Time, before, dropped ceph.ManagerStatus) {
	t.Helper()
	const limit = 40
	show := func(source string, lines []diagnostics.LogLine, keep func(string) bool) {
		t.Helper()
		lines = slices.DeleteFunc(slices.Clone(lines), func(line diagnostics.LogLine) bool {
			return line.Time.Before(since) || strings.Contains(line.Text, ": pgmap v") || !keep(line.Text)
		})
		t.Logf("%s: %d lines of %s since %s, the last %d:", what, len(lines), source, since.Format(time.RFC3339Nano), min(len(lines), limit))
		for _, line := range lines[max(0, len(lines)-limit):] {
			t.Logf("%s: %s %.500s", source, line.Time.Format(time.RFC3339Nano), line.Text)
		}
	}
	show("mgr.a", log.Lines, func(string) bool { return true })
	monitor, err := diagnostics.CollectProcessLog(ctx, cluster, harness.MonitorHandle(t, ctx, cluster, "a"), diagnostics.LogConfig{})
	if err != nil {
		t.Logf("%s: MON log: %v", what, err)
	} else {
		show("mon.a", monitor.Lines, func(text string) bool { return strings.Contains(text, "mgr") })
	}
	last, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
	if err != nil {
		t.Fatalf("%s: %s; manager status: %v; %s", what, reason, err, managerMaps(before, dropped))
	}
	t.Fatalf("%s: %s: %s; %s", what, reason, missingRespawn(log, since, before, last), managerMaps(before, dropped, last))
}

// awaitProcessLog reads until accept takes a read or a minute passes.
func awaitProcessLog(t *testing.T, ctx context.Context, what string, read func(string, diagnostics.LogConfig) *diagnostics.ProcessLog, accept func(*diagnostics.ProcessLog) bool) *diagnostics.ProcessLog {
	t.Helper()
	log, accepted := pollProcessLog(ctx, what, read, accept)
	if !accepted {
		t.Fatalf("%s: no accepted read", what)
	}
	return log
}

// pollProcessLog is awaitProcessLog for a caller that reports the last read
// when none was accepted.
func pollProcessLog(ctx context.Context, what string, read func(string, diagnostics.LogConfig) *diagnostics.ProcessLog, accept func(*diagnostics.ProcessLog) bool) (*diagnostics.ProcessLog, bool) {
	deadline := time.Now().Add(time.Minute)
	for {
		log := read(what, diagnostics.LogConfig{})
		if accept(log) {
			return log, true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return log, false
		}
		time.Sleep(time.Second)
	}
}

// untruncated reports whether log holds every line since its Since. A
// respawned process whose start was lost still has all of its own lines there.
func untruncated(log *diagnostics.ProcessLog) bool {
	return log.Status == diagnostics.LogComplete || log.Status == diagnostics.LogStartNotFound
}

// refusedBootstrap returns the first line of a process that started after
// since and exited because it could not fetch the MON config. Only a starting
// daemon reports that failure, on stderr after it flushed its log. With
// debug_monc at 10 its first line is the request for the config.
func refusedBootstrap(log *diagnostics.ProcessLog, since time.Time) (diagnostics.LogLine, bool) {
	if !untruncated(log) {
		return diagnostics.LogLine{}, false
	}
	failed := false
	for _, line := range slices.Backward(log.Lines) {
		if line.Time.Before(since) {
			break
		}
		failed = failed || line.Text == "failed to fetch mon config (--no-mon-config to skip)"
		if failed && strings.HasSuffix(line.Text, " monclient: get_monmap_and_config") {
			return line, true
		}
	}
	return diagnostics.LogLine{}, false
}

// A list of allowed methods alone does not say why authentication failed.
func managerDenialWithMethods(log *diagnostics.ProcessLog, since time.Time) bool {
	return untruncated(log) && slices.ContainsFunc(log.Lines, func(line diagnostics.LogLine) bool {
		return !line.Time.Before(log.Start.Time) && !line.Time.Before(since) &&
			strings.HasSuffix(line.Text, " monclient(hunting): handle_auth_bad_method old_auth_method 2 result (13) Permission denied allowed_methods [2]")
	})
}

// testManagerReclaimRefusal freezes the MGR for longer than the MONs keep
// the rotating secret of its last auth ticket, under a short
// auth_mon_ticket_ttl and a long mon_mgr_beacon_grace, and resumes it. The MGR's MonClient then renews with
// that ticket and reclaims its global ID; the MON refuses the reclaim and
// names the global ID, the MGR's GID in the MgrMap read before the freeze.
func testManagerReclaimRefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	const ttl = 10 * time.Second
	image, opts := harness.IntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithMonitorCount(2)),
		ceph.WithAuthConfig(ceph.AuthConfig{MonTicketTTL: ttl}))...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	manager := harness.ManagerHandle(t, ctx, cluster, "a")
	// Quincy and Reef subtract the grace from an unsigned monotonic
	// clock. On a young host the cutoff can wrap and evict a live MGR.
	// Wait on the daemon host before setting twice the freeze duration.
	const graceSeconds = "120"
	harness.ExecCommand(t, ctx, clusteraccess.ControlContainer(t, cluster), "python3", "-c",
		"import sys,time; time.sleep(max(0, int(sys.argv[1])+1-time.monotonic()))", graceSeconds)
	harness.CephCommand(t, ctx, cluster, "config", "set", "mon", "mon_mgr_beacon_grace", graceSeconds)
	version, err := manager.Version(ctx)
	if err != nil {
		t.Fatal(err)
	}
	legacy := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityManagerDenialWithMethods)
	if legacy {
		harness.CephCommand(t, ctx, cluster, "config", "set", "mgr", "debug_monc", "10")
	}
	status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
	if err != nil || !status.Available || status.ActiveName != "a" || status.ActiveGID == 0 {
		t.Fatalf("manager status = %+v, %v", status, err)
	}
	frozenProcess, err := diagnostics.CollectProcessLog(ctx, cluster, manager, diagnostics.LogConfig{})
	if err != nil || frozenProcess.Status != diagnostics.LogComplete {
		t.Fatalf("process log before the freeze = %+v, %v", frozenProcess, err)
	}
	pause, err := fault.Pause(ctx, cluster, manager)
	if err != nil {
		t.Fatal(err)
	}
	frozen := time.Now()
	select {
	case <-time.After(6 * ttl):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	read := func(what string) *diagnostics.ManagerRefusals {
		t.Helper()
		result, err := diagnostics.CollectManagerRefusals(ctx, cluster, manager, diagnostics.LogConfig{})
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		data, _ := json.Marshal(result)
		t.Logf("%s: %s", what, data)
		return result
	}
	processLog := func(what string, config diagnostics.LogConfig) *diagnostics.ProcessLog {
		t.Helper()
		log, err := diagnostics.CollectProcessLog(ctx, cluster, manager, config)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return log
	}
	reclaim := func(r diagnostics.MonitorRefusal) bool { return r.GlobalID != 0 && !r.Line.Time.Before(frozen) }
	refused := awaitRefusals(t, "reclaim", read, processLog, func(result *diagnostics.ManagerRefusals) bool {
		if result.Start != frozenProcess.Start || !result.ContainerStartedAt.Equal(frozenProcess.ContainerStartedAt) {
			t.Fatalf("mgr.a process changed before observing refusal of GID %d: %v -> %v", status.ActiveGID, frozenProcess.Start, result.Start)
		}
		if result.Status != diagnostics.LogComplete || len(result.Monitors) != 2 {
			return false
		}
		found := false
		for _, monitor := range result.Monitors {
			if monitor.Status != diagnostics.LogComplete {
				return false
			}
			found = found || slices.ContainsFunc(monitor.Refusals, func(r diagnostics.MonitorRefusal) bool {
				return reclaim(r) && r.GlobalID == status.ActiveGID
			})
		}
		return found
	})
	// Every MonClient of the process reclaims its own global ID: the beacon's
	// is the MgrMap GID, the module clients' are others.
	var ids []string
	for _, monitor := range refused.Monitors {
		for _, refusal := range monitor.Refusals {
			if !reclaim(refusal) {
				continue
			}
			if refusal.Line.Time.Before(refused.Start.Time) || !slices.Contains([]string{"without presenting ticket", "using bad ticket", "using mismatching ticket"}, refusal.Reason) {
				t.Fatalf("mon.%s reclaim refusal %+v outside mgr.a's process from %+v", monitor.Name, refusal, refused.Start)
			}
			ids = append(ids, fmt.Sprintf("mon.%s %s %d", monitor.Name, refusal.Reason, refusal.GlobalID))
		}
	}
	if legacy {
		// The public collector matches lines ending in Permission denied.
		// Quincy, Reef, Squid through 19.2.5 and Tentacle through 20.2.3
		// append the allowed methods to the explicit denial at level 10.
		awaitProcessLog(t, ctx, "frozen mgr.a MonClient denial", processLog, func(log *diagnostics.ProcessLog) bool {
			if log.Start != frozenProcess.Start || !log.ContainerStartedAt.Equal(frozenProcess.ContainerStartedAt) {
				t.Fatal("mgr.a process changed before its MonClient denial was observed")
			}
			return managerDenialWithMethods(log, frozen)
		})
	} else {
		// The collector reads the MGR before the MONs. Its first matching
		// MON snapshot can therefore predate the MGR line on the client side.
		missing := fmt.Sprintf("mgr.a %s logged no MonClient refusal after the freeze", version)
		readManager := func(string) *diagnostics.ManagerRefusals { return read("MGR reclaim") }
		awaitRefusals(t, missing, readManager, processLog, func(result *diagnostics.ManagerRefusals) bool {
			if result.Start != frozenProcess.Start || !result.ContainerStartedAt.Equal(frozenProcess.ContainerStartedAt) {
				t.Fatal("mgr.a process changed before its MonClient denial was observed")
			}
			return result.Status == diagnostics.LogComplete && slices.ContainsFunc(result.Refusals, func(l diagnostics.LogLine) bool { return !l.Time.Before(frozen) })
		})
	}
	t.Logf("native reclaim refusal: mgr.a %s GID %d, process from %s; MON refusals %s", version, status.ActiveGID, refused.Start.Time.Format(time.RFC3339Nano), strings.Join(ids, ", "))

	// A denied beacon can leave the old process running without a session.
	// Recover explicitly and require a read served by a new registration.
	grace := 5 * time.Second
	if err := manager.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.Ceph(ctx, "mgr", "fail", "a"); err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	recovered, err := harness.Observe(ctx, time.Minute, 5*time.Second, time.Second, func(probe context.Context) (ceph.ManagerStatus, bool, error) {
		current, err := harness.ObserveCluster(cluster).ManagerStatus(probe)
		return current, current.Available && current.ActiveName == "a" && current.ActiveGID != 0 && current.ActiveGID != status.ActiveGID, err
	})
	if err != nil {
		t.Fatalf("manager registration after restart: %+v, %v", recovered.Value, err)
	}
	data, err := cluster.Ceph(ctx, "balancer", "status", "--format", "json")
	var result struct{ Mode string }
	if err != nil || json.Unmarshal(data, &result) != nil || result.Mode == "" {
		t.Fatalf("balancer read after restart: %s, %v", data, err)
	}
	fresh := read("after restart")
	if fresh.Status != diagnostics.LogComplete || !fresh.Running || !fresh.ContainerStartedAt.After(frozenProcess.ContainerStartedAt) ||
		!fresh.Start.Time.After(frozen) || len(fresh.Refusals) != 0 || len(fresh.Monitors) != 2 {
		t.Fatalf("expected a clean manager process after restart: %+v", fresh.LogSource)
	}
	for _, monitor := range fresh.Monitors {
		if monitor.Status != diagnostics.LogComplete || !monitor.Since.Equal(fresh.Start.Time) || len(monitor.Refusals) != 0 {
			t.Fatalf("unexpected refusal window after restart: %+v", monitor)
		}
	}
	t.Logf("mgr.a GID %d served balancer status after restart: %s", recovered.Value.ActiveGID, result.Mode)
}
