package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// testDaemonAdminSocket reads each daemon's own view through its admin socket
// and checks it against the cluster maps and the daemon's lifecycle.
func testDaemonAdminSocket(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, append([]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1))}, opts...)...)

	checkDaemonCounters(t, ctx, cluster)
	for _, daemon := range []string{"mon.a", "mgr.a", "osd.0"} {
		out, err := harness.AdminSocket(ctx, cluster, daemon, "version")
		var version struct {
			Version string `json:"version"`
		}
		if err != nil || json.Unmarshal(out, &version) != nil || !strings.HasPrefix(version.Version, harness.StaticFacts(cluster).CephVersion) {
			t.Fatalf("%s admin socket version %q, err=%v, cluster release %s", daemon, out, err, harness.StaticFacts(cluster).CephVersion)
		}
	}
	out, err := harness.MonitorHandle(t, ctx, cluster, "a").AdminSocket(ctx, "mon_status")
	var monStatus struct {
		Name  string `json:"name"`
		State string `json:"state"`
	}
	if err != nil || json.Unmarshal(out, &monStatus) != nil || monStatus.Name != "a" || monStatus.State != "leader" {
		t.Fatalf("MON a admin socket status %q, err=%v", out, err)
	}

	// A new pool advances the OSDMap; the OSD's own status reports when it has
	// applied that epoch, which the cluster maps alone cannot show.
	before := adminSocketOSDMapEpoch(t, ctx, cluster)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "tc-admin-socket"}); err != nil {
		t.Fatal(err)
	}
	after := adminSocketOSDMapEpoch(t, ctx, cluster)
	if after <= before {
		t.Fatalf("pool creation did not advance the OSDMap: %d -> %d", before, after)
	}
	applied := waitAdminSocketOSDEpoch(t, ctx, cluster, after)
	t.Logf("osd.0 applied OSDMap epoch %d (cluster epoch %d, before pool %d)", applied, after, before)

	// A frozen OSD never replies: the kernel queues the connection and the
	// process does not accept it. Canceling the call must also end its CLI
	// process group in the control container, so repeated canceled calls do
	// not accumulate, and must leave other calls running. A cancel at any
	// point of startup, including before the CLI is visible, must not let a
	// CLI start afterwards.
	//
	// Every CLI that connected keeps its place in the socket's listen queue
	// after it is killed, until the OSD runs again. The daemon listens with a
	// backlog of 5, which Linux admits one beyond: on Tentacle and Umbrella
	// the seventh connect fails with EAGAIN, and that CLI exits
	// before it is canceled. Each group of calls therefore starts on a
	// freshly frozen OSD, whose resume between groups drains the queue, and
	// makes at most two connections.
	osd := clusteraccess.OSDs(t, cluster)[0]
	frozen := freezeAdminSocketOSD(t, ctx, cluster, osd, after)
	for attempt := 1; attempt <= 3; attempt++ {
		frozen.refreeze(t, ctx)
		call := startAdminSocketCall(t, ctx, cluster)
		call.cancelAndCheck(t, ctx, cluster, "attempt "+strconv.Itoa(attempt))
		waitNoAdminSocketProcess(t, ctx, cluster)
	}
	frozen.refreeze(t, ctx)
	first := startAdminSocketCall(t, ctx, cluster)
	second := startAdminSocketCall(t, ctx, cluster, first.cli)
	first.cancelAndCheck(t, ctx, cluster, "first of two")
	if !adminSocketProcessRunning(t, ctx, cluster, second.cli) {
		t.Fatalf("canceling one call stopped the CLI %d of another", second.cli.PID)
	}
	second.cancelAndCheck(t, ctx, cluster, "second of two")
	waitNoAdminSocketProcess(t, ctx, cluster)
	for _, delay := range []time.Duration{0, time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond,
		50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond} {
		frozen.refreeze(t, ctx)
		cancelAdminSocketCallAfter(t, ctx, cluster, delay)
	}
	frozen.resume(t, ctx)

	// The socket belongs to the running process: a stopped OSD has none, and
	// the restarted process answers again.
	stop := 10 * time.Second
	if err := osd.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	if _, err := osdHandle(t, ctx, cluster, 0).AdminSocket(ctx, "status"); err == nil {
		t.Fatal("a stopped OSD answered its admin socket")
	}
	if err := osd.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitAdminSocketOSDEpoch(t, ctx, cluster, after)

	// A daemon that the cluster does not own has no handle, so its socket
	// cannot be named; the stale-handle refusals are unit-tested.
	t.Log("MON, MGR and OSD admin sockets: versions match the cluster release, MON a is leader, osd.0 applied the new OSDMap epoch before and after a restart, canceled calls to a frozen osd.0 left no process behind")
}

func adminSocketOSDMapEpoch(t *testing.T, ctx context.Context, cluster *ceph.Container) int {
	t.Helper()
	out, err := cluster.Ceph(ctx, "osd", "dump", "--format", "json")
	var dump struct {
		Epoch int `json:"epoch"`
	}
	if err != nil || json.Unmarshal(out, &dump) != nil || dump.Epoch <= 0 {
		t.Fatalf("osd dump: %q, %v", out, err)
	}
	return dump.Epoch
}

// waitAdminSocketOSDEpoch waits until osd.0 reports an applied OSDMap epoch
// of at least want. A starting OSD may answer before it registers "status".
func waitAdminSocketOSDEpoch(t *testing.T, ctx context.Context, cluster *ceph.Container, want int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var last string
	for {
		out, err := osdHandle(t, ctx, cluster, 0).AdminSocket(ctx, "status")
		var status struct {
			State     string      `json:"state"`
			NewestMap json.Number `json:"newest_map"`
		}
		if err == nil && json.Unmarshal(out, &status) == nil {
			// OSD::status prints epochs as numbers on Reef and strings on newer releases.
			if newest, convErr := strconv.Atoi(status.NewestMap.String()); convErr == nil && newest >= want && status.State == "active" {
				return newest
			}
		}
		last = string(out)
		if err != nil {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("osd.0 did not report OSDMap epoch %d: last %s", want, last)
		case <-time.After(time.Second):
		}
	}
}

// frozenAdminSocketOSD is osd.0 paused for canceled admin socket calls.
type frozenAdminSocketOSD struct {
	cluster *ceph.Container
	osd     testcontainers.Container
	epoch   int
	pause   *fault.PauseLease
}

func freezeAdminSocketOSD(t *testing.T, ctx context.Context, cluster *ceph.Container, osd testcontainers.Container, epoch int) *frozenAdminSocketOSD {
	t.Helper()
	frozen := &frozenAdminSocketOSD{cluster: cluster, osd: osd, epoch: epoch}
	t.Cleanup(func() {
		if frozen.pause != nil {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := frozen.pause.Resume(cleanup); err != nil {
				t.Errorf("resume osd.0: %v", err)
			}
		}
	})
	return frozen
}

// refreeze resumes the OSD if it is paused, waits until it answers again,
// which also drains the connections that canceled calls left in its listen
// queue, and pauses it. Pause can return its lease with an error once Docker
// has accepted the pause, so the lease is kept before the error is handled
// and the registered cleanup resumes it with its own budget.
func (f *frozenAdminSocketOSD) refreeze(t *testing.T, ctx context.Context) {
	t.Helper()
	f.resume(t, ctx)
	pause, err := fault.Pause(ctx, f.cluster, f.osd)
	f.pause = pause
	if err != nil {
		t.Fatal(err)
	}
}

// resume resumes a paused OSD and waits until it answers. A failed resume
// keeps the lease for the registered cleanup.
func (f *frozenAdminSocketOSD) resume(t *testing.T, ctx context.Context) {
	t.Helper()
	if f.pause == nil {
		return
	}
	if err := f.pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	f.pause = nil
	waitAdminSocketOSDEpoch(t, ctx, f.cluster, f.epoch)
}

// adminSocketOSDPath is the socket that osd.0's admin socket calls name.
const adminSocketOSDPath = "/var/run/ceph/ceph-osd.0.asok"

// adminSocketCall is one AdminSocket call to the frozen osd.0, which runs
// until it is canceled.
type adminSocketCall struct {
	cancel context.CancelFunc
	done   chan error
	cli    adminSocketProcess
}

// startAdminSocketCall starts a call and waits until its CLI, one that is not
// among running, appears in the control container. The CLI leads its own
// process group; its supervisor runs python3 -c.
func startAdminSocketCall(t *testing.T, ctx context.Context, cluster *ceph.Container, running ...adminSocketProcess) *adminSocketCall {
	t.Helper()
	callCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	call := &adminSocketCall{cancel: cancel, done: make(chan error, 1)}
	// Resolve the handle in the test goroutine, before the call can be canceled.
	osd := osdHandle(t, ctx, cluster, 0)
	go func() {
		_, err := osd.AdminSocket(callCtx, "status")
		call.done <- err
	}()
	waitCtx, cancelWait := context.WithTimeout(ctx, time.Minute)
	defer cancelWait()
	for {
		for _, process := range adminSocketProcesses(t, ctx, cluster, 0).Matches {
			known := slices.ContainsFunc(running, func(other adminSocketProcess) bool { return other.PID == process.PID })
			if process.PID == process.PGID && (len(process.Argv) < 2 || process.Argv[1] != "-c") && !known {
				call.cli = process
				return call
			}
		}
		select {
		case err := <-call.done:
			t.Fatalf("a call to a frozen OSD returned before cancellation: %v", err)
		case <-waitCtx.Done():
			t.Fatal("the admin socket CLI did not start")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// cancelAndCheck cancels the call and checks that it returns context.Canceled
// with its CLI's process group already gone: the call returns only after the
// CLI's supervisor has killed and reaped it.
func (call *adminSocketCall) cancelAndCheck(t *testing.T, ctx context.Context, cluster *ceph.Container, name string) {
	t.Helper()
	call.cancel()
	checkAdminSocketCanceled(t, name, call.done)
	if left := adminSocketProcesses(t, ctx, cluster, call.cli.PGID); len(left.Group) != 0 {
		t.Fatalf("%s: canceled CLI group %d remains after the call returned: %+v", name, call.cli.PGID, left)
	}
	t.Logf("%s: canceled CLI pid %d and its process group were gone when the call returned", name, call.cli.PID)
}

func checkAdminSocketCanceled(t *testing.T, name string, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "cancel admin socket command") {
			t.Fatalf("%s: canceled call returned %v", name, err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("%s: canceled call did not return", name)
	}
}

// cancelAdminSocketCallAfter cancels a call delay after it started, possibly
// before its exec or CLI started, and then watches the control container for
// two seconds: no CLI may run once the call has returned, including one from
// an exec that Docker starts late.
func cancelAdminSocketCallAfter(t *testing.T, ctx context.Context, cluster *ceph.Container, delay time.Duration) {
	t.Helper()
	name := "cancel after " + delay.String()
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Resolve the handle with the parent context: callCtx may be canceled
	// before the goroutine runs, and a fatal helper must not run in it.
	osd := osdHandle(t, ctx, cluster, 0)
	done := make(chan error, 1)
	go func() {
		_, err := osd.AdminSocket(callCtx, "status")
		done <- err
	}()
	time.Sleep(delay)
	cancel()
	checkAdminSocketCanceled(t, name, done)
	for watch := time.Now().Add(2 * time.Second); time.Now().Before(watch); time.Sleep(100 * time.Millisecond) {
		for _, process := range adminSocketProcesses(t, ctx, cluster, 0).Matches {
			if len(process.Argv) < 2 || process.Argv[1] != "-c" {
				t.Fatalf("%s: a CLI runs after the call returned: %+v", name, process)
			}
		}
	}
	waitNoAdminSocketProcess(t, ctx, cluster)
}

func adminSocketProcessRunning(t *testing.T, ctx context.Context, cluster *ceph.Container, process adminSocketProcess) bool {
	t.Helper()
	return slices.ContainsFunc(adminSocketProcesses(t, ctx, cluster, 0).Matches, func(other adminSocketProcess) bool { return other.PID == process.PID })
}

// waitNoAdminSocketProcess waits briefly for supervisors that have already
// acknowledged a cancellation to exit, and fails if any process still names
// the socket.
func waitNoAdminSocketProcess(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		left := adminSocketProcesses(t, ctx, cluster, 0)
		if len(left.Matches) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("processes for the socket remain: %+v", left.Matches)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type adminSocketProcess struct {
	PID  int      `json:"pid"`
	PGID int      `json:"pgid"`
	Argv []string `json:"argv"`
}

type adminSocketProcessScan struct {
	// Matches are live processes whose command line names the socket.
	Matches []adminSocketProcess `json:"matches"`
	// Group lists every process, zombies included, in the requested group.
	Group []int `json:"group"`
}

const adminSocketProcessScript = `import json,os,sys
path=sys.argv[1].encode(); group=int(sys.argv[2]); found={"matches":[],"group":[]}
for name in os.listdir("/proc"):
 if not name.isdigit() or int(name)==os.getpid(): continue
 pid=int(name)
 try:
  with open("/proc/"+name+"/cmdline","rb") as f: argv=f.read().split(b"\0")
  pgid=os.getpgid(pid)
 except OSError: continue
 if group and pgid==group: found["group"].append(pid)
 if path in argv: found["matches"].append({"pid":pid,"pgid":pgid,"argv":[a.decode(errors="replace") for a in argv if a]})
print(json.dumps(found))
`

// adminSocketProcesses lists the control container's processes that name
// osd.0's socket and, when group is not zero, the members of that group.
func adminSocketProcesses(t *testing.T, ctx context.Context, cluster *ceph.Container, group int) adminSocketProcessScan {
	t.Helper()
	code, reader, err := clusteraccess.ControlContainer(t, cluster).Exec(ctx, []string{"python3", "-c", adminSocketProcessScript, adminSocketOSDPath, strconv.Itoa(group)}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(reader)
	var scan adminSocketProcessScan
	if err != nil || code != 0 || json.Unmarshal(out, &scan) != nil {
		t.Fatalf("scan control processes: exit %d, %q, %v", code, out, err)
	}
	return scan
}

func checkDaemonCounters(t *testing.T, ctx context.Context, c *ceph.Container) {
	t.Helper()
	osd := osdHandle(t, ctx, c, 0)
	for name, read := range map[string]func(context.Context, string) (ceph.CounterSnapshot, error){
		"mon.a": harness.MonitorHandle(t, ctx, c, "a").Counters,
		"mgr.a": harness.ManagerHandle(t, ctx, c, "a").Counters,
		"osd.0": osd.Counters,
	} {
		sample, err := read(ctx, "cct")
		if err != nil || sample.Daemon != name || sample.Group != "cct" || sample.ContainerID == "" || sample.StartedAt == "" || len(sample.Rows) != 1 || sample.Rows[0].Labels == nil || len(sample.Rows[0].Labels) != 0 {
			t.Fatalf("%s counters: %v %+v", name, err, sample)
		}
		raw, err := harness.AdminSocket(ctx, c, name, "perf", "dump", "cct")
		var native map[string]map[string]uint64
		if err != nil || json.Unmarshal(raw, &native) != nil || len(native["cct"]) == 0 || len(native["cct"]) != len(sample.Rows[0].Values) {
			t.Fatalf("%s perf: %v %.200s", name, err, raw)
		}
		for field := range native["cct"] {
			value := sample.Rows[0].Values[field]
			if value.Integer == nil || value.Schema.Type == nil || *value.Schema.Type != 2 {
				t.Fatalf("%s missing cct.%s", name, field)
			}
		}
		t.Logf("%s cct worker gauges match native fields", name)
	}
	for _, op := range []string{"schema", "dump"} {
		raw, err := harness.AdminSocket(ctx, c, "mon.a", "perf", "histogram", op)
		var groups map[string]map[string]json.RawMessage
		if err != nil || json.Unmarshal(raw, &groups) != nil || groups == nil || len(groups["mon"]) != 0 {
			t.Fatalf("unexpected MON histogram %s: %v %.200s", op, err, raw)
		}
	}
	hist, err := osd.Histograms(ctx, "osd")
	if err != nil || len(hist.Rows) != 1 {
		t.Fatalf("OSD histograms: %v", err)
	}
	raw, err := osd.AdminSocket(ctx, "perf", "histogram", "dump")
	// The native wire keys, decoded independently of the fixture's types.
	var native map[string]map[string]struct {
		Axes []struct {
			Name      string `json:"name"`
			Min       int64  `json:"min"`
			QuantSize int64  `json:"quant_size"`
			Buckets   int    `json:"buckets"`
			Scale     string `json:"scale_type"`
		} `json:"axes"`
		Values [][]uint64 `json:"values"`
	}
	if err != nil || json.Unmarshal(raw, &native) != nil || len(native["osd"]) == 0 {
		t.Fatalf("native histogram: %v %.200s", err, raw)
	}
	for field, want := range native["osd"] {
		got := hist.Rows[0].Values[field].Histogram
		var axes []ceph.CounterAxis
		for _, a := range want.Axes {
			axes = append(axes, ceph.CounterAxis{Name: a.Name, Min: a.Min, QuantSize: a.QuantSize, Buckets: a.Buckets, Scale: a.Scale})
		}
		if got == nil || !slices.Equal(got.Axes, axes) || len(got.Values) != len(want.Values) {
			t.Fatalf("histogram axes differ for %s: fixture %+v, native %+v", field, got, axes)
		}
		for i, row := range got.Values {
			if len(row) != len(want.Values[i]) {
				t.Fatalf("histogram width differs for %s", field)
			}
			for j, count := range row {
				if count > want.Values[i][j] {
					t.Fatalf("histogram %s decreased at %d,%d", field, i, j)
				}
			}
		}
	}
	t.Logf("osd.0 verified %d native histograms", len(native["osd"]))
}
