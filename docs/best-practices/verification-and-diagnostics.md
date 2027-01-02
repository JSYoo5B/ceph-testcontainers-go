# Verification and diagnostics

After the SUT ran, a test checks that the collaborator holds the expected
state. The fixture splits this work into separate pieces:

| Need | Package |
| --- | --- |
| Read cluster state and wait for it to settle | `ceph.Observe(cluster)` |
| Judge an observation that the test already captured, with mismatch explanations | `ceph/expect` (and `rbd/expect`, `cephfs/expect`, `rgw/expect`) |
| End the cluster on one ordered path: post-test checks, log and crash verification, failure archive, cleanups, `Terminate` | `ceph/finalize` |
| Collect read-only reports, crash metadata and redacted output by hand | `ceph/diagnostics` |
| Record packets at one endpoint and check the reported sample | `capture`, `capture/expect` |

None of them is needed to run a cluster.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs:

```go
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `observer`, `final`).

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
For the verification example, set `clientImage` to the client role image or reuse the aggregate image.
Use a package-level constant when a helper also starts containers.

## Fail the test on unexpected daemon events and keep an archive

Goal: a test whose client calls all succeeded still fails when a daemon
crashed or logged an unexpected error, and a failed test leaves evidence
behind.

Register `finalize.TerminateOnCleanup` right after `ceph.Run`, instead of
another cleanup that terminates the cluster. A partially started cluster that
`Run` returned with an error is still finalized. The registered cleanup runs,
in this order: the checks in registration order, the settlement of registered
captures, the failure archive (only when the test has failed by then), the
cleanups in reverse registration order, then `Terminate`. Every phase uses a
fresh context bounded by its own timeout in `finalize.Config`, because the
test's context has ended.

```go
func TestWithVerification(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, err := ceph.Run(ctx, cephImage,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(
			ceph.PoolConfig{Name: "app-data", Application: "rados"})),
	)
	final, finalErr := finalize.TerminateOnCleanup(t, cluster, finalize.Config{Archive: true})
	if err != nil { // a partially started cluster is still finalized
		t.Fatal(err)
	}
	if finalErr != nil {
		t.Fatal(finalErr)
	}

	// The window starts here. Expected events are listed; anything else
	// fails the test after it ran.
	if _, err := final.Verify(ctx, finalize.VerificationConfig{
		// Require evidence that the MON reported the flag.
		Logs: []finalize.LogExpectation{{
			Name:     "planned noout",
			Daemon:   "mon.a",
			Event:    finalize.LogClusterWarning,
			Pattern:  `\(OSDMAP_FLAGS\)`,
			Required: true, MinCount: 1,
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Caller-owned containers the archive should still see are removed
	// through the finalization, after the archive is written.
	client, err := testcontainers.Run(ctx, clientImage,
		cluster.WithClient(), ceph.WithIdleEntrypoint())
	final.Cleanup("client", func(ctx context.Context) error {
		if client == nil {
			return nil
		}
		return client.Terminate(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Extra post-test checks run before the archive decision.
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}
	final.Check("cluster clean", observer.WaitForClean)

	noout, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
	if err != nil {
		t.Fatal(err)
	}
	// ... run the SUT ...
	if err := noout.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
}
```

Keep the daemons running and clear the flag before verification ends.
Stopping an OSD can raise both OSD_DOWN and OSD_HOST_DOWN and prevent the clean check from passing.
Restarting it leaves a gap in a window that spans the restart, even after health recovers.
For a planned restart, call `Verification.Finish(ctx)` before stopping the daemon.
Check the error and the report's `Outcome` before continuing.
After recovery, call `Verify` with a different name to start a new window.
The two windows leave the interval between them unverified.

How the verification decides:

- `Verify` records a baseline: the cluster's daemon containers (and
  `AdditionalContainers`), their crash IDs and the window's start on the
  Docker engine's clock. It adds a check named `verification <name>`.
- Each log line of the window that is an assertion, a fatal signal or a
  cluster log entry of severity `ERR`, `SEC` or `WRN` is an event. The
  cluster log kinds come from the severity of the line's log envelope, so an
  `INF` line that quotes `[WRN]` is no event. A crash is new when its crash ID
  was not in that container's crash directory at activation.
- Each event goes to the first matching expectation that still permits one
  more; an event none permits is unexpected. `Required` with `MinCount`
  demands events, and `MaxCount` limits them. A `finalize.CrashExpectation`
  matches `Daemon`, `Process` (such as `ceph-osd`) or a `Signature` on the
  crash's stack signature, assert or backtrace fields, so a test that crashes
  `osd.0` on purpose can require that crash and its `LogFatalSignal` line.
- The outcome is `VerificationUnexpected`, `VerificationIncomplete` or
  `VerificationClean`. Unexpected and incomplete fail the test. An observation
  that could not be completed is a gap, never clean: a restarted or removed
  container, `mode=non-blocking` with any driver, a driver other than
  non-rotating `json-file`, a log stream over `MaxLogBytes`, a crash without
  its done marker, and more.
- Clean is evidence for the reported sources and window only, not proof that
  no daemon failed. Bootstrap before the activation and the cleanups after the
  check are outside the window, and only the daemons' output is observed.
- `Verification.Evaluate` previews the window without ending it or failing the test.
  Once `Finish` settles the window, both `Evaluate` and `Finish` return copies of that result.
  The registered check still applies that result at cleanup.

The archive holds `manifest.json`, `diagnostics.json`, `crash-metadata.json`,
each verification report, and capture reports. With
`VerificationConfig.ArchiveLogs`, it also keeps every line of the window that
the log check read, where the diagnostics keep only a log tail.
A passing finalization writes no new archive.
By default the archive goes into the test's
`ArtifactDir`, which `go test` keeps only with `-artifacts`; set
`Config.ArchiveDirectory` for another root. When the test binary has a
`-timeout`, a `before-deadline` archive is armed `ArchiveTimeout` plus ten
seconds before that deadline, because Go's timeout panic runs no cleanup.
That snapshot keeps reports and optional logs only for windows already settled by `Finish`.
It skips open and running windows, and a later finalization leaves it intact.

Add mirror daemons and other caller-owned daemons with
`Config.Diagnostics.AdditionalContainers`,
`Config.CrashMetadata.AdditionalContainers` and
`VerificationConfig.AdditionalContainers` (each a `diagnostics.Target`); they
are inspected, never adopted. Mask application secrets with `RedactValues`.
Record an `override.SetDebugLevel` window in the manifest with
`TrackDebugLevel`. Adding a step after finalization has started fails the
test. The archive layout and the manifest fields are in
[Ceph operations](../guides/ceph-operations.md#failure-archive-and-post-test-verification).

## Deep-scrub one pool at cleanup

A successful read can hide a bad replica. Log and crash verification alone
cannot detect that difference. To check only `app-data`, opt in with a
`Check` on the same finalization. In the example above, set `PGNum: 8`
on the pool and replace the registration block with this one.

```go
final, finalErr := finalize.TerminateOnCleanup(t, cluster, finalize.Config{
	Archive:      true,
	CheckTimeout: 3 * time.Minute,
})
if err != nil {
	t.Fatal(err)
}
if finalErr != nil {
	t.Fatal(finalErr)
}
final.Check("deep scrub app-data", func(ctx context.Context) error {
	return deepScrubPool(ctx, cluster, "app-data")
})
```

Restore faults and let recovery finish before the checks start. Use
`WaitForClean` after restoring availability in the test body. A later
`t.Cleanup` also runs before finalization, whereas `final.Cleanup` runs
after checks. Register the scrub before any general clean-state check.
If a background scrub has already found damage, waiting for exactly
`active+clean` can exhaust the budget before the check reports the object.
The helper accepts `active+clean+inconsistent`. Keep the pool layout stable
while it runs.

```go
// deepScrubPool deep-scrubs every PG of one pool in turn and returns an error
// that names each inconsistent object. It repairs nothing.
func deepScrubPool(ctx context.Context, cluster *ceph.Container, name string) error {
	pool, err := cluster.Pool(ctx, name)
	if err != nil {
		return err
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		return err
	}
	snapshot, err := pool.PGs(ctx)
	if err != nil {
		return err
	}
	if !snapshot.PGReady || len(snapshot.PGs) == 0 ||
		len(snapshot.PGs) != snapshot.PoolBefore.PGNum || len(snapshot.PGs) != snapshot.PoolAfter.PGNum {
		return fmt.Errorf("pool %s: no complete PG report", name)
	}
	for _, pg := range snapshot.PGs {
		if pg.StatsInvalid || !strings.HasPrefix(pg.State, "active+clean") {
			return fmt.Errorf("PG %s is %s: restore faults and wait for a clean pool first", pg.PGID, pg.State)
		}
	}
	var found []error
	for _, pg := range snapshot.PGs {
		if err := cluster.DeepScrubPG(ctx, pg.PGID); err != nil {
			return errors.Join(append(found, fmt.Errorf("deep scrub PG %s: %w", pg.PGID, err))...)
		}
		objects, err := observer.PGInconsistencies(ctx, pg.PGID)
		if err != nil {
			return errors.Join(append(found, fmt.Errorf("read inconsistencies of PG %s: %w", pg.PGID, err))...)
		}
		for _, object := range objects {
			found = append(found, fmt.Errorf("PG %s object %q namespace %q: object errors %v, shard errors %v, shards %+v",
				pg.PGID, object.Name, object.Namespace, object.Errors, object.UnionShardErrors, object.Shards))
		}
	}
	return errors.Join(found...)
}
```

A failed scrub or observation fails the check. Each inconsistency names
the PG, object and shard errors, including the OSD that reported them.
The check never calls `RepairPG`. To exercise it, inject a data error with
`fault.InjectObjectDataError` on a non-primary replica of a replicated
object. A read can repair a primary error before the scrub sees it.

All checks share one `Config.CheckTimeout` (default 2 minutes, maximum
10 minutes). They run in order, and this helper scrubs one PG at a time.
Allow 15 seconds per small PG as a starting budget for the scrub, MGR
report and read. Eight PGs then leave one minute for other checks in this
example. Measure with your data and keep the PG count small. Each
`DeepScrubPG` also respects the startup timeout (default 3 minutes) and
the remaining check deadline. An unavailable primary or ongoing recovery
can prevent progress. `noscrub` and `nodeep-scrub` restrict scheduled
scrubs. An explicit deep scrub completed with both flags set on Squid,
Tentacle and Umbrella.

## Collect diagnostics without a finalization

Goal: log a report of a failed test when the cluster is terminated with
`testcontainers.CleanupContainer`.

`diagnostics.Collect` reads container state, network addresses, log tails and
fixed Ceph queries; `diagnostics.CollectCrashMetadata` reads the crash `meta`
files in `ceph.CrashDir` of the daemon containers. Collection never starts,
stops or reconfigures a container, and it works on a partially started
cluster, after `Terminate` and on stopped containers. Register it after the
cluster cleanup, so it runs first, with a fresh context: `t.Context()` has
ended when cleanups run.

```go
cluster, err := ceph.Run(ctx, cephImage)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
t.Cleanup(func() {
	if !t.Failed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	report, err := diagnostics.Collect(ctx, cluster, diagnostics.Config{})
	if report != nil { // a partial report comes with the error: keep it
		data, _ := json.MarshalIndent(report, "", "  ")
		t.Logf("ceph diagnostics:\n%s", data)
	}
	if err != nil {
		t.Logf("diagnostics incomplete: %v", err)
	}
	crashes, err := diagnostics.CollectCrashMetadata(ctx, cluster, diagnostics.CrashMetadataConfig{})
	if crashes != nil {
		data, _ := json.MarshalIndent(crashes, "", "  ")
		t.Logf("ceph crash metadata:\n%s", data)
	}
	if err != nil {
		t.Logf("crash metadata incomplete: %v", err)
	}
})
```

`Report.Complete` means every observation succeeded untruncated, not that
Ceph is healthy. No crash records is not proof that no daemon crashed: a
container removed earlier took its records along. Zero `Config` fields select
defaults, and invalid limits are refused with `ceph.ErrInvalidRequest`,
without a report.

To log output of your own, such as a client's configuration, pass it through
`diagnostics.Redact` first. It replaces the keys, service credentials and
client keys that the cluster knows, extra values and recognized secret
patterns with `[REDACTED]`:

```go
masked, err := diagnostics.Redact(ctx, cluster, []byte("key = AQB..."), "app-token")
if err != nil {
	t.Fatal(err)
}
t.Logf("%s", masked)
```

Redaction is best effort: log contents and crash metadata can still hold host
names, paths and application secrets, so review a report before sharing it.
An oracle compares the raw bytes, not the output of `Redact`.

## Read health, PG and pool state

Goal: read what the cluster reports after the SUT ran.

`ceph.Observe(cluster)` returns read-only views: `Status`, `HealthDetails`,
`OSDStates`, `OSDFlags`, `QuorumStatus`, `ManagerStatus`, `Pools`,
`Configuration`, `FullRatios`, `DaemonAddresses`, `ObjectWatchers`,
`BlocklistEntries` and `PGInconsistencies`. Its waits are `WaitForClean`
(an available MGR, as many OSDs in total, up and in as the fixture owns, and
every PG exactly active+clean; use `WaitForPGClean` while an owned OSD is
intentionally stopped) and `WaitForQuorum`. A state that is not ready
yet is not an error: a wait keeps observing until its condition holds or
`ctx` ends. `Pool.Status`, `Pool.Usage` and `Pool.PGs` read one pool.

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(
		ceph.PoolConfig{Name: "app-data", Application: "rados"})),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}

// ... run the SUT ...

if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
health, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err)
}
for code, check := range health.Checks {
	t.Logf("%s %s muted=%v", code, check.Severity, check.Muted)
}
pool, err := cluster.Pool(ctx, "app-data")
if err != nil {
	t.Fatal(err)
}
usage, err := pool.Usage(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("app-data holds %d objects, %d bytes", usage.Objects, usage.StoredBytes)
```

`HEALTH_OK` can include muted checks, and Ceph raises many checks only after a
delay, so assert on a check's code and `Muted` flag. Pool usage and PG
reports arrive from the MGR asynchronously: they are neither a
read-after-write barrier nor a quota check, so poll until an expected value
appears.

## Judge an observation with an expectation

Use `ceph/expect` to explain how captured observations differ from the conditions your test requires.

For a single observation, use `expect.Health` for `HealthDetails`, `expect.OSDs` for `OSDStates`, `expect.PGs` for `Pool.PGs`, `expect.Monitors` for `QuorumStatus` or `expect.Managers` for `ManagerStatus`.
For [MGR promotion and return](../guides/ceph-expect.md#promotion-and-return), `expect.ManagerPromotion` compares two `ManagerStatus` observations from the same cluster.
Keep the original baseline when checking whether the former active manager has registered again.

Each expectation's `Evaluate` method reads only its arguments.
A mismatch is a result whose `String` explains the differences.
An invalid expectation returns `ceph.ErrInvalidRequest` and a malformed observation returns a separate error.
Neither gives a verdict.
The test handles queries, polling and assertions.

This fragment uses `cluster` and `observer` from the previous scenario.

```go
pool, err := cluster.Pool(ctx, "app-data")
if err != nil {
	t.Fatal(err)
}
baseline, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err)
}
osds, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}

// ... stop and restart an OSD while the SUT runs ...

// The selected OSDs keep their native UUIDs, so an ID that a replacement
// re-registered does not pass.
wantOSDs := expect.OSDs{Select: osds, Up: true, In: true, Exact: true}
states, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := wantOSDs.Evaluate(states)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}

// The pool from the baseline pins the native pool ID, so a pool recreated
// under the same name does not pass.
wantPGs := expect.PGs{Pool: baseline.PoolAfter, Count: len(baseline.PGs), State: "active+clean"}
snapshot, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err)
}
pgs, err := wantPGs.Evaluate(snapshot)
if err != nil {
	t.Fatal(err)
}
if !pgs.Matched {
	t.Fatal(pgs) // lists each PG and condition that differs
}

wantHealth := expect.Health{Forbid: []string{"OSD_DOWN"}, NoMutes: []string{"OSD_DOWN"}}
health, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err)
}
verdict, err := wantHealth.Evaluate(health)
if err != nil {
	t.Fatal(err)
}
if !verdict.Matched {
	t.Fatal(verdict)
}
```

Unlike `WaitForClean`, which compares cluster-wide counts, an expectation
checks individual identities, once. `expect.Health` never compares messages,
which carry countdowns and application data, and a cleared check does not
prove that the fault behind it is gone. A PG match is no proof of write
visibility or durability.

The service packages have their own: `rbd/expect` for image clients,
receivers and image replay ([RBD](rbd.md), [RBD Mirror](rbd-mirror.md)), `cephfs/expect` for MDS
observations, client sessions, subtree owners, snapshot retention and mirror directory owners ([CephFS](cephfs.md), [CephFS mirror](cephfs-mirror.md)) and `rgw/expect` for storage accounting and
multisite data sync ([RGW S3](rgw-s3.md), [RGW Multisite](rgw-multisite.md)).

## Follow health checks during a fault

Goal: see a fault's health check appear while the SUT runs, without a sleep.

`Observer.WatchHealth` polls the health checks and sends an event for each
appearance, clearing, severity, count or mute change. Its first read is the
baseline, buffered before `WatchHealth` returns, so receive it before
triggering the change. Use a separate cluster and observer for this fault so the stopped daemon stays outside the verification window above.

```go
watchCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
defer cancel()
watch, err := observer.WatchHealth(watchCtx, ceph.WatchConfig{Interval: 2 * time.Second})
if err != nil {
	t.Fatal(err)
}
defer func() { _ = watch.Stop() }()
if baseline := (<-watch.Events()).Payload; len(baseline.Checks) != 0 {
	t.Fatalf("not healthy before the fault: %v", baseline.Checks)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
grace := 10 * time.Second
if err := osds[0].Stop(ctx, &grace); err != nil {
	t.Fatal(err)
}
seen := false
for event := range watch.Events() {
	if event.Kind == ceph.WatchGap {
		continue // a failed read, never a healthy observation
	}
	if check, ok := event.Payload.Checks["OSD_DOWN"]; ok && !check.Muted {
		seen = true
		break
	}
}
if !seen {
	t.Fatalf("watch ended before OSD_DOWN: %v", watch.Stop())
}
```

A failed read produces a `WatchGap` and the watch continues. The watch ends on
`ctx`, `Stop`, a terminated cluster, another cluster's FSID or a full buffer
(`ceph.ErrWatchOverflow`); then `Events` closes. Sampling can miss a short
warning, so the stream is no audit history. `WatchOSDs`, `WatchMonitors`,
`WatchManagers` and `Pool.WatchPGs` work the same way for their state.

## Capture the packets of one endpoint

Goal: check afterwards what went over the wire between the SUT and a MON.

`capture.Start` runs an opt-in `tcpdump` helper in the target's network
namespace on one user-defined bridge and returns once it listens; start the
traffic only after that. The helper image is the caller's choice and must meet
[packet-capture contract 1](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md).
The package never decodes or judges the packets. Registering the session with
`Finalization.Capture` settles it at the end of the test and puts its report
in the failure archive; `CaptureWithFile` also copies the raw pcap. This
fragment uses `cluster` and `final` from the first scenario.
Import `github.com/JSYoo5B/ceph-testcontainers-go/capture/expect` as `captureexpect` to distinguish it from `ceph/expect`.

For this test, require a nonempty sample of full packets from the selected MON, with a normal stop and an unchanged target.
See [Checking one segment](../guides/capture.md#checking-one-segment) for the file checks and how to allow shorter samples for header inspection.

```go
helperImage := os.Getenv("CAPTURE_HELPER_IMAGE")
if helperImage == "" {
	t.Skip("no packet-capture helper image selected")
}
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
monitors, err := cluster.Monitors(ctx)
if err != nil {
	t.Fatal(err)
}
session, err := capture.Start(ctx, monitors[0], capture.Request{
	HelperImage: helperImage,
	Network:     facts.NetworkName,
	Interface:   "eth0",
	Filter:      "tcp port 3300",
	SnapLen:     65535,
	MaxPackets:  10000,
	Output:      filepath.Join(t.TempDir(), "mon.pcap"),
})
if session != nil {
	final.Capture("mon", session) // settled after the checks, before the archive
}
if err != nil {
	t.Fatal("could not start the MON capture")
}

// ... run the SUT against the cluster ...

report, err := session.Stop(ctx)
if err != nil {
	t.Fatalf("MON capture failed at Stop (end=%s, target=%s)", report.End, report.Target)
}
want := captureexpect.Segment{
	AtReady: captureexpect.Endpoint{
		ContainerID: monitors[0].GetContainerID(),
		Network:     facts.NetworkName,
		Interface:   "eth0",
	},
	UntilStop: true, Unchanged: true, MinPackets: 1, FullPackets: true,
}
result, err := want.Evaluate(report)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatalf("MON capture evidence: %v", result)
}
// Inspect the packets in report.Output for the expected SUT exchange.
```

Without a finalization, call `session.Stop` from a `t.Cleanup` with a fresh
context; no cluster `Terminate` stops it. A capture is bound to the target's
container instance and never follows a restart (`Report.Target` says whether
it changed). A structurally valid file does not show that the intended traffic
was captured or that nothing was dropped, and a capture that ended at
`MaxPackets` misses later traffic. A pcap holds payloads that redaction does
not sanitize. Host networks, `any` and `lo` are refused. See the
[capture guide](../guides/capture.md)
for a sequence of sessions around a deliberate restart.

## Scrape the MGR Prometheus exporter

Goal: give a SUT that consumes Ceph metrics a working exporter, and read the
same metrics in the test.

`Observer.ManagerMetrics` scrapes the active manager's `prometheus` module
once and parses the text format. It never enables the module, and the module
is not in the essential role image: run the managers from the mgr-modules role
image of the release or the official image. This fragment uses `cluster` and
`observer` from the scenarios above.

```go
module, err := override.SetMGRModule(ctx, cluster, "prometheus", true)
// module is never nil: after a refusal its Restore does nothing.
defer module.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
var url string
for url == "" {
	services, err := observer.ManagerServices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	url = services["prometheus"] // hand this URL to a WithClient SUT
	if url == "" {
		time.Sleep(time.Second) // bound this loop with ctx in real tests
	}
}
metrics, err := observer.ManagerMetrics(ctx)
if err != nil {
	t.Fatal(err)
}
health, err := metrics.Value("ceph_health_status", nil)
if err != nil {
	t.Fatal(err)
}
t.Logf("ceph_health_status %v from %s", health, metrics.URL)
```

`ManagerServices` lists a module only after it has started its listener, and
after a failover it returns the new active manager's URL. The URL carries the
address the module bound: a container address reachable from `WithClient`
containers in bridge mode, not a Docker host port. A standby's empty page is
an error. The module reports cluster-level metrics, such as pool counters,
OSD state and health; pool counters come from the MGR's PG statistics, so
poll until an expected value appears. In host mode every manager first needs
its own address and port; see
[Host network](../guides/host-network.md). Counter behavior across a manager
failover and the other MGR modules are on [Manager Modules and Dashboard](manager-modules-and-dashboard.md).

## Tell failures apart by their error kind

Goal: a test reacts to why a fixture call failed, the same way on every
supported release.

Use `errors.Is` to match the six error categories.

| Category | Meaning |
| --- | --- |
| `ceph.ErrInvalidRequest` | Malformed arguments, or an operation that the state of the cluster or of the resource forbids |
| `ceph.ErrUnsupported` | The target's Ceph lacks the feature |
| `ceph.ErrNotImplemented` | The fixture deliberately leaves an [operation or compatibility path](../guides/errors.md#fixture-implementation-gaps) unimplemented. The target may support it. |
| `ceph.ErrImageCapability` | The image lacks an executable, or an optional extension was not selected or does not meet its contract |
| `ceph.ErrEnvironmentUnavailable` | The engine, host, kernel or container permissions cannot provide what the operation needs |
| `ceph.ErrNativeFailure` | A native command ran and failed |

`*ceph.OperationError` carries the category in `Kind`, with `Op`, `Target`,
`Version`, `Image` and `Capability`. `*ceph.NativeFailure` carries `Program`,
`ExitCode`, the printed `Errno` and the tool's redacted `Reason`; `ENOENT`
also matches `fs.ErrNotExist`, `EACCES` and `EPERM` match `fs.ErrPermission`,
and `EEXIST` matches `fs.ErrExist`. This fragment uses `cluster` from the
scenarios above.

```go
_, err := cluster.Ceph(ctx, "osd", "pool", "get", "missing", "size")
var failure *ceph.NativeFailure
if !errors.As(err, &failure) || !errors.Is(err, fs.ErrNotExist) {
	t.Fatalf("a missing pool returned %v", err)
}
t.Logf("%s exited %d with %s", failure.Program, failure.ExitCode, failure.Errno)

_, err = cluster.CreateClient(ctx, "modern", ceph.ClientCaps{Mon: "allow r"},
	ceph.ClientOptions{}.WithKeyType(ceph.CipherAES256K))
var refused *ceph.OperationError
switch {
case errors.As(err, &refused) && refused.Kind == ceph.ErrUnsupported:
	// The image cannot generate the key; nothing was created.
	t.Logf("%s (Ceph %s) lacks %s", refused.Target, refused.Version, refused.Capability)
case err != nil:
	t.Fatal(err)
}
```

Assert the classified outcome instead of branching on a version string. Some
errors match no category: context errors, `ceph.ErrNativeCommandIncomplete`,
parse failures, and a failure whose outcome is unknown because the container
went away after a command was sent. A non-nil handle returned with an error
keeps its meaning whatever the category: restore it. A classified error does
not mean that retrying is safe. See
[Errors](../guides/errors.md).
