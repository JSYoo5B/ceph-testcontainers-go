# Manager modules and dashboard

Ceph managers (MGRs) host Python modules that applications talk to: the
`prometheus` exporter, the `alerts` mailer, the `telegraf` sender and the
Ceph Dashboard. The module gives a SUT that consumes them a real module on
a disposable cluster. `override.SetMGRModule` enables or disables one module
and restores it, `override.SetConfig` sets its `mgr/<module>/<option>`
entries, `ceph.Observer` reads module state, service URLs and the
prometheus metrics and follows failovers, and the
[`dashboard`](../guides/dashboard.md)
package prepares the Dashboard with an owned HTTPS listener, an owned
account and optionally its Object Gateway pages. No helper wraps a module's
own protocol: scrapers, mail receivers and Dashboard clients belong to the
test or the SUT.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs. The test binary needs a
longer [`-timeout`](README.md#give-the-test-binary-enough-time) for that:

```go
// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
// ends the process first, without the error of the wait and without cleanup.
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `observer`, `d`).

## Managers that ship the module

The essential role image carries the baseline MGR modules only. The
prometheus, alerts and telegraf modules and the Dashboard are not baseline
modules, so the managers of these tests run another image through
`ceph.ImageSet.MGR`, while the other daemons keep their role images:

- the `mgr-modules` role image of the release
  (`ghcr.io/jsyoo5b/ceph-testcontainers-mgr-modules:official-<release>`), which ships
  prometheus, alerts and telegraf;
- the official image of the same release, which also ships the Dashboard;
- a consumer image built from either with additional modules.

The MGR image must be of the cluster's release: every manager start first
runs `ceph-mgr --version` in a short-lived probe container of the image and
fails before the manager exists when the release differs, and an image
without `ceph-mgr` fails with `ceph.ErrImageCapability`. Nothing in the
module installs or names a module, and no module is enabled by the image.
See [Releases and images](../guides/releases-and-images.md#the-mgr-image)
and the images repository's
[role contract](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/IMAGE_REQUIREMENTS.md#the-mgr-modules-role).

## Helpers

The examples share these helpers. `startManagerCluster` runs a cluster whose
managers use `mgrImage`. `restoreOnCleanup` restores a handle when the test
ends, with its own context because the test's context is already cancelled
then. `setOption` holds one `override.SetConfig` handle per module option and
`enableModule` one `override.SetMGRModule` handle; both register their
restore at once, and since `t.Cleanup` runs in reverse order, a module
enabled after its options is restored before them. `receiver` starts a
container on the cluster network under a network alias, so a module can
reach it by that name; it needs no Ceph configuration or keyring.
`run` executes a command in a container, and `poll` repeats a check every
two seconds until it holds or the context ends.

```go
import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
)

// Role images of one release. Pick the release your SUT supports.
const (
	essentialRef  = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-20.2.6"
	clientRef     = "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-20.2.6"
	rgwRef        = "ghcr.io/jsyoo5b/ceph-testcontainers-rgw:official-20.2.6"
	mgrModulesRef = "ghcr.io/jsyoo5b/ceph-testcontainers-mgr-modules:official-20.2.6"
	officialRef   = "quay.io/ceph/ceph:v20.2.6"
)

func startManagerCluster(t *testing.T, ctx context.Context, mgrImage string, config ceph.ClusterConfig, opts ...testcontainers.ContainerCustomizer) *ceph.Container {
	t.Helper()
	images := ceph.ImageSet{Essential: essentialRef, Client: clientRef, RGW: rgwRef, MGR: mgrImage}
	opts = append([]testcontainers.ContainerCustomizer{
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)),
		ceph.WithClusterConfig(config),
	}, opts...)
	cluster, err := ceph.Run(ctx, "", opts...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

func restoreOnCleanup(t *testing.T, what string, restore func(context.Context) error) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := restore(ctx); err != nil {
			t.Errorf("restore %s: %v", what, err)
		}
	})
}

// setOption sets mgr/<module>/<name>. The handle is never nil: after a
// refusal its Restore does nothing.
func setOption(t *testing.T, ctx context.Context, cluster *ceph.Container, module, name, value string) *override.ConfigHandle {
	t.Helper()
	option, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/" + module + "/" + name, Value: value})
	restoreOnCleanup(t, module+"/"+name, option.Restore)
	if err != nil {
		t.Fatal(err)
	}
	return option
}

func enableModule(t *testing.T, ctx context.Context, cluster *ceph.Container, name string) *override.MGRModuleHandle {
	t.Helper()
	module, err := override.SetMGRModule(ctx, cluster, name, true)
	restoreOnCleanup(t, "module "+name, module.Restore)
	if err != nil {
		t.Fatal(err)
	}
	return module
}

func receiver(t *testing.T, ctx context.Context, cluster *ceph.Container, image, alias string, cmd ...string) testcontainers.Container {
	t.Helper()
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	ctr, err := testcontainers.Run(ctx, image,
		network.WithNetworkName([]string{alias}, facts.NetworkName),
		testcontainers.WithCmd(cmd...),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	return ctr
}

func run(ctx context.Context, ctr testcontainers.Container, cmd ...string) (int, string, error) {
	code, reader, err := ctr.Exec(ctx, cmd, tcexec.Multiplexed())
	if err != nil {
		return 0, "", err
	}
	out, err := io.ReadAll(reader)
	return code, string(out), err
}

func poll(t *testing.T, ctx context.Context, what string, done func() bool) {
	t.Helper()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", what, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}
```

The receiver is registered before the options and the module, so it stops
last, after the module stopped sending to it.

## Turn an MGR module on and off around the SUT

Goal: test how the SUT behaves when a module it relies on is enabled, and
when it is switched off again, without leaving the cluster changed.

Fixture: a cluster whose managers ship the module. Read the module's state
before changing it: `Observer.MGRModules` combines the configured membership
(`Enabled`, `AlwaysOn`, `ForceDisabled`) with the active manager's metadata
(`Available`, `CanRun`, `ErrorString`). A module whose dependency is missing
is advertised with `CanRun` false and its native `ErrorString`, and
`SetMGRModule` refuses to enable it with an error that carries that string.

```go
cluster := startManagerCluster(t, ctx, mgrModulesRef, ceph.ClusterConfig{})
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
moduleState := func(name string) ceph.MGRModuleState {
	t.Helper()
	modules, err := observer.MGRModules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, module := range modules {
		if module.Name == name {
			return module
		}
	}
	t.Fatalf("module %s is not in this MGR image", name)
	return ceph.MGRModuleState{}
}
if state := moduleState("telegraf"); !state.Available || !state.CanRun {
	t.Fatalf("telegraf cannot run here: %s", state.ErrorString)
}

module, err := override.SetMGRModule(ctx, cluster, "telegraf", true)
restoreOnCleanup(t, "telegraf", module.Restore)
if err != nil {
	t.Fatal(err)
}
if !moduleState("telegraf").Enabled {
	t.Fatal("telegraf is not enabled after SetMGRModule")
}
// Run the SUT against the enabled module here.

// Condition: switch the module off again in the middle of the test.
if err := module.Restore(ctx); err != nil {
	t.Fatal(err)
}
if moduleState("telegraf").Enabled {
	t.Fatal("telegraf is still enabled after Restore")
}
// Run the SUT against the disabled module here.
```

Behavior to rely on:

- A membership change respawns every manager. `SetMGRModule` and `Restore`
  return once the membership is read back through an available active
  manager other than the one observed before the change, so `MGRModules` and
  other MGR commands work as soon as they return.
- They verify membership and MGR availability, not that the module's own
  commands or listener are ready. `Observer.WaitMGRModuleReady` probes only
  `rbd_support` and `volumes`; for other modules probe the command or the
  service the SUT uses, for example `ManagerServices` for a listener.
- A module already in the requested state returns a real handle that holds a
  lease without a write, so a second handle for the same module is refused
  while it lives. Disabling an always-on module is refused, a force-disabled
  always-on module cannot be enabled temporarily, and `volumes` or
  `mirroring` cannot be disabled while filesystems or mirror policies use
  them.
- The handle is never nil. A handle returned with an error for an uncertain
  outcome is real and must still be restored; a refused handle's `Restore`
  does nothing. `Restore` is idempotent.
- Ceph has no compare-and-set for module membership: outside edits must not
  race the change or its restoration.

Cleanup: `restoreOnCleanup` returns the module to its original state, and
terminating the cluster disposes of everything else.

## Scrape the prometheus module from the SUT and across a failover

Goal: a monitoring SUT scrapes the prometheus module on its own, sees an
application write in a pool counter, and keeps up when the active manager
changes.

Fixture: two managers from the mgr-modules image, one pool, and the
prometheus module with a short `scrape_interval`. The option is set before
the module is enabled: a changed `mgr/prometheus/` option restarts the
listener while the old URL stays advertised.

```go
cluster := startManagerCluster(t, ctx, mgrModulesRef, ceph.ClusterConfig{}.WithManagerCount(2))
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
setOption(t, ctx, cluster, "prometheus", "scrape_interval", "5")
enableModule(t, ctx, cluster, "prometheus")

var endpoint string
poll(t, ctx, "prometheus advertised", func() bool {
	services, err := observer.ManagerServices(ctx)
	endpoint = services["prometheus"]
	return err == nil && endpoint != ""
})
// Hand endpoint to the SUT. It is the active manager's container address on
// the cluster network, so the SUT runs in a container on that network.
```

Identify the pool by its native ID, which the module puts in the `pool_id`
label, and require a fresh increase of `ceph_pool_wr` after a write. The
counter comes from the MGR's PG statistics, so the deadline covers that
report as well as `scrape_interval`.

```go
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "metrics", Application: "rados"})
if err != nil {
	t.Fatal(err)
}
state, err := pool.Status(ctx)
if err != nil {
	t.Fatal(err)
}
labels := map[string]string{"pool_id": strconv.FormatInt(state.ID, 10)}
writes := func() (float64, bool) {
	metrics, err := observer.ManagerMetrics(ctx)
	if err != nil {
		return 0, false
	}
	value, err := metrics.Value("ceph_pool_wr", labels)
	return value, err == nil
}
var before float64
poll(t, ctx, "pool in the metrics", func() bool {
	var ok bool
	before, ok = writes()
	return ok
})

client, err := cluster.ClientContainer(ctx)
if err != nil {
	t.Fatal(err)
}
if code, out, err := run(ctx, client, "rados", "-p", "metrics", "put", "object", "/etc/hostname"); err != nil || code != 0 {
	t.Fatalf("write: %d %s %v", code, out, err)
}
var after float64
poll(t, ctx, "write counted", func() bool {
	value, ok := writes()
	after = value
	return ok && value > before
})
// Assert here that the SUT recorded the same increase from its own scrape.
```

Condition: fail over the active manager and follow the advertisement with
`Observer.WatchManagers`. Receive the baseline event before triggering the
change.

```go
watch, err := observer.WatchManagers(ctx, ceph.WatchConfig{})
if err != nil {
	t.Fatal(err)
}
defer watch.Stop()
baseline := (<-watch.Events()).Payload // a failed baseline starts no watch
if _, err := cluster.Ceph(ctx, "mgr", "fail"); err != nil {
	t.Fatal(err)
}
var promoted ceph.ManagerWatchEvent
for event := range watch.Events() {
	if event.Kind == ceph.WatchGap {
		continue // a failed read has a nil Payload
	}
	url := event.Services["prometheus"]
	if event.Payload.Available && event.Payload.ActiveGID != baseline.ActiveGID && url != "" && url != endpoint {
		promoted = event
		break
	}
}
if promoted.Sequence == 0 {
	t.Fatal(watch.Stop())
}
// Hand promoted.Services["prometheus"] to the SUT, or let it find the new
// active manager itself, and wait until the counter is back.
poll(t, ctx, "counter after failover", func() bool {
	value, ok := writes()
	return ok && value >= after
})
```

Behavior to rely on:

- `ManagerMetrics` scrapes the active manager once, from the control
  container at the URL that `ManagerServices` advertises, and parses the text
  format into `Types`, `Help` and `Samples`; `Select` and `Value` pick
  samples by name and labels. It never enables the module, and a module that
  serves no endpoint is `ceph.ErrInvalidRequest`. A standby's empty page is an
  error.
- A standby answers `/metrics` with HTTP 200 and an empty body under either
  `standby_behaviour`, and an unchanged body is also a 200. A SUT that
  scrapes on its own must check content, not the status code.
- After a failover the advertisement can take more than ten seconds. The
  promoted manager rebuilds its PG statistics from the OSD reports it
  receives, so its first answers can carry the pool with a lower
  `ceph_pool_wr` (0 on Ceph 19 a few seconds after `ceph mgr fail`). The
  counter is cumulative and returns to the previous value without a write;
  wait for it before comparing a later increase.
- The module reports cluster-level metrics (pools, OSD state, health, the
  MGRs). Daemon perf counters are excluded by default; they need
  `mgr/prometheus/exclude_perf_counters` set to false, or a separate
  ceph-exporter, which the fixture does not run. Each daemon's own counters
  are in its `AdminSocket` perf dump.
- `ManagerServices` lists a module only after it has started its listener. The URL
  carries the address that the module bound, which `WithClient` containers reach in
  bridge mode. It is not mapped to a Docker host port. In host mode
  the module first needs its own address and port per manager
  (`mgr/prometheus/server_addr` and `mgr/prometheus/<daemon>/server_port`); see
  [Host network](../guides/host-network.md).
- A watch event shows two map reads, not every transition between them.

Cleanup: stop the watch before the fixture's cleanup, then the module is
restored before its option.

## Measure one volumes operation

For a slow subvolume clone, time submission and completion separately at the caller.
To see how much time the active manager spent handling commands, take two bounded samples around submission.
Read `Observer.ManagerStatus` before and after each sample and select the owned manager matching `ActiveName`.
Discard the interval if the active manager is unavailable, its name or `ActiveGID` changes, or a module reload or counter reset could have intervened.

1. Read `mgr.AdminSocket(ctx, "perf", "schema")` and check for `mgr_module_volumes`.
   In [native samples](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1359), 19.2.7 and 20.2.5 lacked the group.
   On 21.2.0 the socket exposed it even though the default `ManagerMetrics` scrape omitted it.
   Later patches were not checked.
2. Read `mgr.AdminSocket(ctx, "perf", "dump")` at each endpoint.
   For `cmd_avg_usec`, divide the increase in `sum` by the increase in `avgcount` only if the sum did not fall and the count increased.
   The result is microseconds per recorded handler call, even though the sampled schema listed no unit.
   Keep `notify_avg_usec` separate for notifications.
3. Record every volumes call the test makes, including status polls.
   A failed lookup contributed a sample, while background cloning continued without another command increment.
   The average excludes queueing before the handler and cannot establish success or completion.
   An explicit perf reset can leave the GID unchanged.

### Separate daemon work from helper activity

Use container statistics for the whole container, including helpers.
For a short diagnostic, identify the daemon by executable and daemon ID in its owned container before reading `/proc/<pid>`.
In [split image measurements](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1360), sampling alone increased container CPU usage while the manager's CPU ticks stayed flat.
Verify the process on each image even when the previous daemon ran as PID 1.

| Question | Process | Container on cgroup v2 |
| --- | --- | --- |
| How much CPU time elapsed? | Divide the change in user and system ticks from `stat` by `getconf CLK_TCK` | Change in `cpu.stat` usage_usec (µs) |
| How much memory and how many tasks now? | `status` VmRSS (KiB) and Threads | `memory.current` (bytes) and `pids.current` (tasks) |
| How much storage I/O? | `io` read_bytes and write_bytes | `io.stat` rbytes and wbytes per device |

Record denied or missing fields as unavailable.
Unprivileged readers could read `status` but lacked access to the manager's `io` on the three releases above.
Avoid double counting stacked devices or interpreting storage counters as Ceph network traffic.
Memory and task counts can fall between reads.

Compare cumulative counters only across the same boot, container, PID, process start ticks, executable and daemon identity.
Reject decreases and apply the active GID checks above.
Restarting a container can preserve its ID while replacing the process.
Changing a module can preserve even the process start ticks while the manager registers again and loses its module counters.

## Deliver alerts to an SMTP receiver the test owns

Goal: a SUT that consumes Ceph health mail (a ticketing bridge, a pager
gateway) receives the alerts module's messages, and the test controls when
health changes and when the mail transport fails.

Fixture: the mgr-modules image, an SMTP receiver container the test owns on
the cluster network, and the `mgr/alerts/` options pointing at it. The
message carries no fsid, so put an identity the SUT can match into
`smtp_from_name` or `smtp_sender`. `smtp_ssl` is implicit TLS against the MGR
image's system trust store, with no STARTTLS; a plain receiver sets it to
false.

```go
// smtpImage is the test's SMTP receiver (or the SUT's inbound side),
// listening on port 2525 and recording what it receives.
const smtpImage = "registry.example/smtp-receiver:latest"

cluster := startManagerCluster(t, ctx, mgrModulesRef, ceph.ClusterConfig{}.WithManagerCount(2))
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
sink := receiver(t, ctx, cluster, smtpImage, "smtp-sink")
health, err := observer.HealthDetails(ctx)
if err != nil {
	t.Fatal(err)
}
for _, option := range [][2]string{
	{"smtp_host", "smtp-sink"},
	{"smtp_port", "2525"},
	{"smtp_ssl", "false"},
	{"smtp_sender", "ceph-alerts@fixture.test"},
	{"smtp_destination", "sut-a@fixture.test,sut-b@fixture.test"},
	{"smtp_from_name", "Ceph " + health.FSID},
	{"interval", "5"},
} {
	setOption(t, ctx, cluster, "alerts", option[0], option[1])
}
enableModule(t, ctx, cluster, "alerts")
_ = sink // read the receiver's records with run(ctx, sink, ...)
```

Check the full `To` header and the SMTP envelope separately.
The header keeps the configured list even when only the first address receives mail.
Ceph 20 and later split the list and send one `RCPT TO` per address.
Quincy, Reef and Squid pass the unsplit string to Python's `smtplib`.
Use a single destination on those releases for delivery to a mailbox.

To test list handling on a release that passes the unsplit string, run this command in the sending MGR container.
Even images reporting the same Python version can have different address parsers.

```sh
python3 -c 'import smtplib; print(smtplib.quoteaddr("sut-a@fixture.test,sut-b@fixture.test"))'
```

Expect exactly one `RCPT TO` with the value the command printed.
The legacy parser gives `<sut-a@fixture.test>`, while the strict parser makes `quoteaddr` keep `<sut-a@fixture.test,sut-b@fixture.test>` as one recipient.
Check a single destination separately to verify delivery to the intended address.

Have the receiver expose a test helper `received(section, code string) bool` that checks messages recorded since this test began.
Match the code in the named section of the parsed body so that a detail line cannot satisfy the check.

```go
noout, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
restoreOnCleanup(t, "noout", noout.Restore)
if err != nil {
	t.Fatal(err)
}
poll(t, ctx, "new flag mail", func() bool {
	return received("New", "OSDMAP_FLAGS")
})
if err := noout.Restore(ctx); err != nil {
	t.Fatal(err)
}

poll(t, ctx, "cleared flag mail", func() bool {
	return received("Cleared", "OSDMAP_FLAGS")
})

// Trigger another delivery while the receiver is down.
if err := sink.Stop(ctx, nil); err != nil {
	t.Fatal(err)
}
outage, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
restoreOnCleanup(t, "outage noout", outage.Restore)
if err != nil {
	t.Fatal(err)
}
poll(t, ctx, "ALERTS_SMTP_ERROR", func() bool {
	health, err := observer.HealthDetails(ctx)
	_, failing := health.Checks["ALERTS_SMTP_ERROR"]
	return err == nil && failing
})
```

Behavior to rely on:

- The module mails when the set of health checks changes or a count grows,
  and never periodically. Its first pass after an enable or a failover
  reports every current check as New, and the new active manager sends from
  its own address. Count messages from a point the test chose, not from the
  enable.
- It has no retry: a change made while the receiver is down is lost,
  `ALERTS_SMTP_ERROR` (read with `Observer.HealthDetails`) is the only native
  signal, and the next change can arrive as a Cleared without its New.
- `ceph alerts send` (run with `cluster.Ceph`) is a transport control that
  reports no change; use it to prove delivery works, not to cause an alert.
- Credentials (`smtp_user`, `smtp_password`) are options like the others;
  restore them through their handles.

Cleanup: the module is restored before its options, and the receiver stops
last.

## Receive telegraf lines from the active manager

Goal: a metrics pipeline SUT receives the telegraf module's line protocol
and attributes it to the right cluster.

Fixture: the mgr-modules image, a UDP or TCP receiver on the cluster
network, and the module's `address` and `interval`. The module reads both
once when it starts, so set them before enabling it.

```go
// lineImage is the test's line-protocol receiver, listening on UDP 8094.
const lineImage = "registry.example/line-receiver:latest"

cluster := startManagerCluster(t, ctx, mgrModulesRef, ceph.ClusterConfig{}.WithManagerCount(2))
lines := receiver(t, ctx, cluster, lineImage, "telegraf-sink")
fsid, err := cluster.Ceph(ctx, "fsid")
if err != nil {
	t.Fatal(err)
}
setOption(t, ctx, cluster, "telegraf", "interval", "5")
address := setOption(t, ctx, cluster, "telegraf", "address", "udp://telegraf-sink:8094")
module := enableModule(t, ctx, cluster, "telegraf")
// Verify that lines tagged fsid=<fsid> reach the SUT through lines.
_ = lines
t.Logf("cluster fsid %s", strings.TrimSpace(string(fsid)))

// Condition: switch to TCP. The address changes only while the module is
// disabled.
if err := module.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := address.Restore(ctx); err != nil {
	t.Fatal(err)
}
setOption(t, ctx, cluster, "telegraf", "address", "tcp://telegraf-sink:8094")
enableModule(t, ctx, cluster, "telegraf")
```

Behavior to rely on:

- The first pass comes about ten seconds after the module starts. Over UDP
  every line is its own datagram, over TCP every pass is one connection, and
  the lines of one pass share one timestamp.
- Match the cluster by the `fsid` tag, never by the sender address, which
  changes on a failover.
- A send failure appears only in the active manager's container log: health
  stays unchanged, `ceph telegraf send` still reports success, and the passes
  of an outage are lost. Verify delivery on the receiver.

Cleanup: the second module handle is restored first, then the options, then
the receiver stops.

## Log in to the Dashboard from the SUT

Goal: an application that consumes the Ceph Dashboard REST API logs in with
an account of a chosen role, over HTTPS with a certificate the test owns,
and keeps working after a manager failover.

Fixture: managers from the official image, which ships the dashboard module,
and a certificate chain with an unencrypted RSA key. The module's own check
rejects other key types such as ECDSA, so `dashboard.Start` refuses them.
`Config.Role` is one existing role (`read-only` by default, or a built-in
role such as `block-manager` or `administrator`); `Config.Username` is
generated when empty, and an existing account of that name is refused.

```go
import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/dashboard"
)

// dashboardName is the one name in the test certificate.
const dashboardName = "dashboard.test"

// selfSigned returns the listener certificate and the pool the SUT trusts.
func selfSigned(t *testing.T) (dashboard.TLSConfig, *x509.CertPool) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: dashboardName}, DNSNames: []string{dashboardName},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return dashboard.TLSConfig{
		CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		PrivateKeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}, pool
}
```

`ceph.WithManagerPorts(8443)` publishes the module's port of every manager,
so a SUT on the Docker host, here the test process, reaches the listener.
Docker publishes ports only when it creates a container, so this is a `Run`
option; without it only containers on the cluster network reach the
Dashboard.

```go
cluster := startManagerCluster(t, ctx, officialRef, ceph.ClusterConfig{}.WithManagerCount(2), ceph.WithManagerPorts(8443))
material, trusted := selfSigned(t)
d, err := dashboard.Start(ctx, cluster, dashboard.Config{TLS: material, Role: "read-only"})
if d != nil {
	restoreOnCleanup(t, "dashboard", d.Restore)
}
if err != nil {
	t.Fatal(err)
}
endpoint, err := d.Endpoint(ctx)        // for a SUT container on the cluster network
hostURL, hostErr := d.HostEndpoint(ctx) // for a SUT on the Docker host
if err != nil || hostErr != nil {
	t.Fatal(err, hostErr)
}
// d prints only the account name, never the password.
t.Logf("dashboard %v at %s, host side %s", d, endpoint, hostURL)
_ = trusted // the SUT's trust anchor for the listener
```

Hand-off: the URL, the account name and password, and the trusted pool or
its CA. The SUT verifies the certificate with the name in it, not with the
URL's host, for example through the TLS server name. A minimal host-side
client looks like this; the SUT's own client takes its place:

```go
username, password := d.Credentials()
client := &http.Client{
	Timeout:   time.Minute,
	Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: trusted, ServerName: dashboardName, MinVersion: tls.VersionTLS12}},
	// A standby answers 303 to the active manager's container address; follow
	// a new HostEndpoint instead.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}
body, err := json.Marshal(map[string]string{"username": username, "password": password})
if err != nil {
	t.Fatal(err)
}
req, err := http.NewRequestWithContext(ctx, "POST", hostURL+"/api/auth", bytes.NewReader(body))
if err != nil {
	t.Fatal(err)
}
req.Header.Set("Accept", "application/vnd.ceph.api.v1.0+json")
req.Header.Set("Content-Type", "application/json")
resp, err := client.Do(req)
if err != nil {
	t.Fatal(err)
}
defer resp.Body.Close()
if resp.StatusCode != http.StatusCreated {
	t.Fatalf("login: HTTP %d", resp.StatusCode)
}
```

Condition: fail over the active manager. Every manager presents the same
certificate and the module's session-signing key is shared, so a token
issued by one manager is accepted by the next active one, but the URL
changes: there is no invariant Dashboard URL.

```go
if _, err := cluster.Ceph(ctx, "mgr", "fail"); err != nil {
	t.Fatal(err)
}
next, err := d.HostEndpoint(ctx) // waits until the new active manager answers
if err != nil {
	t.Fatal(err)
}
t.Logf("dashboard moved from %s to %s", hostURL, next)
```

Behavior to rely on:

- `Start`, `Endpoint`, `HostEndpoint`, `EndpointStatus` and `HostEndpointStatus` all run the authenticated readiness check from the control container.
  The listener must present the installed certificate on every connection, reject an unauthenticated summary request, accept the account password and return the active manager's name in the authenticated summary.
  The probe checks the certificate before sending a secret and never deliberately sends an incorrect password.
- To [identify the manager that answered](../guides/dashboard.md#identifying-the-manager-that-answered), compare the active name and GID returned by `EndpointStatus` or `HostEndpointStatus` before and after failover.
  A restarted manager can reuse its URL.
- Both host calls also check the certificate from the calling process.
  In bridge mode they require `WithManagerPorts(8443)` and return `ceph.ErrInvalidRequest` without it.
  In host mode each manager present at `Start` gets its own free port and the host URL equals the advertised URL.
- Start refuses a manager image without the dashboard module, or with one
  that cannot run, with `ceph.ErrImageCapability` before any change. While a
  Dashboard is active, a second `Start` and an `override.SetMGRModule` of the
  dashboard module are refused.
- At every login the module records the account and its session token in
  the `mgr/dashboard/MULTICLUSTER_CONFIG` option, in plain text in
  `ceph config dump`; do not log that output.
- Out of scope: Dashboard SSO, Grafana, Prometheus and Alertmanager pages,
  orchestrator-backed pages, multisite RGW and multi-cluster management.

Cleanup: `Restore` removes the gateway link if any, deletes the account after
checking its generated display name (keep it unchanged), puts the
certificate, key, listener options and module state back, and refuses to
overwrite an outside edit. A `Start` that fails after its first change
returns the Dashboard with the error, so restore it in that case too.

## Test the Dashboard's Object Gateway pages

Goal: an application uses the Dashboard's RGW pages to list users and
buckets that the test created through S3.

Fixture: the Dashboard of the scenario above (`cluster`, `d`) and exactly one
gateway in the cluster: the Dashboard selects its gateway from the service
map, not from a URL, so `AddGateway` refuses a cluster with more than one RGW
daemon. The gateway comes from `rgw.Start` or `rgw.WithGateways`; its
image comes from the `RGW` role of the image set.

```go
gateway, err := rgw.Start(ctx, cluster, rgw.Config{Name: "dash"})
if err != nil {
	t.Fatal(err)
}
link, err := d.AddGateway(ctx, gateway)
if link != nil {
	restoreOnCleanup(t, "dashboard gateway link", link.Remove)
}
if err != nil {
	t.Fatal(err)
}
// The SUT's data: a user and a bucket made through S3, apart from the
// Dashboard.
owner, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tenant-a", DisplayName: "tenant a"})
if err != nil {
	t.Fatal(err)
}
access, secret, err := owner.CreationKey().Credentials()
if err != nil {
	t.Fatal(err)
}
s3Endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
_, _ = access, secret // the SUT's S3 client signs with these
t.Logf("the SUT creates its buckets at %s, region %s", s3Endpoint, gateway.Region)
// The SUT now lists /api/rgw/user and /api/rgw/bucket through the Dashboard.
```

Verification: `link.Check` asks the Dashboard, with the owned account, for
its RGW daemons and users, and passes only when the answer names exactly the
linked gateway and lists the link's own user. An empty or partial answer is
an error.

Condition: make the gateway refuse the Dashboard by suspending the link's
own RGW identity. `Check` then attributes the failure to the backend while
the Dashboard itself stays ready.

```go
if err := link.User().Suspend(ctx, true); err != nil {
	t.Fatal(err)
}
poll(t, ctx, "gateway refuses the dashboard", func() bool {
	return errors.Is(link.Check(ctx), dashboard.ErrGatewayRefused)
})
if _, err := d.Endpoint(ctx); err != nil {
	t.Fatalf("dashboard itself: %v", err)
}
if err := link.User().Suspend(ctx, false); err != nil {
	t.Fatal(err)
}
poll(t, ctx, "gateway accepts the dashboard", func() bool { return link.Check(ctx) == nil })
```

Behavior to rely on:

- `AddGateway` creates a dedicated RGW user with `dashboard.GatewayAdminCaps`
  (`users=read;buckets=read;metadata=read`) and stores its key in the
  cluster-wide `RGW_API_ACCESS_KEY` and `RGW_API_SECRET_KEY` manager options,
  so every manager uses it after a failover. The SUT's own RGW credentials
  are never used, and Dashboard pages that change RGW state are refused by
  RGW with this identity.
- The Dashboard connects to the first frontend port the gateway advertises,
  its plain-HTTP listener, which a gateway with `rgw.TLSConfig` serves too.
- An unreachable gateway is `ErrGatewayUnreachable`. A stopped gateway makes
  Dashboard RGW requests hang until the probe's time runs out, while login
  and `Endpoint` keep working.
- `link.User()` must not be removed directly; `Remove` removes it.
  `Remove` puts the prior keys back only while the options still hold the
  link's key, and refuses an outside edit.

Cleanup: `link.Remove` and `d.Restore` (which also removes the link) restore
the options and remove the link's user; the gateway is removed with the
cluster.

## Fail over the active manager

Goal: a SUT that talks to an MGR facility (a module listener, MGR-backed
commands) survives the loss of the active manager.

Fixture: at least two managers, so a standby can take over. Read the active
manager's registration first; `ceph.ManagerStatus` names it and its GID.

```go
cluster := startManagerCluster(t, ctx, mgrModulesRef, ceph.ClusterConfig{}.WithManagerCount(2))
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
before, err := observer.ManagerStatus(ctx)
if err != nil {
	t.Fatal(err)
}

if _, err := cluster.Ceph(ctx, "mgr", "fail", before.ActiveName); err != nil {
	t.Fatal(err)
}
// Verification: another registration is active.
poll(t, ctx, "failover", func() bool {
	status, err := observer.ManagerStatus(ctx)
	if err != nil {
		return false
	}
	result, err := expect.Managers{Available: true, FormerGID: before.ActiveGID}.Evaluate(status)
	return err == nil && result.Matched
})
```

The check above accepts any new active registration, including a restart under the same name.
Use [`expect.ManagerPromotion`](../guides/ceph-expect.md#promotion-and-return) to require the original standby's name and GID and optionally the former active's return with a new GID.

A lost manager looks different from a requested failover: stop the active
manager's container instead of `ceph mgr fail`. `Managers` returns the owned
manager handles, which embed their containers.

```go
managers, err := cluster.Managers(ctx)
if err != nil {
	t.Fatal(err)
}
for _, manager := range managers {
	if manager.DaemonName == before.ActiveName {
		if err := manager.Stop(ctx, nil); err != nil {
			t.Fatal(err)
		}
		// Assert on the SUT during the outage, then bring the manager back.
		if err := manager.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
```

Behavior to rely on:

- `FormerGID` states that the active manager does not carry the earlier
  registration's GID, which a failover and a restart of the active manager
  both satisfy; set `Active` when the test needs a particular name.
- Stopping the active manager's container makes a standby take over;
  stopping the only manager tests behavior without one. Manager containers
  are never recreated: `Start` on the same handle starts the same container
  with its image, and with `WithManagerPorts` a started manager may get
  another host port.
- `Available` is the MGR map's report, not proof that a module answers. After
  a failover, wait for the service the SUT uses: `ManagerServices` or
  `WatchManagers` for module URLs, `Dashboard.Endpoint` for the Dashboard,
  `WaitMGRModuleReady` for `rbd_support` and `volumes`.
- `WatchManagers` reports changes of the active manager, its availability,
  the standbys and the advertised service URLs between samples; it never
  fails over a manager itself. A gap is a failed read, not a map without
  managers.

Cleanup: none beyond the cluster; a stopped manager is removed with it.

## See also

- [Ceph Cluster Basics](ceph-cluster-basics.md): image sets, cluster options and manager counts.
- [Verification and Diagnostics](verification-and-diagnostics.md): observers, watches and expectations.
- [Fault and Condition Reproduction](fault-and-condition-reproduction.md): other override handles and faults.
- [RGW S3](rgw-s3.md): gateways, users and S3 endpoints.
- [`dashboard` guide](../guides/dashboard.md)
  and [`override` guide](../guides/override.md).
