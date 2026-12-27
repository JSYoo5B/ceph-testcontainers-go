# RBD mirror

`rbd/mirror.Run` links two clusters: it configures the pool policies and the
peer and starts `rbd-mirror` receivers on the destination. The service under
test works against the source (or the destination after a failover), and the
test verifies the replicated state on the other side afterwards. Failover,
split-brain and receiver loss are condition steps that the service must
survive. The optional
[`rbd/expect`](../guides/rbd-expect.md)
package evaluates one captured receiver or image replay observation against a
stated expectation.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture named in the scenario
(`source`, `destination`, `link`).

`rbdmirror.Run` returns an `*rbdmirror.Container`. It owns the receiver daemon
cohort and the setup CLI containers, not the clusters. Its embedded
`testcontainers.Container` is only the initial daemon, so its `Stop` and
`Start` affect that daemon alone; use `Daemons()` for the whole cohort.
`SourceRBD` and `DestinationRBD` run the `rbd` CLI on either cluster for what
the fixture does not wrap (promote, demote, resync, mirror snapshots, peer
inspection).

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Helpers

The examples share these helpers. `run` executes a command in any container and
returns its exit code and combined output. `poll` repeats a check every two
seconds until it holds or the context ends. `newCluster` starts a cluster with
the initialized pool `volumes`. `writeData` writes test data through librbd.
`waitReplicated` compares the exported bytes of the source and destination
images; stop writers and create the checkpoint first. `waitTransmitPeer` waits
until the source pool knows the destination as a peer it sends to (see the
pitfalls). `promote` retries a non-forced promotion until the demotion has
propagated. `destinationPeerUUID` reads the UUID of the destination's
receiving peer.

```go
import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func run(ctx context.Context, ctr testcontainers.Container, cmd ...string) (int, string, error) {
	code, reader, err := ctr.Exec(ctx, cmd, tcexec.Multiplexed())
	if err != nil {
		return 0, "", err
	}
	out, err := io.ReadAll(reader)
	return code, string(out), err
}

func poll(ctx context.Context, t *testing.T, what string, done func() bool) {
	t.Helper()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", what, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

// newCluster registers the cluster's cleanup before the mirror's, so the
// mirror is terminated first.
func newCluster(ctx context.Context, t *testing.T) *ceph.Container {
	t.Helper()
	cluster, err := rbd.Run(ctx, cephImage,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	return cluster.Container
}

// rbdCLI is SourceRBD or DestinationRBD of the cluster to act on.
func writeData(ctx context.Context, t *testing.T, rbdCLI func(context.Context, ...string) ([]byte, error), spec string) {
	t.Helper()
	if _, err := rbdCLI(ctx, "bench", "--io-type", "write",
		"--io-size", "64K", "--io-total", "2M", "--io-pattern", "rand", spec); err != nil {
		t.Fatal(err)
	}
}

func waitReplicated(ctx context.Context, t *testing.T, link *rbdmirror.Container, sourceSpec, destinationSpec string) {
	t.Helper()
	want, err := link.SourceRBD(ctx, "export", "--no-progress", sourceSpec, "-")
	if err != nil {
		t.Fatal(err)
	}
	poll(ctx, t, destinationSpec+" did not match the source", func() bool {
		got, err := link.DestinationRBD(ctx, "export", "--no-progress", destinationSpec, "-")
		return err == nil && bytes.Equal(got, want)
	})
}

func waitTransmitPeer(ctx context.Context, t *testing.T, link *rbdmirror.Container, pool, destinationSite string) {
	t.Helper()
	poll(ctx, t, "source never listed "+destinationSite+" as a transmit peer", func() bool {
		out, err := link.SourceRBD(ctx, "mirror", "pool", "info", pool, "--format", "json")
		if err != nil {
			return false
		}
		var info struct {
			Peers []struct {
				SiteName   string `json:"site_name"`
				MirrorUUID string `json:"mirror_uuid"`
				Direction  string `json:"direction"`
			} `json:"peers"`
		}
		if json.Unmarshal(out, &info) != nil {
			return false
		}
		for _, p := range info.Peers {
			if p.SiteName == destinationSite && p.MirrorUUID != "" &&
				(p.Direction == "tx-only" || p.Direction == "rx-tx") {
				return true
			}
		}
		return false
	})
}

// rbdCLI is SourceRBD or DestinationRBD of the cluster to promote.
func promote(ctx context.Context, t *testing.T, rbdCLI func(context.Context, ...string) ([]byte, error), spec string) {
	t.Helper()
	poll(ctx, t, "promote "+spec, func() bool {
		_, err := rbdCLI(ctx, "mirror", "image", "promote", spec)
		return err == nil
	})
}

func destinationPeerUUID(ctx context.Context, t *testing.T, link *rbdmirror.Container, pool string) string {
	t.Helper()
	out, err := link.DestinationRBD(ctx, "mirror", "pool", "info", pool, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var info struct{ Peers []struct{ UUID string } }
	if err := json.Unmarshal(out, &info); err != nil || len(info.Peers) != 1 {
		t.Fatalf("expected one peer: %s %v", out, err)
	}
	return info.Peers[0].UUID
}
```

The examples write test data with `rbd bench --io-type write`, which goes
through librbd like any application writer. Use your own client in a real test.

## Mirror an image with snapshot mirroring

```go
func TestSnapshotMirroring(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	source, destination := newCluster(ctx, t), newCluster(ctx, t)

	// The receivers run on the destination, so they use its rbd-aux image.
	destinationFacts, err := ceph.FactsOf(destination)
	if err != nil {
		t.Fatal(err)
	}
	link, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
		Source: source, Destination: destination, Pool: "volumes",
	}))
	testcontainers.CleanupContainer(t, link) // runs before the clusters' cleanup
	if err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitReceiverReady(ctx); err != nil {
		t.Fatal(err)
	}
	waitTransmitPeer(ctx, t, link, "volumes", "destination")

	const spec = "volumes/disk"
	if _, err := link.SourceRBD(ctx, "create", "--size", "8M",
		"--image-feature", "layering,exclusive-lock", spec); err != nil {
		t.Fatal(err)
	}
	writeData(ctx, t, link.SourceRBD, spec)

	// Enabling snapshot mirroring takes the first mirror snapshot.
	if err := link.EnableImage(ctx, "disk"); err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitReplayReady(ctx, "disk"); err != nil {
		t.Fatal(err)
	}
	waitReplicated(ctx, t, link, spec, spec)

	// Later writes travel only with the next mirror snapshot.
	writeData(ctx, t, link.SourceRBD, spec)
	if _, err := link.SourceRBD(ctx, "mirror", "image", "snapshot", spec); err != nil {
		t.Fatal(err)
	}
	waitReplicated(ctx, t, link, spec, spec)
}
```

Snapshot mirroring is asynchronous and copies the image as of each mirror
snapshot. Writes after the latest mirror snapshot are not on the destination.
Instead of explicit snapshots you can let the MGR `rbd_support` module take
them (`rbd mirror snapshot schedule add --pool volumes 1m`), but explicit
snapshots make tests deterministic.

`WaitReceiverReady` means that the daemons discovered the pool and agree on a
leader, and `WaitReplayReady` that an owned receiver replays the image. Neither
proves that a particular write or mirror snapshot arrived, which is why the
example compares the exported bytes afterwards.

## Mirror an image with journal mirroring

Journal mirroring replays every write. No mirror snapshots are involved.
`source` and `destination` come from `newCluster`.

```go
destinationFacts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	Mode: rbdmirror.ModeJournal,
}))
testcontainers.CleanupContainer(t, link)
if err != nil {
	t.Fatal(err)
}

// Journal mode needs exclusive-lock; EnableImage adds the journaling feature.
if _, err := link.SourceRBD(ctx, "create", "--size", "8M",
	"--image-feature", "layering,exclusive-lock", "volumes/disk"); err != nil {
	t.Fatal(err)
}
if err := link.EnableImage(ctx, "disk"); err != nil {
	t.Fatal(err)
}
if _, err := link.WaitReplayReady(ctx, "disk"); err != nil {
	t.Fatal(err)
}
writeData(ctx, t, link.SourceRBD, "volumes/disk") // any librbd writer
waitReplicated(ctx, t, link, "volumes/disk", "volumes/disk")
```

With pool scope, every image that has the `journaling` feature is mirrored
without `EnableImage` (which is rejected in pool scope):

```go
destinationFacts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	Scope: rbdmirror.ScopePool, // Mode defaults to journal
}))
testcontainers.CleanupContainer(t, link)
if err != nil {
	t.Fatal(err)
}
if _, err := link.SourceRBD(ctx, "create", "--size", "8M",
	"--image-feature", "layering,exclusive-lock,journaling", "volumes/disk"); err != nil {
	t.Fatal(err)
}
```

Pool scope supports journal mode only and also enrolls existing journaled
images, so quiesce their writers before creating the link.

A stopped receiver does not lose journaled writes: they wait in the source
journal and are replayed when the daemon starts again. While the daemon is
stopped, `ImageStatus` reports `ReplayReady == false` with the same image IDs,
and `WaitReplayReady` gives up after four minutes, or at the caller's earlier
deadline, and returns the last observation.

On qualified Ceph 19.2.7, 20.2.4, 20.2.5 and 21.2.1 journal receivers, `Timing:
rbdmirror.TimingProfile{JournalPolling: true}` in the `Config` sets
`rbd_mirror_journal_poll_age` to one second as an argument of the link's own
daemons before replay instances start. Default links keep native timing, the
setting ends with the daemons and is not stored in the cluster configuration,
and snapshot replay is outside the profile. See
[Fixture daemon timing](../guides/daemon-timing.md).

## Fail over and fail back between two sites

Planned failover moves the primary image from A to B and back without
`--force`. Each direction needs its own link, so each cluster runs receivers
for the other. Give each cluster one site name and keep it in both links.

```go
a, b := newCluster(ctx, t), newCluster(ctx, t)

// The receivers run on each link's destination, so each link uses its
// destination's image.
aFacts, err := ceph.FactsOf(a)
if err != nil {
	t.Fatal(err)
}
bFacts, err := ceph.FactsOf(b)
if err != nil {
	t.Fatal(err)
}
forward, err := rbdmirror.Run(ctx, bFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: a, Destination: b, Pool: "volumes",
	SourceSite: "site-a", DestinationSite: "site-b",
}))
testcontainers.CleanupContainer(t, forward)
if err != nil {
	t.Fatal(err)
}
reverse, err := rbdmirror.Run(ctx, aFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: b, Destination: a, Pool: "volumes",
	SourceSite: "site-b", DestinationSite: "site-a",
}))
testcontainers.CleanupContainer(t, reverse)
if err != nil {
	t.Fatal(err)
}
waitTransmitPeer(ctx, t, forward, "volumes", "site-b")
waitTransmitPeer(ctx, t, reverse, "volumes", "site-a")

// forward.SourceRBD and reverse.DestinationRBD run on A;
// forward.DestinationRBD and reverse.SourceRBD run on B.
const spec = "volumes/disk"
if _, err := forward.SourceRBD(ctx, "create", "--size", "8M",
	"--image-feature", "layering,exclusive-lock", spec); err != nil {
	t.Fatal(err)
}
writeData(ctx, t, forward.SourceRBD, spec)
if err := forward.EnableImage(ctx, "disk"); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, forward, spec, spec)

// Failover A -> B. Stop A's writers first.
if _, err := forward.SourceRBD(ctx, "mirror", "image", "demote", spec); err != nil {
	t.Fatal(err)
}
promote(ctx, t, forward.DestinationRBD, spec) // retries until the demotion arrives

// B is primary. Its changes reach A through the reverse link.
writeData(ctx, t, reverse.SourceRBD, spec)
if _, err := reverse.SourceRBD(ctx, "mirror", "image", "snapshot", spec); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, reverse, spec, spec)

// Failback B -> A.
if _, err := reverse.SourceRBD(ctx, "mirror", "image", "demote", spec); err != nil {
	t.Fatal(err)
}
promote(ctx, t, reverse.DestinationRBD, spec)

// A replicates to B again.
writeData(ctx, t, forward.SourceRBD, spec)
if _, err := forward.SourceRBD(ctx, "mirror", "image", "snapshot", spec); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, forward, spec, spec)
```

User snapshots taken on either side travel with the image and keep their
content through both moves. With journal mode the sequence is the same without
the `mirror image snapshot` calls; the promotion retries until the receiver
has consumed the demotion marker from the journal.

When the reverse link is created, A already has a `tx-only` peer for B, which
the forward link's daemon registered. `Run` turns it into `rx-tx`, so the
forward transmission keeps working. Site names are cluster-wide, and `Run`
never silently reconfigures existing state: using different site names for the
same cluster in the two links is an error.

## Recover from split-brain with resync

A forced promotion while the other side is still primary forks the image. Ceph
reports split-brain, and you recover by choosing one side and resynchronizing
the other. This discards the losing side's changes; it is not a merge. `link`
is a snapshot-mode link from A (source) to B (destination) with one daemon.

```go
const spec = "volumes/disk"
// The image is enabled and replicated from A (source) to B (destination).

// Fork it on purpose: stop B's receiver and force-promote B.
grace := 3 * time.Second
if err := link.Stop(ctx, &grace); err != nil { // the initial daemon
	t.Fatal(err)
}
// In snapshot mode B needs a transmit-capable peer to create its own mirror snapshots.
if _, err := link.DestinationRBD(ctx, "mirror", "pool", "peer", "set", "volumes",
	destinationPeerUUID(ctx, t, link, "volumes"), "direction", "rx-tx"); err != nil {
	t.Fatal(err)
}
if _, err := link.DestinationRBD(ctx, "mirror", "image", "promote", "--force", spec); err != nil {
	t.Fatal(err)
}
// ... both sides are primary now; write different data on A and on B ...

// Keep A: demote B, restart its receiver and wait for the split-brain report.
if _, err := link.DestinationRBD(ctx, "mirror", "image", "demote", spec); err != nil {
	t.Fatal(err)
}
if err := link.Start(ctx); err != nil {
	t.Fatal(err)
}
poll(ctx, t, "split-brain report", func() bool {
	out, err := link.DestinationRBD(ctx, "mirror", "image", "status", spec, "--format", "json")
	var status struct{ State, Description string }
	return err == nil && json.Unmarshal(out, &status) == nil &&
		strings.Contains(status.State, "error") &&
		strings.Contains(strings.ToLower(status.Description), "split-brain")
})
if _, err := link.DestinationRBD(ctx, "mirror", "image", "resync", spec); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, link, spec, spec)
```

After the resync, B holds A's data and A's snapshots, B's own snapshots are
gone, and the next mirror snapshot from A replicates normally. Snapshot
mirroring never protects writes made after the latest checkpoint, and nothing
in the module fails over automatically.

## Remove and re-create the receiving peer

`link` is a snapshot-mode link with one daemon and the replicated image
`volumes/disk`.

```go
peerUUID := destinationPeerUUID(ctx, t, link, "volumes")

// Remove the destination's receiving peer while the receiver is stopped.
grace := 3 * time.Second
if err := link.Stop(ctx, &grace); err != nil {
	t.Fatal(err)
}
if _, err := link.DestinationRBD(ctx, "mirror", "pool", "peer", "remove", "volumes", peerUUID); err != nil {
	t.Fatal(err)
}
if err := link.Start(ctx); err != nil {
	t.Fatal(err)
}
// The daemon runs, but new checkpoints no longer reach the destination.
// Existing destination data is kept.

if _, err := link.RebootstrapPeer(ctx); err != nil { // new peer with a new UUID
	t.Fatal(err)
}
if _, err := link.DestinationRBD(ctx, "mirror", "image", "resync", "volumes/disk"); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, link, "volumes/disk", "volumes/disk")
```

`RebootstrapPeer` reuses the link's setup clients. It invalidates earlier
receiver observations as soon as it reaches its first native change.
Waits that are already running never adopt the new peer, and `Namespace` views
must be bound again.
Quiescing writes and resynchronizing images stay with the caller.

## Configure mirroring before starting receivers

`NoInitialDaemons` sets up policies and the peer but starts no daemon, so you
can prepare data on the source and choose when replication begins.

```go
destinationFacts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	NoInitialDaemons: true,
}))
testcontainers.CleanupContainer(t, link)
if err != nil {
	t.Fatal(err)
}
status, err := link.ReceiverStatus(ctx) // Ready == false, no daemons
if err != nil {
	t.Fatal(err)
}
if status.Ready || len(link.Daemons()) != 0 {
	t.Fatalf("unexpected receivers: %+v", status)
}

// ... create volumes/disk and write on the source; nothing replicates yet ...

if _, err := link.AddDaemon(ctx, "receiver"); err != nil {
	t.Fatal(err) // a non-nil daemon returned with the error is still owned by link
}
if _, err := link.WaitReceiverReady(ctx); err != nil {
	t.Fatal(err)
}
waitTransmitPeer(ctx, t, link, "volumes", "destination")
if err := link.EnableImage(ctx, "disk"); err != nil {
	t.Fatal(err)
}
if _, err := link.SourceRBD(ctx, "mirror", "image", "snapshot", "volumes/disk"); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, link, "volumes/disk", "volumes/disk")
```

The link still owns its setup containers. `Daemons()` is empty and the
embedded container is nil until the first `AddDaemon`. A freshly configured
link differs from one whose daemons ran and were removed: the source does not
know the destination as a transmit peer until a daemon has connected, which is
why the example waits for it before enabling the image. Pool scope with
journaled images needs neither `EnableImage` nor a mirror snapshot. The option
controls only this link's daemons; it does not prove that no other
`rbd-mirror` serves the pool.

## Run several receivers and survive the loss of one

Two receivers share the receiving peer and take part in Ceph's leader
election. The condition stops the leader; the verification states the
expected cohort with `expect.Receivers`.

```go
destinationFacts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	DaemonCount: 2, // daemons "a" and "b"
}))
testcontainers.CleanupContainer(t, link)
if err != nil {
	t.Fatal(err)
}
baseline, err := link.WaitReceiverReady(ctx)
if err != nil {
	t.Fatal(err)
}

// Stop the leader and wait until the survivor leads alone.
leader, survivor := baseline.LeaderDaemonName, "a"
if leader == "a" {
	survivor = "b"
}
var stopped *rbdmirror.Daemon
for _, d := range link.Daemons() {
	if d.DaemonName == leader {
		stopped = d
	}
}
grace := 3 * time.Second
if err := stopped.Stop(ctx, &grace); err != nil {
	t.Fatal(err)
}
if _, err := link.WaitReceiverReady(ctx, survivor); err != nil {
	t.Fatal(err)
}

// The whole cohort: the survivor leads in its original container, and the
// stopped member is still a member that does not run.
cohort, err := link.ReceiverStatus(ctx)
if err != nil {
	t.Fatal(err) // a failed query is never a mismatch
}
result, err := expect.Receivers{
	Select: []expect.ReceiverDaemon{
		{Name: survivor, Baseline: baseline.Daemons[survivor], Running: true},
		{Name: leader, Baseline: baseline.Daemons[leader]},
	},
	Leader: survivor,
}.Evaluate(cohort)
if err != nil {
	t.Fatal(err) // an invalid expectation or a malformed observation
}
if !result.Matched {
	t.Fatal(result)
}

// Start the stopped receiver again: same container, new native instance.
if err := stopped.Start(ctx); err != nil {
	t.Fatal(err)
}
restarted, err := link.WaitReceiverReady(ctx)
if err != nil {
	t.Fatal(err)
}
result, err = expect.Receivers{
	Select: []expect.ReceiverDaemon{
		{Name: leader, Baseline: baseline.Daemons[leader], Running: true, NewInstance: true},
		{Name: survivor, Baseline: baseline.Daemons[survivor], Running: true},
	},
	Ready: true,
}.Evaluate(restarted)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}
```

Without names, the stopped daemon stays expected and the wait never succeeds.
While the stopped member is still in the native election, the wait keeps
polling until Ceph drops it. Add a replacement with `AddDaemon` and start a
new wait afterwards; an ongoing wait does not adopt new daemons.

About the expectation:

- A `Baseline` from an earlier observation pins the daemon's container, so a same-name replacement does not match. `NewInstance` requires a native instance other than the baseline's, as after a restart of the same container.
- `Leader` names the running daemon that must claim its own instance as leader, and every selected running receiver must report that instance. `Ready` requires the observation's own `Ready` verdict and lists each daemon problem that prevents it; a stopped selection cannot be combined with `Ready`. `Exact` also refuses cohort members the selection does not name and foreign instances, which are those the observation could not attribute to the fixture's daemons.
- Unlike `WaitReceiverReady`, which waits for one readiness verdict, an expectation also states non-ready conditions, such as the survivor leading while the stopped member is still in the cohort. A match is about discovery and leader election only: it does not prove that an image replays or that a write arrived.
- `Evaluate` reads only its arguments. Polling, retries and assertion failures stay with the test.

## Follow image replay while its receiver restarts

`WatchImage` reports the changes of the same observation as `ImageStatus`
while a condition runs, and `expect.MirrorImage` states which observation
counts as recovered: the same image pair, replayed by the same daemon through
a new receiving instance. `link` is a snapshot-mode link with one daemon (`a`)
and the enabled image `disk`.

```go
replay, err := link.WaitReplayReady(ctx, "disk")
if err != nil {
	t.Fatal(err)
}
watch, err := link.WatchImage(ctx, ceph.WatchConfig{Interval: 2 * time.Second}, "disk")
if err != nil {
	t.Fatal(err)
}
defer func() { _ = watch.Stop() }() // before the mirror's cleanup
<-watch.Events()                    // the baseline; receive it before the change

// Restart the receiver that replays the image.
grace := 3 * time.Second
if err := link.Stop(ctx, &grace); err != nil {
	t.Fatal(err)
}
if err := link.Start(ctx); err != nil {
	t.Fatal(err)
}

want := expect.MirrorImage{Select: replay, Replaying: true, Daemon: "a", NewInstance: true}
recovered := false
for event := range watch.Events() {
	if event.Kind == ceph.WatchGap {
		continue // a failed read has a nil Payload
	}
	result, err := want.Evaluate(*event.Payload)
	if err != nil {
		t.Fatal(err) // an invalid expectation or a malformed observation
	}
	if result.Matched {
		recovered = true
		break
	}
	t.Log(result) // names each identity or replay field that differs
}
if !recovered {
	t.Fatal(watch.Stop()) // the watch ended before the replay recovered
}
// ... take a mirror snapshot and compare the destination data ...
```

What the watch and the expectation pin:

- The baseline is buffered before `WatchImage` returns and pins the source image ID, the global mirror ID and the destination image ID. A stopped reporting process, a changed native replay state and another instance reporting the replay are events. A source or destination image replaced under the same name, disabled mirroring, a changed pool or policy and a terminated mirror or cluster end the watch.
- With an earlier observation as `Select`, the expectation compares the namespaces and image name, and pins the mode and the image identities, so a re-created image of the same name does not match. `Replaying` requires `ReplayReady`, the native state `up+replaying`, both sides enabled, a primary source and a non-primary destination. `Replaying: false` requires only that `ReplayReady` is false.
- Neither the watch nor the expectation proves that a particular write or mirror snapshot arrived: compare the destination data afterwards.
- `WatchReceivers` follows the receiver cohort in the same way, and each `Daemon` has `InterruptPeerLink`, which disconnects that receiver from the source's public network in bridge mode while it keeps running. The fixture restores outstanding interruptions during cleanup. The lifecycle every watch shares is in [watching state](../guides/contexts-and-cleanup.md#watching-state).

## Mirror several namespace pairs with one set of daemons

One link owns the daemons and the peer for a pool. Additional namespace pairs
in the same pool are configured with native commands and observed through
`BindNamespace`. Different source and destination namespace names need
Ceph 20; on Ceph 19 (Squid) `Run` fails with `ceph.ErrUnsupported`.

```go
// The namespaces exist on both clusters (rbd.CreateNamespace on each).
destinationFacts, err := ceph.FactsOf(destination)
if err != nil {
	t.Fatal(err)
}
owner, err := rbdmirror.Run(ctx, destinationFacts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
	Source: source, Destination: destination, Pool: "volumes",
	SourceNamespace: "app", DestinationNamespace: "app-replica",
}))
testcontainers.CleanupContainer(t, owner)
if err != nil {
	t.Fatal(err)
}

// A second pair with the same site names and an explicit remote namespace.
if _, err := owner.SourceRBD(ctx, "mirror", "pool", "enable", "--site-name", "source",
	"volumes/batch", "image", "--remote-namespace", "batch-replica"); err != nil {
	t.Fatal(err)
}
if _, err := owner.DestinationRBD(ctx, "mirror", "pool", "enable", "--site-name", "destination",
	"volumes/batch-replica", "image", "--remote-namespace", "batch"); err != nil {
	t.Fatal(err)
}

view, err := owner.BindNamespace(ctx, "batch", "batch-replica")
if err != nil {
	t.Fatal(err)
}
if _, err := view.WaitReceiverReady(ctx); err != nil {
	t.Fatal(err)
}
if _, err := owner.SourceRBD(ctx, "create", "--size", "8M", "volumes/batch/disk"); err != nil {
	t.Fatal(err)
}
if _, err := owner.SourceRBD(ctx, "mirror", "image", "enable", "volumes/batch/disk", "snapshot"); err != nil {
	t.Fatal(err)
}
if _, err := view.WaitReplayReady(ctx, "disk"); err != nil {
	t.Fatal(err)
}
waitReplicated(ctx, t, owner, "volumes/batch/disk", "volumes/batch-replica/disk")
```

The two native commands are your own writes; they can leave partial
configuration if the second one fails, and nothing rolls them back.
`BindNamespace` only reads. A view has the same observation and watch methods
as the link for its scope, and separate views can become ready at different
times; their results are not one atomic observation.

## Pitfalls

- Wait until the source lists the destination as a transmit peer (`waitTransmitPeer`) before taking snapshot checkpoints you rely on.
- Retry a non-forced `promote` until a demotion has propagated.
- Name the survivors when waiting for receivers while one is stopped.
- `Terminate` of the link leaves the mirroring policies, peers and Cephx users in the clusters. Register the clusters' cleanup first and the link's after, so the link is terminated first, and terminate a non-nil link even after an error.
- Both clusters must use the same network mode. Two clusters plus daemons need noticeably more memory; in a small Docker VM run multi-cluster tests one at a time.
