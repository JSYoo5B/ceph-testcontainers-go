# Fault and condition reproduction

Condition steps reproduce an operational situation the SUT must survive: a
down, frozen or slow OSD, held recovery, a slow or cut network path, a failing
device, a full cluster, a scrub error, a fenced or frozen client, a refused
connection mode. Keep the handle for reversible faults and restore it before checking recovery.
One-shot changes such as injected replica damage need explicit repair. Fault
injection exists to reproduce conditions, not to stress the cluster.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs. The test binary needs a
longer [`-timeout`](README.md#give-the-test-binary-enough-time) for that:

```go
// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
// ends the process first, without the error of the wait and without cleanup.
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the common fixture below (`cluster`,
`client`, `observer`).

The packages split the work:

- [`fault`](../guides/fault.md)
  changes how a container or a path behaves: `Pause`, `ApplyCPULimit`,
  `InterruptNetwork`, `ApplyNetworkProfile`, `ApplyZoneProfile` and the
  one-shot `InjectObjectDataError`.
- [`fault/blockio`](../guides/fault-blockio.md)
  delays or fails the main device of an OSD it owns.
- [`override`](../guides/override.md)
  changes a policy or admission state: `AddBlocklist`, `SetOSDFlag`,
  `SetFullRatios`, `SetConfig`, `SetMessengerPolicy`, `SetDebugLevel` and
  `SetMGRModule`.
- [`ceph`](../guides/cluster.md)
  keeps the daemon controls (`Stop`, `Start`, `SetIn`), placement
  (`Pool.SetPlacement`, `Pool.OverridePGPrimary`), the scrub helpers and the
  read-only `Observer`.

`fault` handles are restored by the cluster's `Terminate`; `override`
handles are not, because the change ends with the disposable cluster. Every
`override` function returns a non-nil handle, so its `Restore` can be registered
before the error is checked. A `fault` handle can be nil after a refusal, and a
non-nil one returned with an error must still be restored.

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Choose a scenario

- [OSD availability, relocation and placement](fault-osd.md)
- [Packet shaping, partitions and messenger faults](fault-network.md)
- [Device faults, full ratios and scrub repair](fault-storage.md)
- [Fencing, watcher timeouts, connection policy and debugging](fault-client.md)

## Common fixture

```go
cluster, err := ceph.Run(ctx, cephImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// The SUT's process runs in a client container with the cluster's
// configuration and admin keyring.
client, err := testcontainers.Run(ctx, cephImage, cluster.WithClient(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "app", Application: "rados", PGNum: 1, Replicas: 2,
}); err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
```

The scenarios use two helpers. `restoreOnCleanup` registers the undo step of a
condition for the end of the test. Cleanups run in reverse order, so it runs
before the cluster is terminated. A scenario that checks the recovery also calls
`Restore` in its body. The later call then has nothing left to do.

`waitForHealthCheck` waits until a health check is reported or `ctx` ends.
Health and placement reports lag behind the event that caused them, so poll
them under a deadline instead of asserting once.

```go
// restoreOnCleanup calls restore when the test ends. The test's own context has
// ended by then, so the call gets a fresh one with its own limit.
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

func waitForHealthCheck(ctx context.Context, cluster *ceph.Container, code string) error {
	observer, err := ceph.Observe(cluster)
	if err != nil {
		return err
	}
	for {
		health, err := observer.HealthDetails(ctx)
		if err != nil {
			return fmt.Errorf("wait for health check %s: %w", code, err)
		}
		if _, ok := health.Checks[code]; ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for health check %s: %w", code, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}
```
