# Best practices

Choose a scenario by the behavior you want to check. Prepare the fixture
independently, give your application its connection details, introduce a
condition if needed and verify what the application left in Ceph before
cleanup. Replace illustrative command-line clients with your own code.
For examples that use `cephImage`, select an image once in the test package.

```go
const cephImage = "quay.io/ceph/ceph:v20.2.6"
```

Keep release-specific observations tied to the version stated in the scenario.
The [user guides](../guides/README.md) explain the individual operations.

## Give the test binary enough time

The recipes bound their own work, usually to 15 minutes. `go test` has a limit too: 10
minutes by default, for all tests of a package together. When that limit passes first,
the process panics. The test then does not report what it waited for, no cleanup runs
and the containers stay behind until the Testcontainers reaper removes them.

Pass a longer limit to every run of a test that uses a recipe, also in CI:

```sh
go test -run '^TestService$' -timeout=30m .
```

The 30 minutes cover one test: the 15 minutes of `ctx`, one helper call that started
shortly before they ended and has a limit of its own, and the cleanup. Tests of one
package that run one after another need the sum of their limits.

## Establish a baseline

- [Cluster basics](ceph-cluster-basics.md) — restrict client access, choose placement and replace daemons.
- [Verification and diagnostics](verification-and-diagnostics.md) — capture observations, evaluate them and retain evidence on failure.

## Exercise a service

- [RBD](rbd.md) — isolate clients, transfer a lock and restore a backup.
- [RBD mirroring](rbd-mirror.md) — follow replay through failover and resynchronization.
- [CephFS](cephfs.md) — test quota enforcement, consistent snapshots and session loss.
- [CephFS mirroring](cephfs-mirror.md) — verify a directory after link or daemon loss.
- [Object gateways](rgw-s3.md) — exercise S3 and Swift clients, notifications and placement.
- [Multisite](rgw-multisite.md) — test replication, sync policies and metadata failover.
- [Manager modules and Dashboard](manager-modules-and-dashboard.md) — check clients of MGR services across failover.

## Reproduce a failure

- [Fault scenarios](fault-and-condition-reproduction.md) — choose between a silent daemon, a slow device and a broken link.
- [Messenger client tests](../guides/messenger-client-fixtures.md) — exercise client behavior against native daemons.
