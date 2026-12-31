# API purpose and purpose tags

Each public operation prepares conditions for a test or helps it inspect
the result. Use the [fixture boundary](../concepts/api-purpose.md) to decide
which side owns an operation. When adding a function or method, follow
[Tagging an API](#tagging-an-api).

## Purpose tags

A purpose tag names one test purpose an API serves. One API often serves
several, so every public function and method carries one or more tags. Types and
constants follow the API that uses them. The directive spelling of each tag is
given in parentheses.

Purpose tags are documentation and review aids. They are unrelated to Go
build tags.

**Boundary rule:** an API must pass the "belongs" test of at least one of its
tags. An API that passes none is outside the boundary.

| Tag | Definition | Belongs when | Does not belong when |
| --- | --- | --- | --- |
| **Construction** (`construction`) | Creates the disposable cluster, a service on it, or a resource in it, in the state the test needs before the SUT runs. | It establishes a precondition the test cannot get from the SUT, and the fixture owns what it creates. | It adopts arbitrary existing state as if the fixture owned it, or provisions something only a production deployment needs. |
| **Condition** (`condition`) | Moves an existing fixture into an abnormal, transitional or reconfigured state (a fault, a failover, a policy change) that the test wants the SUT to meet. | The state is a scenario a test asserts the SUT's reaction to, and the API records what it changed when undo is possible. | It is an operational procedure with no test scenario, or it changes state without recording how to undo it when undo is possible. |
| **Observation** (`observation`) | Reads native state, or waits for it, so the test can assert the expected result. It never changes Ceph state. | It reports exactly what Ceph says, with the identity checks needed to trust it, or waits for a stated native condition. | It reinterprets or summarizes beyond what an assertion needs, or mutates while observing. |
| **Hand-off** (`handoff`) | Gives the SUT or a test client what it needs to talk to the fixture: configuration, keyrings, endpoints, credentials, a prepared client container. | The SUT would otherwise have no way to reach the fixture as a real client. | It performs the SUT's work for it (a client library wrapper, a data-path helper). |
| **Native access** (`native`) | Runs a native Ceph, RBD, radosgw-admin or admin-socket operation inside an owned container, for what the typed API does not cover. | It keeps the fixture's scope (realm, zone, identity, container ownership) and its timeout and output limits. | It lets the caller override the fixture's scope or connection, or it becomes the typed API's replacement. |
| **Evidence** (`evidence`) | Collects material for investigating a failed test: diagnostics, crash metadata, packet captures, redaction. | It is bounded, redacts secrets, and does not change what the test observed. | It is a monitoring or export feature for a running service. |
| **Lifetime** (`lifetime`) | Ends or releases what the fixture owns: termination, test-cleanup registration, removal of fixture-created resources, restoration of a changed state. | It removes or restores only what the fixture created or changed, in an order that keeps the cluster consistent. | It deletes caller or native state the fixture did not create. |

Two tagging notes:

- A handle's `Restore`, `Resume` or `Stop` carries the tags of the call that
  returned the handle, plus **Lifetime**.
- A `Remove` of a member (MON, MGR, OSD, MDS, gateway, mirror daemon) is
  **Condition** + **Lifetime**: the test may use it to cause a member loss, and
  it also releases what the fixture owns. A `Remove` of a plain
  fixture-created resource (pool, subvolume, user, namespace) is **Lifetime**.

## Judging borderline APIs

These rules decide the cases that the tag tests alone leave open. The reason a
particular API is kept belongs in that API's own doc comment, not here.

- A method that only forwards to another public API, or a shortcut that works
  for one configuration only, is refused; keep the one general form.
- A check that only another package of this module needs is internal (a hook
  under `internal/`), not public API.
- An observation of internal state is acceptable when a test needs it to tell
  apart two outcomes it must judge.
- An operation that looks operational (backup and restore, schedules, period
  pulls) belongs when it seeds a precondition, performs a condition step, or
  reads back what the SUT wrote, and only with the restrictions a fixture
  needs.
- Two near-identical waits or reads may both exist only when their acceptance
  conditions differ, and each one's doc comment states the difference.
- A pure evaluation of a captured observation against a condition the test
  states, with an explanation of each mismatch, goes in the `expect` package
  of the Ceph service the observation belongs to: `ceph/expect` for
  `ceph.OSDState`, `cephfs/expect` for `cephfs.FilesystemStatus` and `mirror.DirectoryAssignments`
  as well as session, snapshot schedule and subtree observations,
  `rbd/expect` for `mirror.ImageStatus`, `rgw/expect` for
  `rgw.UserUsage`, `rgw.BucketStats`, `multisite.SyncStatus` and
  `notification.QueueSnapshot`. A service has one `expect` package,
  so its extensions (such as `rbd/mirror`) do not get their own; the
  evaluation names say which extension they read (`MirrorImage`), and an
  `expect` package exists only once the service has an evaluation. The
  dependency runs from `<service>/expect` to the service and its extensions,
  never back, and no central package imports every service. The observation type, its query,
  its readiness wait and its Watch stay with the service. An evaluation has
  one `Evaluate` that does no I/O, wait or retry and needs no `testing.T`. An
  invalid expectation is `ErrInvalidRequest`, and a malformed observation is
  an error, not a mismatch. A new evaluation needs a repeated condition in
  real tests that it states exactly; polling, retries and assertion helpers
  stay with the test.
- [Packet capture](capture.md#checking-one-segment) observes one bridge endpoint independently of the Ceph service.
  `capture` collects and settles the session and owns `capture.Report`.
  `capture/expect` depends on `capture` and checks selected evidence from one report with `Segment.Evaluate` (`evidence`).
  It neither reads the file nor interprets packets.
  The caller controls the workload, accounts for gaps across restarts and judges the service.

## Tagging an API

Each exported function, and each exported method of an exported type, ends its
doc comment with one directive:

```go
// AddOSD registers, formats and starts a new OSD ...
//
//purpose:construction,condition
func (c *Container) AddOSD(ctx context.Context, opts ...OSDOptions) (*OSDContainer, error)
```

- Write `//purpose:` with no space after `//`, then the tags in lowercase,
  separated by commas without spaces, in the order of the table above
  (construction, condition, observation, handoff, native, evidence,
  lifetime).
- go doc and pkg.go.dev do not show directive lines, and gofmt keeps a
  directive at the end of the doc comment, so the tag does not change the
  rendered documentation.
- Methods whose contract is an interface they implement carry no directive:
  `String`, `GoString`, `Format`, `Error`, `Unwrap`, `Is`, `As`, and
  `Customize`, which makes an option carrier a
  `testcontainers.ContainerCustomizer`.

`TestExportsDeclarePurposeTags` in `internal/apiinventory` enforces this: one
directive per exported function or method in scope, as the last doc line, with
known tags, each once, in that order, and no purpose directive anywhere else.
Because the tag sits with its declaration, two changes to different APIs never
edit the same line.

## Adding or changing an API

A new or changed public function or method states its purpose tags in its
`//purpose:` directive and in the pull request. It must pass the "belongs" test
of at least one of its tags. A proposal that passes none, such as a
service-operation API or a convenience that only repeats what the SUT, the test
or a `native` API already does, is refused. An existing API that passes none
is deprecated and later removed under the
[compatibility policy](../contributing/releasing.md#deprecation-and-grace-period),
unless one of the rules in "Judging borderline APIs" applies; the reason then
goes in that API's doc comment. A released API is never removed without that
deprecation.

## Handle identity and watches

Treat exported identity fields as read-only. Keep the returned handle for
the lifetime of the resource. Treat the DaemonName field as read-only for named daemons. OSD IDs remain
numeric. Use the existing accessors for handles with private identity. Editing a filesystem or MDS descriptor can fail its identity
check. A gateway checks the registered pointer after a name lookup. Manager
operations can select by the edited name. Placement descriptors, fault leases
and CephFS mirror descriptors keep their private selectors. Obtain a new
handle from the fixture to select another resource.

New watch functions take the configuration immediately after the receiver or
parent. Use Payload for the observed value. A gap has a nil Payload and
an error. Retain the last observation separately if a comparison must span
a gap. WatchImageClients and WatchTopicQueue use this argument order.
