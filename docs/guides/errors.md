# Classified errors

## Introduction

A test can respond differently to each reason a fixture call fails.

- The request is invalid or the fixture's state forbids it.
- The target's Ceph release lacks the feature.
- The fixture leaves a compatibility path unimplemented.
- The image lacks a required tool or the caller omitted an optional extension.
- The Docker engine, host or kernel cannot provide what the operation needs.
- The native command ran and failed.

Use `errors.Is` to match the six categories and `errors.As` to read typed
details. Avoid matching error text.
This guide explains the categories, the details they carry and how to write
tests that hold on every supported release. Parse/readback failures and
unknown outcomes can still be unclassified; the categories do not cover every
error.

## The categories

| Category | Meaning | Examples |
| --- | --- | --- |
| `ceph.ErrInvalidRequest` | Refused: malformed arguments, or an operation that the state of the cluster or of the selected resource forbids | an empty pool name, a terminated cluster, a container that the cluster neither owns nor has attached, a resource that was replaced outside the fixture |
| `ceph.ErrUnsupported` | The Ceph of the relevant target lacks the feature | an `aes256k` key on an essential image whose `ceph-authtool` has no `--key-type`, RBD namespace mapping to a Squid cluster |
| `ceph.ErrNotImplemented` | The fixture deliberately leaves a path unimplemented | Sampling pending RGW notifications before Reef 18.2.5 |
| `ceph.ErrImageCapability` | The image lacks an executable or runtime, or an optional extension was not selected or does not meet its contract | `RunNativeCommand` on a container without `python3`, a netem helper image without `tc` |
| `ceph.ErrEnvironmentUnavailable` | The engine, host, kernel or container permissions cannot provide what the operation needs; the image may be valid | host networking disabled on Docker Desktop, a helper without `NET_ADMIN`, a kernel without netem, an engine that cannot be reached |
| `ceph.ErrNativeFailure` | A native command ran and failed | `ceph osd pool get missing size` exits with `ENOENT` |

The categories are disjoint for a single failure. An error joined from
several failures, such as a failed change and a failed restoration, can match
several.

For a topic without a persistent queue, `notification.Queue` returns an error
that matches both `notification.ErrNotPersistent` and `ceph.ErrInvalidRequest`
with `errors.Is`.

`ErrInvalidRequest` names the reason for a refusal, not when it happened. A
refusal by argument validation or by a documented preflight comes before any
change: `WithAuthConfig` key-type validation and `rbdmirror.Run` namespace mapping
checks refuse unsupported features before changes, and extension capability
checks run before the fault is applied. A refusal found in a later step can
follow changes of earlier steps: `dashboard.Start` installs the certificate
and key before it refuses an existing account of the same name, and returns
a partial handle with that error. So the category alone does not establish
that nothing changed, and an image or environment error during a later step
is not a promise to roll back the entire fixture either. Keep a non-nil partial handle and follow the
operation's recovery contract. A Dashboard handle supports `Restore`. For an
unconfirmed CephFS subvolume snapshot, pass the names from the descriptor
to `subvolume.SnapshotInfo` to inspect the current native metadata.
Once a native command has been sent, a lost reply leaves its effect unknown:
the command may have run, as when Docker answers the final inspection of an
exec after the command finished. Such a failure keeps Docker's error, and is
`ErrEnvironmentUnavailable` for a failure of the engine or matches no
category for a container that disappeared or stopped; neither says that the
command did not run.

The narrower errors of the module belong to a category:
- `ceph.ErrInvalidRequest` includes `krbd.ErrMappingLost` and refusals matching `kernelclient.ErrUnresolved`.
- `ceph.ErrEnvironmentUnavailable` includes `ceph.ErrHostNetworkUnavailable`, `fault.ErrNetemPermissionDenied`, `fault.ErrNetemKernelUnsupported`, `capture.ErrPermissionDenied` and engine lock failures matching `kernelclient.ErrBusy`.
- `ceph.ErrImageCapability` includes `fault.ErrNetemImageUnsupported` and `capture.ErrImageUnsupported`.
- `ceph.ErrNativeFailure` includes `capture.ErrFailed`.

Both forms match:

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := ceph.Run(ctx, image, ceph.WithHostNetwork())
testcontainers.CleanupContainer(t, cluster)
switch {
case errors.Is(err, ceph.ErrHostNetworkUnavailable): // also ErrEnvironmentUnavailable
	t.Skip("host networking is not usable here:", err)
case err != nil:
	t.Fatal(err)
}
```

## Reading the details

`*ceph.OperationError` carries a category in `Kind` and what identifies the
failure:

| Field | Content |
| --- | --- |
| `Op` | The operation, when the cause's text does not already name it |
| `Target` | The container or cluster, such as `control` (the control container), `osd.2`, `gateway default`, `destination cluster`, `source setup client` or `zone destination` |
| `Version` | The Ceph release observed on `Target`, when it matters |
| `Image` | The immutable ID of `Target`'s image, when the fixture read it |
| `Capability` | The missing fixture path, native feature or tool, such as `ceph-authtool --key-type` or `python3` |
| `Err` | The cause, which `errors.Unwrap` returns |

```golang
_, err := cluster.CreateClient(ctx, "modern", ceph.ClientCaps{Mon: "allow r"},
	ceph.ClientOptions{}.WithKeyType(ceph.CipherAES256K))
var failure *ceph.OperationError
if errors.As(err, &failure) && failure.Kind == ceph.ErrUnsupported {
	t.Logf("%s (Ceph %s) lacks %s", failure.Target, failure.Version, failure.Capability)
}
```

Unset fields were not known or do not apply. The error's text contains the
operation, the cause and the target, version and image, but never command
arguments, raw native output or credentials.

## Fixture implementation gaps

For a single refusal, distinguish a missing fixture path from an established
limit of the target. For example, a caller can report which side needs work:

```golang
var op *ceph.OperationError
if errors.As(err, &op) {
	switch {
	case errors.Is(err, ceph.ErrNotImplemented):
		t.Logf("%s on %s (Ceph %s) needs fixture support for %s",
			op.Op, op.Target, op.Version, op.Capability)
	case errors.Is(err, ceph.ErrUnsupported):
		t.Logf("%s (Ceph %s) lacks %s", op.Target, op.Version, op.Capability)
	}
}
```

A timeout, missing test expectation or unknown outcome cannot establish a
fixture gap. A command that exits with `ENOSYS` remains a native failure.
When a fixture can identify a deferred path before mutation, it should
refuse before changing state. Check the operation's contract for cleanup.

## Native failures

A module command that runs and exits nonzero returns a `*ceph.NativeFailure`:
`cluster.Ceph`, the RBD, RGW and CephFS operations, `rbdmirror.Container.SourceRBD`,
`multisite.Fixture.ZoneAdmin` and the other helpers that run Ceph's tools.

| Field | Content |
| --- | --- |
| `Program` | The program, such as `ceph` or `rbd`, without its arguments |
| `ExitCode` | The exit code |
| `Errno` | The error code that the tool printed, such as `ENOENT`, or empty |
| `Reason` | The tool's own explanation, at most `ceph.MaxNativeFailureReason` bytes |

`Errno` comes from what the tool printed: the `Error ENOENT:` that starts a
line of the `ceph` CLI, or the last `(2) No such file or directory` of a line
of `rbd`, `rados` and `radosgw-admin`, which print the errno after the names
of the request. A number is taken only with its own errno text. It is never
guessed from the exit code, because not every tool exits with its errno. `errors.Is` also matches the standard library's
file errors:

| Errno | Also matches |
| --- | --- |
| `ENOENT` | `fs.ErrNotExist` |
| `EACCES`, `EPERM` | `fs.ErrPermission` |
| `EEXIST` | `fs.ErrExist` |

```golang
_, err := cluster.Ceph(ctx, "osd", "pool", "get", "missing", "size")
if !errors.Is(err, fs.ErrNotExist) {
	t.Fatalf("a missing pool returned %v", err)
}
```

`Reason` is the tool's error output without Ceph's log lines, which start
with a timestamp, joined with `; `: the tools often print the cause on one
line and a generic summary on the last, as in `start snapshot 'baseline' does
not exist in the image, aborting; rbd: import-diff failed: (22) Invalid
argument`. Keys, the secrets that `diagnostics.Redact` recognizes and the
complete value of a credential option (`--secret-key <value>`,
`--key=<value>`) or of a quoted credential field (`SECRET_KEY='<value>'`,
`"password": "<value>"`) are replaced, and control characters are removed.
A credential value is one shell word, quotes and escapes included; a value
whose quote does not close is replaced to the end of the line.
It can name resources of the request, such as a pool. Some operations hide
native output entirely, such as Cephx identity changes, configuration
overrides, RGW administration and the FSID-pinned observations
(`Pool.Usage`, `Pool.PGs`, `Observer.HealthDetails` and
`Observer.FullRatios`); their errors keep a `*NativeFailure` without
`Reason`. For example, a missing RGW bucket can produce exit code 2
with an empty `Errno`. A missing notification topic whose diagnostic identifies
`ENOENT` produces an error that matches `fs.ErrNotExist`.

`RunNativeCommand` is different: it returns a nonzero exit as
`NativeCommandResult.ExitCode`, not as an error, so that your own oracle
decides what an exit means. Its errors are about running the command:

| Failure | Category |
| --- | --- |
| A malformed `NativeCommand`, a container that the cluster neither owns nor has attached, a stopped or paused container | `ErrInvalidRequest` |
| A container without `python3`, which runs the supervisor, or a program that does not exist or is not executable | `ErrImageCapability` |
| A program that could not be started for want of a process or memory, or because a security policy refused it | `ErrEnvironmentUnavailable` |
| Another failure of Docker | `ErrEnvironmentUnavailable` |
| A container that disappeared or stopped after the command was sent | none: the command may have run |
| A timeout or truncated output (`ErrNativeCommandIncomplete`), a canceled call, a command that could not be confirmed as stopped | none; see below |

## Missing fixture paths

`ErrNotImplemented` names a missing fixture path in `OperationError.Capability`.
Examples include reading generic RBD mirror per-image groups without
`counter schema`, sampling pending RGW notifications without `topic dump`,
and resolving a frozen snapshot without a unique UUID directory.
Unqualified daemon timing profiles also return `ErrNotImplemented`. Before
Ceph 18, RGW lacks both incremental sync poll options (`ErrUnsupported`).
The [Quincy file benchmark](osd-startup-benchmark.md#quincy-file-size-checks)
returns `ErrUnsupported` up to 426 MiB with fixture tuning.

## Unsupported features

`ErrUnsupported` means the target lacks a capability the request needs.
Preflight can establish this from the following evidence:

- **The target's own tools**, when they reveal the feature. The control
  image's `ceph-authtool` decides whether `WithAuthConfig` and `CreateClient` can
  generate `aes256k` keys, whatever its release number says: a patched older
  image with `--key-type` works, and a stripped newer one without it is
  refused. For RBD namespace mapping, `rbd` must list `--remote-namespace`
  both in each setup client and in each cluster's client toolkit, whose
  release the cluster's daemons run. Stock Squid lacks mapping in
  `rbd-mirror`, `cls_rbd` and `librbd`.
- **A documented limit of the release** that no tool reveals. Squid RGW
  matches ACL grants by user ID only. In a user-mode pipe for an account
  principal, grants to the account ID leave each source fetch failing with EPERM.

Some checks require a running target. Dual-stack admission checks the
addresses published after daemons start, during initial cluster startup and
when adding a manager. Keep any returned partial handle and arrange its
cleanup even when the error is `ErrUnsupported`.

Each side of a link is judged on its own: a mirror between a Tentacle source
and a Squid destination is refused with `Target` `destination cluster` and
`Version` `19.2.5`, and a multisite pipe with the release of the zone that
lacks the feature. The refused request changes nothing on either side.

Some features are established by the refused read itself. When a
`cephfs-mirror` daemon has no `counter schema` command, it keeps no mirror
counters either, and `PeerCounters` returns `ErrUnsupported`. Another
failure of the same command stays a `*NativeFailure`.

An absent optional command is not an unsupported release. A command that
Ceph rejects is a `*NativeFailure`, also when the reason is a known bug of a
release: the module never turns a failed request into a version refusal by
assumption.

## Image capabilities and optional extensions

The default features use only what the official `quay.io/ceph/ceph` image
ships. When a module command finds that a program is missing from the image,
Docker cannot start it, and the error is `ErrImageCapability` with the
program in `Capability`.

Optional extensions, such as the netem helper of `ApplyNetworkProfile` and
the packet-capture helper of `capture.Start`, are selected explicitly and
checked before anything changes. The category identifies which prerequisite or operation failed.

| Case | Category | Narrower error |
| --- | --- | --- |
| The extension is not selected (`NetworkProfile.HelperImage` or `capture.Request.HelperImage` is empty) | `ErrImageCapability` | |
| The selected image does not meet the extension's contract | `ErrImageCapability` | `fault.ErrNetemImageUnsupported`, `capture.ErrImageUnsupported` |
| A running bridge target has no `NetworkSettings.SandboxID` for tracking its namespace | `ErrEnvironmentUnavailable` | |
| The target uses host, none or another container’s network namespace | `ErrInvalidRequest` | |
| The tools work, but the engine denies a permission or the kernel lacks a module | `ErrEnvironmentUnavailable` | `fault.ErrNetemPermissionDenied`, `fault.ErrNetemKernelUnsupported`, `capture.ErrPermissionDenied` |
| The extension's native command ran and failed | `ErrNativeFailure` | `*NativeFailure` of `tc`, `capture.ErrFailed` |

For kernel RBD and CephFS, a lease helper that exits during acquisition
reports its exit status and available output. A permission error creating
the lease calls for a writable state directory on the engine host and
privileges in the initial user namespace. Changing directory permissions
alone cannot give a rootless engine those privileges. Terminate the
returned helper even when acquisition failed. No unmap or unmount is
needed before a lease was acquired.

Nothing installs a missing tool or falls back to another mechanism.

## Errors outside the categories

Counter reads report `ceph.ErrCounterMissing` for a group without current
rows, `ceph.ErrSampleChanged` when the source or row set changes, and
`ceph.ErrCounterMalformed` for inconsistent data or schema.
A restart or stop of the sampled daemon during the read is a change of the source.
`OSDContainer.EffectiveConfig` and `rgw.Gateway.EffectiveConfig` report a process change with `ceph.ErrSampleChanged` too, and `Observer.CRUSHHierarchy` reports an OSDMap epoch or OSD identity change with it.
`MonitorContainer.LocalStatus` reports a monitor generation change with the same error.
`cephfs.Filesystem.SubtreeAuthority` reports it when the directory or active MDS membership changes.
`snapschedule.Lease.SnapshotListing` reports it when the schedule's state or the directory changes.
A daemon that is not running when a counter read or `EffectiveConfig` starts is refused with `ceph.ErrInvalidRequest` and does not match `ceph.ErrSampleChanged`.
`ceph.ErrCounterUnsupported` means the requested group has no distribution.
On Ceph 19.2.7, 20.2.5 and 21.2.0, the MON's `mon` group appeared in
`perf dump` without rows in `perf histogram dump`, while the OSD's `osd`
group appeared in both. This group-level absence does not match
`ceph.ErrUnsupported`.

Some errors keep their own contracts and match no category:

- `context.Canceled` and `context.DeadlineExceeded`: a call that `ctx` ended
  is never classified by what it could not finish. A Docker failure during a
  canceled call stays a context error.
- `ceph.ErrNativeCommandIncomplete`: the command timed out or its output was
  truncated; the partial result is returned.
- `*ceph.NativeCommandUnstoppedError`: a command may still run; call its
  `Stop`.
- `ceph.ErrNativeInputClosed`: the input was closed, or its command ended or
  stopped taking input. A write beyond `MaxInput`, in contrast, matches
  `ceph.ErrInvalidRequest` and leaves the input open. A write ended by its
  context keeps the context error; some bytes may already have been sent.
  See [Standard input](native-commands.md#standard-input).
- `dashboard.ErrGatewayRefused` means the gateway refused the Dashboard's RGW identity.
- `dashboard.ErrGatewayUnreachable` means the Dashboard reported a gateway
  connection failure or the probe timed out waiting for the Dashboard to answer.
- Failed checks of the fixture's own, such as native output that it could
  not parse, or a readback that differs from the requested change.
- A failure whose outcome is unknown, such as a container that disappeared
  or stopped after a native command was sent to it. The command may have
  run; inspect the native state before you repeat a mutation.

A non-nil handle returned with an error keeps its meaning whatever the
category: restore it, because the change may have been applied. See
[Contexts, ownership and cleanup](contexts-and-cleanup.md#handles-returned-with-errors).

## Startup failure context

When a daemon or service container fails to start or to become ready, the
returned error carries a `*ceph.StartupFailure` that you read with
`errors.As`. No option or registration is needed. It covers `Run` (the first
MON, the initial MGRs and OSDs and the wait for an available MGR),
`AddMonitor`, `AddManager`, `AddOSD`, `rgw.Start` and `cephfs.Start` with
their MDS daemons, and the daemons of `rbdmirror.Run`, `cephfsmirror.Run` and
their `AddDaemon`. It also covers daemons that start again on a store they
keep: `DetachedOSD.Reopen`, `DetachedMonitor.Reopen`, `DetachedMonitors.Reopen`
and `MonitorContainer.Replace`. The container that holds a bounded MON or OSD
store, or the cluster's OSD memory storage, is a target of its own, such as
`osd.1 store keeper` or `OSD memory keeper`.

| Field | Content |
| --- | --- |
| `Phase` | `create` (no container exists), `start` (the container was created but never started), `readiness` (it started and did not become ready), or empty when not known |
| `Targets` | One `ceph.StartupEvidence` per failed daemon, at most `ceph.MaxStartupTargets` |
| `Err` | The original failure, which `errors.Unwrap` returns |

Each `StartupEvidence` names the daemon (`Target`, such as `mon.a` or
`osd.2`) and its `ContainerID`, and holds what one Docker inspection showed:
`Status`, `ExitCode` and `OOMKilled`. `Logs` holds the last
`ceph.StartupLogLines` lines of the container's output, at most
`ceph.MaxStartupLogBytes` bytes, with `LogsTruncated` set when lines were
dropped. `Unavailable` explains a gap: no container was created, the
container was already removed, or the inspection or the log read failed.

```golang
cluster, err := ceph.Run(ctx, image)
if cluster != nil {
	testcontainers.CleanupContainer(t, cluster)
}
var startup *ceph.StartupFailure
if errors.As(err, &startup) {
	for _, target := range startup.Targets {
		t.Logf("%s: %s, exit %d\n%s", target.Target, target.Status, target.ExitCode, target.Logs)
	}
}
if err != nil {
	t.Fatal(err)
}
```

The error's text starts with the original failure's text and then shows the
same context. Before the log lines leave the container, they are redacted
with the patterns of `NativeFailure.Reason` (Cephx keys, secret and access
keys, tokens, PEM blocks, and the complete shell word of a credential
option or quoted credential field in a shell trace) and control characters are replaced; a partial
first line is dropped when the tail was cut. Patterns cannot recognize every
secret, so do not print credentials of your own from a daemon you start.

The context is limited on purpose:

- It is collected only after a failure, once per failure, and never on
  success. It reads the container's state and log tail and changes nothing:
  it does not restart, retry, remove or reconcile anything.
- The collection has its own bound of 10 seconds, so it still runs when the
  failure was your context ending, and a slow or unreachable Docker engine
  leaves a gap in `Unavailable` instead of delaying the error further.
- The failure keeps its contracts: `errors.Is` and `errors.As` find the
  original error, its category and a context error as before. An exit or a
  readiness timeout alone is not classified. Only a container that Docker
  reports as killed for lack of memory turns an otherwise unclassified
  failure into `ceph.ErrEnvironmentUnavailable` with `Capability` `memory`,
  unless your context had ended.
- The partial result returned with the error keeps its ownership. Terminate
  it as usual; the context does not remove the failed container.

For a richer record, such as every container's full inspection, longer logs
and Ceph queries, collect `diagnostics.Collect` before cleanup or register
`finalize.TerminateOnCleanup`; see
[Collect diagnostics before cleanup](contexts-and-cleanup.md#collect-diagnostics-before-cleanup).
The startup context does not make retrying safe: see [Retrying](#retrying)
and [Partial failures and retries](contexts-and-cleanup.md#partial-failures-and-retries).

## Retrying

The module does not replay mutations after an uncertain send or lost reply,
and a classified error does not mean that retrying the same call is safe.
`Ceph` and the fixture's own CLI commands do reconnect after the CLI's
connection timeout before it sends a command, bounded by `ctx` and a minute;
see [The ceph CLI](native-commands.md#the-ceph-cli). That pre-send retry is not
mutation replay. As a rule:

- `ErrInvalidRequest`, `ErrUnsupported` and `ErrImageCapability` do not
  resolve merely by repeating an unchanged request. Correct the arguments,
  restore a blocking override or resource state, or select a capable image.
- `ErrNotImplemented` requires fixture work or a different path. Retrying
  the same call cannot supply the missing implementation.
- `ErrEnvironmentUnavailable` does not change until the environment does.
- `ErrNativeFailure` depends on the native status. `EAGAIN` and `EBUSY`
  often pass, while `ENOENT` and `EINVAL` do not. Retry only an idempotent
  request, and only when `Errno` says that the state can change.

A state that is not ready yet is not an error: the `Wait` methods keep
observing it until their condition holds or `ctx` ends, and then return an
error that matches the context's error. A condition that cannot resolve
itself, such as a resource replaced outside the fixture, ends a wait at once
where the method's page says so.

## Tests across releases

Assert the classified outcome instead of branching on the version string.
The same test then holds on Squid, on Tentacle and on patched images:

```golang
_, err := cluster.CreateClient(ctx, "modern", ceph.ClientCaps{Mon: "allow r"},
	ceph.ClientOptions{}.WithKeyType(ceph.CipherAES256K))
var unsupported *ceph.OperationError
switch {
case errors.As(err, &unsupported) && unsupported.Kind == ceph.ErrUnsupported:
	// The essential image cannot generate the key; nothing was created.
	if unsupported.Capability != "ceph-authtool --key-type" {
		t.Fatalf("unexpected refusal: %v", err)
	}
case err != nil:
	t.Fatal(err)
default:
	// Check the key type from the daemon side.
}
```

An unsupported combination is a result to assert, not a reason to skip: the
refusal before any change is the contract on that release.

## Related APIs

- [`ceph`](#the-categories): the categories, `OperationError`, `NativeFailure` and `MaxNativeFailureReason`; [`StartupFailure`](#startup-failure-context) and `StartupEvidence`.
- [Contexts, ownership and cleanup](contexts-and-cleanup.md): cancellation and handles returned with errors.
- [Fault injection](fault-injection.md#delaying-packets-below-ceph): the netem extension.
- [Releases and images](releases-and-images.md): release differences and image requirements.
- [Running native commands](native-commands.md): `Ceph`, `RunNativeCommand` and reading native output.
