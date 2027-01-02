# Collecting diagnostics

Import `github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics` alongside `ceph`
to collect read-only evidence from a cluster for a failed test to save or
report: a diagnostics report of its containers, networks, log tails and fixed
Ceph queries, the crash metadata that its daemons wrote, the state of the
kernel RBD mappings and CephFS kernel mounts that a test selects, and the
redaction of the secrets that the cluster knows. During a test, it also reads a daemon's
log since its latest process started and the MonClient refusals of a MGR's
latest process, each with how much of its window it covered. Collection never starts, stops,
reconfigures or adopts a container, except the short-lived inspection helper
that `KernelClientConfig.InspectionImage` asks for. A cluster needs nothing from this package
to run. See [fixture responsibilities](../concepts/api-purpose.md) for
where this fits.

## Order of use

1. **Start a cluster** with `ceph.Run`.
2. **Run the test.** Nothing is recorded in advance.
3. **Collect** from a cleanup, with a fresh context of its own:

   | Evidence | Function | Report |
   | --- | --- | --- |
   | Container state, network addresses, log tails, fixed Ceph queries | `Collect` | `Report` |
   | Crash metadata files in `ceph.CrashDir` of the daemon containers | `CollectCrashMetadata` | `CrashMetadataReport` |
   | Selected [`rbd/krbd`](rbd-krbd.md) mappings and [`cephfs/kernelmount`](cephfs-kernelmount.md) mounts, with their image's watchers and locks or their MDS sessions | `CollectKernelClients` | `KernelClientReport` |
   | Output with the cluster's secrets replaced by `[REDACTED]` | `Redact` | the masked bytes |

   During the test, read one daemon's process, which can start again inside
   its container (a MGR or MDS respawns), with a bounded context:

   | Evidence | Function | Result |
   | --- | --- | --- |
   | A daemon's log lines since its latest process started | `CollectProcessLog` | `ProcessLog` |
   | A MGR's `(13) Permission denied` MonClient lines and the MON refusals of its entity since its latest process started | `CollectManagerRefusals` | `ManagerRefusals` |

```go
t.Cleanup(func() {
	if !t.Failed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	report, err := diagnostics.Collect(ctx, cluster, diagnostics.Config{})
	if report != nil {
		data, _ := json.MarshalIndent(report, "", "  ")
		t.Logf("ceph diagnostics:\n%s", data)
	}
	if err != nil {
		t.Logf("diagnostics incomplete: %v", err)
	}
})
```

To collect these reports into a failure archive on one ordered cleanup path,
use the [finalize](ceph-finalize.md) package instead.

## Kernel client evidence

`CollectKernelClients` reports only the targets a test names, each a
`KernelClientTarget` with exactly one of `RBDMapping` (a `krbd.Container`),
`CephFSMount` (a `kernelmount.Container`) or, for a fixture whose handle is
gone, the `RecordID` of its owner record (see
[Kernel client ownership](ceph-kernelclient.md)). Collect before the
fixtures' `Terminate`, after the consumers have done their I/O.
A retained mount or mapping keeps its helper for a retry.
An ambiguous release can leave a record after the helper is gone.
See [Kernel client release](contexts-and-cleanup.md#kernel-client-release).

The collection reads, in this order: the cluster's secret inventory that
redaction masks, the Docker engine's kernel version and architecture, the
cluster's FSID and, with `KernelClientConfig.InspectionImage`,
the `kernelclient.Inspect` verdict of the targets' owner records (it starts
one short-lived helper). Then, target by target: the Docker state of the
fixture's helper, the owner record and the kernel's view of it through that
helper (as `Observe` does, under the engine lock), and the server's view, the
mapped image's watchers and locks of the mapping's kernel client
(`rbd.ImageClients`) or the MDS sessions that report the mount's host name
(`session.List`). Each observation has its own status and time; they are not
an atomic snapshot. A gap note, last for the report and for each target, is an
`observed` observation whose `Error` names the fields cut or omitted; it is no
failed read. `KernelObservation` lists every source.

- The server's view is read only for a resource tied to the cluster: the
  record or the fixture names the cluster's FSID, which the collection read,
  and the mapped image's ID or the mount's filesystem. The image's watchers
  and locks are read from the header object of the ID that its name
  resolves to, and an ID other than the mapped one is not reported. The MDS
  sessions are read from the daemons of the filesystem's FSMap ID, each by
  its GID. Otherwise,
  and for another cluster's resource, that observation is `unavailable`.
  Clients read before a later read failed are kept beside the failure.

- `State` separates a present resource, a covered, displaced or held mount, a
  device number or mount point that now holds another resource (`replaced`,
  reported beside the recorded one), a confirmed absence, a retired record
  (`unrecorded`), a map or mount that was never confirmed, a record behind a
  running kernel command (`pending`) and `unknown`. A helper that is gone or
  stopped leaves the state `unknown` and the evidence it would read
  `unavailable`: collection never takes a missing helper for a release and
  never restarts it. The inspection's `Verdict` is reported apart from it.
- For a kernel RBD target, read `State` for the mapping and
  `RBDMountState` for its filesystem. A mapping can be `present` while its
  mount is `absent`, `covered`, `displaced`, `replaced` or `held`. A live
  consumer can also hold a bind while the original mount is still
  `present`. Check `Holders` for the count of mount points in each reported
  namespace. A `raw` record has no filesystem mount and `unconfirmed`
  means the owner wrote its intent without confirming the mount.
- Compare `RecordedRBDMount` with `CurrentRBDMount` by mount ID, block
  device and filesystem type on the identified mapping. Clones can share
  a UUID. Only the recorded identity includes it. Collection reads no
  superblock, and omits RBD mount paths, sources and options. With only
  `RecordID` and `InspectionImage`, a confirmed mount has recorded
  identity and a recovery verdict but its current mount state is
  `unknown`. A failed live read also leaves that state `unknown`.
  `RecordedCephFSMount` and `CurrentCephFSMount` describe CephFS only.
- Collection maps, mounts, unmaps, unmounts, retires and recovers nothing,
  and does no I/O on the device or the mount. Other mappings, mounts, records
  and clients are not reported; other watchers, locks and sessions are only
  counted.
- Only allowlisted native fields are kept: the mapping's sysfs identity, the
  mount's point, ID, superblock device, type and its own access mode (from
  its per-mount options, which can differ from its superblock's), the
  holders' process, container and number of mount points. Mount sources and
  options, holders' paths, keyrings and environment variables are never
  collected. States, statuses, sources, kinds and outcomes are reported as
  they are. Free text (a target's name, an observation's error, the
  verdict's detail, a holder's command) is redacted as in `Collect` and cut
  at `MaxOutputBytes`. Every other value identifies a native resource and is
  never altered. If redaction would change it, or it is longer than
  `MaxOutputBytes`, it is omitted. A `target` or `report` observation names
  each cut or omitted field, and is truncated when a text was cut or left
  out for its length. A refused target reports only its valid name and the
  refusal.
- `Complete` describes the evidence obtained, not the health of a resource,
  the durability of data or the success of a cleanup.

## Concepts and limits

- Collection is standalone and read-only. It works on a partially started
  cluster, after `Terminate`, and on stopped or removed containers. It runs
  no arbitrary command and reads no file, environment, keyring, auth database
  or mount source; `CollectCrashMetadata` reads only crash `meta` files
  through Docker's archive API, and `CollectKernelClients` only the owner
  records and the kernel's RBD bus and mount tables through the fixtures'
  owner command.
- A partial report is returned together with the aggregate error when some
  observations fail: keep the report. Truncation alone is not an error.
  `Report.Complete` means every observation succeeded untruncated, not that
  Ceph is healthy.
- Use a fresh context when collecting during test cleanup. A query interrupted
  during collection gets a bounded cancellation attempt. If its settlement
  cannot be confirmed, the query may still run in the control container.
  The affected artifact and aggregate error identify this uncertainty;
  save the report before terminating the fixture.
- `Config` and `CrashMetadataConfig` bound time, bytes, records and
  concurrency; zero fields select defaults, and invalid limits are refused
  with an error that matches `ceph.ErrInvalidRequest`, without a report.
  Caller-owned clients and mirror daemons are added through
  `AdditionalContainers` (`Target`) and are never adopted.
- Redaction masks known admin and service credentials, client keys recorded
  by the cluster, `RedactValues` and recognized secret patterns. The RBD and
  CephFS mirror client keys and the RGW multisite realm's system credentials
  are not automatically registered for exact matching. A bare value can
  survive pattern matching. Supply known values through `RedactValues` or
  pass them to `Redact`. Logs and crash metadata can still hold host names, paths
  and application secrets; review a report before sharing it. An oracle
  compares the raw bytes, not the output of `Redact`.
- No crash records is not proof that no daemon crashed: a container removed
  earlier took its records along.
- A process log is complete only when its `Status` is `LogComplete`. A
  truncated window, a log without the latest process's start (the log driver
  dropped it, the daemon has not logged it yet, or a respawn lost it and the
  new process failed to fetch the MON config) and a container that restarted during
  the read each say so, and a source that cannot be read is an error, never
  an empty result. With `mode=non-blocking`, any driver can drop lines in
  the middle of a process log even when the start line survives. A MON
  window of `CollectManagerRefusals` requires blocking `json-file` delivery
  without `max-size` rotation for complete coverage.

## Related guides

Collection from cleanup is in
[Contexts and cleanup](contexts-and-cleanup.md#collect-diagnostics-before-cleanup),
the collected queries in
[Running native commands](native-commands.md#diagnostics), and
the failure archive layout in
[Ceph operations](ceph-operations.md#the-failure-archive).
