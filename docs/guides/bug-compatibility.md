# Ceph bug compatibility

A `ceph_bug_<id>` build tag selects a compatibility path for one behavioral
Ceph defect. CI selects the tags configured for a release (see
[Bug compatibility selection](../contributing/ci.md#bug-compatibility-selection)).
This page lists the registered tags. The policy
for adding, maintaining and retiring one is in
[Bug compatibility tags](../contributing/bug-compatibility.md); see also the
[release/image guide](releases-and-images.md).

## Choosing tags for your build

Start with the operation you need and the contract the ordinary fixture cannot meet because of a particular defect.
Check the actual fixes in your build.
Two images reporting the same release can carry different backports.
Omit each tag whose defect is fixed and select only those still present.
For example, if a custom 19.2.6 fixes CLI bootstrap but still corrupts the forwarded payload hash, select only `ceph_bug_74579`.

- If the operation cannot work on that build, a tag can select tests alone.
  The affected test must confirm the exact failure and its effects.
  A passing characterization leaves the operation unsupported.
  The ordinary test requires success and every postcondition.
  See the [paired example](../contributing/bug-compatibility.md#paired-tests-for-an-unsupported-operation).
- If a workaround breaks working builds, the tag selects the implementation that restores the same result.
- If a workaround changes behavior, could change it, or affects the performance of an API, it stays behind a tag even when working builds pass with it.
  An added safety check that is worth having without the defect needs no tag.
- A costly, state-changing or unreliable probe also justifies explicit selection, even when a fixed build accepts the workaround.
  For example, probing forwarding creates a bucket and a 403 alone cannot identify the defect.
  With or without the forwarding tag, bucket creation must return HTTP 200.

## Registered tags

| Tag | Defect | Affected images | Compatibility path |
| --- | --- | --- | --- |
| [`ceph_bug_63373`](#ceph_bug_63373) | Ceph Tracker 63373 | Quincy 17.2.0–17.2.9 (17.2.9 has no official image) and Reef 18.2.0–18.2.8 | Use synchronous RADOS calls in multisite Beast requests |
| [`ceph_bug_68853`](#ceph_bug_68853) | Ceph Tracker 68853 | Quincy 17.2.8, Reef 18.2.4–18.2.8 and Squid 19.2.0–19.2.2 | `cephfs/mirror` starts `cephfs-mirror` with one directory synchronization thread |
| [`ceph_bug_76967`](#ceph_bug_76967) | Ceph Tracker 76967 | Tentacle 20.2.0 to 20.2.2 on arm64 | `rbd/mirror` starts `rbd-mirror` with the frame pointer stack method of tcmalloc |
| [`ceph_bug_79803`](#ceph_bug_79803) | Ceph Tracker 79803 | Squid 19.2.6 | `rgw/multisite` signs its `radosgw-admin` requests with AWS signature version 2 |
| [`ceph_bug_74579`](#ceph_bug_74579) | Ceph Tracker 74579 | Squid 19.2.6 | Secondary multisite gateways sign outbound S3 requests with AWS signature version 2 |
| [`ceph_bug_55304`](#ceph_bug_55304) | Ceph Tracker 55304 | Quincy 17.2.2 | Start MGRs without module database storage |
| [`ceph_bug_72380`](#ceph_bug_72380) | Ceph Tracker 72380 | Tentacle 20.2.0 | Set MGR logging to critical in the Prometheus tests |

Each section starts with the symptom, the affected releases and how to select the tag.
What was run and what was not follows.

### `ceph_bug_72380`

- **Symptom.** Without an orchestrator backend, the active Prometheus module never advertises its HTTP URL, although the standby can report a running HTTP engine.
- **Affected releases.** Tentacle 20.2.0.
- **Selecting the tag.** Use `go test -tags=ceph_bug_72380` for the Prometheus integration tests of this repository on an affected build. The tag changes no library behavior. Omit it on fixed builds, including custom backports, and use separate test binaries for affected and fixed targets. It can be combined with the other tags.

The module fails while it formats the log message about an invalid security configuration.
Compare `Module.configure` in [20.2.0](https://github.com/ceph/ceph/blob/v20.2.0/src/pybind/mgr/prometheus/module.py#L1884-L1898) and [20.2.1](https://github.com/ceph/ceph/blob/v20.2.1/src/pybind/mgr/prometheus/module.py#L1921-L1937).

With the tag, only those tests set `debug_mgr = 0` for their disposable managers.
This raises the Python logging threshold to critical, so the module can fall back to HTTP without formatting the faulty message.
It reduces diagnostic output from all modules on those managers.
The tests still require advertised URLs, real metrics and failover.

The failure was seen on Linux amd64 with the `mgr-modules` role image of 20.2.0, and the ordinary build worked with 20.2.1. Other platforms were not checked.

### `ceph_bug_55304`

- **Symptom.** The active MGR aborts with `std::regex_error` in `libcephsqlite` when `devicehealth` opens its module database. An OSD can already be up when this happens.
- **Affected releases.** Quincy 17.2.2.
- **Selecting the tag.** Use `go test -tags=ceph_bug_55304` for a build with this defect. Omit it to keep Ceph's own policy. One binary makes this choice for every cluster, so use separate builds to compare ordinary and affected targets.

With the tag, the fixture starts each manager with `--mgr-pool=false` unless the caller sets `mgr_pool` in
`[global]`, `[mgr]` or that manager's section. This leaves database-backed
module operations unavailable. The cluster then starts without the `.mgr` pool.
Create a pool before `WaitForClean`, which needs at least one PG. The tag does not change OSD configuration or
the success criteria for cluster and service I/O.
Disabling device monitoring alone would leave the database open attempt in
place, and a probe would have to risk losing the active manager.

The `snap_schedule` module is out of the tag's reach. When it loads, it opens
its own database in the metadata pool of every filesystem, which `mgr_pool`
does not control. Enabling it aborts the manager, also after a restart, so
[CephFS snapshot schedules](cephfs-snapschedule.md) are unsupported on an
affected build. To recover, run `ceph mgr module disable snap_schedule` and
start the manager again.

The defect was seen with the upstream image of 17.2.2 on Linux amd64. 17.2.3 fixes the
range in `src/libcephsqlite.cc`. 17.2.0 and 17.2.1 have the older expression too, but
the same cluster check ran on their upstream images without the tag. The result depends on the build, so check
custom builds and other architectures separately.

### `ceph_bug_63373`

- **Symptom.** A multisite gateway stops answering both peer and application requests, while its container and the separate administration CLI remain available. An HTTP timeout alone does not identify this deadlock.
- **Affected releases.** Quincy 17.2.0 to 17.2.9 and Reef 18.2.0 to 18.2.8. 17.2.9 has the defect in its source but no official image, so CI cannot run it. 18.2.3 was retagged as 18.2.4.
- **Selecting the tag.** Use `go test -tags=ceph_bug_63373`. On 17.2.2 use `-tags=ceph_bug_55304,ceph_bug_63373` to cover the separate MGR defect too. Omit it on Squid and later. The tag applies to the whole binary and can be combined with the signing tags.

When two peers first read the same data log shard after gateway startup,
`LazyFIFO::lazy_init` can hold a mutex while `FIFO::create` yields to Beast.
If every worker blocks on shard mutexes, no worker can resume the operations that would release them.
[Quincy](https://github.com/ceph/ceph/blob/v17.2.9/src/rgw/rgw_log_backing.h) and
[Reef](https://github.com/ceph/ceph/blob/v18.2.8/src/rgw/driver/rados/rgw_log_backing.h) hold the lock across the creation.
[Squid](https://github.com/ceph/ceph/blob/v19.2.0/src/rgw/driver/rados/rgw_log_backing.h) releases the lock, creates a temporary FIFO and publishes it under the lock.
For a custom build, check the implementation of `LazyFIFO::lazy_init` for backports before you select the tag.

The tag sets `--rgw-beast-enable-async=false` on every gateway started by `rgw/multisite`, including added zones and restarted gateways.
This limits concurrent RADOS work in all frontend requests to the gateway worker pool.
Standalone gateways, CLI clients, data log storage, sync settings and request deadlines keep their usual behavior.

CI selects the tag for every run on the listed Quincy and Reef images, both upstream and pruned.
Stalls were seen on Reef 18.2.0 and 18.2.2 only, and the logs do not establish which operation blocked.
Three zones were run with the tag on these two releases and without it on 19.2.8, on Linux amd64.
The remaining selections follow the source.

### `ceph_bug_68853`

- **Symptom.** A `cephfs-mirror` daemon that synchronizes several directories at once can report a snapshot as synced although a file in it is empty on the destination. The daemon logs `(9) Bad file descriptor`.
- **Affected releases.** Quincy 17.2.8, Reef 18.2.4 to 18.2.8 and Squid 19.2.0 to 19.2.2.
- **Selecting the tag.** Use `go test -tags=ceph_bug_68853` for an image whose `cephfs-mirror` closes the descriptor twice. The release does not decide it: a custom build can carry the fix. The tag applies to every `cephfs/mirror` fixture of the binary and can be combined with every other tag. To choose the concurrency of one mirror or daemon only, pass `testcontainers.WithCmdArgs` to `Run` or `AddDaemon`; the last value on the command line applies.

`ceph_closedir` of libcephfs began to close the descriptor
that `ceph_fdopendir` received, and `cephfs-mirror` still closes it itself
([17.2.8](https://github.com/ceph/ceph/blob/v17.2.8/src/tools/cephfs_mirror/PeerReplayer.cc#L89-L100)).
Between the two calls another synchronization thread of the daemon can get
the same number for its own file, which the second call then closes.
In the source of 17.2.5, `ceph_closedir` leaves the descriptor open, and
19.2.3, 19.2.8, 20.2.6 and 21.2.2 close it once.

With the tag every daemon starts with
`--cephfs-mirror-max-concurrent-directory-syncs 1`. One thread opens nothing
between the two calls. A daemon then synchronizes its directories one after
another, so several directories take longer. Without the tag, the daemon
keeps the default of its release, which is three. Both paths have the same
success criteria for assignment, replication and cleanup.

On Linux amd64, 17.2.8 delivered empty files in snapshots that it reported as
synced. 18.2.8 logged the error but delivered all files. With one thread
neither happened. The other affected releases, custom builds and arm64 were not
checked for the defect. CI selects the tag for the affected releases.

### `ceph_bug_76967`

- **Symptom.** On arm64, `rbd-mirror` exits with 139 (SIGSEGV) before it logs a line, also for `rbd-mirror --version`. `Run` and `AddDaemon` of `rbd/mirror` fail.
- **Affected releases.** Tentacle 20.2.0 to 20.2.2 on arm64, in the upstream and the role images.
- **Selecting the tag.** Use `go test -tags=ceph_bug_76967` for an arm64 image whose `rbd-mirror --version` exits with 139. The release does not decide it: a rebuilt image can carry the newer `libunwind`. The tag applies to every `rbd/mirror` fixture of the binary and can be combined with every other tag. To choose the method for one mirror only, pass `testcontainers.WithEnv` to `Run` or `AddDaemon`; it replaces the value of the tag.

tcmalloc records a call
stack when it grows its heap. In `rbd-mirror` this happens inside
`get_global_options` of `libceph-common`, whose arm64 unwind information
gives a wrong stack offset. `libunwind` 1.6.2 follows it to an invalid
address. With the `libunwind` 1.8.0 of the 20.2.3 image, the affected images
start `rbd-mirror`. With version 1.6.2, 20.2.3 and 20.2.4 crash.

With the tag, every receiver starts with
`TCMALLOC_STACKTRACE_METHOD=generic_fp`. tcmalloc then follows frame
pointers and does not read the unwind information. Commands that run in the
receiver's container inherit the variable. Clusters, setup clients and other
daemons keep their environment. The variable is not part of the ordinary build,
because it replaces a part of the daemon's allocator, and its stability on every build
is not established.
Both paths have the same success criteria for readiness, replication and
cleanup.

On arm64, snapshot and journal mirroring pass with the tag on 20.2.0 and 20.2.1. On 20.2.2
only `rbd-mirror --version` was run with the setting, and it works.
Without the tag, `rbd-mirror --version` works in the images of 19.2.5, 20.2.3 to 20.2.6 and 21.2.0.
Other releases, custom builds and an arm64 engine other than Docker Desktop were
not checked. CI selects the tag for the affected releases on arm64 runners only.

### `ceph_bug_79803`

- **Symptom.** A secondary zone cannot join a multisite realm. The master gateway answers `GET /admin/realm` with 403, its debug log says `'x-amz-content-sha256' supplied, but not in CanonicalHeaders`, and `radosgw-admin` exits with 13 (`EACCES`).
- **Affected releases.** Squid 19.2.6.
- **Selecting the tag.** Use `go test -tags=ceph_bug_79803` for an image whose gateway refuses the unsigned header while its `radosgw-admin` sends it. Leave it out for a custom 19.2.6 build whose `radosgw-admin` signs the header or whose gateway accepts it. The tag applies to every `rgw/multisite` fixture of the binary, so one binary cannot run one realm on each path. It can be combined with every other tag. For official 19.2.6 images select [`ceph_bug_74579`](#ceph_bug_74579) too.

The gateway refuses an AWS signature version 4 request that carries an `x-amz-`
header outside its signed headers. `radosgw-admin` signs
`date;host;x-amz-date` and sends `x-amz-content-sha256: UNSIGNED-PAYLOAD`
beside them. Ceph Tracker 73315 changes this client side; it has no tag of its own.
Every `rgw/multisite` command that sends a
request to another zone's gateway is affected: the realm pull of a secondary zone in
`Run`, `AddZone`, `AddZonegroup`, the `Pull*Period` methods and sync
policy publication, and the period commit that a secondary forwards to the
metadata master.

With the tag, every command
that the fixture runs in its CLI clients carries
`--rgw-s3-client-max-sig-ver 2`, so `radosgw-admin` signs what it sends with
AWS signature version 2, which covers every `x-amz-` header. Gateway settings
stay unchanged: `rgw_sigv4_insecure` stays off, and every gateway verifies
every request, the SUT's included, as the release does. The path needs a gateway that accepts a
version 2 signature from the realm's system user. Both paths keep the
success criteria of `multisite.Run`.
A command that a test runs outside the fixture's CLI clients, such
as `rgw.Gateway.Admin` in a gateway, signs as the release does in either
build.

On Linux amd64, multisite passes on 19.2.6 with the tag in bridge and host
networking and fails without it. It passes on 19.2.5 and 19.2.7 with and without
the tag, and on 20.2.4 without it. These runs used the `all` role image of each
release (now `ghcr.io/jsyoo5b/ceph-testcontainers-all:official-<release>`).
For the defect itself, arm64, the upstream images, other Tentacle patches, Umbrella and custom
builds were not checked. CI selects the tag for every run on 19.2.6.

### `ceph_bug_74579`

- **Symptom.** A bucket create through a secondary gateway fails with 403 on both hops, and no bucket appears. The metadata master reports a signature mismatch (-2027).
- **Affected releases.** Squid 19.2.6.
- **Selecting the tag.** For official 19.2.6 images use `go test -tags=ceph_bug_74579,ceph_bug_79803`. The two tags compose independently, so for a custom build select only the defects present. Omit this one when the forwarding gateway preserves the original hash. One binary cannot select different signing paths per realm.

The secondary gateway signs the original SHA-256
and then sends `UNSIGNED-PAYLOAD` in its place. The header is in SignedHeaders.
The [comparison](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1417#issuecomment-7780432199)
distinguishes this from the CLI's missing signed header. The fix in Ceph preserves
the hash already set by `forward_request` in `AWSSignerV4::prepare` when
the signer has no separate content buffer.

With the tag, every multisite gateway started outside
the realm's initial metadata master uses `--rgw-s3-client-max-sig-ver 2`.
This process-wide choice covers its other outgoing S3 requests too, including
after a restart. It requires peers that accept version 2. The setting follows
the gateway, even if the topology changes later. The metadata master's
initial gateway, standalone gateways, incoming verification, the original
application request and the fixture's CLI retain their own settings.

On Linux amd64 with host networking, forwarding works with the tag on the
upstream and pruned images of 19.2.6, and without it on upstream 19.2.7.
Other releases, architectures,
custom builds and bridge networking were not checked for this defect.
CI selects both tags for every run on 19.2.6.

## Catalogue format

The machine-readable record is
[`bug-compatibility-tags.json`](bug-compatibility-tags.json).
Each entry has exactly these fields:

| Field | Content |
| --- | --- |
| `tag` | The exact `ceph_bug_<id>` tag: lowercase letters and digits in `_`-separated words. |
| `tracker` | The authoritative `https` tracker link for the bug. |
| `status` | `supported`, or `retired` for a tag that can no longer be selected and must not guard a test. |
| `sources` | The Go files selecting its ordinary and compatibility paths, which may be test files alone. Each must have one `//go:build` line that names the tag. Required for a supported tag. |

`conflicts` lists pairs of registered tags that cannot be selected together.
A unit test keeps this section and the record in agreement: every registered tag
is listed here, and nothing else is.

The naming template is `ceph_bug_<id>`; it is not a literal tag.
