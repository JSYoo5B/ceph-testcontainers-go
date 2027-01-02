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
| [`ceph_bug_63373`](#ceph_bug_63373) | Ceph Tracker 63373 | Quincy 17.2.0–17.2.8 and Reef 18.2.0–18.2.2, 18.2.4–18.2.8 | Use synchronous RADOS calls in multisite Beast requests |
| [`ceph_bug_68853`](#ceph_bug_68853) | Ceph Tracker 68853 | Quincy 17.2.8, Reef 18.2.4–18.2.8 and Squid 19.2.0–19.2.2 | `cephfs/mirror` starts `cephfs-mirror` with one directory synchronization thread |
| [`ceph_bug_76967`](#ceph_bug_76967) | Ceph Tracker 76967 | Tentacle 20.2.0 to 20.2.2 on arm64 | `rbd/mirror` starts `rbd-mirror` with the frame pointer stack method of tcmalloc |
| [`ceph_bug_79803`](#ceph_bug_79803) | Ceph Tracker 79803 | Squid 19.2.6 | `rgw/multisite` signs its `radosgw-admin` requests with AWS signature version 2 |
| [`ceph_bug_74579`](#ceph_bug_74579) | Ceph Tracker 74579 | Squid 19.2.6 | Secondary multisite gateways sign outbound S3 requests with AWS signature version 2 |
| [`ceph_bug_55304`](#ceph_bug_55304) | Ceph Tracker 55304 | Quincy 17.2.2 | Start MGRs without module database storage |
| [`ceph_bug_72380`](#ceph_bug_72380) | Ceph Tracker 72380 | Tentacle 20.2.0 | Set MGR logging to critical in the Prometheus tests |

### `ceph_bug_72380`

Without an orchestrator backend, the active Prometheus module can fail while formatting the log message about an invalid security configuration.
It then never advertises its HTTP URL.
The standby can still report a running HTTP engine.
Compare `Module.configure` in [20.2.0](https://github.com/ceph/ceph/blob/v20.2.0/src/pybind/mgr/prometheus/module.py#L1884-L1898) and [20.2.1](https://github.com/ceph/ceph/blob/v20.2.1/src/pybind/mgr/prometheus/module.py#L1921-L1937).

The [Linux amd64 failure](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/2076) used `ghcr.io/jsyoo5b/ceph-testcontainers-mgr-modules:official-20.2.0` (Ceph build `69f84cc2651aa259a15bc192ddaabd3baba07489`).
With `official-20.2.1` (essential build `6a49aff47758778a5f5951e731d437c317f72fb2`), [the ordinary build discovered and scraped the service](https://github.com/JSYoo5B/ceph-testcontainers-go/actions/runs/52822867079/job/163566701536).
These results do not establish the boundary on other platforms.

Use `go test -tags=ceph_bug_72380` for the Prometheus integration tests on an affected build.
Only those tests set `debug_mgr = 0` for their disposable managers.
This raises the Python logging threshold to critical, so the module can fall back to HTTP without formatting the faulty message.
It reduces diagnostic output from all modules on those managers.
The tests still require advertised URLs, real metrics and failover.
The tag leaves library behavior unchanged.
Omit it on fixed builds, including custom backports.
Use separate test binaries for affected and fixed targets.
The arm64 mirror tag can be selected independently.

### `ceph_bug_55304`

The MGR can abort with `std::regex_error` in `libcephsqlite` when
`devicehealth` opens its module database. An OSD can already be up when
this happens. Disabling device monitoring alone leaves the database open
attempt in place. A probe would have to risk losing the active manager.

Use `go test -tags=ceph_bug_55304` for a build with Ceph Tracker 55304.
With this tag, the fixture starts each manager with `--mgr-pool=false` unless the caller sets `mgr_pool` in
`[global]`, `[mgr]` or that manager's section. This leaves database-backed
module operations unavailable. The cluster then starts without the `.mgr` pool.
Create a pool before `WaitForClean`, which needs at least one PG. The tag does not change OSD configuration or
the success criteria for cluster and service I/O. Omit the tag to keep
Ceph's own policy. One binary makes this choice for every cluster, so
use separate builds to compare ordinary and affected targets.

The `snap_schedule` module is out of the tag's reach. When it loads, it opens
its own database in the metadata pool of every filesystem, which `mgr_pool`
does not control. Enabling it aborts the manager, also after a restart, so
[CephFS snapshot schedules](cephfs-snapschedule.md) are unsupported on an
affected build. To recover, run `ceph mgr module disable snap_schedule` and
start the manager again.

On Linux amd64 the affected image is `quay.io/ceph/ceph:v17.2.2`
(`b6e46b8939c67a6cc754abb4d0ece3c8918eccc3`). The source fixes the
range in `src/libcephsqlite.cc` in 17.2.3
(`dff484dfc9e19a9819f375586300b3b79d80034d`). The same cluster check
on upstream 17.2.0 and 17.2.1 ran without the tag despite the older
expression. The result depends on the build. Check custom builds and
other architectures separately.

### `ceph_bug_63373`

When two peers first read the same data log shard after gateway startup,
`LazyFIFO::lazy_init` can hold a mutex while `FIFO::create` yields to Beast.
If every worker blocks on shard mutexes, no worker can resume the operations that would release them.
The gateway can stop answering both peer and application requests while its container and the separate administration CLI remain available.
An HTTP timeout alone does not identify this deadlock.

For builds with Ceph Tracker 63373, use `go test -tags=ceph_bug_63373`.
The tag sets `--rgw-beast-enable-async=false` on every gateway started by `rgw/multisite`, including added zones and restarted gateways.
This limits concurrent RADOS work in all frontend requests to the gateway worker pool.
Standalone gateways, CLI clients, data log storage, sync settings and request deadlines keep their usual behavior.
The tag composes with the signing tags and applies to the whole binary.

This tag is supported. CI selects it for every run on the listed Quincy and Reef images, both upstream and pruned.
On 17.2.2 use `-tags=ceph_bug_55304,ceph_bug_63373` to cover the separate MGR defect too.
For each new image or custom build, check the implementation of `LazyFIFO::lazy_init` for backports before selecting the tag.

| Ceph source | FIFO creation | Selection |
| --- | --- | --- |
| [Quincy](https://github.com/ceph/ceph/blob/v17.2.9/src/rgw/rgw_log_backing.h) 17.2.0–17.2.9 | Holds the lock across creation | Select the tag. CI has no published image for 17.2.9. |
| [Reef](https://github.com/ceph/ceph/blob/v18.2.8/src/rgw/driver/rados/rgw_log_backing.h) 18.2.0–18.2.2 and 18.2.4–18.2.8 | Holds the lock across creation | Select the tag. 18.2.3 was retagged as 18.2.4. |
| [Squid](https://github.com/ceph/ceph/blob/v19.2.0/src/rgw/driver/rados/rgw_log_backing.h) 19.2.0–19.2.9 | Releases the lock, creates a temporary FIFO and publishes it under the lock | Omit the tag. |

The observed stalls were limited to Reef 18.2.0 and 18.2.2. The logs do not establish which operation blocked.
Three-zone checks on Linux amd64 used the tag with pruned RGW images
`official-18.2.0` (`5dd24139a1eada541a3bc16b6941c5dde975e26d`) and `official-18.2.2` (`531c0d11a1c5d39fbfe6aa8a521f023abf3bf3e2`).
The ordinary build ran with `official-19.2.8` (`ebce2c3675aed40eb2fbcef1552c953a3c6430c0`).
The remaining selections follow the source, without three-zone validation here.
Both selections require metadata convergence, independent bucket and object reads, the original period and normal cleanup.

### `ceph_bug_68853`

- Identity: `ceph_bug_68853` names Ceph Tracker 68853, a double close of
  directory descriptors in `cephfs-mirror`. The affected operation is every
  snapshot that a daemon of `cephfs/mirror` replicates while it also
  synchronizes another directory.
- Defect evidence: `ceph_closedir` of libcephfs began to close the descriptor
  that `ceph_fdopendir` received, and `cephfs-mirror` still closes it itself.
  Between the two calls another synchronization thread of the daemon can get
  the same number for its own file, which the second call then closes. The
  daemon logs `(9) Bad file descriptor`, and can report a snapshot as synced
  although a file in it is empty on the destination.
- Image boundaries:
  - Affected by source: 17.2.8, 18.2.4 to 18.2.8 and 19.2.0 to 19.2.2.
    [17.2.8](https://github.com/ceph/ceph/blob/v17.2.8/src/tools/cephfs_mirror/PeerReplayer.cc#L89-L100)
    closes the descriptor in `opendirat` and again in
    `post_sync_close_handles`.
  - Not affected by source: 17.2.5, whose `ceph_closedir` leaves the
    descriptor open, and 19.2.3, 19.2.8, 20.2.6 and 21.2.2, which close it once.
  - Run on Linux amd64, with
    `ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>`: eight
    directories with 40 snapshots each, 640 files in all. 17.2.8
    (`f817ceb7f187defb1d021d6328fa833eb8e943b3`) without the tag
    delivered five empty files in snapshots that it reported as synced, and
    logged five `Bad file descriptor` errors. 18.2.8
    (`efac5a54607c13fa50d4822e50242b86e6e446df`) delivered all files and
    logged two of these errors. With one thread both releases delivered all
    files without such an error.
  - Not verified: the other affected releases, custom builds and arm64.
- Behavior: with this tag every daemon starts with
  `--cephfs-mirror-max-concurrent-directory-syncs 1`. One thread opens nothing
  between the two calls. A daemon then synchronizes its directories one after
  another, so several directories take longer. Without the tag, the daemon
  keeps the default of its release, which is three. Both paths have the same
  success criteria for assignment, replication and cleanup.
- Selection: use `go test -tags=ceph_bug_68853` for an image whose
  `cephfs-mirror` closes the descriptor twice. The release does not decide it:
  a custom build can carry the fix. To choose the concurrency of one mirror or
  daemon only, pass `testcontainers.WithCmdArgs` to `Run` or `AddDaemon`; the
  last value on the command line applies.
- Conflicts and scope: no registered tag conflicts with it. The selection
  applies to every `cephfs/mirror` fixture of the binary.
- Verification: `TestDaemonStartCarriesTheBuildDirectoryConcurrency`
  (`cephfs/mirror`) runs in both builds (`make test`) and requires the build's
  arguments on a daemon. `make compile-check` compiles the module with every
  tag. Natively, `TestMultiClusterCephFSMirrorDaemonRebalanceTopology` passes
  on bridge networking with the tag on 17.2.8, 18.2.8 and 19.2.0, and without
  it on 17.2.5, 20.2.6 and 21.2.2.
- Maintenance: supported. CI selects it for the affected releases above.

### `ceph_bug_76967`

- Identity: `ceph_bug_76967` names Ceph Tracker 76967, a crash of
  `rbd-mirror` at startup on arm64. The affected operation is every start of
  a receiver in `rbd/mirror`: `Run` and `AddDaemon`.
- Defect evidence: the daemon exits with 139 (SIGSEGV) before `main` and
  without a log line, also for `rbd-mirror --version`. tcmalloc records a call
  stack when it grows its heap. In `rbd-mirror` this happens inside
  `get_global_options` of `libceph-common`, whose arm64 unwind information
  gives a wrong stack offset. `libunwind` 1.6.2 follows it to an invalid
  address. With the `libunwind` 1.8.0 of the 20.2.3 image, the affected images
  start `rbd-mirror`. With version 1.6.2, 20.2.3 and 20.2.4 crash.
- Image boundaries, on Linux arm64:
  - Affected: 20.2.0 (`69f84cc2651aa259a15bc192ddaabd3baba07489`), 20.2.1
    (`6a49aff47758778a5f5951e731d437c317f72fb2`) and 20.2.2
    (`0fcffee29411e3a38036764817b6e1afc59741cc`), in `quay.io/ceph/ceph:v<release>` and in
    `ghcr.io/jsyoo5b/ceph-testcontainers-all:official-<release>`.
  - Not affected: `rbd-mirror --version` works without the tag in these images.
    - `quay.io/ceph/ceph:v<release>`: 19.2.5
      (`abc7aa7f2701e5d46878fd5e6bb7e2955f1a395a`), 20.2.3
      (`06c2f9c35b67055a8a6fb99d1be236b3c4832ace`), 20.2.4
      (`7f793731f1b39eb4f465e960113d2363c311b964`) and 21.2.0
      (`b060042deb05d33e6cc358970cfb8221240bcf3e`).
    - `ghcr.io/jsyoo5b/ceph-testcontainers-all:official-<release>`: 20.2.5
      (`ed27c686770872022f4c1de04f6b0ac5d5384ded`) and 20.2.6
      (`93037348b1a1afd7601232d52dd4748e7f9c75f5`).
  - Not verified: other releases, custom builds and an arm64 engine other than
    Docker Desktop.
- Behavior: with this tag, every receiver starts with
  `TCMALLOC_STACKTRACE_METHOD=generic_fp`. tcmalloc then follows frame
  pointers and does not read the unwind information. Commands that run in the
  receiver's container inherit the variable. Clusters, setup clients and other
  daemons keep their environment. Without the tag, the image's own method
  stays in use. The variable is not part of the ordinary build. It
  replaces a part of the daemon's allocator, and its stability on every build
  is not established.
  Both paths have the same success criteria for readiness, replication and
  cleanup.
- Selection: use `go test -tags=ceph_bug_76967` for an arm64 image whose
  `rbd-mirror --version` exits with 139. The release does not decide it: a
  rebuilt image can carry the newer `libunwind`. To choose the method for one
  mirror only, pass `testcontainers.WithEnv` to `Run` or `AddDaemon`; it
  replaces the value of the tag.
- Conflicts and scope: no registered tag conflicts with it. The selection
  applies to every `rbd/mirror` fixture of the binary.
- Verification: `TestDaemonStartCarriesTheBuildStackMethod` (`rbd/mirror`)
  runs in both builds (`make test`) and requires the build's environment on a
  receiver. `make compile-check` compiles the module with every tag.
  Natively, `TestMultiClusterRBDSnapshotMirror` and
  `TestMultiClusterRBDJournalMirrorFailback` (host and bridge) pass on arm64
  with the tag on 20.2.0 and 20.2.1. Without it both fail on 20.2.1 with the
  symptom above. On 20.2.2 only `rbd-mirror --version` was run with the
  setting, and it works. On amd64 both pass on 20.2.1 with and without the
  tag.
- Maintenance: supported. CI selects it for 20.2.0, 20.2.1 and 20.2.2 on
  arm64 runners only.

### `ceph_bug_79803`

- Identity: the tag `ceph_bug_79803` names Ceph Tracker 79803, an RGW
  regression of Squid 19.2.6 that refuses an AWS signature version 4 request
  carrying an `x-amz-` header outside its signed headers. Tentacle 20.2.4
  has the same gateway check but is not affected: a secondary zone starts
  there without the tag.
  The `tracker` of its catalogue entry is the authoritative link.
  The affected operation is every `rgw/multisite` command that sends a
  request to another zone's gateway: the realm pull of a secondary zone in
  `Run`, `AddZone`, `AddZonegroup`, the `Pull*Period` methods and sync
  policy publication, and the period commit that a secondary forwards to the
  metadata master. The client side of the same defect, `radosgw-admin`
  leaving `x-amz-content-sha256` unsigned, is changed in Ceph Tracker 73315;
  it has no tag of its own, because the path works around the gateway's
  refusal of what that client sends.
- Defect evidence: on 19.2.6 the master gateway answers a secondary's
  `GET /admin/realm` with 403, its debug log says
  `'x-amz-content-sha256' supplied, but not in CanonicalHeaders`, and
  `radosgw-admin` exits 13 (`EACCES`). The client signs
  `date;host;x-amz-date` and sends `x-amz-content-sha256: UNSIGNED-PAYLOAD`
  beside them. With only the realm pull signed by version 2, the secondary's
  `POST /admin/realm/period`, the period commit it forwards, is refused with
  403 next. The gateway skips the check when `rgw_sigv4_insecure` is set.
- Image boundaries, on Linux amd64 with the aggregate
  `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-<release>-all` for
  every role:
  - Affected: 19.2.6, `ceph version 19.2.6 (f9fd95b4335bad6a26d7a74468f55d269e8dbef4)`.
  - Not affected: 19.2.5, `ceph version 19.2.5 (abc7aa7f2701e5d46878fd5e6bb7e2955f1a395a)`,
    whose gateway accepts the unsigned header; 19.2.7,
    `ceph version 19.2.7 (9ec952b9f9668e9fa97e29a4c2b51e951674df2a)`, whose
    `radosgw-admin` signs it; 20.2.4,
    `ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964)`,
    which starts a secondary zone without the tag. Its gateway has the check,
    so its `radosgw-admin` is taken to sign the header; its signed headers
    were not logged.
  - Not verified: arm64, the upstream `quay.io/ceph/ceph` images, the other
    Tentacle patches, Umbrella and custom builds.
- Behavior: on the ordinary path every fixture command runs as the
  release's `radosgw-admin` runs it. On the compatibility path every command
  that the fixture runs in its CLI clients carries
  `--rgw-s3-client-max-sig-ver 2`, so `radosgw-admin` signs what it sends with
  AWS signature version 2, which covers every `x-amz-` header. This tag alone
  leaves gateway settings unchanged. `rgw_sigv4_insecure` stays off, and
  every gateway verifies
  every request, the SUT's included, as the release does. Both paths keep the
  final success criteria of `multisite.Run`: the secondary zone starts, every
  zone commits the same period, and the sync status, replication and cleanup
  checks pass. The compatibility path needs a gateway that accepts a
  version 2 signature from the realm's system user. 19.2.5 and 19.2.7 do, and
  `TestMultiClusterRGWMultisite` passes there with the tag too. A gateway
  that refused version 2 signatures would refuse the path; none was run.
- Selection: select it for an image whose gateway refuses the unsigned
  header while its `radosgw-admin` sends it, which is the official 19.2.6
  images. Leave it out for 19.2.5, 19.2.7, Tentacle and Umbrella, and for a
  custom 19.2.6 build whose `radosgw-admin` signs the header or whose gateway
  accepts it. A test binary takes it as a build tag
  (`go test -tags=ceph_bug_79803`).
- Conflicts and scope: no registered tag conflicts with it. The selection
  applies to every `rgw/multisite` fixture of the binary, so one binary
  cannot run one realm on the ordinary path and another on the compatibility
  path. A command that a test runs outside the fixture's CLI clients, such
  as `rgw.Gateway.Admin` in a gateway, signs as the release does in either
  build.
- Verification: `TestRGWFixtureCommandsCarryTheBuildSigning`
  (`rgw/multisite`) runs in both builds (`make test`) and requires the build's
  signing options on every fixture command, the join's realm pull and period
  commit included. `make compile-check` compiles the module with every tag.
  Natively, `TestMultiClusterRGWMultisite` (bridge) and
  `TestHostNetworkMultiClusterRGWMultisite` (host) pass on 19.2.6 with the tag and fail
  without it with the symptom above; `TestMultiClusterRGWMultisite` passes on
  19.2.5 and 19.2.7 with and without the tag, and on 20.2.4 without it.
- Maintenance: supported. CI selects it for every run on 19.2.6.

### `ceph_bug_74579`

- Identity: `ceph_bug_74579` names Ceph Tracker 74579. The fix preserves
  the hash already set by `forward_request` in `AWSSignerV4::prepare` when
  the signer has no separate content buffer.
- Defect evidence: after bootstrap a secondary gateway can forward a signed
  bucket PUT to the metadata master. Squid 19.2.6 signs the original SHA-256
  and then sends `UNSIGNED-PAYLOAD` in its place. The header is in SignedHeaders.
  The master reports signature mismatch (-2027), both hops return 403 and no
  bucket appears. The [comparison](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1417#issuecomment-7780432199)
  distinguishes this from the CLI's missing signed header.
- Behavior and scope: with this tag, every multisite gateway started outside
  the realm's initial metadata master uses `--rgw-s3-client-max-sig-ver 2`.
  This process-wide choice covers its other outgoing S3 requests too, including
  after a restart. It requires peers that accept version 2. The setting follows
  the gateway, even if the topology changes later. The metadata master's
  initial gateway, standalone gateways, incoming verification, the original
  application request and the fixture's CLI retain their own settings.
- Selection and conflicts: for affected official 19.2.6 images use
  `go test -tags=ceph_bug_74579,ceph_bug_79803`.
  The two tags compose independently. For custom builds select only the
  defects present. Omit the forwarding tag when the forwarder preserves the
  original hash. One binary cannot select different signing paths per realm.
- Verification: `make test` exercises the two signers separately and together.
  `TestForwardSigningScope` checks the startup arguments. The host parent
  `TestHostNetworkMultiClusterRGWZonegroupsAndRemovalTopology` requires successful
  forwarding and all data and removal checks. Qualification covers Linux
  amd64, the upstream and pruned 19.2.6 aggregates (build
  `f9fd95b4335bad6a26d7a74468f55d269e8dbef4`) and ordinary upstream 19.2.7
  (`9ec952b9f9668e9fa97e29a4c2b51e951674df2a`). Other releases, architectures,
  custom builds and bridge networking remain unverified for this defect.
- Maintenance: supported. CI selects both tags for every run on 19.2.6.
  A refusal still fails the topology test.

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
