# Ceph releases and images

## Introduction

The module runs real Ceph daemons from a Ceph container image and configures
them at run time. This guide explains how to choose an image, which
Ceph releases are supported and how they differ, how to select a separate image
for each daemon role, and what an image must contain.

## Choosing an image

The consumer selects the Ceph release, distribution, registry and build,
then passes that reference to `Run` or supplies role images through
`ImageOptions.WithImageSet`. The official upstream image of a release
supplies every role and every tool the module runs, and the examples use it:

```text
quay.io/ceph/ceph:v20.2.6
```

This repository's own tests use a different source to save pull time and
disk space. [ceph-testcontainers-images](https://github.com/JSYoo5B/ceph-testcontainers-images#published-images)
builds smaller [role images](#role-images) from the official packages and
publishes them as `ghcr.io/jsyoo5b/ceph-testcontainers-<role>:<variant>-<release>`,
such as `ceph-testcontainers-essential:official-<release>` or the
`ceph-testcontainers-all:official-<release>` aggregate. An `official-*` tag
names the package source; it is not the upstream Quay image. Those tags are
multi-architecture manifests for `linux/amd64` and `linux/arm64`, and a rebuild replaces the image under the
same tag, for example after a packaging correction or when a role gains a
binary the module needs. Use them only when the smaller pulls matter to you;
the module does not depend on them.

Which build a host runs is the caller's choice, as for any image reference:

- The module passes the reference to Docker unchanged. An engine that already
  has the tag keeps its local image until you pull the tag again
  (`docker pull`), so refreshing and caching follow your own pull policy.
- For one exact build, pass its digest reference
  (`ghcr.io/jsyoo5b/ceph-testcontainers-all@sha256:...`) or a local image
  ID to `Run`. Tags, digests and local image IDs are
  all accepted, for `Run` and for every `ImageSet` role.
- The module neither resolves a tag to a digest nor checks that an image is
  current. `preflight.ObserveImages` records the supplied reference and the
  observed image ID when readable; that snapshot describes its probe, not a
  later fixture container. Record `docker image inspect` output for the
  containers in your own test run when you need exact-build evidence.

Use [`preflight.ObserveImages`](ceph-preflight.md#image-requirements)
to check the image requirements of selected operations before starting the
fixture. An observed contract does not certify every role requirement or
predict a successful fault or recovery. Engine prerequisites have their own
`preflight.Observe` report.

The module needs no image of its own. It supplies the FSID, keys,
configuration, daemon IDs, addresses, bootstrap commands and entrypoints when
it starts each container, so any image that meets the
[requirements](#role-images) can be selected.

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := ceph.Run(ctx, image)
```

## Supported releases

| Release | Status | Tested image |
| --- | --- | --- |
| Tentacle 20.2.x | Repository test default on 20.2.6. 20.2.0 to 20.2.3 have no `aes256k` keys | Published `ceph-testcontainers-all:official-20.2.6` aggregate and the `ceph-testcontainers-<role>:official-20.2.6` role tags |
| Umbrella 21.2.x | Periodic CI on 21.2.2. Repository tests default to Tentacle | Published official role images, the `ceph-testcontainers-<role>:official-21.2.2` tags; official amd64 requires x86-64-v3 |
| Squid 19.2.x | Supported on 19.2.8, with the [differences](#behavior-that-differs-on-squid) listed below | Published official role images, the `ceph-testcontainers-<role>:official-19.2.8` tags; the upstream image is `quay.io/ceph/ceph:v19.2.8` |

The [sizing models](ceph-preflight.md#estimate-memory-and-disk) and
[daemon timing profiles](daemon-timing.md#rechecking-a-profile) depend on
measurements. Each guide lists the patches it accepts and refuses the others.

[Periodic](../contributing/ci.md#periodic-runs) samples published patches from both image sources.
Use [Discovery](../contributing/ci.md#discovery) to check one patch with every automatic test.
This includes Quincy 17.2.0 to 17.2.8 and the eight stable Reef patches from 18.2.0 to 18.2.8
(18.2.3 was retagged as 18.2.4).
Both lines stay outside release qualification.
To create a bucket with `LocationConstraint` through a non-master zonegroup, choose a gateway that forwards the request body.
Squid supports this from 19.2.3.
Avoid Quincy 17.2.8 and Reef 18.2.5 through 18.2.8 for that operation.

To compare Quincy patches, pass the same upstream tag to every role. For
example, use `ceph.Run(ctx, "quay.io/ceph/ceph:v17.2.0")`, or run the
cluster check on Linux with no role overrides:

```sh
CEPH_TEST_IMAGE=quay.io/ceph/ceph:v17.2.0 go test -count=1 -v \
  -run '^TestClusterLifecycle$' ./internal/integration
```

For upstream 17.2.2 use `-tags=ceph_bug_55304`. Its MGR can abort
when opening a module database. The [compatibility tag](bug-compatibility.md#ceph_bug_55304)
disables that storage. Omit it for the other eight upstream patches
and for fixed custom builds. CI selects it for 17.2.2.
For Quincy multisite also select [`ceph_bug_63373`](bug-compatibility.md#ceph_bug_63373)
on builds with the FIFO initialization defect.

`python3 .github/scripts/tests.py run TestClusterLifecycle --release 17.2.0 --source upstream`
runs the same test the way CI does. `--source pruned`, the default, uses the
lightweight role images instead. Results from those images are separate
from upstream compatibility. The netem, capture and clock helpers have
no Quincy qualification.

Quincy lacks PG primary overrides and standby isolation between CephFS
filesystems. A second filesystem is refused. On 17.2.0 through 17.2.7
`rbd pool init` leaves the completed validation in `rbd_info`. Starting
with 17.2.8, the fixture requires `rbd_trash` as well as the RBD application
tag.
When testing an [encrypted RBD clone](rbd.md#preparing-for-client-features), check that formatting the child succeeds before assessing flattening.
RGW policy deletion returns HTTP 200 and notification samples cannot use
`topic dump`.
Quincy rejects `CreateTopic` over HTTP when the notification endpoint includes credentials.
It returns `InvalidInput` and logs the transport reason.
The `rgw_allow_notification_secrets_in_cleartext` option is available from Reef.

Support is established on the patch each row names, where the repository's
continuous integration runs its test suites (see
[Supported releases](../contributing/ci.md#supported-releases) in the CI
guide). Another patch of the same release is expected to behave the same, but
only what has been run on it is known:

- On official Squid 19.2.6 images, use `go test -tags=ceph_bug_74579,ceph_bug_79803`.
  The CLI needs [`ceph_bug_79803`](bug-compatibility.md#ceph_bug_79803) to pull the realm and the secondary gateway needs [`ceph_bug_74579`](bug-compatibility.md#ceph_bug_74579) to forward bucket creation.
  CI selects both tags for every run on 19.2.6.
  For custom builds, [select only the tags your build needs](bug-compatibility.md#choosing-tags-for-your-build).
- On official Tentacle 20.2.0 to 20.2.2 images on arm64, use `go test -tags=ceph_bug_76967` for RBD mirroring.
  Without [`ceph_bug_76967`](bug-compatibility.md#ceph_bug_76967) every `rbd-mirror` daemon crashes at startup.
  CI selects the tag for these patches on arm64 runners.
- On official Quincy 17.2.8, Reef 18.2.4 to 18.2.8 and Squid 19.2.0 to 19.2.2 images, use `go test -tags=ceph_bug_68853` for CephFS mirroring.
  Without [`ceph_bug_68853`](bug-compatibility.md#ceph_bug_68853) a daemon that synchronizes several directories at once can report a snapshot as synced although files are empty on the destination.
  CI selects the tag for these patches.
- Squid 19.2.0 to 19.2.3 have neither the MGR command
  `fs subvolume snapshot getpath` nor `fs snapshot mirror ls`; both appear in
  19.2.4. Without the first, the fixture looks up the frozen UUID
  in the [snapshot directory](cephfs-subvolume.md) through libcephfs.
  Without the second, it reads [mirror policy](cephfs-mirror.md) from
  the metadata pool and confirms missing known paths with `dirmap`.
- On Tentacle 20.2.0 to 20.2.3, use [`aes` Cephx keys](ceph-configuration.md#ceph-releases).
  When the image tools lack key type support, `Run` with `WithAuthConfig` and `CreateClient` return `ceph.ErrUnsupported` before any change if asked to generate `aes256k` keys.
  The key-type tests run the official 20.2.3 image.
- [Periodic](../contributing/ci.md#periodic-runs) samples other patches, including Tentacle 20.2.4 and Squid 19.2.5, with both pruned role images and the upstream image.
  Sampling does not qualify a patch for support.
  The rolling upgrade tests keep [their own pairs](#other-release-pairs).

To run against Squid, pass a Squid image to `Run`:

```go
cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v19.2.8")
```

## Detecting the release at run time

Right after the first MON starts, `Run` executes `ceph --version` in the
first MON's essential image. The snapshot returned by `ceph.FactsOf(cluster)`
includes that release in `CephVersion` (for example, `"20.2.6"`). The fixture
uses it to choose commands that differ between releases.

Where tools reveal a feature, the fixture checks them directly so that
patched and stripped images are classified by their capabilities.

- For Cephx key types the fixture checks the essential image's
  `ceph-authtool`. For RBD namespace mapping it checks `rbd` in both setup
  clients and each cluster's client toolkit. Missing native support returns
  `ceph.ErrUnsupported` before any change.
- The CephFS snapshot path reader selects its source from the active
  MGR's command list. A client image without Python 3 cannot run the
  fallback (`ceph.ErrImageCapability`).
- The CephFS packages follow a MON or MGR that was replaced with another
  release. The command list and the snapshot schedule letters are those of the
  MGR that is active at the call, and `cephfs.Start` uses the release of the
  oldest MON in quorum. `CephVersion` keeps the release of the startup.

Inspect `Target`, `Version` and `Capability` on `*ceph.OperationError`.
Assert the expected refusal instead of skipping on the version string. See
[Classified errors](errors.md#tests-across-releases).

- The version describes the image of the first MON and of the fixture's Ceph
  CLI. Daemons started from other role images report their own release.
- `Run` fails if `ceph --version` does not print
  `ceph version <major>.<minor>.<patch> ...`. The image requirements demand this
  output.
- Combine only images of the same release in one cluster. Mixing releases is
  not supported: the fixture chooses command forms from the essential image
  and the client toolkit alone. A run that mixes releases establishes only
  what it observed for its roles and pairing; see
  [Mixed-release runs](#mixed-release-runs).

## Behavioral bug compatibility policy

Feature availability, release command/output differences and behavioral bugs
are separate compatibility questions. The
[bug compatibility policy](../contributing/bug-compatibility.md) selects a
bug-specific path by an explicit bug-ID build tag, never by inferring a fix
from a release or image-tag suffix, because custom images can contain
backports without changing the reported release. The
[registered tags](bug-compatibility.md#registered-tags) list affected images and how to combine tags.
Runtime adaptations below follow the release.

When a fixture path is missing, check for `ceph.ErrNotImplemented`.
This covers persistent RGW pending samples before Reef 18.2.5 and generic
per-image RBD mirror groups without `counter schema`. RBD mirror
`ImageCounters` reads named perf collections on Quincy. CephFS mirror
`PeerCounters` returns `ceph.ErrUnsupported` there, because the daemon keeps
no such counters.

On Quincy file-backed BlueStore uses a 16 MiB RocksDB write buffer unless
the caller supplies RocksDB options or an annex. On 17.2.8 only, explicit native calibration
[refuses sizes up to 426 MiB](osd-startup-benchmark.md#quincy-file-size-checks).

## Behavior that differs on Squid

Most differences are handled inside the module and need no action. The table
lists every known difference and what you can observe.

| Area | Tentacle 20.2.x | Squid 19.2.x | Effect on your test |
| --- | --- | --- | --- |
| Cephx key types and MonMap ciphers | 20.2.4 and later support `aes` and `aes256k`; earlier patches support only `aes`. | From 19.2.6, `aes256k` is the default and `aes` remains available. Earlier patches have only `aes`. | `WithAuthConfig` and `CreateClient` check the target tools and return `ceph.ErrUnsupported` for an unavailable key type; no silent fallback. |
| CephFS filesystem creation | `fs new` sets `max_mds` and `standby_count_wanted` inline. | Squid does not accept the inline settings, so the fixture runs `fs set` right after `fs new`. | None. Both forms complete before any MDS starts. |
| RBD mirroring of named namespaces only | The default namespace is put in `init-only` mode. | Squid has no `init-only` mode, so the default namespace is put in `image` mode. | On Squid nothing in the default namespace replicates unless you enable an image explicitly. |
| RBD namespace mapping | `Config.SourceNamespace` and `DestinationNamespace` may differ. | Squid lacks remote namespace mapping in `rbd-mirror`, `cls_rbd` and `librbd`, and its `rbd` has no `--remote-namespace`, so only namespaces with the same name can be mirrored. | `rbdmirror.Run` returns `ceph.ErrUnsupported`, naming the side whose `rbd` lacks the option, before changing anything when the names differ. |
| RBD mirror UUID | `rbd mirror pool info` prints `mirror_uuid` and `remote_namespace`. | Neither field is printed. The fixture reads the UUID from the pool's `rbd_mirroring` object and uses the same namespace name as the remote namespace. | None for the typed API. Your own parsing of `rbd mirror pool info` must tolerate the missing fields. |
| RBD receiver status | The rbd-mirror admin socket's `rbd mirror status` reports `namespace_replayers` with local and remote namespace names. | The default namespace's `image_replayers` sit in the pool entry and named namespaces appear by name only under `namespaces`. | None. `rbdmirror.Container.ReceiverStatus` and `WaitReceiverReady` normalize both forms. |
| RGW sync pipe records | A system-mode pipe has no `user` in its `params`. | The Squid `radosgw-admin` of the administration client records `"user": ""`. | None. Pipe readback accepts the empty value on Squid. |
| RGW account root as user-mode pipe principal | Objects replicate between buckets owned by the same account. | Squid checks ACL grants by user ID only. Grants to the account ID leave each source fetch failing with EPERM. Ordinary-user user-mode pipes work. | `multisite.SyncGroup.CreatePipe` returns `ceph.ErrUnsupported`, naming the Squid zone, before changing anything when the gateway of any zone runs Ceph 19. |
| RGW user-scope rate limit | A user's policy throttles every request that the user's S3 keys sign. | The gateway stores and reports the policy but never applies it to a request signed with the user's S3 key: the authenticated request user carries no stored user attributes, where the policy lives. A bucket's policy is applied. | `rgw.User.OverrideRateLimit` with `rgw.RateLimitScope{}` returns `ceph.ErrUnsupported`, naming the gateway and its release, before changing anything when the gateway runs Ceph 19, whatever the cluster runs. The bucket scope works on both. |
| RGW bucket sync status | `radosgw-admin bucket sync status --format json` prints JSON. | Squid ignores `--format json` and prints text. | None for `BucketSyncStatus` and `WaitBucketSyncReady`, which parse the text into the same structure and fail on unknown lines. Your own calls get text. |

### Differences you may hit in your own native checks

These affect commands or client libraries you run yourself, not the typed API:

| Topic | Squid behavior |
| --- | --- |
| Messenger encryption | Before 19.2.6 there is no `messenger dump` admin command showing per-connection encryption. On such a patch, check the daemons' `ms_*_mode` settings (for example with `ceph config show`) and, for your own librados or libcephfs clients, the `secure` mode on READY connections in `debug_ms=1` logs. |
| RGW STS roles | `radosgw-admin role get` for a missing role exits with code 2 and prints one ENOENT line. |
| Python `rbd` group API | `Group.id()` and `get_snap_info()` do not exist. Read the group ID from the `rbd_group_directory` object and member snapshots from each image's group snapshot namespace. Check that the group exists with `rbd group ls` before calling `list_snaps()`. For a missing group, Squid 19.2.5 returns an empty list, Tentacle 20.2.4 crashes the Python process, and Tentacle 20.2.5 and Umbrella 21.2.0 raise `ObjectNotFound`. |
| `rbd mirror pool info` | No `mirror_uuid` or `remote_namespace` fields; no `--remote-namespace` option. |
| `radosgw-admin bucket sync status` | Text output only. |
| `ceph fs status --format json` | Up to 19.2.6, the `rank` of a standby-replay daemon is the integer rank it follows. 19.2.7, Tentacle and Umbrella print the string `<rank>-s`, as the plain output does. Classify daemons by `state`, or read `ceph fs dump`. |

## Role images

`ceph.ImageSet` selects Essential, Client, CephFS, RBDAux, RGW and MGR, or an
All image that supplies every role and may be combined only with MGR. This is
the image model used by the module and its CI. Separate role images let a test
pull only the daemons and tools its features use; this repository's CI selects
them for that reason. One official image passed to `Run` supplies every role.
`Run(ctx, image)` treats the image as an aggregate. Pass
`ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(set))` to `Run` for explicit roles, with an empty
image argument (or the set's essential image, which is not a second input); a
missing optional feature image is an error.

| Role | Runtime responsibility |
| --- | --- |
| essential | MON, MGR and OSD in separate containers; bootstrap/administration, MGR modules, OSD classes/plugins |
| mgr | The MGR daemons and their modules, when `ImageSet.MGR` selects an image other than essential |
| client | Ordinary CLI, Python rados/rbd/cephfs bindings, encryption/striper clients, offline map diagnostics |
| cephfs | MDS and CephFS mirror runtime |
| rbd-aux | RBD mirror and cache-capable client runtime |
| rgw | Gateway and RGW administration/setup |
| all | Aggregate supplying every role |

```go
cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
	Essential: essentialRef,
	Client:    clientRef,
	CephFS:    cephFSRef,
	RGW:       rgwRef,
})), cephfs.WithFilesystems(cephfs.Config{Name: "shared"}),
	rgw.WithGateways(rgw.Config{Name: "s3"}))
if cluster != nil {
	testcontainers.CleanupContainer(t, cluster)
}
if err != nil {
	t.Fatal(err)
}
```

Use matching Ceph releases. The published role images are the
`<variant>-<release>` tags of the `ghcr.io/jsyoo5b/ceph-testcontainers-<role>`
repositories, for example `ceph-testcontainers-essential:official-20.2.6`;
this repository keeps no digest list of them. The deprecated
`ceph.DefaultImage` names the official-derived aggregate
`ceph-testcontainers-all:official-20.2.4`.

Cluster administration remains on MON/the stable multi-MON CLI. Ordinary
RBD/CephFS and native userspace oracles use the owned lazy client toolkit;
aggregate selections reuse their existing executor. Client setup and mirror
daemons use their respective client and feature images. RGW administration
runs in rgw without requiring a generic client. Cache daemon/plugin/socket
stay with their consuming librbd client. OSD plugins stay with essential, and
MGR modules with the MGR image. Caller-owned external clients remain caller-owned.

### The OSD implementation

Every OSD runs the classic implementation through the image's `ceph-osd`
command: the initial OSDs, `AddOSD` and every restart. The official Umbrella
21.2.0 image also ships the Crimson implementation, `ceph-osd-crimson`, but
its `ceph-osd` alternatives link points to `ceph-osd-classic`, so the module
runs the classic OSD there as well. The published essential role images keep
only the classic implementation.

The module offers no Crimson selection. Its bootstrap sets none of the MON
settings a Crimson OSD needs (the `allow_crimson` OSDMap flag, the `crimson`
pool flag and `crimson_cpu_num`), and its OSD script uses classic
command-line queries. An image whose `ceph-osd` runs Crimson is therefore not
a usable essential or OSD image: the Crimson OSD refuses to start without
`crimson_cpu_num` and never joins the cluster.

### The MGR image

`ImageSet.MGR` is the image of every manager the cluster starts: the initial
active and standby candidates of `Run` and the managers that `AddManager`
adds later. It replaces the whole MGR container, not a sidecar. Empty, it is
Essential (with `All`, the All image); no other role has a default. Use it to run an image that ships
modules the essential role image omits, together with the role images of the
other daemons: the `mgr-modules` role image of the release, which the official
variant publishes (`ceph-testcontainers-mgr-modules:official-<release>`), the official image, or a
consumer image built from either with additional modules:

```go
// mgrModulesRef is the mgr-modules role image of the same release.
images := ceph.ImageSet{Essential: essentialRef, Client: clientRef, MGR: mgrModulesRef}
cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)))
// Each manager started with the cluster's MGR image reports it through its Image method.
```

- The precedence for one manager is `DaemonOptions.WithImage` of its
  `AddManager` call, then `ImageSet.MGR`, then Essential. The override is the
  explicit per-daemon building block and is not checked.
- The MGR image must be of the cluster's release. When it is not the
  essential image, every manager start first runs `ceph-mgr --version` in a
  short-lived probe container of that image, which gets no keyring or cluster
  configuration and is removed afterwards. When the release differs from
  `ClusterFacts.CephVersion` the start fails before the manager's identity, key
  or container exists, so the daemon never runs: `Run` returns the partial
  cluster without that manager, and `AddManager` returns no handle. A missing
  `ceph-mgr` is `ceph.ErrImageCapability`. Adding modules does not make another
  release acceptable. The manager container is then created from the image ID
  that the probe checked, so rebuilding or retagging the image in between does
  not start an unchecked image; `ManagerContainer.Image` and
  `ClusterFacts.Images.MGR` keep the reference as given. The probe's removal is
  bounded (30 seconds) even when the start's context is cancelled, and a
  removal failure fails that start; `Terminate` removes a probe left behind.
- `ClusterFacts.Images.MGR` reports the resolved image and is never empty;
  finalization manifests and verification reports record it with the other
  roles. MGR containers are never recreated: `Stop` and `Start` keep the
  container, and a manager keeps its image until it is removed.
- Nothing in the module installs or names a module. Enable a module of the
  image with `override.SetMGRModule`, configure it with `override.SetConfig`
  (`mgr/<module>/<option>`), and read its state with `Observer.MGRModules`:
  a module whose dependency is missing is advertised with `CanRun` false and
  its `ErrorString`, and `SetMGRModule` refuses to enable it with an error that
  carries that `ErrorString` (for example `influxdb python module not found`). A membership
  change respawns every manager; `SetMGRModule` and its `Restore` return once
  a respawned active manager is available, so `Observer.MGRModules` and other
  MGR commands work right after them.
  `Observer.WaitMGRModuleReady` knows only built-in modules; probe a module of
  your own through its own command. The Dashboard, which the official image
  ships and essential does not, is prepared by the
  [`dashboard`](dashboard.md) package. The prometheus module
  that `Observer.ManagerMetrics` scrapes is not a baseline module either;
  the `mgr-modules` role ships it.
- The enabled list of `ceph mgr dump` also names the release's
  `mgr_initial_modules` defaults (iostat, nfs and nvmeof since Squid). The
  essential role need not ship them; a manager without them stays
  `HEALTH_OK`, and `Observer.MGRModules` lists them as enabled.

`TestMGRImageOfficialSlot`, `TestMGRImageWithoutEssentialManager` and
`TestMGRImageConsumerModule` (batch `mgr_image`) run the official image in the
MGR slot, an essential image without `ceph-mgr`, and a consumer image built
from the official image with one small module, including a module whose
dependency is missing and a module option value that Ceph refuses. In the same
batch, `TestManagerPrometheusExporter`, `TestManagerMetrics`,
`TestManagerWatchReportsFailoverAndServiceAdvertisement`,
`TestMGRRuntimeRestoration` and the receiver recipes below run their managers
from the `mgr-modules` role image. The batch declares
`image-roles=essential,client,mgr-modules`, so CI supplies
`CEPH_TEST_MGR_MODULES_IMAGE`; a role run without it fails before any cluster
starts, rather than falling back to the essential or the official image.

### Receivers of MGR modules

A test whose SUT scrapes or receives what an MGR module sends composes the
existing primitives; no helper wraps them. It holds one `override.SetConfig`
handle per `mgr/<module>/<option>`, enables the module with
`override.SetMGRModule`, and runs its scraper or receiver in a container it
owns on `ClusterFacts.NetworkName`, which needs no Ceph configuration or
keyring. It restores the module before the options and stops the receiver
last. On 21.2.0 the essential role ships none of these modules, so the MGR
slot needs the `mgr-modules` role or another image that ships them.

- prometheus (`TestManagerPrometheusIndependentScraper`):
  `Observer.ManagerMetrics` scrapes through the control container; a SUT that
  scrapes on its own must check content, not the status code. A standby
  answers `/metrics` with 200 and an empty body under either
  `standby_behaviour` (`error` changes only the index page), and an
  unchanged body is also a 200. Identify a pool by its native `pool_id` and
  require a fresh increase of its `ceph_pool_wr` after a write the SUT made;
  the counter comes from PG statistics, so the deadline covers that report
  as well as `scrape_interval`. A promoted manager rebuilds its PG
  statistics from the OSD reports it receives, so its first answers can
  carry the pool with a lower `ceph_pool_wr` (0 on Ceph 19 a few seconds
  after `ceph mgr fail`). The counter is cumulative and returns to the
  previous value without a write, so wait for it before comparing a later
  increase. Follow the active manager with
  `Observer.WatchManagers` or `Observer.ManagerServices`: after a failover
  the advertisement can take more than ten seconds, and a changed
  `mgr/prometheus/` option restarts the listener while the old URL stays
  advertised. Daemon perf counters are excluded by default; they need
  `mgr/prometheus/exclude_perf_counters` set to false or a separate
  ceph-exporter, which the fixture does not run.
- alerts (`TestManagerAlertsSMTPDelivery`): the module mails when the set of
  health checks changes or a count grows, and never periodically. Its first
  pass after an enable or a failover reports every current check as New,
  and the new active manager sends from its own address. It has no retry: a
  change made while the receiver is down is lost, `ALERTS_SMTP_ERROR` (read
  with `Observer.HealthDetails`) is the only native signal, and the next
  change can arrive as a Cleared without its New. `ceph alerts send` is a
  transport control that reports no change. The message carries no fsid;
  put an identity the SUT can match into `smtp_from_name` or
  `smtp_sender`. `smtp_ssl` is implicit TLS against the MGR image's system
  trust store, with no STARTTLS.
  Ceph 20 and later split a comma-separated `smtp_destination` into one envelope recipient per address.
  Quincy, Reef and Squid pass the list to Python as a single recipient.
  Depending on the MGR image's address parser, the envelope contains only the first address or the entire string, including the comma.
  Use one destination on those releases.
  The `To` header always preserves the configured value, so [check the envelope separately](../best-practices/manager-modules-and-dashboard.md#deliver-alerts-to-an-smtp-receiver-the-test-owns).
- telegraf (`TestManagerTelegrafDelivery`): the module reads `address` and
  `interval` once when it starts, so set them before enabling it and change
  the address only while it is disabled. Its first pass comes about ten
  seconds after the start. The scenario checks one newline-terminated line
  per observed UDP datagram or one cleanly closed TCP connection per observed
  timestamp. A quiet UDP sample establishes the lines received, with no count
  of the lines sent. Match the cluster by the `fsid` tag, never by the
  sender, which changes on a failover. A send failure appears only in the active
  manager's container log: health stays unchanged, `ceph telegraf send`
  still reports success, and the passes of an outage are lost.

`RunNativeCommand` requires Python in the actual target container, and keeps
explicit capability checks. Selecting a toolkit does not add utilities to a
daemon. The [image requirements](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/IMAGE_REQUIREMENTS.md),
which include the [role contract](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/IMAGE_REQUIREMENTS.md#roles),
define the supported runtime dependencies.

### Only what the official image ships

Every baseline module feature works with the unmodified official image of each
supported release. The module relies only on components that image ships and
never installs packages at run time. This has visible consequences:

- No `tc`, `ip`, `iptables` or `nft` in the Ceph containers. Network faults
  of the baseline are whole-endpoint Docker operations or Ceph messenger
  options (see [Fault injection](fault-injection.md)).
- No kernel RBD mapping or kernel/FUSE CephFS mounts by default: clients use
  librbd and libcephfs in user space. A kernel mapping or mount is the opt-in
  [`rbd/krbd`](rbd-krbd.md) or [`cephfs/kernelmount`](cephfs-kernelmount.md).
- No privileged containers, host disks or LVM: OSDs default to sparse
  BlueStore files; MemStore and memory-backed BlueStore are opt-in alternatives.
- The default cluster can run without the Dashboard, cephadm, ceph-volume,
  NFS Ganesha and iSCSI gateways. Include the Dashboard module in the MGR
  image when using the explicit [Dashboard fixture](dashboard.md).

Extra tools and services for your own tests (go-ceph programs, S3 SDKs, a
Vault server for RGW server-side encryption, and so on) belong in their own
images, not in the Ceph role images.

### Opt-in extensions

An extension is a feature that needs tools the official image does not ship.
You select it explicitly, together with the image that provides the tools; no
baseline feature and no default uses it.

- The module checks the selected image against the extension's contract, and
  separately what the engine must grant (capabilities, kernel features), before
  it changes anything. A missing selection or tool is
  `ceph.ErrImageCapability`, and a denied permission or an unsupported kernel
  is `ceph.ErrEnvironmentUnavailable`, each with a narrower error of the
  extension (see [Classified errors](errors.md#image-capabilities-and-optional-extensions)).
  A tag name is not trusted, nothing is installed at run time, and there is
  no fallback.
- The Ceph containers keep their images. An extension's tools run in a helper
  container that the module starts and removes. The clock helper is the
  exception: the module copies its library into the armed MONs and never
  starts it.
- [ceph-testcontainers-images](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md)
  defines each contract, checks images against it and publishes one image per
  extension. Any image that meets the contract works, including one from a
  private registry or a local build.

| Extension | API | Helper image | Contract |
| --- | --- | --- | --- |
| netem packet delay and loss | `ApplyNetworkProfile` (see [Fault injection](fault-injection.md#delaying-packets-below-ceph)) | `fault.NetemHelperImage` | netem contract 1 with its selector profiles: `sh`, `sleep`, `tc` and `ip` with JSON output, netem, `prio` and u32, `python3`; the engine grants `NET_ADMIN` to the helper and has the netem qdisc, and for peers the `prio` qdisc and the u32 classifier |
| OSD main-device delay and EIO | `blockio.Run` (see [Fault injection](fault-injection.md#delaying-or-failing-an-osds-device)) | `blockio.HelperImage` | blockio contract 1: `python3`, `sh`, `sleep`, `dmsetup`, `losetup` and `blockdev`; the engine runs the helper privileged with its `/dev`, and its kernel has loop devices and device-mapper with the `linear` target, and `error` or `delay` for the fault applied |
| MON wall clock offset | `fault.ApplyClockOffset` on a MON armed with `ceph.ClockConfig` (see [Fault injection](fault-injection.md#offsetting-a-mons-wall-clock)) | `fault.ClockHelperImage` | clock contract 1: the libfaketime `default` build and its build manifest; the MON image needs glibc 2.34 or later |
| Packet capture | `capture.Start` (see [Packet capture](capture.md)) | No default. Set `capture.Request.HelperImage`. | packet-capture contract 1: `sh`, `sleep`, `tcpdump` with the `cap_net_raw` file capability and `python3`, run as a non-root user; the engine grants `NET_RAW` to the helper |

`NET_ADMIN` is granted only to the opt-in netem helper, not to the Ceph
daemons. The netem extension does not require Docker's privileged mode. It delays, drops,
rate-limits, reorders, duplicates or corrupts the packets that a container
sends, on the whole interface or only to selected peers, families and TCP
ports, and with `NetworkProfile.Direction` also what peers send to it (shaped
at the peers' endpoints). The module checks the kernel's `prio` qdisc and u32
classifier in its preflight helper before it selects peers. Packet inspection
is the separate [`capture`](capture.md) package.

## One daemon from another image

`DaemonOptions.WithImage` starts one new MON or MGR, and `OSDOptions.WithImage` one new
OSD, from an image other than the cluster's essential image. They are options of
`AddMonitor`, `AddManager` and `AddOSD` respectively. `cephfs.MDSOptions.WithImage`
does the same for one MDS, whose default is the cluster's CephFS image. It is an
option of `Filesystem.AddMDS` and `MDS.StartReplacement`.

```go
osd, err := cluster.AddOSD(ctx, ceph.OSDOptions{}.WithImage("registry.example/ceph:other"))
if err != nil {
	t.Fatal(err)
}
// osd.Image() is "registry.example/ceph:other"; the cluster's default essential image is unchanged.
release, err := osd.Version(ctx) // what the running daemon reports, such as "20.2.6"
```

To move a client session from one release to another, start the filesystem from
one CephFS image, add a standby from the other and stop the active MDS:

```go
standby, err := fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage("registry.example/ceph-cephfs:other"))
if err != nil {
	t.Fatal(err)
}
// standby.Image() and standby.Version(ctx) describe this daemon only.
```

Read this scope before relying on it:

- It overrides one container. The cluster's images, `ClusterFacts` and the
  other daemons are untouched. For a MGR it takes precedence over
  `ImageSet.MGR`; to run every manager from another image, select it there.
- `CephVersion` is recorded once from the first MON and the CLI image. It does
  not describe an overridden daemon: use the daemon handle's `Version`, which
  reads the daemon's own admin socket and fails when the reply has no
  recognizable version. `Image` reports the image the container was started
  from, not its release.
- A re-launched daemon keeps its image unless the call names another:
  `DetachedOSD.Reopen` and `MonitorContainer.Replace` (with
  `MonitorStorage.WithVolume`) start the daemon from the image it ran from, or
  from the one their `WithImage` option names. MGR containers are not
  recreated; add a manager from the other image and remove the old one.
- A stopped and restarted MDS keeps its container and image.
  `MDS.StartReplacement` starts the new daemon from the image of the stopped
  MDS, or from the one its option names. Every MDS that `ScaleMDS` starts later
  uses the cluster's CephFS image, also when it takes the place of an MDS from
  another image. To keep the other image, call `AddMDS` with the option again.
- An MDS can take over a rank only if it knows every compat feature that the
  filesystem has recorded. Squid added such features, so an MDS older than Squid
  cannot follow a Squid one. Squid, Tentacle and Umbrella have the same features,
  so Ceph does not refuse an older MDS among them (see
  [Mixed-release runs](#mixed-release-runs)). Ceph asks for one active rank while
  the releases differ: call `ScaleMDS(ctx, 1, 0)` first. It also asks for
  standby-replay to be off.
- An MDS image whose release lacks `aes256k` (before Squid 19.2.6 or Tentacle
  20.2.4) cannot use the keys that newer MONs create by default. Start such a
  cluster with
  `ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})`.
- The release check of a separately started client container still compares
  with `CephVersion` and is unchanged.
- Nothing checks that the image exists, has the daemon binary, or is
  compatible with the running cluster. No combination is claimed as
  supported, for the MDS as for the other daemons. See
  [Mixed-release runs](#mixed-release-runs) for the pairings that have been
  run.

## Rolling upgrade from Squid to Tentacle

`TestRollingUpgradeSquidToTentacle` moves a running 19.2.8 cluster to 20.2.6 one
daemon at a time, in the upstream order, with the published official role images
of both releases (the `ceph-testcontainers-<role>` tags `official-19.2.8` and
`official-20.2.6`). It runs on the host network, or on a bridge when
`CEPH_TEST_NETWORK=bridge` asks for it:

1. `osd set noout`.
2. Each of three MONs: `MonitorContainer.Replace` with the Tentacle image, on
   the store and address the MON keeps. The monmap's members and addresses do
   not change; after the last MON, `min_mon_release_name` becomes `tentacle`
   and the MONs commit a new monmap epoch for it.
3. The MGR: a Tentacle manager is added, then the Squid one is removed.
4. Each of three OSDs: `Detach`, then `Reopen` with the Tentacle image, so the
   Squid-written store is opened by Tentacle.
5. `osd require-osd-release tentacle`, `osd unset noout`, all PGs clean.

After every step `ceph versions` must show exactly the expected per-role
layout, every acknowledged write reads back with its digest, and a new batch of
writes is acknowledged. Squid 19.2.8 creates `aes256k` keys, so the upgraded
cluster ends in `HEALTH_OK`. A cluster with `aes` keys, the only type before
19.2.6, reports the `AUTH_INSECURE_*` health checks and `HEALTH_ERR` from the
first Tentacle MON on. The fixture rotates no key.

Before the first MON replacement, a Python worker in the Squid toolkit opens
one librados client and one I/O context. At the source, after each MON
replacement, MGR addition and removal, and OSD reopen, and after the final
clean wait, the worker writes a distinct object. It checks all its writes
and one write from each fresh batch. A separate client reads back every
acknowledged object, including the worker's. Each reply must match the
checkpoint sequence, object digest, process ID, startup nonce and Python
client and I/O context identities. The worker closes both handles before
cluster teardown.

These ten checkpoints allow librados to reconnect internally. They do not
establish continuous availability during a replacement. A worker failure
ends the test without reopening the client.

The daemon upgrade leaves the control CLI and toolkit on Squid until
`AdoptAdminKeyring` replaces them with the supplied images.
`ClusterFacts.CephVersion` and default images still describe the source
release even after adoption. Operations that select command forms from
startup facts continue to use Squid forms. RGW operations use the release of
the gateway or administration client that runs them, and the
[CephFS packages](#detecting-the-release-at-run-time) ask the running MONs and
MGR. The test covers only this release pair in the forward direction.

### Other release pairs

Three more tests upgrade other pairs in the order above, with the same
checks after every step, and one attempts a pair that Ceph refuses. These run on a
bridge network only, without the retained librados client, interruptions or
key rotation.

| Test | Pair | What it establishes |
| --- | --- | --- |
| `TestRollingUpgradeSquidToUmbrella` | 19.2.8 to 21.2.2 | An upgrade across two releases, the widest gap Ceph accepts, without running Tentacle in between. `min_mon_release` and `require_osd_release` end at `umbrella` |
| `TestRollingUpgradeTentacleToUmbrella` | 20.2.6 to 21.2.2 | An upgrade between the two newest releases. `min_mon_release` and `require_osd_release` end at `umbrella` |
| `TestRollingUpgradeTentaclePatch` | 20.2.3 to 20.2.6 | An upgrade within one release line, across 20.2.4, the first Tentacle patch with `aes256k` keys. Both release names stay `tentacle`, so the evidence is the patch version each daemon reports |
| `TestRollingUpgradeRefusesThreeReleases` | One MON of three from 18.2.8 to 21.2.2 | `Replace` returns an error and a handle, and the new MON exits with status 1 and logs `you can only upgrade 2 releases at a time`. The other two MONs keep quorum on the unchanged monmap and writes are acknowledged. `Replace` on the returned handle with 20.2.6 rejoins the MON on the same store volume and address |

Reef appears only as the source of the refused upgrade; it is not a supported
release. The supported patches in these tests move with the
[supported releases](../contributing/ci.md#supported-releases). 20.2.3 and 18.2.8 stay.

### Migrate Cephx keys after the upgrade

A cluster that began with `aes` keys keeps them through the upgrade.
`TestRollingUpgradeAdminKeyring` continues from the last checkpoint on
19.2.8 → 20.2.6, from a cluster started with
`AuthConfig{KeyType: CipherAES, AllowedCiphers: []CephxCipher{CipherAES, CipherAES256K}}`.
Leave both ciphers allowed during the migration. Quiesce
clients and other fixture operations and keep the core daemons running.

On such a cluster, both `ManagerContainer.RotateKey(ctx)` and
`OSDContainer.RotateKey(ctx)` produce **aes**, its preferred cipher. To select **aes256k**, finish any pending rotation first. In each
upgraded daemon container, run the following with `entity` and `keyring`
set for that daemon. Keep shell tracing off and the rotation output private.

- For `mgr.NAME`, use `/etc/ceph/mgr.keyring`. Every start copies that
  file over `/var/lib/ceph/mgr/ceph-NAME/keyring`.
- For a volume-backed `osd.ID`, use `/var/lib/ceph/osd/ceph-ID/keyring`.

```sh
set -eu
umask 077
tmp=$(mktemp)
ceph auth rotate --key-type=aes256k "$entity" >"$tmp"
ceph-authtool "$keyring" --import-keyring "$tmp"
rm -f "$tmp"
```

After a failed import, keep the private file and retry the import before
restarting. Stop and start the same handle. Wait for the active MGR to
return with a new GID or the OSD to return up and the cluster to become
clean before proceeding. Other legacy service identities can keep
`AUTH_INSECURE_SERVICE_KEY_TYPE` active.

Finally run `ceph auth rotate --key-type=aes256k client.admin` in an
upgraded MON and capture stdout privately as the byte slice `entry`.
Do not log the output. Before issuing any further fixture commands, call

```go
err := cluster.AdoptAdminKeyring(ctx, entry, ceph.ImageSet{
	Essential: tentacleEssential,
	Client:    tentacleClient,
})
```

Use `ceph.ImageSet{All: tentacleAll}` for an aggregate image. Keep the entry
and images for retry on the same cluster. Verification rejects a stale
key before changing the bootstrap record. Once verification succeeds,
a failed call can leave a new connection snapshot, partially replaced
CLIs or a mix of old and new daemon files. Keep clients quiescent until
the retry succeeds, or terminate the cluster without retrying.

A CLI before 19.2.6 cannot read this key. Adoption always
replaces the control and toolkit containers. Reacquire their handles.
The same cluster now uses the new key for MON, MGR and OSD admin files,
connection snapshots and future launches. Existing service containers such
as RGW and MDS retain the old admin file. Commands that use it, including
`Gateway.Admin`, can fail until you
[refresh those services](#refreshing-running-services-after-an-admin-rotation).
New services need images that understand
aes256k. Startup facts and image defaults stay on Squid 19.2.8 in this example, so explicitly
select Tentacle with `WithImage` for new OSDs and MON replacements.
Other credentials, service tickets and cipher policy are outside this step.

#### Refreshing running services after an admin rotation

`RefreshServiceAdminKeyring` gives a running MDS or RGW the new admin key.

1. Choose MDS and RGW images that can authenticate with the new key before you
   start those services. Keep commands and clients quiescent during the rotation.
2. Finish `AdoptAdminKeyring` and reacquire the control and toolkit handles.
3. Refresh each registered, running service and check each error:

   ```go
   err = cluster.RefreshServiceAdminKeyring(ctx, "mds."+mds.DaemonName)
   err = cluster.RefreshServiceAdminKeyring(ctx, "rgw."+gateway.DaemonName)
   ```

4. Restart each gateway so that it loads its `client.admin` identity again, and
   read its `S3Endpoint` again.
5. Give the clients that you attached yourself the new credentials. The fixture
   does not update them.

The refresh authenticates a staged file with the Ceph CLI of the service's image
and then replaces the fixture's admin file. It refuses a removed service, a file
that was changed outside the fixture and a CLI that cannot use the key.
After a failed or canceled call, call it again for the same service, also when the
reply to the replacement was lost. If the error reports a staging path that could
not be cleaned up, check that path before clients resume. A later
`AdoptAdminKeyring` selects a new key for the calls after it.

The S3 credentials of users and the separate key of an MDS daemon stay unchanged.

### Identify the daemon that upgraded

At a stable checkpoint, enumerate `Monitors(ctx)`, `Managers(ctx)` and `OSDs(ctx)` on the cluster.
Record each role, daemon ID and container ID alongside the handle's `Version(ctx)` result.
It reads the running daemon's admin socket and returns major.minor.patch.
Refresh the roster after the reads and repeat any comparison affected by replacement.
Sequential reads cannot establish a simultaneous inventory.

For example, in a [bridge run](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1356) the first replacement reported 20.2.4 on mon.a while mon.b and mon.c still reported 19.2.5.
The old mon.a handle was stale.
`ceph versions` gave the correct counts but could not identify which MON had changed.
Keep an absent handle, a stale handle, an unreachable socket and missing cluster reports distinct.
None supplies a version for that daemon.

### An interrupted upgrade, resumed

`TestRollingUpgradeResumesAfterInterruptions` (host network unless a
bridge is asked for) stops the same upgrade part-way in each daemon phase and resumes it forward:

| Phase | Interruption | State while stopped | Resume |
| --- | --- | --- | --- |
| MON | `Replace` of mon.b from an image without `ceph-mon`; the old container is already gone | quorum of a (Tentacle) and c (Squid); the monmap members and addresses are unchanged; writes are acknowledged | `Replace` on the handle the failed call returned, with the Tentacle image, on the retained store |
| MON | mon.c (Squid) replaced on its own Squid image while mon.a runs Tentacle | a Squid MON rejoins a quorum with a Tentacle MON | mon.c later moves to Tentacle |
| OSD | `Reopen` of osd.1 from an image without `ceph-osd` | the PGs keep two of three replicas; writes are acknowledged | `Detach` of the failed handle, then `Reopen` with the Tentacle image |
| OSD | osd.2 reopened on Squid while the MONs and MGR run Tentacle | a Squid OSD rejoins under Tentacle MONs | osd.2 later moves to Tentacle |

At the end every acknowledged write reads back, the monmap's members and
addresses (on the host network, their ports) are the ones the Squid cluster
started with, and the layout is all Tentacle. The monmap epoch moves once, when
the last MON runs Tentacle and the MONs commit `min_mon_release`. A stopped step never needs anything but the call that failed:
the retained store and the returned handle are enough to continue.

### Services during a rolling upgrade

`TestRollingUpgradeWithServices` runs the same upgrade on a bridge network under a
filesystem with one active MDS, one gateway and one RBD image, all of 19.2.8.
The MDS and the gateway keep serving on 19.2.8 until `require-osd-release` is
`tentacle`. Then they move:

1. The MDS: `Stop`, `ceph mds fail` with its name, then `MDS.StartReplacement` with the
   Tentacle image. The new MDS takes rank 0. `MDS.RemoveStopped` removes the old one.
2. The gateway: no operation replaces a gateway outside multisite. The test
   calls `Gateway.Remove`, then `rgw.Start` with
   `rgw.Config{SkipUserCreation: true}` and `testcontainers.WithImage`, because
   `rgw.Start` otherwise uses the image that the cluster started with. The
   user, its buckets and its objects stay, and S3 is down in between.

After every step the running MDS and gateway must report the expected release, and a
19.2.8 and a 20.2.6 client each open new connections, write, and read everything back.
`TestCephFSOlderClientKeepsSessionOverMDSUpgrade` covers a client session that stays
open over the MDS change (see [Mixed-release runs](#mixed-release-runs)).

## Mixed-release runs

The module supports clusters whose roles all run one release.
The following mixed-release runs establish only the results shown.

| Run | Roles and releases | What it established |
| --- | --- | --- |
| [Rolling upgrade from Squid to Tentacle](#rolling-upgrade-from-squid-to-tentacle) (`TestRollingUpgradeSquidToTentacle`, `TestRollingUpgradeResumesAfterInterruptions`) | MONs, MGR and OSDs moved one at a time from 19.2.8 to 20.2.6; the fixture's CLI and client toolkit stay on 19.2.8 | Acknowledged writes read back and new writes are acknowledged after every step, and an interrupted upgrade resumes forward |
| [Other release pairs](#other-release-pairs) (`TestRollingUpgradeSquidToUmbrella`, `TestRollingUpgradeTentacleToUmbrella`, `TestRollingUpgradeTentaclePatch`, `TestRollingUpgradeRefusesThreeReleases`) | MONs, MGR and OSDs moved one at a time from 19.2.8 to 21.2.2, from 20.2.6 to 21.2.2 and from 20.2.3 to 20.2.6; one MON of an 18.2.8 cluster refused on 21.2.2 and moved to 20.2.6 | The checks of the previous row for the three completed upgrades, and recovery of a MON after a refused version gap |
| [Services during a rolling upgrade](#services-during-a-rolling-upgrade) (`TestRollingUpgradeWithServices`) | MONs, MGR and OSDs moved from 19.2.8 to 20.2.6 under an MDS, a gateway and an RBD image of 19.2.8, then the MDS and the gateway; clients of both releases throughout | After every step new connections of both clients wrote and read back files, RBD ranges and RADOS objects, and S3 objects read back. S3 was down while the gateway was removed and started again |
| OSD recovery between two releases (`TestOSDMixedReleaseRecoveryAndBackfill`) | MONs and MGR of 20.2.6 with one OSD of 19.2.8 and one of 20.2.6, and the same with 21.2.2 over 20.2.6; `require-osd-release` stays at the older release | Log recovery and backfill of an older replica from a newer primary and of a newer replica from an older primary, with every object read back |
| OSD faults between two releases (`TestOSDMixedReleaseHeartbeatFailure`, `TestOSDMixedReleaseSecondFault`) | The same clusters with three and four OSDs; `require-osd-release` stays at the older release | Two older OSDs reported a newer one whose cluster network was cut, and it returned. An OSD stopped while it was backfilled in place of an OSD of the other release. All PGs became clean and every acknowledged write read back |
| MGR modules, diagnostics and verification after a MGR change (`TestManagerModulesOnMixedRelease`) | A 19.2.8 cluster with a filesystem whose MGR moved to 20.2.6, and a 20.2.6 cluster whose MGR moved to 21.2.2 | Subvolumes, minute and month snapshot schedules and quiesce sets worked before and after the change, and the new MGR kept the older schedules. Diagnostics were complete. A verification started after the change was clean. One that was active during it reported only the removed and the added MGR as gaps |
| RGW incremental sync timing profile (`TestRGWTopologyStartupTimingEffectiveValues`, `TestRGWStartupPollTimingProfile`) | 19.2.5 essential and client role images with a 20.2.4 rgw image | `TimingProfile.IncrementalSync` is accepted because the gateway's `radosgw` is 20.2.4, although the cluster reports 19.2.5, and its effective values reach the gateways. In the same run the workload of `TestRGWStartupPollTimingProfile` failed afterwards: a second PUT of an object answered 403 `AccessDenied` on this pair |
| Legacy replication destination readback | Squid 19.2.5 cluster and writer RGW with a Tentacle reader RGW on the same cluster | The 20.2.2 reader doubled the stored ARN prefix. The 20.2.4 reader returned the original destination. This checked only policy readback and did not exercise inter-zone object transfer. |
| MDS takeover (`TestCephFSStandbyFromAnotherImage`, `TestCephFSReplacementFromAnotherImage`, `TestCephFSPatchReplacementFromAnotherImage`) | An active MDS of 19.2.8 under MONs, MGR and OSDs of 20.2.6 or 21.2.2, one of 20.2.6 under 21.2.2, and one of 20.2.3 under 20.2.6, then an MDS of the cluster's release | The newer MDS took rank 0 of the stopped one, as a standby and as a replacement (20.2.3 only as a replacement), and the files written before read back |
| MDS upgrade with two ranks or standby-replay (`TestCephFSTwoRankMDSUpgrade`, `TestCephFSStandbyReplayMDSUpgrade`) | MDSs moved from 19.2.8 to 20.2.6 and from 20.2.6 to 21.2.2, under MONs, MGR and OSDs of the newer release | After a reduction to one rank and the move, two ranks of the newer release served the files written under both ranks before. With standby-replay off during the move, a daemon of the newer release followed the journal afterwards |
| MDS in the wrong order (`TestCephFSOlderMDSAfterNewer`, `TestCephFSNewerMDSUnderOlderMonitors`) | An MDS of 19.2.8 on a cluster of 20.2.6 or 21.2.2, one of 20.2.6 on a cluster of 21.2.2, and one of 20.2.6 on a cluster of 19.2.8, each after an active MDS of the cluster's release | Ceph refused none of them. Each took rank 0, as a standby and as a replacement, and a client read the files back. This is an observation, not a supported order |
| CephFS client session over an MDS upgrade (`TestCephFSOlderClientKeepsSessionOverMDSUpgrade`) | A 19.2.8 client while the MDS moved from 19.2.8 to 20.2.6, and a 20.2.6 client while it moved to 21.2.2; MONs, MGR and OSDs of the newer release | Before the move, the older MDS and the newer MGR made a subvolume snapshot and a clone with the right bytes. The client kept its session, open file and `flock`. Afterwards clients of both releases read each other's bytes, and the older one read a new snapshot and got `EDQUOT` at a quota. Requests in flight during the move were not covered |
| Newer CephFS client (`TestCephFSNewerClientOnOlderCluster`) | A 20.2.6 client on a 19.2.8 cluster, and a 21.2.2 client on a 20.2.6 cluster | It exchanged bytes and a `flock` with a client of the cluster's release, read a snapshot and got `EDQUOT` at a quota |
| CephFS after a MON upgrade (`TestCephFSStartAfterMonitorReleaseChange`) | A 19.2.8 cluster whose MONs moved to 20.2.6 or 21.2.2, with MDSs of that release | Two new filesystems got the settings of the MONs' release |
| One RGW gateway of another release (`TestRGWRateLimitGatewayRelease`) | A 20.2.6 or 21.2.2 gateway on a 19.2.8 cluster, and a 19.2.8 gateway on a cluster of 20.2.6 or 21.2.2 | The newer gateway applied a user's rate limit. The older one was refused by its own release |
| Newer gateway in a multisite pair (`TestMultiClusterRGWDestinationGatewayImage`, `TestMultiClusterRGWReplaceGatewayBuild`) | 20.2.6 clusters with a 21.2.2 gateway in the second zone, from the start or as a replacement | Object versions replicated in both directions |
| The same multisite pair with 19.2.8 clusters and a 20.2.6 gateway | Not in the tests | PUT through the 20.2.6 gateway answered 403 `AccessDenied`, and its log says `failed writing data log`. The 19.2.8 OSD image has no `sem_set` object class, which the 20.2.6 image adds. Upgrade the OSDs of a zone before its gateway |

The reverse pairing, a 20.2.4 cluster with a 19.2.5 rgw image, does not
start: `multisite.Run` fails before any gateway starts, because the 19.2.5
`radosgw-admin` cannot fetch the MON configuration of the 20.2.4 cluster. So
the expected `ceph.ErrNotImplemented` for an unqualified 19.2.5 gateway
was not reached on that pair. The Docker-free
`TestPollTimingProfileOutcomeFollowsTheGatewayBinary` judges the
outcome from the release the gateway's `radosgw` reports.

None of these runs makes another pairing, another role or a downgrade supported.

## Related APIs

- [`ceph`](cluster.md): `Run`, `FactsOf`, `ImageSet` (including `MGR`), `ImageOptions` (`WithImageSet`, `WithCephFSImage`, `WithRGWImage`), `DaemonOptions.WithImage`, the error categories.
- [`cephfs`](cephfs.md): `MDSOptions.WithImage`, `Filesystem.AddMDS`, `MDS.StartReplacement`, `MDS.Image`, `MDS.Version`.
- [`cephfs/mirror`](cephfs-mirror.md): `Run`, `Container.RebalanceDirectories`.
- [Classified errors](errors.md): `ErrUnsupported`, `ErrImageCapability` and how to write tests that hold on every release.
- [`rbd/mirror`](rbd-mirror.md): `Run`, namespace mapping.
- [`rgw/multisite`](rgw-multisite.md): `Run`, `WithTopologyConfig`, `Config.SetupImage`, `Config.DestinationGatewayImage`, `Fixture.ReplaceGateway`.
- [Testing this repository](../contributing/testing.md): running the module's own suites against another image or release.
