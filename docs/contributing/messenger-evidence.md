# Messenger evidence

The [Messenger client guide](../guides/messenger-client-fixtures.md) says how to build a condition
and what a client sees. This page names the tests that checked it, what they log
and the helpers that exist only in this repository.
The tests prove that the fixture is ready. They do not test a client's protocol
implementation.

The test names are those of `internal/integration` and its packages `cephfs`, `rbd`
and `rgw`. Run one with `python3 .github/scripts/tests.py run <name>`. A test logs
its record under the name in the column "Logs".

## Profiles

| Case | Tests |
| --- | --- |
| Image: Tentacle 20.2.6, 20.2.5 and 20.2.3 | 20.2.6 by default. The held-session comparison requires 20.2.5. `TestMessengerClientProfileWithoutKeyTypes` runs 20.2.3 |
| Messenger v1: never bound or advertised | every profile |
| Monitors: three | every profile |
| Managers: two | every profile but the next |
| Managers: none at bootstrap, two started later | `TestMessengerClientProfileDelayedManagers` |
| OSD: none | `TestMessengerClientProfileSecure` |
| OSD: one MemStore OSD | `TestMessengerClientProfileCRC` |
| CRUSH and pool: legacy tunables, a straw root, a rule that chooses OSDs; a pool with one PG and size 1; no pool with `hashpspool`, `.mgr` included | `TestMessengerClientProfileCRC`, `TestOSDMemStoreLegacyPlacement`, `TestRADOSMutationContracts` |
| Key type / service cipher: `aes256k`/`aes256k` | `TestMessengerClientProfileSecure` |
| Key type / service cipher: `aes`/`aes` | `TestMessengerClientProfileModeRejection/managers` |
| Key type / service cipher: `aes`/`aes256k` | `TestMessengerClientProfileCRC/bridge` |
| Key type / service cipher: `aes256k`/`aes` | `TestAuthCiphersAndTicketLifetimes` |
| Ticket lifetimes: 12 s MON and service tickets | `TestMessengerClientProfileSecure` (one librados session outlives two lifetimes of each ticket) |
| Ticket lifetimes: 120 s, with fast MON timing | `TestMessengerClientProfileIdleTickets` |
| Ticket lifetimes: 1.5 s MON tickets, 12 s service tickets | `TestMessengerClientProfileShortTickets`, a [manual test](testing.md#manual-tests) |
| `global_id` reclaim: not allowed insecurely | `TestMessengerClientProfileSecure` |
| Connection modes: every connection secure | `TestMessengerClientProfileSecure`, which reads all six `ms_*_mode` options from each MON and MGR |
| Connection modes: MONs, MGRs and OSDs accept only CRC from clients | `TestMessengerClientProfileCRC` |
| Connection modes: MONs only CRC, MGRs only secure | `TestMessengerClientProfileModeRejection/monitors` |
| Connection modes: MONs only secure, MGRs only CRC | `TestMessengerClientProfileModeRejection/managers` |
| Client modes: secure, CRC, or secure then CRC | `TestMessengerClientProfileModeRejection`, `TestMessengerClientProfileCRC` |
| Address family: IPv4 | every other profile |
| Address family: IPv6 | `TestMessengerClientProfileAddressFamilies/ipv6` |
| Address family: IPv4-mapped IPv6 | `TestMessengerClientProfileAddressFamilies/ipv4-mapped` |
| Address family: IPv4 and IPv6 on every daemon | `TestDualStackAddressFamily`, `TestDualStackSeparateClusterNetwork` |
| Where the tests run: a container on the cluster network | every profile |
| Where the tests run: a host process | `TestMessengerClientProfileCRC/host` |
| Client identities: full access, read-only, revocable, and one limited to the `fsid` command | `TestMessengerClientProfileSecure` |

The [held session of Tentacle 20.2.5](testing.md#held-session-of-tentacle-2025) has its own manual test.

## Daemon controls

| Case | Tests |
| --- | --- |
| Pause a MON or a MGR and resume it | `TestMessengerClientProfileSecure` |
| Fail over the active MGR | `TestMessengerClientProfileSecure` |
| Tell which MON session belongs to a registered MGR | `TestMessengerClientProfileManagerMonClients` |
| Stop one MGR and start it again | `TestMessengerClientProfileSecure`, `TestMessengerClientProfileManagerTransition` |
| Restart one MON | `TestMessengerClientProfileSecure` |
| Stop every MON and start them again | `TestMessengerClientProfileSecure` |
| Stop MON a for good | `TestMessengerClientProfileSecure` |
| Start MGRs later | `TestMessengerClientProfileDelayedManagers` |
| Add a MON that never answers, then remove it | `TestMessengerClientProfileUnreachableMonitor` |
| Make the MGRs accept only secure, then restart them | `TestMessengerClientProfileModeRejection/managers` |
| Revoke a client key and restore it | `TestClientRevocation`, `TestClientKeyReplacement` |
| Run native oracles | `TestNativeCommands`, `TestRADOSMutationOutcomes`, `TestMessengerClientProfileCRC`, `TestOSDMemStoreLegacyPlacement` |

### MGR transition receipt

`testManagerTransitionReceipt` in
`internal/integration/mgr_lifecycle_transition_integration_helpers_test.go` records
which daemon took over a MGR failover and which registration belongs to which
process. It uses repository-only test helpers; for a version to copy that uses
the public API only, see [Recipes outside this module](../guides/messenger-client-fixtures.md#recipes-outside-this-module).
It runs with three MONs, two MGRs and no OSDs, in three phases:

1. Baseline: one available active and one standby. Freeze the FSID, MON
   names, both registrations (name and GID) and both containers' IDs and start
   times.
2. Promotion: `Stop` on the active's handle. Wait until the captured standby
   is active with the same GID, container ID and start time, and the stopped
   MGR has left the MgrMap. This takes over 30 s, so size the deadline for it.
3. Restoration: `Start` on the same handle. Wait until the old MGR is the only
   standby, with a new GID, the same container ID and a new start time, while
   the promoted MGR stays active. The old MGR need not become active again.

Each phase samples until one sample is accepted. A sample reads the MgrMap,
the `sessions` of every frozen MON, each MGR container's inspection,
`quorum_status`, `ceph rbd task list` (a MGR module command) and the MgrMap
again, each within its own bound. `classifyMgrSample` judges it:

- `incomplete`: a query did not complete (`missing`, `timeout`,
  `parse_failure`, `truncated`, `native_rejection` or `failed`). None of these
  is an observed absence.
- `transitional`: the two MgrMaps differ; take another sample.
- `violated`: the standby's container, start time or GID changed, an unowned
  MGR is active, the FSID changed, or the old MGR's container was replaced or
  kept its old GID after restart. The phase fails at once.
- `pending`: a condition is not met yet.
- `accepted`: every required registration has its beacon session (type `mgr`,
  global ID equal to the MgrMap GID) on some MON. Module clients do not count.

The test logs `MGR_TRANSITION_RECEIPT` with each phase's window, sample counts
by state and the last four samples, trimmed to epoch, availability and
registrations. The receipt does not show connection modes or follow OSD, MDS
or RGW daemons.

### Authentication first-failure bundle

When a client's first authentication to a MGR is refused, for example after a
rotating-key wipe, keep that rejection and collect what the stock images can
observe. Do not retry, wipe again, restart a daemon or wait for a pass: each
replaces the first failure with a different run.

`collectAuthFirstFailureBundle` in
`internal/integration/cluster_client_auth_first_failure_integration_helpers_test.go` is the
recipe, written with repository-only test helpers; the public-API version is
in [Recipes outside this module](../guides/messenger-client-fixtures.md#recipes-outside-this-module). Right after
the rejection, freeze the FSID, MON names and the
target MGR's name, GID, container ID and start time. Pass them with the
rejection, your provenance, a held session if any, and your installed tickets
with opaque run-scoped labels and the epochs their issuer connection showed
(the ticket does not carry them).

| Field | Source | Meaning |
| --- | --- | --- |
| `monitors` | `AdminSocket(ctx, "mon_status")` per expected MON | rank, state, election epoch, quorum, MonMap epoch, `auth_epoch` (Squid from 19.2.6, Tentacle from 20.2.4 and Umbrella) and FSID, without a MON session |
| `quorum_names` | `QuorumStatus` | the quorum as a MON session reports it |
| `managers`, `managers_after` | `mgr dump`, `Managers`, container start times, MON `sessions` | each MGR's GID and container instance before and after collection, with beacon and module sessions split |
| `native_controls` | `RunNativeCommand` of `ceph tell mgr.<name> version` for the target and the active MGR | whether a new client authenticates with its own ticket |
| `queries` | every query above | name, kind, times and status: `complete`, `unsupported`, `timed_out`, `truncated`, `failed` or `unavailable`, with a redacted excerpt of at most 1 KiB |
| `first_failure`, `held_session`, `consumer_tickets`, `provenance`, `expected_target` | your records | stored as given |
| `generation_equality` | | always `unavailable/unverified` |

The collection has one total budget and a bound per query, runs from its own
context, and does not retry or stop on a failed query. Empty or non-JSON
output, or a status without name, FSID or MonMap epoch, is a failed query; an
empty session list is an answer. A null list or a row missing its selected
identity fields is incomplete, not evidence of absence. An unknown command is `unsupported`. Only
the cleanup of a `RunNativeCommand` that could not be confirmed stopped has a
separate allowance; its failures go to `cleanup_errors`.

`classifyAuthBundle` reports completeness and its problems; whether the target
was `registered`, `changed`, `absent` or `unavailable`; which client a MON's
refusal named (registered MGR, module client or unknown); secret IDs shared
across runs (a wipe restarts them, so equal IDs are not the same key); and the
controls and rejection. Target classification covers both collection phases:
a change of GID or process instance is `changed`; an owned target absent from
both successfully read maps is `absent`; an unreadable map or missing owned
handle is `unavailable`. It never reports generation equality: no stock command
shows which rotating key a MON or MGR used without the keys themselves.

`checkAuthBundleSecrecy` refuses a bundle holding a secret you pass or a field
beyond the schema. Do not add `debug_auth` output, which prints keys (see
[Observing Cephx keys from the daemon side](../guides/native-commands.md#observing-cephx-keys-from-the-daemon-side)).

`TestAuthFirstFailureBundle` runs the recipe after one
`auth wipe-rotating-service-keys` (Squid before 19.2.6 and Tentacle before 20.2.4 lack it, so the test collects
without a wipe there), with a native client using a wrong key, plus bundles with an
exhausted budget and a truncated control. `TestAuthBundleRetainedFailure`
replays a retained consumer failure, and `TestAuthBundleClassification`
changes one fact at a time.

### Consumer recipes

`TestImportsOnlyPublicPackages` keeps `internal/consumerevidence` free of internal
packages, `internal/integration/harness` included. `TestConsumerEvidenceIPCFixture`
runs its `ipcfixture` process natively, and checks from the driving test that the
containers, volumes and network are gone.

## Mutation oracles

| Case | Tests |
| --- | --- |
| write at an offset, `write_full`, append | `TestRADOSMutationOutcomes`, `TestRADOSSelfManagedSnapshots` |
| zero | `TestRADOSMutationContracts` |
| truncate, remove | `TestRADOSSelfManagedSnapshots`, `TestRADOSMutationContracts` |
| create | `TestRADOSMutationContracts` |
| version guard | `TestRADOSMutationOutcomes` |
| compare guards | `TestRADOSMutationContracts`, `TestRADOSPoolCases/<mode>/TestClientFixtures` |
| acknowledged outcome | `TestRADOSMutationOutcomes` |
| unknown outcome | `TestRADOSMutationOutcomes`, `TestRADOSMutationContracts` |
| no automatic re-execution | `TestRADOSMutationOutcomes` |
| killed client | `TestRADOSMutationOutcomes` |
| OSD restart | `TestRADOSMutationOutcomes`, `TestOSDMemStoreLegacyPlacement` |
| xattrs | `TestRADOSPoolCases/<mode>/TestObjectReceipts` |
| OMAP | `TestRADOSPoolCases/<mode>/TestObjectReceipts` |
| rollback | `TestRADOSPoolCases/<mode>/TestObjectReceipts` |
| hints | `TestRADOSPoolCases/<mode>/TestObjectReceipts` |
| sparse read | `TestRBDSparseReadReceipt` |
| statistics | `TestRADOSPoolCases/<mode>/TestObjectReceipts` |

`TestRADOSMutationContracts` runs on the CRC MemStore profile.
`TestRBDSparseReadReceipt` joins each request, the OSD's reply and the client's receipt.

## MDS sessions

| Case | Tests | Logs |
| --- | --- | --- |
| The only MDS is killed, its GID failed, its container started again | `TestCephFSRetainedClientAcrossMDSRestart` (bridge and host) | |
| The active MDS is killed and an idle standby or a `StandbyReplay` follower takes the rank | `TestCephFSRetainedClientAcrossStandbyTakeover/standby` and `/standby-replay` | |
| Two active ranks; the file is in a directory pinned to rank 1 with `ceph.dir.pin`, and rank 1's MDS fails | `TestCephFSRetainedClientAcrossRankOneTakeover` | |
| A second client opens and writes a file that a live client holds with exclusive buffered caps | `TestCephFSCapabilityHandoff` | |
| A client looks up a directory that another client created, then renamed and removed | `TestCephFSDentryLeaseRecall` | |
| Mount and unmount with `session_timeout` 30 s; a client with `allow rw path=/admitted` mounts `/admitted`, `/` and `/other`; a client without `metric_collect` (`client_debug_inject_features`) while `session.OverrideRequiredFeatures` requires it next to a feature required by an outside command | `TestCephFSSessionAdmission` | |
| A client frozen with `fault.Pause` while a standby takes rank 0, `mds_reconnect_timeout` 10 s | `TestCephFSLateReconnect` | |
| Two active ranks; the client appends fsynced records while another client moves the directory's pin to rank 1 and back | `TestCephFSLiveRankMigration` | |
| A rename while `mds_log_pause` holds the journal | `TestCephFSUnsafeRequestWindow` | |
| The same held rename, then SIGKILL of the only MDS and a restart without the pause | `TestCephFSUnsafeRequestReplay` | |
| The same held rename, then SIGKILL of the client, `session_timeout` 30 s, `session_autoclose` 60 s | `TestCephFSClientKilledDuringUnsafeRequest` | |
| An append and fsync while `mds_log_pause` holds the journal, then SIGKILL of the MDS and a restart | `TestCephFSFlushingCapReplay` | |
| Two clients contend for `flock(LOCK_EX)` | `TestCephFSFlockContention` | |
| The same lock held across a standby takeover | `TestCephFSFlockAcrossMDSFailover` | |
| Two `ceph-fuse` mounts (`/dev/fuse`, `CAP_SYS_ADMIN`, `apparmor=unconfined`) contend for an `F_WRLCK` byte range; then the holder's `ceph-fuse` is killed | `TestCephFSFuseMount`, a [manual test](testing.md#manual-tests) | `CEPHFS_FCNTL_LOCK_RECEIPT` |
| A contender's `F_SETLKW` queued in the MDS, then a standby takeover | `TestCephFSFcntlSetlkwReplay`, a manual test | `CEPHFS_FCNTL_SETLKW_REPLAY_RECEIPT` |
| A journaled rename, then SIGKILL of the active MDS and a standby takeover | `TestCephFSJournaledRenameAcrossMDSCrash` | |
| `client evict` of a client holding unfsynced data (`client_oc_max_dirty_age` 600 s) | `TestCephFSBlocklistEpochBarrier` | |
| Full ratios lowered with `override.SetFullRatios`, then `Restore` | `TestCephFSOSDFullRetainedClient` | |
| Two OSDs, `nodown` held, the acting primary of the file frozen with `fault.Pause` | `TestCephFSOSDInterruption` | |
| `ApplyNetworkProfile` on the MDS's container with `Peer` the OSD's address and `Loss: 100` | `TestCephFSMDSOSDPathCut`; needs the netem helper | `CEPHFS_MDS_OSD_PATH_RECEIPT` |
| The same against two OSDs with one `Peers` profile | `TestCephFSMDSOSDsPathCut`; needs the netem helper | |
| Two OSDs, `min_size` 1, `noout`, `norecover`, `nobackfill` held; the file's primary stops, starts, then flags are released | `TestCephFSOSDRecovery` | `CEPHFS_OSD_RECOVERY_RECEIPT` |
| An administrator sets `ceph.quota.max_files` on a live client's directory to its recursive entry count, then one more | `TestCephFSLiveQuota` | |
| An administrator sets `ceph.quota.max_bytes` 4 MiB on a live client's directory, then removes it | `TestCephFSLiveByteQuota` | |
| Two clients with `client_collect_and_send_global_metrics`, one writing 128 KiB and fsyncing, one idle | `TestCephFSClientMetrics` | |
| A client holding a flock is SIGKILLed; fresh handles call `ceph_start_reclaim` with `CEPH_RECLAIM_RESET`, and once with flags 0 | `TestCephFSReclaimReset` | |

`TestRequestSafety` and `TestReplayedRequest` keep native samples of the client's
pending requests, and `TestParseClientCache` of its `dump_cache`.
`TestPausedOSDFaults` shows that a frozen OSD is marked down without `nodown`, and
`TestCephFSPausedClientEviction` the eviction of a client whose caps are wanted.

## Messages and protocol conditions

| Section of the guide | Tests | Logs | Check without Docker |
| --- | --- | --- | --- |
| PG enumeration | `TestRADOSPoolCases/<mode>/TestObjectReceipts` | `RADOS_ENUMERATION_RECEIPT` | |
| Metadata operations | `TestCephFSMetadataRecipe` | `CEPHFS_METADATA_RECIPE` | |
| PG creation, peering and scrub messages | `TestOSDPeeringMessages` | `OSD_PEERING_MESSAGES_RECEIPT` | `osd_recovery_peering_messages_fixture_test.go` judges saved Squid lines and broken variants of them |
| Negotiated compression and features | `TestMessengerCompressionReceipt` | `MESSENGER_COMPRESSION_RECEIPT` | |
| Session revision and reconnect | see below | see below | |
| Targeted commands | `TestTargetedCommandRecipe` | `TARGETED_COMMAND_RECEIPT`, `TARGETED_BINARY_IO_RECEIPT` | |
| RBD and CephFS object layout | `TestRBDLayoutReceipt`, `TestCephFSLayoutReceipt` | `RBD_LAYOUT_RECEIPT`, `CEPHFS_LAYOUT_RECEIPT` | |
| Watch/notify and MON subscriptions | `TestNativeWatchNotifyAndSubscriptions` | `RADOS_WATCH_NOTIFY_RECEIPT`, `MON_SUBSCRIPTION_RECEIPT`, `MAP_EPOCH_DELIVERY_RECEIPT` | |
| Snapshot realm messages | `TestCephFSSnapMessages` | `CEPHFS_SNAP_MESSAGES_RECEIPT` | `session_snap_messages_fixture_test.go` parses the messages |
| Keepalive and acknowledgement frames | `TestCephFSMessengerKeepalive` | `CEPHFS_KEEPALIVE_RECEIPT` | `session_keepalive_fixture_test.go` counts them |
| OSD backoff | `TestOSDBackoffReceipt`, `TestOSDObjectBackoffReceipt` | `OSD_BACKOFF_RECEIPT`, `OSD_OBJECT_BACKOFF_RECEIPT`; the joined lines are in `OSD_BACKOFF_RAW` and `OSD_OBJECT_BACKOFF_RAW` | `messenger_faults_backoff_fixture_test.go` parses the lines and both scopes |
| Read an unfound object | `TestOSDUnfoundObjectReceipt` | `OSD_UNFOUND_OBJECT_RECEIPT` | |
| Held replies | `TestHeldNativeReply`, `TestAbandonedHeldNativeReply` | `HELD_REPLY_RECEIPT` | `messenger_faults_held_reply_fixture_test.go` parses the socket table, pairs both ends and judges the delivery, including a write that has not run yet |
| Catch up after OSDMap trimming | `TestPausedClientOSDMapCatchUp` | `PAUSED_OSDMAP_RECEIPT` | |
| Authentication refusal causes | `TestAuthFailureCauses`, `TestAuthFirstFailureBundle` | `AUTH_FAILURE_CAUSE_RECEIPT` | `cluster_client_auth_failure_cause_fixture_test.go` classifies the lines |

### Session revision and reconnect

| Case | Tests | Logs |
| --- | --- | --- |
| v2-only CephFS cluster | `TestCephFSMessengerV2Sessions` | `MESSENGER_V2_SESSIONS_RECEIPT` |
| v2-only RGW cluster | `TestRGWMessengerV2Sessions` | `MESSENGER_V2_RGW_RECEIPT` |
| Client-side socket faults | `TestCephFSMessengerReconnect` | `MESSENGER_RECONNECT_RECEIPT` |

The parser in `internal/integration/cephfs/session_messenger_shared_integration_helpers_test.go`
returns a session-ready line with missing fields or unsupported framing as
unusable instead of dropping it. A malformed record without an attributable peer
makes the selected client window unavailable. In the compression test, on a
release without `messenger dump`, every READY line of the phase, bound to the
OSD's container generation and log range, must also print `rev1=1`.

### Authentication refusal causes

The record of `TestAuthFailureCauses` counts every MON's log lines before the attempt and reads them
again after it, so a capture belongs to one attempt and to the MON container
generation it started in. A MON restarting in between fails the recipe. The
record also carries the attempt's operation identity, its entity and the time
from the first count to the last read; a bundle takes a cause only from a
record with its rejection's identity and entity whose window holds the
rejection, so a control, a retry or another entity's refusal never supplies
the first failure's cause. Only
lines naming the attempted entity count, except the command refusal, which
names none and which the capture bounds. `req.key` and `expected_key` are
values that cephx derives from the keys, so the record masks them. One cause
among the lines is that cause; lines of two causes, or a MON line beside
disjoint client methods, are `conflicting`; a missing or unbound capture
leaves the cause `unavailable`, as does a command that succeeded.

## Daemon-to-daemon paths

A client test that follows a request past its first daemon needs to know
which internal paths a fixture exercises. *Native state* means the daemons
reported the intermediate condition; *outcome* means only the result was
checked. Apart from the PG messages in
[PG creation, peering and scrub messages](../guides/messenger-client-fixtures.md#pg-creation-peering-and-scrub-messages),
no test inspects the messages on these paths.

| Path | What the test observes | Evidence | Proven by |
| --- | --- | --- | --- |
| OSD primary to replica, cluster network | With one OSD's cluster endpoint cut, the primary reports a write `waiting for sub ops` for 10 s while MON commands answer and both OSDs stay up; after restore another client reads the same bytes and version. Logs `HELD_REPLICATION_RECEIPT`. | Native state | `TestSeparateClusterNetworksAndInterruptions`, `TestSeparateIPv6ClusterNetworksAndInterruptions` |
| OSD primary to replica, one direction | `ApplyNetworkProfile` on the primary's cluster endpoint with `Peer` the replica and `Loss: 100`. The write waits past `osd_heartbeat_grace`; each OSD is `reported failed by` the other, but one reporter is below `mon_osd_min_down_reporters` 2, so both stay up. After `Restore` the write completes and both copies read back. Logs `OSD_PEER_PATH_RECEIPT`. | Native state | `TestOSDReplicationPeerPathCut` |
| MON to MON | Cutting two of five MONs leaves a quorum of three; restoring them brings back five. | Native state (quorum membership) | `TestFiveMonitorQuorumAndNetworkRecovery` |
| Map propagation to MONs and OSDs | Each daemon's admin socket reports the new OSDMap epoch after `CreatePool`, and the new MonMap epoch and members after `AddMonitor("d")` and `Remove` on MON d's `MonitorContainer`. Logs `MAP_PROPAGATION_RECEIPT`; times order reads and are not latencies. | Native state | `TestMapPropagationReceipt` |
| OSD to OSD when a replica missed writes | With `norecover` or `nobackfill`, `pg query` tells log recovery (replica in the acting set, `last_backfill` `MAX`) from backfill (replica only in the up set, `last_backfill` `MIN`); `num_objects_recovered` grows by the objects written meanwhile. Also on a K=2, M=1 EC pool, where an empty acting slot is `2147483647`. Logs `OSD_RECOVERY_RECEIPT`. | Native state | `TestOSDRecoveryAndBackfillReceipts/replicated` and `/erasure` |
| OSD to OSD after a placement change | With flags held, PGs map to another OSD and keep missing objects in `recovery_wait`, `backfill_wait` or `recovering` (a PG that holds a recovery reservation reports `recovering` although the flags stop the work); after release they are clean there. Client reads recover on demand, so log recovery and backfill are not told apart. | Native state | `TestPoolPGRelocation` |
| MDS to MDS subtree export | An export pin moves authority, as `get subtrees` reports, and the `exported`/`imported` counters grow. | Native state for pinned directories; outcome for subvolume pins | `TestCephFSRetainedClientAcrossRankOneTakeover`, `TestCephFSLiveRankMigration`, `TestCephFSPins` |
| MGR to MON, registration and failover | See [MGR transition receipt](#mgr-transition-receipt). | Native state (MgrMap and MON sessions) | `TestMessengerClientProfileManagerTransition` |
| OSD heartbeats, cluster network | Three OSDs on separate CRUSH hosts; one cluster endpoint is cut. After `osd_heartbeat_grace` the MON marks it down with 2 reporters; the OSD logs `marked osd.N down, but it is still running`, fails `rebind cluster_messenger` and exits; after `Restore` and `Start` it returns with the same UUID. Logs `OSD_HEARTBEAT_RECEIPT`. | Native state | `TestOSDHeartbeatFailure` |
| RGW to RADOS | A 1031-byte S3 object is one head object `<marker>_<key>` with its key in a `.dir.<id>.<shard>` omap; a 6 MiB object is a 4 MiB head and a tail `<marker>__shadow_.<prefix>_1` with a random prefix. Deleting removes the head and index key; GC lists the tail until `gc process --include-all`. Logs `RGW_RADOS_RECEIPT`. | Native state | `TestRGWRadosReceipt` |
| Source OSD to the destination's rbd-mirror daemon | The source OSD drops only its packets to the daemon. For 30 s the daemon stays `up+replaying` but does not see the new snapshot; after `Restore` only the changed 1 MiB is copied. Logs `RBD_MIRROR_PATH_RECEIPT`. | Native state | `TestRBDMirrorPeerPathCut` (bridge) |
| Source OSD to the cephfs-mirror daemon | The source OSD drops only its packets to the daemon. The daemon sees the snapshot through the MDS, but `fs mirror peer status` stays `syncing` it; the MGR's `dirmap` leaves `mapped` and is recorded, not asserted. After `Restore` exactly the new bytes are copied. Logs `CEPHFS_MIRROR_PATH_RECEIPT`. | Native state | `TestCephFSMirrorPeerPathCut` (bridge) |
| MDS to client after an MDS restart, a takeover or a live export | See [MDS sessions](../guides/messenger-client-fixtures.md#mds-sessions). | Native state (session identity) | `TestCephFSRetainedClientAcrossMDSRestart`, `TestCephFSRetainedClientAcrossStandbyTakeover`, `TestCephFSRetainedClientAcrossRankOneTakeover`, `TestCephFSLiveRankMigration` |
| MDS to OSD, one direction | See [MDS sessions](../guides/messenger-client-fixtures.md#mds-sessions). | Native state | `TestCephFSMDSOSDPathCut`, `TestCephFSMDSOSDsPathCut` |
| Client to MDS and MDS to client, one direction | `ApplyNetworkProfile` with `Loss: 100` in either direction, `session_timeout` 30 s. The client's `mkdir` hangs in `mds_requests` while appends and data-only fsyncs complete. For 50 s both sides keep the session `open` (`mds_defer_session_stale`); `cap_renew_seq` advances but `cap_ttl` stays. With the MDS's packets cut, the MDS has already journaled the `mkdir`. That cut also drops the MDS's TCP acknowledgements, and the client sends `client_metrics` every second, so a request sent after the client's first retransmission timeout stays in its socket and never reaches the MDS; the client is therefore frozen with `fault.Pause` across the cut and sends the `mkdir` the moment it thaws, and the MDS must list it during the cut. After `Restore` the `mkdir` returns within about a minute. Logs `CEPHFS_MDS_PATH_RECEIPT`. | Native state | `TestCephFSClientMDSPathCut/mds-to-client`, `/client-to-mds` |

## Coverage manifest

`internal/integration/testdata/messenger_coverage.json`
lists the environment requirements of the ceph-msgr-go SPEC at a pinned
commit, each with its Ceph symbols, its status (`covered`, `partial` or
`uncovered`), the proving tests and receipt markers, and otherwise the gap and
any tracking issue. Symbols come from
`messenger_reference.json`:
the OSD operations, message types and feature bits of the pinned Ceph headers,
with feature aliases kept separate.

The manifest records whether a recipe exists, not whether it passed. Its
validator and how to regenerate the reference are contributor procedures,
described in
[Messenger coverage manifest](testing.md#messenger-coverage-manifest).
