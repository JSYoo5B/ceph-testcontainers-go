# Fencing, watcher timeouts, connection policy and debugging

These examples use the [common fixture and the helper](fault-and-condition-reproduction.md#common-fixture) `restoreOnCleanup`.

## Fence one client session

`override.AddBlocklist` blocklists one exact session (`IP:port/nonce`), so the
OSDs reject it while another session from the same host keeps working.

```go
// The SUT watches "sut-object", so its session address is listed. It can also
// come from the client itself (rados_getaddrs, go-ceph Conn.GetAddrs),
// rbd.ImageClients or a CephFS session.
watchers, err := observer.ObjectWatchers(ctx, "app", "", "sut-object")
if err != nil {
	t.Fatal(err)
}
if len(watchers) != 1 {
	t.Fatalf("watchers: %+v", watchers)
}
fence, err := override.AddBlocklist(ctx, cluster, watchers[0].Address, time.Minute)
// fence is never nil: after a refusal its Restore does nothing.
restoreOnCleanup(t, "fence", fence.Restore)
if err != nil {
	t.Fatal(err)
}
// The fenced session's operations fail (ESHUTDOWN, errno 108, in librados).
entries, err := observer.BlocklistEntries(ctx)
if err != nil {
	t.Fatal(err)
}
_ = entries // the entry and its expiry
if err := fence.Restore(ctx); err != nil {
	t.Fatal(err)
}
// With librados both the existing session and a new connection recover.
```

Bare IPs, ranges, a zero nonce and existing entries are refused, and
`Restore` removes only its own entry. For RBD exclusive-lock handover, the
lock owner's address comes from `rbd.ImageClients` (see [RBD](rbd.md)); for a CephFS
session, from `session.List` (see [Evict a frozen client](cephfs-sessions.md#evict-a-frozen-client)).

## Detect a stuck watcher

A client that holds a watch and then stops responding blocks notifies on that
object until the OSD's `osd_client_watch_timeout` (30 seconds by default)
expires.

```go
// The process in client watches "notify-object" in the "app" pool.
pause, err := fault.Pause(ctx, cluster, client)
if pause != nil {
	restoreOnCleanup(t, "paused client", pause.Resume)
}
if err != nil {
	t.Fatal(err)
}
watchers, err := observer.ObjectWatchers(ctx, "app", "", "notify-object")
if err != nil {
	t.Fatal(err)
}
// The frozen client is still listed, and a notify from another client fails
// with ETIMEDOUT (errno 110) after its own timeout. Poll ObjectWatchers: after
// the watch timeout the list is empty and notifies complete at once.
_ = watchers
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

An expired watch does not blocklist its client; `BlocklistEntries` stays
unchanged. A caller-owned client container must be resumed before it is
terminated.

## Refuse a client's connection mode

`override.SetMessengerPolicy` changes the Messenger v2 connection modes
(`ceph.MessengerCRC`, `ceph.MessengerSecure`) that the running MONs, MGRs and
OSDs accept from clients. Daemons apply it to new connections without a
restart; established connections keep their mode, and connections between
daemons keep their defaults.

```go
secure := []ceph.MessengerConnectionMode{ceph.MessengerSecure}
policy, err := override.SetMessengerPolicy(ctx, cluster, ceph.MessengerPolicy{
	Monitors: secure, OSDs: secure,
})
// policy is never nil; after a partial failure it holds what was changed.
restoreOnCleanup(t, "connection policy", policy.Restore)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
// Wait for the effective value before the SUT opens a new connection.
out, err := osds[0].AdminSocket(ctx, "config", "get", "ms_service_mode")
if err != nil {
	t.Fatal(err)
}
_ = out // {"ms_service_mode": "secure"}
// A client that offers only crc is refused at once by a MON (EACCES), but an
// OSD or MGR gives it no error and it retries until its own timeout.
if err := policy.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

A nil field keeps Ceph's default, which accepts both modes. A cluster started
with `ceph.MessengerV2Secure` refuses every policy. To change one daemon only,
use `override.SetConfig` with the policy's option (`ms_service_mode` or
`ms_mon_service_mode`) and the daemon name as `Section`. A client container's
own offer is set with `ClientContainerOptions.WithMessengerPolicy`. The
[Messenger client fixtures guide](../guides/messenger-client-fixtures.md)
lists the profiles for testing a Messenger client implementation.

## Raise one daemon's debug level around an operation

`override.SetDebugLevel` changes one runtime debug level (`debug_ms` or the
role's own subsystem) of one running OSD, MGR or MDS through its admin socket,
verifies the effective value and restores the prior one. It never touches the
central configuration database.

```go
level, err := override.SetDebugLevel(ctx, cluster, override.DebugLevelSetting{
	Daemon: "osd.0", Name: "debug_ms", Level: "10",
})
// level is never nil; an uncertain outcome must be restored as well.
restoreOnCleanup(t, "debug level", level.Restore)
if err != nil {
	t.Fatal(err)
}
// ... the one operation whose messages the test needs in the OSD log.
if err := level.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

The window follows the daemon's incarnation: a restarted OSD, or an MDS or
MGR that respawns with a new GID, ends it as `target-changed` instead of being
restored. `level.Receipt()` records each outcome. Open the window right before
one operation; verbose logging changes its timing. Collecting the logs is
described on [Verification and Diagnostics](verification-and-diagnostics.md).

MGR module overrides (`override.SetMGRModule`) and MGR failover are on
[Manager Modules and Dashboard](manager-modules-and-dashboard.md).

These conditions are specific to CephFS:

- [An MDS that is read-only](cephfs-mds.md#make-the-mds-read-only)
- [Refused sessions and required client features](cephfs-sessions.md#refuse-new-client-sessions)
- [Fast eviction of a silent client](cephfs-sessions.md#evict-a-frozen-client)

Links between clusters are on [RBD Mirror](rbd-mirror.md), [CephFS Mirror](cephfs-mirror.md) and [RGW Multisite](rgw-multisite.md).
The
[fault injection guide](../guides/fault-injection.md)
lists every condition and how it is restored.
