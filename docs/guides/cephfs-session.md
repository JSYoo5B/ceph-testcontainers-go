# CephFS client sessions

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session` to observe the
client sessions of an existing filesystem, to shorten its session limits, so
that a test can watch the MDS evict a silent or frozen client within seconds
instead of minutes, to make the MDS refuse new client sessions while open
ones keep working, and to require client features, so that only clients that
lack them are refused or evicted. The filesystem stays in the [cephfs package](cephfs.md);
the package starts no container. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a filesystem** with `cephfs.Run`, `cephfs.Start` or
   `cephfs.WithFilesystems`, and take its handle from
   `cephfs.Filesystems(cluster.Container)`.
2. **Shorten the limits** with `session.OverrideTimeouts(ctx, fs,
   session.Limits{Timeout: ..., Autoclose: ...})`. It returns a handle that
   keeps the previous values.
3. **Reproduce the condition**: freeze the client with `fault.Pause`, kill it,
   or let another client ask for its capabilities.
4. **Observe**: `session.List(ctx, fs)` lists the sessions of every active
   rank; `session.Watch(ctx, fs, cfg, clientIDs...)` reports the selected
   sessions as they appear, change state or disappear;
   `session.Timeouts(ctx, fs)` reads the current limits; the cluster's
   `BlocklistEntries` show the evicted address.
5. **Restore** with `TimeoutsOverrideHandle.Restore`, or let the cluster's
   termination discard the filesystem.

```golang
change, err := session.OverrideTimeouts(ctx, fs, session.Limits{Timeout: 30 * time.Second, Autoclose: time.Minute})
if change != nil {
	defer change.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
sessions, err := session.List(ctx, fs)
if err != nil {
	t.Fatal(err)
}
// Match the client by Session.ID or Address, then poll until it is gone.
```

To follow one client through its eviction, watch its session from a
baseline taken before the fault:

```golang
watchCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
defer cancel()
w, err := session.Watch(watchCtx, fs, ceph.WatchConfig{}, holder.ID)
if err != nil {
	t.Fatal(err)
}
defer w.Stop()
sameSession := func(s session.Session) bool {
	return s.ID == holder.ID && s.Rank == holder.Rank && s.Address == holder.Address
}
if !slices.ContainsFunc(*(<-w.Events()).Payload, sameSession) {
	t.Fatal("target session absent from baseline")
}
// ... freeze the client with fault.Pause ...
removed := false
for event := range w.Events() {
	if slices.Contains(event.Rebaselined, holder.Rank) {
		t.Fatal("target rank changed holder before removal")
	}
	if slices.ContainsFunc(event.Removed, sameSession) {
		removed = true
		break
	}
}
if !removed {
	t.Fatalf("watch ended before session removal: %v", w.Stop())
}
```

Removal means the same MDS no longer lists the session. To check blocklisting,
read the blocklist for the session address separately.

To refuse new sessions, call `session.OverrideRefusal(ctx, fs)`. It sets the
filesystem's `refuse_client_session` flag: a client that mounts afterwards
fails with EPERM and gets no session, while a client mounted before keeps
working. `RefusalOverrideHandle.Restore` clears the flag again.

```golang
refusal, err := session.OverrideRefusal(ctx, fs)
if refusal != nil {
	defer refusal.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
// A new mount of the SUT now fails with EPERM; a session it opened before still works.
if err := refusal.Restore(ctx); err != nil {
	t.Fatal(err)
}
// New mounts succeed again.
```

To make the MDS refuse only clients that lack a client feature, call
`session.OverrideRequiredFeatures(ctx, fs, names...)` with names that the
image's `fs feature ls` lists. It adds each feature to the filesystem's
`required_client_features`: a client that does not advertise one of them
fails to mount with EPERM, an open session that lacks one is evicted and, with
Ceph's default `mds_session_blocklist_on_evict`, blocklisted, and clients that
advertise every required feature are still admitted.
`session.RequiredFeatures(ctx, fs)` reads the required set back from the
MDSMap. `RequiredFeaturesOverrideHandle.Steps` reports, per requested
feature, whether it was already required, whether its add was sent and
whether a readback confirmed it; `Restore` removes only the bits this handle
added.

```golang
required, err := session.OverrideRequiredFeatures(ctx, fs, "metric_collect")
if required != nil {
	defer required.Restore(cleanupCtx)
}
if err != nil {
	t.Fatal(err)
}
// A client that does not advertise metric_collect now fails to mount with
// EPERM; its open session is evicted. Clients that advertise it mount.
if err := required.Restore(ctx); err != nil {
	t.Fatal(err)
}
// The client that lacks the feature mounts again; the evicted session does
// not come back.
```

## Concepts and limits

- Both limits are MDSMap settings of one filesystem, not central
  configuration, so `override.SetConfig` cannot change them. Each must be a
  whole number of seconds and at least 30 seconds.
- One override handle per filesystem may be active. The native CLI changes one
  value per command, so apply and restore are not atomic: keep a non-nil handle
  returned with an error, since a lost reply can leave either value changed.
- After cancellation, `Restore` waits for the previous write before reading
  the MDSMap. This also applies to refusal and required feature overrides.
  If the transport loses the terminal reply, the handle keeps ownership
  until the fixture is disposed of.
- `Restore` refuses a value that is neither the applied nor the captured one,
  and a filesystem recreated under the same name.
- `OverrideRefusal` owns only the change from admitting to refusing: on a
  filesystem that already refuses new sessions it returns an error and no
  handle. One refusal per filesystem may be active, independent of the
  timeouts override. Its `Restore` accepts a flag that was cleared outside it.
- While new sessions are refused, every new session fails, including the
  fixture's own libcephfs probes (pin reads, clone checks, snapshot schedule
  listings) and a session the MGR `volumes` module opens; restore the flag
  before those operations.
- Do not restart, fail or replace an MDS during the refusal unless the test
  wants to lose its clients: an open session that must reconnect is refused
  like a new one, the MDS drops it and blocklists the client, and the client's
  I/O does not come back after `Restore`.
- The flag exists on every supported release; a cluster whose MDSMap does
  not report it returns `ceph.ErrUnsupported` before any change.
- `OverrideRequiredFeatures` sets the admission policy of one filesystem
  and proves only that its MDSMap requires the features. Which features a
  client advertises is the client's own state: the fixture neither reads nor
  changes it, so observe the client's mount and session outcome separately.
  A feature name that the image does not list, and its placeholder
  `reserved`, returns `ceph.ErrUnsupported`;
  an empty list, a blank or a repeated name returns `ceph.ErrInvalidRequest`,
  both before any change.
- A feature that was already required is recorded as `AlreadyRequired`: the
  handle owns nothing for it and `Restore` leaves it required. Bits the
  handle did not add, including ones the release does not name, are never
  changed. If every requested feature was already required, the handle owns
  nothing but still holds the filesystem's slot until `Restore`.
- The native command adds or removes one feature at a time without a
  precondition, so the override is a sequence: a failure stops it and returns
  the handle with the error, owning the steps that were sent. `Restore`
  refuses, with `ceph.ErrInvalidRequest` and before any change, an owned
  feature that a readback had confirmed but that is no longer required, and a
  filesystem recreated under the same name. An outside remove and re-add of an
  owned feature between two reads cannot be detected.
- Removing a requirement restores the policy only: a session that it evicted
  stays closed and its blocklist entry stays.
- `List` reports a client once per rank and includes the fixture's own
  short-lived libcephfs probes. `Session.Address` has the form that
  blocklist entries use. It asks the daemons of the filesystem's FSMap ID,
  each by its GID, and refuses ranks of a filesystem recreated under the
  same name. A rank whose read fails returns its error with the sessions of
  the ranks read before it.
- `Watch` reads the active ranks, lists each rank in turn and reads the
  active ranks again. It derives a removal only from a coherent sample: the
  same rank holders (rank and GID) and `max_mds` before and after, every rank
  below `max_mds` active. Any other sample, such as one taken while a standby
  takes over or while no rank is active, is a `WatchGap` and removes nothing.
  A rank whose holder changed since the previous coherent sample is listed in
  `Rebaselined`: its sessions are reported, not diffed, so a client that does
  not come back after a takeover shows as missing from `Payload`, not in
  `Removed`. [`expect.ClientSessions`](cephfs-expect.md#client-sessions-after-a-takeover)
  checks one event for the sessions that must be there. With two active ranks, a takeover of rank 1 rebaselines rank 1
  only, and rank 0 keeps reporting its changes. The ranks are listed one
  after another, so a multi-rank sample is not atomic. Native tests cover
  one and two active ranks; more ranks are unit tested.
- A removal means only that the daemon that listed the session no longer
  does. It does not say why, and it is not proof of blocklisting, flushed
  data or a client that stopped; read the blocklist and the client's own
  state for those. A reconnect under a new address nonce is a removal and an
  addition. Select clients by `Session.ID`; client metadata such as PID or
  hostname does not identify a session.
- A filesystem that was removed, is no longer the cluster's owned one or was
  recreated under the same name ends the watch with `ceph.ErrInvalidRequest`.
- Evicting the sessions of one subvolume principal is
  `subvolume.Authorization.EvictClients` in
  [`cephfs/subvolume`](cephfs-subvolume.md).

## Related guides

See also [Fault injection](fault-injection.md#evicting-a-silent-cephfs-client),
[Contexts and cleanup](contexts-and-cleanup.md) and
[Errors](errors.md).
