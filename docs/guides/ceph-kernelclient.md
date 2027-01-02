# Kernel client recovery

Import `github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient` to see
and recover the kernel RBD mappings of [`rbd/krbd`](rbd-krbd.md)
and the CephFS kernel mounts of
[`cephfs/kernelmount`](cephfs-kernelmount.md) after the process
that owned them is gone. The package starts no fixture: `Inspect` and
`Recover` each run one short helper container and remove it. See
[API purpose and purpose tags](api-purpose.md).

A mapping or mount belongs to the engine kernel, not to the container that
made it. Removing the fixture's helper, its consumers and its cluster, as Ryuk
does after the test process dies, leaves `/dev/rbdN` mapped and the mount in
place. The fixtures therefore keep an owner record for every mapping and
mount on the engine host, and this package judges those records against the
kernel.

## Owner records

- **Where.** The records live in `/run/ctg-kernel-clients/state` of the engine
  host: the Docker host itself, or the Linux VM of Docker Desktop, never the
  test host. The CephFS mount points live beside them in
  `/run/ctg-kernel-clients/mounts`. `/run` is a tmpfs on the investigated
  engines, so the records go with the kernel state they describe when the
  engine boots again; a record that survives a boot is judged `stale`.
- **Liveness.** Each fixture's helper container holds a lease on its record
  for as long as it runs. A record whose lease is free belongs to an owner
  that is gone: the test process died and Ryuk removed the helper, or the
  helper was removed by hand.
- **Phases.** A fixture writes the record (`intent`) before it maps or
  mounts and confirms it with the native identity (`confirmed`) afterwards.
  A record left in `intent` says that the owner died while the kernel was
  creating the resource.
- **Filesystems on mappings.** The record of a mapping that the filesystem
  mode of `rbd/krbd` made also holds the ext4, XFS or Btrfs mount of its device, at
  `/run/ctg-kernel-clients/mounts/<record ID>`, with its own intent and
  confirmed phases. While that mount exists it decides the record's
  verdict, with the CephFS mount rules below (a consumer's bind keeps it
  `retained`; a covered or moved mount, or an unconfirmed one found away
  from its point, is `ambiguous`); `Resource.RBDMount` describes it.
- **One command at a time.** Every command that maps, unmaps, mounts,
  unmounts or recovers holds an engine-wide lock, and the kernel command it
  starts keeps the lock until it ends. A lock that outlives its owner is a
  kernel command that is still running.

## Outcomes

`Inspect` judges every record without changing anything; `Recover` acts on
the same verdicts.

| Outcome | Meaning | `Recover` |
| --- | --- | --- |
| `owned` | The owner's helper still holds the lease. | Leaves it. |
| `orphaned` | The owner is gone and the recorded mapping or mount is present, with the same identity. | Unmounts or unmaps it, confirms its absence, retires the record. |
| `released` | The owner is gone and the resource is absent (for a mount: no mount of its superblock is left in any mount namespace), or its device number now maps another image or client instance. | Retires the record. |
| `retained` | A consumer, or another mount of the superblock in the engine daemon's mount namespace, still holds the mount, or the device is open. | Leaves it and names the holders. |
| `ambiguous` | It is not established which mapping or mount belongs to the record; see the cases below the table. | Leaves it. |
| `pending` | A kernel command still holds the engine lock, or a release did not exit after it was killed at its deadline. | Fails with `ErrBusy` within its bound while a command holds the lock. |
| `inaccessible` | The record, or the kernel state it is judged by (boot ID, RBD bus, mount tables), cannot be read. | Leaves it. |
| `stale` | The record belongs to an earlier boot of the engine kernel. | Retires the record. |

A record is `ambiguous` in these cases:

- The owner died before it confirmed its mapping, and a new mapping of the same
  image exists. Neither the owner's own snapshot from before the map nor another
  record's mapping on the bus now matches it in whole identity (device ID,
  cluster, image, client ID).
- A mount at the record's mount point is not the one the record intended: it has
  another cluster FSID, client, filesystem or root, or several mounts are
  stacked. Unmounting the point would remove the other mount.
- The record's mount point is empty, while a mount that matches its intent exists
  in some mount namespace, and no other record's mount in the engine namespace
  holds that superblock now.
- The record's confirmed mount is covered by another mount, or was moved to
  another path of the engine daemon's mount namespace. A moved mount is not
  unmounted at a path that the record does not name.

`orphaned`, `retained`, `ambiguous`, `pending` and `inaccessible` are
unresolved (`Outcome.Unresolved`): while one exists, `krbd.Run` and
`kernelmount.Run` refuse with an error that matches `ErrUnresolved` and lists
them, before they create anything.

## Recovery

```go
inventory, err := kernelclient.Inspect(ctx, clientImage)
if err != nil {
	t.Fatal(err) // ErrBusy while a kernel command runs; unreadable is not clean
}
for _, r := range inventory.Unresolved() {
	t.Logf("%s %s %s: %s", r.Kind, r.ID, r.Outcome, r.Detail)
}
inventory, err = kernelclient.Recover(ctx, clientImage)
// err matches ErrUnresolved when something stays: release the holders it
// names, wait for the pending command, and call Recover again.
```

`clientImage` is any image with `python3`, such as a cluster's client image
(`Images.Client` of `ceph.FactsOf(cluster)`). `Recover` unmounts every orphaned
mount first and then unmaps every orphaned mapping, after the filesystem
mount that its record holds. Each release runs under a deadline of six times
the `Timeout` of the fixture that made it (in whole seconds) plus 30
seconds; bound the whole call with its context. It never lazily detaches a mount, never forces an unmap, never kills
a consumer and never touches a mapping or mount without a record, so it
cannot remove another run's resources. It does not retry: an unresolved
resource stays inspectable until the next call.

The release does not need the cluster. The fixtures map and mount with
`mount_timeout` and `osd_request_timeout` set to their `Timeout`, so with the
cluster gone the kernel client's requests to it fail after that long, and
most releases then end before their deadline. A client made with
`HelperNetwork` whose helper is gone reaches no cluster either and takes the
same path; a CephFS mount's MDS session then stays open until the MDS times
it out. Those options bound the kernel client's requests, not every wait of
a kernel RBD unmap: one that waits for a watch registration whose request
was cancelled by an OSD map that left the image's header without an up OSD,
with no later map that places it again, never ends (see the
[kernel RBD mapping's `Terminate`](rbd-krbd.md#terminate)).

At the deadline the release command is killed with `SIGKILL` and given 10
more seconds to exit. If it exits, the resource is read again: a mapping or
mount that is gone is `released` (the interrupted unmap or unmount may still
have completed), and one that is still present is `retained`. A command that
has not exited after those 10 seconds is `pending`: it may still run in the
kernel, and it keeps the engine lock that it holds. The mapping or mount and
the lock are separate: a pending unmap's device may already be gone from
the RBD bus while the lock is held. A kernel command that no signal ends
keeps the engine lock: every later map, mount, `Inspect` and `Recover` on
that engine then fails with `ErrBusy` until the engine kernel restarts.

## Three kinds of cleanup

- **Normal cleanup** is the fixture's `Terminate`, while the cluster still
  runs, after the consumers are gone.
- **Owner-loss recovery** is `Recover` from a later process, without the
  dead owner's handles. It is for the records that a killed test process
  left behind.
- **Unrecoverable engine state** is a release that stays `pending`, or a
  device or mount that the kernel cannot drop. Only an operator-arranged
  restart of the engine kernel clears it; on Docker Desktop follow
  [Restart, verify and retire](desktop-modules.md#restart-verify-and-retire).
  The records of the earlier boot are then `stale` and `Recover` retires
  them.

## Limits

- The kernel clients are opt-in. No other fixture maps or mounts through the
  kernel, and nothing here loads a module.
- The records describe what the fixtures of `rbd/krbd` and `cephfs/kernelmount`
  made. They are not a
  host-wide garbage collector, and `Recover` is not a storage controller.
