# Mounting CephFS

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount` to mount
a directory of an existing filesystem of a fixture cluster with the engine
kernel's CephFS client and hand the mounted tree to the system under test in
a separately started container. The [cephfs package](cephfs.md) itself
never mounts through the kernel. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Prepare the engine.** The engine kernel must register the `ceph`
   filesystem type. Nothing here loads a module; on Docker Desktop, load
   operator-supplied modules first, see
   [Docker Desktop modules](desktop-modules.md#the-kernel-rbd-and-cephfs-clients).
2. **Prepare the directory and an identity**, for example a subvolume and its
   authorization: `volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID:
   "writer", Access: "rw"})`. The kernel client must support the identity's
   key type. Support for `aes256k` depends on the kernel build, not only on
   its version: of two Ubuntu 6.8 builds, 6.8.0-155 mounts with an `aes256k`
   key and 6.8.0-117 refuses it. A cluster for a kernel without it uses
   `ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})`.
3. **Mount** with `kernelmount.Run(ctx, clientImage,
   kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client:
   grant.Client, Root: volume.Path}))`.
4. **Hand off** the tree with `mounted.WithMount("/data")` as an option of the
   consumer's container. The consumer needs no Ceph tool, credential or
   privilege.
5. **Clean up** in reverse: terminate the consumer, then the mount, while the
   cluster still runs.

```go
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
mounted, err := kernelmount.Run(ctx, facts.Images.Client, kernelmount.WithConfig(kernelmount.Config{
	Filesystem: fs, Client: grant.Client, Root: volume.Path,
}))
if mounted != nil {
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := mounted.Terminate(cleanupCtx); err != nil {
			t.Errorf("release the mount: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
sut, err := testcontainers.Run(ctx, sutImage, mounted.WithMount("/data"))
testcontainers.CleanupContainer(t, sut)
```

## What Run does

- Before starting the helper, it checks the original filesystem handle and
  native identity. Pass the original pointer. A copied or edited descriptor,
  a removed or replaced filesystem, or a closed cluster results in
  `ceph.ErrInvalidRequest`. The cluster setup gate is released after this
  check, so `ScaleMDS` and session changes can proceed while the mount waits.
  Session discovery takes the gate again after the mount.
- It refuses with `kernelclient.ErrUnresolved` while the engine has
  unresolved mappings or mounts of an owner that is gone; see
  [Kernel client ownership](ceph-kernelclient.md).
- It starts a helper from `img` (an image with `python3`, such as the
  cluster's client image) that is root, privileged, in the host PID
  namespace, with the identity's `ceph.conf` and keyring and the owner state
  directory, and runs the kernel CephFS probe of
  [`ceph/preflight`](ceph-preflight.md) in it: an engine without
  the `ceph` filesystem type is refused with `ceph.ErrEnvironmentUnavailable`
  before a mount could ask the kernel for a module.
- It writes the owner record and mounts type `ceph` from the engine daemon's
  mount and network namespaces (the helper's network namespace with
  `Config.HelperNetwork`; see [Network of the kernel client](#network-of-the-kernel-client)) at
  `/run/ctg-kernel-clients/mounts/<record ID>` of the engine host. The first
  mount of a boot makes `/run/ctg-kernel-clients/mounts` a private bind mount
  of that namespace, so that the kernel mounts below it do not propagate into
  the other mount namespaces of a host whose `/run` is shared. It mounts with the
  Messenger v2 MON addresses, `name`, `fsid`, `mds_namespace`, `noshare`,
  `ms_mode=prefer-crc`, `mount_timeout=<Timeout>`,
  `osd_request_timeout=<Timeout>` and a host name unique to the mount. An OSD
  request that has not completed after `Timeout` fails, which the consumer
  sees as an I/O error; keep `Timeout` longer than any fault the test injects
  into the OSDs. It is what lets an unmount end after the cluster is gone. A
  refused mount closes its sessions before it returns, so the mount, like the
  unmount, runs under a deadline of six times `Timeout` (in whole seconds)
  plus 30 seconds; at the deadline it is killed and given 10 more seconds to
  exit (see [Kernel client ownership](ceph-kernelclient.md#recovery)). The key is passed to mount(2) only; neither the record, the
  fixture nor an error carries it.
- It confirms the mount at its point (mount ID, superblock device, source and
  options, without the secret) in `Container.Mount`, and finds the one client
  whose MDS sessions report the mount's host name; its session ID, the same on
  every MDS rank, is `Mount.SessionID`.

A refused mount leaves nothing behind: a missing `Root` is
`ceph.ErrInvalidRequest`, a key type the kernel client cannot decode
(an `aes256k` key that the kernel refuses with `ENOTSUPP`)
`ceph.ErrEnvironmentUnavailable` with capability `Cephx key type`, other
refusals `ceph.ErrNativeFailure`. A denied grant (`EACCES`) is
`ceph.ErrNativeFailure` whatever the key type.

## Network of the kernel client

By default the kernel client mounts from the engine daemon's network
namespace and does not depend on the helper's network. Ceph then sees every
such kernel client of the engine at the same address (the bridge gateway on
a rootful Linux engine), and a network fault on the helper's endpoint does
not reach it.

With `Config.HelperNetwork` the kernel client mounts from the helper's network
namespace instead. The helper is attached to the cluster's public bridge, so
the client reaches the cluster from the helper's endpoint address, which
its MDS session reports. A fault
on that endpoint selects this client alone and leaves the other kernel
clients of the engine alone:

```go
config.HelperNetwork = true
mount, err := kernelmount.Run(ctx, facts.Images.Client, kernelmount.WithConfig(config))
// ...
cut, err := fault.InterruptNetwork(ctx, cluster, mount.Container, ceph.PublicNetworkPlane)
if cut != nil {
	defer cut.Restore(cleanupCtx)
}
```

While the endpoint is interrupted, the client's fresh writes, flushes and
direct reads wait, up to `Timeout`, and complete after `Restore`.
`fault.ApplyNetworkProfile` on the helper shapes the same endpoint.

The client stays selected when it reconnects. After about 30 seconds without
its MON it closes its MON connection in the helper's namespace and hunts for
a MON; while the endpoint is cut, every attempt fails there without a route
(`connect ... error -101` in the engine's kernel log). After a cut of under
a minute, as tested, `Restore` let it open a new MON connection from the
helper's address and reclaim its global ID, and it kept its MDS session. A
cut longer than the MDS session timeout is not verified.

- The client's network ends with the helper's endpoint. Restore a fault on
  it before `Terminate`, which unmounts before it removes the helper. A
  mount whose helper is gone, such as after the loss of the fixture's
  process, reaches no cluster: its release by `kernelclient.Recover` waits
  for `Timeout`, as after the loss of the cluster, and the MDS keeps the
  session until it times out.
- A host-network cluster is refused with `ceph.ErrInvalidRequest`: there the
  helper has no endpoint of its own. Nothing is mounted or mapped.

## Hand-off and holders

`WithMount` bind-mounts the mount point into the consumer. The bind source
is a path of the engine host, so it works on a remote engine and in the
Docker Desktop VM. A read-only mount is handed over read-only.

The consumer's bind keeps the filesystem's superblock in use. `Observe`
reports every other mount of it, in another mount namespace or at another
path of the engine daemon's, with its process and container. `Terminate`
unmounts only when no such holder is left; otherwise
it returns an error that matches `kernelclient.ErrUnresolved` with the
outcome `retained` and the holders, keeps the helper and can be called again
after the consumer is gone. It never detaches lazily.

Docker can report a consumer removed before every copy of the mount
disappears. The error lists each holder's mount namespace, representative
PID, container ID when known and mount points under the resource ID.
The PID identifies a process in the namespace, which may differ from the
process that opened a file. The fixture refuses release immediately. The
caller controls the wait because only it knows which consumers it stopped.
Check the holders before retrying a retained mount. An empty container ID
alone does not establish that a holder is gone.

A process outside every container can hold the mount as well. The private bind
of `/run/ctg-kernel-clients/mounts` keeps later mounts from propagating, but a
mount namespace created after the mount starts with a copy of it. A host
service that runs in a private mount namespace, such as systemd's
`fstrim.service` or `fwupd-refresh.service`, therefore holds the mount until
it exits. `Observe` reports it as a holder with its process and command, an
empty `ContainerID` and the mount's own point among its `MountPoints`. Another
mount of the superblock in the engine daemon's namespace is also reported
without a container, but while the mount is present only with its own paths,
not with the mount's point. `Terminate` treats an inherited copy like a
consumer: it returns `kernelclient.ErrUnresolved` with that holder and does
not wait for it, and a later call succeeds once the process has exited. A test
that checks which consumers hold the mount leaves out only the holders without
a container whose only mount point is `Mount.MountPoint`, and compares the rest
with the containers it started. A holder that lists other points next to it
also holds those mounts, so it stays.

For example, `TestCephFSKernelMountTenants` retries for up to 30 seconds
after a refusal only when the error reports a single retained record for
that mount and every holder matches the inherited copy pattern above.
Each attempt asks the fixture to check again. The test requires a successful
release even if the only holder looks like an inherited copy.

Another program on the engine host can displace the mount under its own
point. While another mount covers it there, `Observe` reports it `covered`
and `Terminate` returns an error that matches `kernelclient.ErrUnresolved`
with the outcome `ambiguous`, removes the helper and leaves both mounts; once
the cover is gone, `kernelclient.Recover` releases the mount. When the mount
is gone and another mount took its point, `Observe` reports it `replaced`,
and `Terminate` reports it released and leaves the other mount and the point
alone.

When the mount's owner record cannot be read, `Terminate` returns such an
error with the outcome `inaccessible`, changes nothing and keeps the helper,
so it can be called again.

## Compositions

The mount composes with the server-side building blocks of
[cephfs/subvolume](cephfs-subvolume.md) and the cluster's condition APIs.
None of them needs anything from this package beyond `Run`, `WithMount` and
`Mount`. For each mount, [register cleanup](contexts-and-cleanup.md#a-sut-using-a-kernel-client)
before checking its error. Remove the SUT before the mount.

### Tenants and read-only access

Give each tenant a namespace-isolated subvolume and its own grant, and mount
each with its own identity (`TestCephFSKernelMountTenants`). A mount of one
tenant's identity at another tenant's root reaches the MDS, which refuses
it; `Run` returns `ceph.ErrNativeFailure` with errno 13 and leaves nothing
behind. Two kinds of read-only access differ:

- `Config.ReadOnly` makes the mount read-only. The kernel refuses a write
  with `EROFS` and nothing reaches the cluster, so it proves no
  authorization boundary.
- A grant with `Access: "r"`, mounted read-write, lets the SUT read. The
  server refuses its writes: a create fails with `EACCES` from the MDS and an
  overwrite with `EPERM`.

To isolate the source of a refusal, attempt the same create with each
configuration. Give the writer an `rw` grant on the same subvolume.

```go
var reader *subvolume.Authorization
reader, err = tenant.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "reader", Access: "r"})
serverCheck := kernelmount.Config{Filesystem: fs, Client: reader.Client, Root: tenant.Path}
kernelCheck := kernelmount.Config{Filesystem: fs, Client: writer.Client, Root: tenant.Path, ReadOnly: true}
```

A directory that a mount leaves out is not protected either: only the
identity's caps are.

### Live quotas

`Subvolume.Resize` changes the byte quota of the subvolume root while a SUT
keeps its mount, process and descriptor (`TestCephFSKernelMountByteQuota`).
The kernel client enforces the quota itself, against the recursive byte
count that the MDS last sent it:

- It applies a new limit only once the MDS has sent it. A mount whose root is
  the quota root reports the limit as its size (`df`) and as
  `ceph.quota.max_bytes`; wait for it before you write.
- `EDQUOT` can come after the limit rather than exactly at it. The test
  accepts up to 32 MiB of acknowledged writes beyond a lowered 8 MiB limit,
  in 64 KiB chunks with `fsync`; Linux 6.8 refused the first chunk past the
  limit.
- After the limit is raised and the client has it, the same descriptor
  writes again; nothing has to be reopened or remounted.

For example, lower a 64 MiB quota and restore it for the same writer.
Bound both waits and the write loop by the test deadline.

```go
err = volume.Resize(ctx, 8<<20)
// Wait until df -kP /data reports 8192 KiB, then write until EDQUOT.
err = volume.Resize(ctx, 64<<20)
// Wait for 65536 KiB before retrying the failed write.
```

A file-count quota (`ceph.quota.max_files`) counts recursive entries, including the directory itself (`ceph.dir.rentries`).
For an owned subvolume root, use `Subvolume.OverrideFileQuota` and keep any returned handle for `Restore`, even on error.
For a directory below that root, set the xattr from an administrator's client as in `TestCephFSKernelMountFileQuota`.
Once the client sees the current count as the limit, a create anywhere below is refused with `EDQUOT`.

### Seeded clones

Write a seed through a mount, let the writers flush and close, and snapshot
and clone the subvolume (`TestCephFSKernelMountSeededClone`). A snapshot is
not an application transaction: what a writer has not flushed when it is
taken is not in it. Authorize and mount the completed clone for another SUT.
Changes in the clone leave the source and the snapshot as they were. Release
in order: the SUT, the mount, the clone's grant (`Deauthorize`, then
`Client.Remove`), the clone, the snapshot.

```go
var snapshot *subvolume.Snapshot
var clone *subvolume.Clone
var copied *subvolume.Subvolume

// Flush and close the seed file before taking the snapshot.
snapshot, err = source.CreateSnapshot(ctx, "seed")
clone, err = snapshot.Clone(ctx, subvolume.CloneConfig{Name: "copy"})
copied, err = clone.Wait(ctx)
// Authorize the new client on copied and mount copied.Path.
```

For a file-only SUT that needs a frozen dataset, grant the reader `Access: "r"` on the completed clone and mount `copied.Path` with `ReadOnly: true`.
Directly mounting `Snapshot.Path` as `kernelmount.Config.Root` is unsupported.
The kernel sends the mount path to the MDS as given, while a client walking an existing mount handles the virtual `.snap` directory separately.
[Direct mounts on Linux 6.8](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1337#issuecomment-7694091652) failed with `ENOENT` on Ceph 19.2.7 and 21.2.0 and `EACCES` on 20.2.5.
A [read-only mount of the parent](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1337#issuecomment-7695564072) exposed both the snapshot and the live files.

### MDS takeover

Two fixtures mount independent kernel client instances (their own sessions
and superblocks), so a test can keep one SUT holding a POSIX `fcntl` lock
while another contends for it (`TestCephFSKernelMountMDSTakeover`). Across
a standby takeover of rank 0 (the active MDS container stopped and its GID
failed with `mds fail`), both clients reconnect to the successor with their
session IDs and addresses. The mounts, the SUT processes, their descriptors
and the lock are preserved: before the holder makes a request the other
client is still refused the locked range, and after the holder unlocks, the
other acquires it and writes through its descriptor. The application
reopens nothing. Start the stopped MDS again afterwards; it rejoins as
standby.

### Fencing a kernel client

`override.AddBlocklist` with the address of a mount's MDS session (from
`session.List`, by `Mount.SessionID`) fences that client alone: the address
carries its nonce, so another mount of the same engine, which Ceph sees at
the same IP, keeps its session and I/O (`TestCephFSKernelMountEviction`).
The MDS removes the fenced session. By default the fixture omits the option and uses the kernel's
default `recover_session=no`, so the fenced client does not recover: reads,
writes and lookups through it fail (with `EACCES` on Linux 6.8) until it is
unmounted, and it cannot overwrite what other clients write. Recovery is a
new `Run`, which is a new client instance and reads what the fenced client
had flushed. Release the fenced side first (its SUT, then its mount; set a
short `Config.Timeout` so that its unmount does not wait long for the
cluster), then `Restore` the blocklist entry. When a release step fails,
keep the entry: after an `ambiguous` unmount, `Terminate` has removed the
helper and a second `Terminate` only repeats the saved error, so a retry
does not show that the stale side is gone. `Restore` removes only the
entry it added; an entry that Ceph added itself, such as on an MDS eviction,
stays.

Set `Config.RecoverSession` to `"no"` to request that behavior explicitly,
or `"clean"` to let the kernel reconnect after eviction. Linux 6.8 omits
`no` from mountinfo for both default and explicit requests. A successful
clean mount must report `recover_session=clean` in `Mount.Options`.
A kernel refusal or missing confirmation is an error. Clean recovery
can retain the mount ID and numeric client ID while changing the endpoint
nonce. Compare `CurrentSession(ctx)` with `Mount.SessionAddress`.
A client with sessions on several MDS ranks has the same ID and address on
each: `CurrentSession` returns the session of the lowest rank, and
`session.List` returns all of them.
`Observe` retains the original session fields. A peer can take the old
lock and reads can fail even on a new descriptor for the same inode while
the old one remains open. The application decides when to close, reopen,
verify flushed bytes and reacquire locks. The fixture never retries writes.

## Limits

- The mount belongs to the engine kernel, not to a container. A test process
  that dies leaves it mounted until `kernelclient.Recover`.
- Docker Desktop and Linux engines whose kernel registers the `ceph`
  filesystem type. Validated on Docker Desktop 4.101.0 (Linux
  7.0.14-linuxkit, arm64) with operator-loaded modules; see
  [Docker Desktop modules](desktop-modules.md#validation-on-the-investigated-target).
