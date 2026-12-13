# CephFS kernel mounts

Import `github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount` to mount
a directory of an existing filesystem of a fixture cluster with the engine
kernel's CephFS client and hand the mounted tree to the system under test in
a separately started container. The [cephfs package](../README.md) itself
never mounts through the kernel. See
[API purpose and purpose tags](../../docs/guides/api-purpose.md).

## Order of use

1. **Prepare the engine.** The engine kernel must register the `ceph`
   filesystem type. Nothing here loads a module; on Docker Desktop, load
   operator-supplied modules first, see
   [Docker Desktop modules](../../docs/guides/desktop-modules.md#the-kernel-rbd-and-cephfs-clients).
2. **Prepare the directory and an identity**, for example a subvolume and its
   authorization: `volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID:
   "writer", Access: "rw"})`. The kernel client must support the identity's
   key type; a cluster for an older kernel uses
   `ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES})`.
3. **Mount** with `kernelmount.Run(ctx, clientImage,
   kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client:
   grant.Client, Root: volume.Path}))`.
4. **Hand off** the tree with `mounted.WithMount("/data")` as an option of the
   consumer's container. The consumer needs no Ceph tool, credential or
   privilege.
5. **Clean up** in reverse: terminate the consumer, then the mount, while the
   cluster still runs.

```golang
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
mounted, err := kernelmount.Run(ctx, facts.Images.Client, kernelmount.WithConfig(kernelmount.Config{
	Filesystem: fs, Client: grant.Client, Root: volume.Path,
}))
if mounted != nil {
	t.Cleanup(func() { _ = mounted.Terminate(context.Background()) })
}
if err != nil {
	t.Fatal(err)
}
sut, err := testcontainers.Run(ctx, sutImage, mounted.WithMount("/data"))
testcontainers.CleanupContainer(t, sut)
```

## What Run does

- It refuses with `kernelclient.ErrUnresolved` while the engine has
  unresolved mappings or mounts of an owner that is gone; see
  [Kernel client ownership](../../ceph/kernelclient/README.md).
- It starts a helper from `img` (an image with `python3`, such as the
  cluster's client image) that is root, privileged, in the host PID
  namespace, with the identity's `ceph.conf` and keyring and the owner state
  directory, and runs the kernel CephFS probe of
  [`ceph/preflight`](../../ceph/preflight/README.md) in it: an engine without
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
  exit (see [Kernel client ownership](../../ceph/kernelclient/README.md#recovery)). The key is passed to mount(2) only; neither the record, the
  fixture nor an error carries it.
- It confirms the mount at its point (mount ID, superblock device, source and
  options, without the secret) in `Container.Mount`, and finds the one MDS
  session that reports the mount's host name; its ID is `Mount.SessionID`.

A refused mount leaves nothing behind: a missing `Root` is
`ceph.ErrInvalidRequest`, a key type the kernel client cannot decode
`ceph.ErrEnvironmentUnavailable` with capability `Cephx key type`, other
refusals `ceph.ErrNativeFailure`.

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

```golang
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

Another program on the engine host can displace the mount under its own
point. While another mount covers it there, `Observe` reports it `covered`
and `Terminate` returns an error that matches `kernelclient.ErrUnresolved`
with the outcome `ambiguous`, removes the helper and leaves both mounts; once
the cover is gone, `kernelclient.Recover` releases the mount. When the mount
is gone and another mount took its point, `Observe` reports it `replaced`,
and `Terminate` reports it released and leaves the other mount and the point
alone.

## Limits

- The mount belongs to the engine kernel, not to a container. A test process
  that dies leaves it mounted until `kernelclient.Recover`.
- Docker Desktop and Linux engines whose kernel registers the `ceph`
  filesystem type. Validated on Docker Desktop 4.101.0 (Linux
  7.0.14-linuxkit, arm64) with operator-loaded modules; see
  [Docker Desktop modules](../../docs/guides/desktop-modules.md#validation-on-the-investigated-target).
