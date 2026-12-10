# Kernel RBD mappings

Import `github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd` to map an existing
RBD image of a fixture cluster with the engine kernel's RBD client and hand
the block device to the system under test in a separately started container.
The [rbd package](../README.md) itself never maps through the kernel. See
[API purpose and purpose tags](../../docs/guides/api-purpose.md).

## Order of use

1. **Prepare the engine.** The engine kernel must register the RBD driver
   (`/sys/bus/rbd`). Nothing here loads a module; on Docker Desktop, load
   operator-supplied modules first, see
   [Docker Desktop modules](../../docs/guides/desktop-modules.md#the-kernel-rbd-and-cephfs-clients).
2. **Create the image and an identity** in a running cluster, for example
   `cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd",
   OSD: "profile rbd pool=krbd"})`. The kernel client must support the
   identity's key type; a cluster for an older kernel uses
   `ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES})`.
3. **Map** with `krbd.Run(ctx, clientImage, krbd.WithConfig(krbd.Config{...}))`.
4. **Hand off** the device with `mapping.WithDevice("/dev/xvdb")` as an option
   of the consumer's container.
5. **Clean up** in reverse: terminate the consumer, then the mapping, while the
   cluster still runs.

```golang
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
mapping, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
	Cluster: cluster, Client: identity, Pool: "krbd", Image: "volume",
}))
if mapping != nil {
	t.Cleanup(func() { _ = mapping.Terminate(context.Background()) })
}
if err != nil {
	t.Fatal(err)
}
sut, err := testcontainers.Run(ctx, sutImage, mapping.WithDevice("/dev/xvdb"))
testcontainers.CleanupContainer(t, sut)
```

The cleanups run in reverse order of registration, so the consumer goes
before the mapping.

## What Run does

- It refuses with `kernelclient.ErrUnresolved` while the engine has
  unresolved mappings or mounts of an owner that is gone; see
  [Kernel client ownership](../../ceph/kernelclient/README.md).
- It starts a helper from `img` (an image with `python3` and `rbd`, such as
  the cluster's client image) that is root, privileged, in the host PID
  namespace, with the engine's `/dev`, the identity's `ceph.conf` and keyring,
  and the owner state directory.
- It runs the kernel RBD probe of
  [`ceph/preflight`](../../ceph/preflight/README.md) in the helper: an engine
  without the driver is refused with `ceph.ErrEnvironmentUnavailable` before
  `rbd device map` could ask the kernel for a module.
- It writes the owner record, maps with
  `rbd device map -o noudev,noshare,ms_mode=prefer-crc,mount_timeout=<Timeout>,osd_request_timeout=<Timeout>`
  (with `exclusive` and `--read-only` as configured) from the engine daemon's
  network namespace, and confirms the one new mapping in
  `/sys/bus/rbd/devices`: cluster FSID, pool, namespace, image, image ID,
  snapshot, kernel client ID, device numbers, size and read-only state.
  `Container.Device` holds it; `Observe` reads it again.
- `noshare` gives each mapping its own kernel client instance, so one mapping
  never shares a session with another; the image's watchers show the
  instance's client ID.

A refused map leaves nothing behind: image features the kernel does not
support are `ceph.ErrUnsupported`, other refusals `ceph.ErrNativeFailure`.
When the outcome of the map is not established (the command did not end
within `Timeout`, or the caller's context ended), Run keeps the record
instead of mapping again; `Terminate` and `kernelclient.Recover` then decide
by the record.

## Terminate

`Terminate` unmaps without force, confirms that the device is gone, retires
the record and removes the helper. A device that a consumer still holds open
is not unmapped: `Terminate` returns an error that matches
`kernelclient.ErrUnresolved` with the outcome `retained`, keeps the helper
and can be called again after the consumer is gone. A mapping that was never
confirmed is not unmapped: `Terminate` removes the helper and reports it, and
`kernelclient.Recover` decides by the record.

`Timeout` is also the kernel client's `osd_request_timeout`: an OSD request
that has not completed after `Timeout` fails, which the consumer sees as an
I/O error. Keep it longer than any fault the test injects into the OSDs. It
is what lets an unmap end after the cluster is gone: without it, the kernel
waits for the cluster forever, in a state that no signal ends, to release the
image's exclusive lock. Each unmap is bounded by three times `Timeout` plus
30 seconds.

## Limits

- Raw block devices only: no filesystem is created or mounted on the device.
- The mapping belongs to the engine kernel, not to a container. A test
  process that dies leaves it mapped until `kernelclient.Recover`.
- Docker Desktop and Linux engines whose kernel registers the RBD driver.
  Validated on Docker Desktop 4.101.0 (Linux 7.0.14-linuxkit, arm64) with
  operator-loaded modules; see
  [Docker Desktop modules](../../docs/guides/desktop-modules.md#validation-on-the-investigated-target).
