# Mapping RBD images

Import `github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd` to map an existing
RBD image of a fixture cluster with the engine kernel's RBD client and hand
the block device to the system under test in a separately started container,
or to prepare a mounted ext4, Btrfs or XFS filesystem on a new image and hand its tree to a
file-based system under test (see [Filesystem mode](#filesystem-mode)).
The [rbd package](rbd.md) itself never maps through the kernel. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Prepare the engine.** The engine kernel must register the RBD driver
   (`/sys/bus/rbd`). Nothing here loads a module; on Docker Desktop, load
   operator-supplied modules first, see
   [Docker Desktop modules](desktop-modules.md#the-kernel-rbd-and-cephfs-clients).
2. **Create the image and an identity** in a running cluster, for example
   `cluster.CreateClient(ctx, "kernel-rbd", ceph.ClientCaps{Mon: "profile rbd",
   OSD: "profile rbd pool=krbd"})`. The kernel client must support the
   identity's key type. Support for `aes256k` depends on the kernel build,
   not only on its version: of two Ubuntu 6.8 builds, 6.8.0-155 maps with an
   `aes256k` key and 6.8.0-117 refuses it. A cluster for a kernel without it
   uses `ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES})`.
3. **Map** with `krbd.Run(ctx, clientImage, krbd.WithConfig(krbd.Config{...}))`.
4. **Hand off** the device with `mapping.WithDevice("/dev/xvdb")` as an option
   of the consumer's container.
5. **Clean up** in reverse: terminate the consumer, then the mapping, while the
   cluster still runs.

```go
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
mapping, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
	Cluster: cluster, Client: identity, Pool: "krbd", Image: "volume",
}))
if mapping != nil {
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := mapping.Terminate(cleanupCtx); err != nil {
			t.Errorf("release the mapping: %v", err)
		}
	})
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
  [Kernel client ownership](ceph-kernelclient.md).
- It starts a helper from `img` (an image with `python3` and `rbd`, such as
  the cluster's client image) that is root, privileged, in the host PID
  namespace, with the engine's `/dev`, the identity's `ceph.conf` and keyring,
  and the owner state directory.
- It runs the kernel RBD probe of
  [`ceph/preflight`](ceph-preflight.md) in the helper: an engine
  without the driver is refused with `ceph.ErrEnvironmentUnavailable` before
  `rbd device map` could ask the kernel for a module.
- It writes the owner record, maps with
  `rbd device map -o noudev,noshare,ms_mode=prefer-crc,mount_timeout=<Timeout>,osd_request_timeout=<Timeout>`
  (with `exclusive` and `--read-only` as configured) from the engine daemon's
  network namespace (the helper's with `Config.HelperNetwork`; see
  [Network of the kernel client](#network-of-the-kernel-client)), and confirms the one new mapping in
  `/sys/bus/rbd/devices`: cluster FSID, pool, namespace, image, image ID,
  snapshot, kernel client ID, device numbers, size and read-only state.
  `Container.Device` holds it; `Observe` reads it again.
- `noshare` gives each mapping its own kernel client instance, so one mapping
  never shares a session with another; the image's watchers show the
  instance's client ID.

A refused map leaves nothing behind: image features the kernel does not
support are `ceph.ErrUnsupported`, a key type the kernel client cannot
decode (an `aes256k` key that the kernel refuses with `ENOTSUPP`)
`ceph.ErrEnvironmentUnavailable` with capability `Cephx key type`, other
refusals `ceph.ErrNativeFailure`.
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
`kernelclient.Recover` decides by the record. Every later `Terminate` returns
that report again, as it does for an image that the filesystem mode keeps.

The kernel hands a device ID, its `/dev/rbdN` name and block numbers to the
next mapping once the device is unmapped, even when the same identity maps
the same image again. When the mapping went behind the fixture's back,
`Observe` reports it `absent` or `replaced`. Both errors match
`krbd.ErrMappingLost` and `ceph.ErrInvalidRequest`. A fixture without a
confirmed mapping matches only the latter. `Terminate` reports it
released and leaves a mapping that now has its device ID alone: only the
whole identity, the kernel client ID included, names the fixture's mapping.

`Timeout` is also the kernel client's `osd_request_timeout`: an OSD request
that has not completed after `Timeout` fails, which the consumer sees as an
I/O error. Keep it longer than any fault the test injects into the OSDs.
After the cluster is gone it makes each OSD request of an unmap fail, such
as the requests that release the image's exclusive lock, which the kernel
otherwise waits for forever, in a state that no signal ends. `Timeout` is
also the `mount_timeout` that bounds the removal of the image's watch. These
bound the unmap's requests, not the unmap as a whole: the wait below has no
request to time out. An unmap runs under a deadline of six times `Timeout` (in whole seconds) plus 30
seconds; at the deadline it is killed and given 10 more seconds to exit, and
the outcome then follows the state of the mapping and of the command, as
[Kernel client ownership](ceph-kernelclient.md#recovery)
describes.

One wait has no bound. After a watch error, for example when the cluster
stops answering the client's watch pings while `ceph osd pause` is set, the
kernel client registers the image's watch again and holds the mapping's watch
mutex until that registration commits, and an unmap waits for the mutex.
While a registration request exists it times out after `Timeout`, and the
kernel client tries again. When an OSD map that leaves the image's header
object without an up OSD arrives while a registration request is in flight,
as a cluster whose OSDs stop before its MONs publishes while it is removed,
the kernel client cancels that request and does not send a new one until a
later map places the header again. No request is left to time out, and a
removed cluster sends no later map. The unmap then never ends: it
is reported `pending`, its device may already be gone from the RBD bus, and
the engine lock stays held until the engine kernel restarts. Release a
mapping while its cluster still serves it: clear `ceph osd pause` and any
other flag or fault that stops the cluster's writes, and let `Terminate`
finish, before the cluster is removed.

## Network of the kernel client

By default the kernel client maps from the engine daemon's network
namespace and does not depend on the helper's network. Ceph then sees every
such kernel client of the engine at the same address (the bridge gateway on
a rootful Linux engine), and a network fault on the helper's endpoint does
not reach it.

With `Config.HelperNetwork` the kernel client maps from the helper's network
namespace instead. The helper is attached to the cluster's public bridge, so
the client reaches the cluster from the helper's endpoint address, which
the image's watcher reports. A fault
on that endpoint selects this client alone and leaves the other kernel
clients of the engine alone:

```go
config.HelperNetwork = true
mapping, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(config))
// ...
cut, err := fault.InterruptNetwork(ctx, cluster, mapping.Container, ceph.PublicNetworkPlane)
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
helper's address and reclaim its global ID, with the image's watcher at
the same address. A longer cut is not verified.

- The client's network ends with the helper's endpoint. Restore a fault on
  it before `Terminate`, which unmaps before it removes the helper. A
  mapping whose helper is gone, such as after the loss of the fixture's
  process, reaches no cluster: its release by `kernelclient.Recover` waits
  for its requests to time out, as after the loss of the cluster, and the
  [unbounded watch registration](#terminate) applies to it as well.
- A host-network cluster is refused with `ceph.ErrInvalidRequest`: there the
  helper has no endpoint of its own. Nothing is mounted or mapped.

## Filesystem mode

Pass a `krbd.Ext4`, `krbd.Btrfs` or `krbd.XFS` value in the `krbd.Filesystem` interface. A nil interface
selects raw mapping. `WithConfig` copies the value and its snapshot source,
including when given a non-nil pointer. Run rejects typed nil pointers and
unknown implementations before setup. Use the same value for
[`ceph/preflight`](ceph-preflight.md) in `Request.Filesystem` with
`CapabilityKernelRBD`. Run repeats the checks before creating an image.

`Config.Filesystem` turns the fixture into a disposable filesystem for a
file-based system under test. Run creates the image `Config.Image` itself in
`Config.Pool` and `Config.Namespace`, maps it as above, and mounts its selected
filesystem in the engine daemon's mount namespace. `mapping.WithMount("/data")`
hands the mounted tree to the consumer's container as a bind mount, so the
consumer needs no Ceph or filesystem tool, credential, device or privilege.
The tested fresh ext4 size is 64 MiB. The ext4 check requires the
extents feature and a nonzero UUID, including on snapshot sources.
The raw mode stays as it is for consumers that prepare their own filesystem;
`WithDevice` refuses a filesystem fixture, whose device carries a mounted
filesystem.

| Field | Fresh filesystem | Clone of a snapshot |
| --- | --- | --- |
| `SizeMiB` | size of the new image | must be zero |
| `FormatImage` | image of the formatter, with `sh`, `sleep` and the matching `mkfs.ext4`, `mkfs.btrfs` or `mkfs.xfs` | must be empty |
| `FormatterMode` | fault to inject into the format (see [Formatter faults](#formatter-faults)); zero formats normally | must be zero |
| `UID`, `GID`, `Mode` | owner and permissions of the root directory (mode zero is `0755`) | must be zero |
| `Source` | nil | the existing snapshot, with optional `ImageID` and `SnapshotID` pins |

```go
volume, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
	Cluster: cluster, Client: identity, Pool: "krbd", Image: "volume",
	Filesystem: krbd.Ext4{SizeMiB: 256, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", UID: 1000, GID: 1000, Mode: 0o750},
}))
if volume != nil {
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := volume.Terminate(cleanupCtx); err != nil {
			t.Errorf("release the volume: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
sut, err := testcontainers.Run(ctx, sutImage, volume.WithMount("/data"),
	testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "1000:1000" }))
testcontainers.CleanupContainer(t, sut)
```

`ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1` has the tools of all three
filesystems. Any other image with the matching tool works for a normal format.

### Formatter faults

`FormatterMode` on `krbd.Ext4`, `krbd.Btrfs` or `krbd.XFS` makes the formatter
of one Run fail at a chosen point. It needs the `fs-format` command of fs helper
contract 1, which `ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1` has.

| Mode | What Run returns | What the image holds |
| --- | --- | --- |
| `FormatterNormal` (zero) | the mounted volume | the filesystem |
| `FormatterFailBefore` | a `*ceph.NativeFailure` of `fs-format` with `ExitCode` 70 | zeros |
| `FormatterFailAfter` | a `*ceph.NativeFailure` of `fs-format` with `ExitCode` 70 | the whole filesystem, never mounted |
| `FormatterStall` | the error of the ended context, or of `Timeout` | zeros |

Run refuses an unknown mode or a mode with `Source` (`ceph.ErrInvalidRequest`)
and a helper without the mode or a tool that it needs (`ceph.ErrImageCapability`)
before it creates the image. It never formats normally instead.

Check the exit code with `errors.As`. Any other code also matches
`ceph.ErrNativeFailure`, but means that the formatter failed on its own. Exit code
70 cannot tell the two injected failures apart, so read the image or
`volume.Device` before `Terminate`.

After a fault Run also returns the partial fixture, with the image in `Prepared`
and the mapping in `Device`, but without a mount. `Terminate` releases both.

To cancel during the stall, pass a channel. It receives one value when the
formatter of this Run waits, also when other formatters use the same image:

```go
ctx, cancel := context.WithCancel(ctx)
defer cancel()
stalled := make(chan struct{})
go func() {
	select {
	case <-stalled:
		cancel()
	case <-ctx.Done():
	}
}()
volume, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
	Cluster: cluster, Client: identity, Pool: "krbd", Image: "stalled",
	Filesystem: krbd.Ext4{SizeMiB: 64, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1", FormatterMode: krbd.FormatterStall},
	FormatterStalled: stalled,
}))
if volume != nil {
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := volume.Terminate(cleanupCtx); err != nil {
			t.Errorf("release the volume: %v", err)
		}
	})
}
if !errors.Is(err, context.Canceled) {
	t.Fatal(err)
}
```

The mode controls only the formatter that the fixture starts, not an `mkfs` in a
service container.

### Btrfs volumes

Use a Linux engine with Btrfs already registered.

Allow 512 MiB for a fresh volume with btrfs-progs 6.2. Run rejects sizes
below 128 MiB. Only a single whole-device member and the top-level tree
(`subvolid=5`, root `/`) are supported. No seeding devices, metadata UUID
conversion, RAID or subvolume selection. `Mount.Device` is the anonymous
mountinfo device. `Mount.MemberDevice` is the mapping, checked through
the sole sysfs member of the runtime FSID read from the mount descriptor.

For two writable trees, snapshot a clean, unmounted seed. Set only
`Source` and keep the source protected and unchanged. The kernel must
advertise temporary FSIDs. The global feature file can contain zero.
Each child keeps its disk UUID. The kernel can assign another
`RuntimeFSID` while a sibling is mounted. Run checks the actual member
and temporary identity on each mount, including remount. Neither the
member UUID nor the disk UUID alone identifies a clone. Inspect and
Recover retain uncertain mounts and mounts with live consumers.

### XFS volumes

Use a kernel that already lists `xfs` in `/proc/filesystems`.

Use GNU `dd` and writable space in the formatter for a sparse file the size
of the new image. Direct `mkfs.xfs` can require permission to change the
device block size. The isolated formatter creates the filesystem in that
file and copies it to the verified fresh mapping with `dd conv=sparse,fsync`.
It needs no additional capabilities. The container owns the temporary file.

Start with 512 MiB. Formatter minimums depend on the tool version and
geometry. Use one whole device with an internal log and no realtime device.
The fixture checks the primary XFS magic and nonzero UUID. The kernel
checks mount compatibility.

For two writable trees, prepare a consistent XFS seed offline or unmount it
cleanly before taking the snapshot. Give each fixture a different destination
image name and the same `krbd.XFS{Source: source}`. Set only `Source`.
Set `kind` to `"xfs"` in `ExampleRun_clone` to try both children with the same formatter image for the seed.
Each verified XFS clone mounts with `nouuid`, including after `Remount`.
This bypasses the kernel's duplicate UUID check without rewriting the UUID.
Run and Remount check the actual mount options. Fresh XFS volumes use normal
UUID checks. Use image and parent IDs, the kernel mapping and mount identity
to distinguish the two copies. Matching UUIDs alone cannot identify a clone
or authorize recovery.

Run the manual test `TestKRBDFilesystemXFS` to exercise
fresh volumes, concurrent clones, [live growth](#live-growth) and recovery
after owner loss.

### Preparation

1. Run refuses, before it creates anything, an engine kernel without the
   selected filesystem type (`ceph.ErrEnvironmentUnavailable`; nothing asks for
   a module), a formatter image without the matching tool
   (`ceph.ErrImageCapability`) and a destination name that already exists
   (`ceph.ErrInvalidRequest`): it never adopts, maps for formatting or formats
   an existing image.
2. It creates the image under a reserved name, `ctg-fs-<RecordID>`, which
   must be free right before the create, reads its image ID into `Prepared`
   and renames it to `Config.Image`. Only a create or clone that reported
   success ties the image under the reserved name to the fixture, together
   with the parent it gives the image: none for a create, the captured
   snapshot for a clone. After a create whose reply was lost or which
   failed, anything under the reserved name, including a name that an
   interrupted create left without an image that `rbd info` opens, cannot be
   tied to the fixture: Terminate reports it with an error that matches
   `kernelclient.ErrUnresolved` and leaves it for the test to remove. The
   fixture never adopts an image under the destination name.
3. It maps the image and requires the mapping's image ID to be the created
   image's.
4. For a fresh filesystem, it starts a container of `FormatImage` whose main
   process holds the owned device open, checks under the engine lock that the
   device it holds is the record's mapping and that its first and last MiB
   are zero, and runs `mkfs.ext4 -U <uuid> -E nodiscard` or
   `mkfs.btrfs -K -U <uuid>` on the device, without forcing the formatter.
   For XFS, `mkfs.xfs` formats a sparse temporary file under `/tmp` in that
   container, and GNU `dd conv=sparse,fsync` copies it to the device.
   The format image then needs `mkfs.xfs`, GNU `dd` and writable space.
   The open device cannot be unmapped, nor its device numbers reused, until
   the container is removed. That container gets the owned device and
   nothing else: no privilege, network, credential or other device. A
   formatter that could not be removed stays a fixture resource, and
   Terminate removes it before it releases the device. The Ceph role images have
   no formatter requirement. Supply an image with e2fsprogs, btrfs-progs or xfsprogs.
5. It mounts the device with the selected type in the engine daemon's mount
   namespace at `/run/ctg-kernel-clients/mounts/<RecordID>`, after it read
   the selected superblock from the device; for a fresh filesystem the UUID must
   be the one it formatted with. It confirms the mount by the mapping's
   device numbers and path, records it in the owner record, and sets the
   root directory's owner and mode. `Mount` holds it; `ObserveMount` reads it
   again with every consumer bind of it.

`Remount` unmounts and mounts the same device again without formatting it,
and refuses a device whose filesystem UUID changed. Use it to detach and
reattach the SUT's data. A consumer holding the mount prevents the unmount.
If the unmount succeeds but the mount step fails, only `Terminate` remains.
The fixture has no confirmed mount from which to retry `Remount`.

### Clone of a snapshot

`Ext4.Source`, `Btrfs.Source` or `XFS.Source` gives each test its own writable copy of a prepared
filesystem: Run clones the snapshot into the new image and mounts the clone's
filesystem without formatting it. Two fixtures from one snapshot are
independent: a write to one changes neither the other nor the snapshot.

- **The caller prepares the source.** It is an existing snapshot of the same
  cluster whose content is a whole-device ext4, Btrfs or XFS filesystem, written for
  example through a raw mapping of this package and a tool container
  (`mke2fs -d` populates a filesystem without mounting it). Make it
  consistent before the snapshot: stop or quiesce the writer, or unmount the
  filesystem. The fixture does not certify the application's data, and an
  uncoordinated snapshot may need journal recovery or not mount.
- **Clone prerequisites.** Protect the snapshot (`rbd snap protect`) unless
  the cluster clones with format 2, which a minimum compatible client of
  mimic or later selects; an unprotected snapshot under format 1 is refused
  with `ceph.ErrInvalidRequest`. Cloning between RBD namespaces requires
  format 2. On the Ceph 20.2.5 test cluster, automatic selection refused
  that clone even with a protected snapshot, so the test sets
  `rbd_default_clone_format = 2` in `[global]` through `ceph.WithConfigFile`.
  Later patches were not checked, so set it there too.
  The clone inherits the source's image
  features: a feature that the kernel client does not support, such as
  journaling, is refused at the map with `ceph.ErrUnsupported`. Run never
  protects, unprotects, flattens or removes the source and changes no
  feature.
- **Identity.** Run captures the source image ID and snapshot ID, refuses
  them when they differ from the `ImageID` and `SnapshotID` pins, and after
  the clone requires its parent to be the captured image and snapshot and
  the snapshot to keep its ID. `Prepared.Parent` holds them. Names, the
  filesystem UUID (every clone inherits the source's) and the device numbers
  do not identify a clone; the image ID and its parent do.
- **Source lifetime.** The clone depends on the snapshot until Terminate
  removes the clone. Keep the snapshot and its image until then; a snapshot
  removed under format 2 moves to the trash while a clone uses it, and new
  clones of it are refused.
- **Not a SUT operation.** This mode prepares the precondition before the
  SUT starts. A SUT that creates, clones, snapshots or flattens images
  itself uses the raw mapping or librbd, not this mode.

### Partial states and cleanup

Run returns the fixture with its error after any step, and `Terminate`
releases what exists, in dependency order: the mount, the mapping and then
the image, by its image ID. The consumers come first: while a consumer's bind
holds the mount, `Terminate` returns an error that matches
`kernelclient.ErrUnresolved`, names the holders and changes nothing, and can
be called again after the consumer is gone. A process outside every
container can hold the mount as well: a mount namespace created after the
mount starts with a copy of it, so a host service that runs in a private
mount namespace, such as systemd's `fstrim.service` or
`fwupd-refresh.service`, holds the mount until it exits. `ObserveMount`
reports it as a holder with its process and command, an empty `ContainerID`
and the mount's own point among its `MountPoints`; another mount of the
superblock in the engine daemon's namespace is also reported without a
container, but while the mount is present not with the mount's point.
`Terminate` and `Remount` refuse while an inherited copy exists, as for a
consumer, without waiting for it. A test that checks which consumers hold
the mount leaves out only the holders without a container whose only
mount point is `Mount.MountPoint`, and compares the rest with the
containers it started; a holder that lists other points next to it also
holds those mounts, so it stays.

After the final consumer exits, `TestKRBDFilesystem` and its host-network
counterpart record the first refusal and inspect the cluster bridge when
present. They retry for up to 30 seconds only while the sole retained
record matches the mapping and every holder fits the inherited copy pattern
above. Cleanup uses the same rule. The tests still require successful release
and independently check the mount, mapping, owner record and image.

rbd moves an image to the
trash only by name: Terminate moves the owned image under the name its ID
has at that moment, requires the owned ID in the trash afterwards and
removes that trash entry by its ID. rbd refuses a move with `EBUSY` before
it moves anything, and Terminate retries that for a minute. Any other failed
move can have added the trash entry before it failed, so its outcome is
unknown. A move whose outcome is unknown, or after which the owned ID is not
in the trash, may have moved an image that took the name: Terminate then
reports it with an error that matches `kernelclient.ErrUnresolved` and
moves, restores or removes nothing more.
An image with snapshots that the test made stays in the trash, and
Terminate reports it; after the snapshots are removed, the next Terminate
removes the trash entry with the owned ID. A Terminate that reported an
image it keeps returns that report again on every later call.

The `rbd` CLI creates, renames and moves an image to the trash only by
name, reports no image ID for a create or clone, and allows the rename and
the trash move while the kernel client maps the image. So these steps are
tied to the owned image ID by a lookup right before or after them, not by
the operation itself. That leaves windows that the fixture cannot close:

- An image that another client puts under the reserved name between a
  create that reported success and the lookup of its ID is taken as the
  fixture's image, and Terminate removes it.
- An image that another client puts under the reserved or destination
  name between a lookup and the rename or trash move that it guards is
  renamed or moved to the trash. The fixture detects that afterwards by
  the owned ID, reports it and changes nothing more.

The reserved name carries the random record ID. Keep other clients off it
and off the destination name while the fixture runs.

The owner record of the mapping also holds its filesystem mount, so
`kernelclient.Inspect` and `Recover` see both: Recover unmounts an orphaned
filesystem mount, and only then unmaps the device, and retains both while a
consumer holds the mount. The image belongs to the cluster, not to the engine
kernel: after the owner process died, it goes with the disposable cluster,
and `Recover` does not remove it.

## Live growth

The fixture never resizes an image or a filesystem. A test that checks how
its SUT handles a growing volume grows the image through librbd, as the
cluster's own access path, and the SUT grows its filesystem itself. The
image size, the size of the kernel mapping and the capacity of the SUT's
device are separate observations, and a filesystem grows only with the SUT's
own resize:

```go
admin.Exec(ctx, []string{"rbd", "resize", "krbd/volume", "--size", "128"})
// rbd info reports the new size at once; the mapping and the device
// follow when the kernel client refreshes the image header.
observed, err := mapping.Observe(ctx) // observed.SizeBytes, same ClientID and device numbers
```

- **Raw mapping.** The kernel client hands the image's exclusive lock to
  librbd for the resize and takes it back for the consumer's next write.
  The consumer keeps its open device, whose capacity
  (`blockdev --getsize64`) grows in place; nothing is mapped again.
- **ext4.** The mounted ext4 filesystem keeps its size when the
  device grows. The SUT grows it online with `resize2fs <device>`, for which
  it needs the fixture's mount (`WithMount`), the mapping's device at
  `Device.Path` in its own container, so that `resize2fs` finds the mount by
  the device's name, read and write access to that device, which `resize2fs`
  opens it with, and `CAP_SYS_RESOURCE`, which the kernel requires for an
  online ext4 resize:

  ```go
  sut, err := testcontainers.Run(ctx, "debian:bookworm-slim", volume.WithMount("/data"),
  	testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
  		h.Devices = append(h.Devices, container.DeviceMapping{
  			PathOnHost: volume.Device.Path, PathInContainer: volume.Device.Path, CgroupPermissions: "rw"})
  		h.CapAdd = append(h.CapAdd, "SYS_RESOURCE")
  	}))
  // the SUT runs: resize2fs /dev/rbdN
  ```

  `ObserveMount` reports the same mount and filesystem UUID afterwards.
  ext4 may change its superblock options as it grows (such as
  `mb_optimize_scan=0`), so `Mount.Options` can differ; the fixture does not
  take them as the mount's identity. Shrinking is not covered.
- **Btrfs.** `TestKRBDFilesystemBtrfs` grows the image from 512 MiB to 1 GiB.
  The manager compares the flushed `dev_item.total_bytes` from `btrfs inspect-internal dump-super` before and after
  `btrfs filesystem resize max /data`. At the intermediate checkpoint
  the larger block device still has the old member size. The file-only
  consumer retains an open descriptor and checks the original bytes,
  increased usable capacity and new flushed data. Metadata allocation
  makes usable space smaller than the raw device. Only the manager
  receives the device and `SYS_ADMIN`.
- **XFS.** Give the management container the verified mount through
  `volume.WithMount("/data")` and `CAP_SYS_ADMIN`. The tested xfsprogs
  6.1.0 setup also gives that container read and write access to the
  mapped device at `volume.Device.Path`. The file consumer needs only
  the mount and can keep a file open throughout.
  After the image and device grow, check that `xfs_info /data` still
  reports the original data block count and block size. Run
  `xfs_growfs -d /data` in the management container against the mount
  path. Verify the larger data geometry with `xfs_info` and check usable
  capacity and free space independently from the consumer. Internal log
  and metadata consume space, so raw image size cannot predict free space.
  Check that the mount and UUID stayed the same, the open file still
  returns the original bytes and new writes persist. This covers online
  data growth on a single device.

## Handing writes over to a replacement

Two mappings of one image are two kernel client instances (`noshare`): each
has its own global ID, device and watch, and its own session nonce, even
from the one address that every mapping of the engine shares. Which writer
may write depends on the image's exclusive-lock feature and the mapping:

- **Cooperative lock.** By default a mapping does not use the `exclusive`
  option. A writer that needs the lock asks the holder, which hands it
  over: the lock serializes writers but keeps none out, and an old writer
  that writes again takes it back.
- **Explicit exclusivity.** `Config.Exclusive` maps with the `exclusive`
  option: the kernel client takes the lock at map time and never hands it
  over.
- **Fencing.** To stop a writer that the SUT has given up on, blocklist its
  exact session with `override.AddBlocklist`, taking the address from the
  lock owner that `rbd.ImageClients` reports. The OSDs refuse the fenced
  session; another session from the same address keeps working.

A fenced kernel client loses its watch, but its lock stays on the image.
The replacement can write once the lock is free. Break the stale lock without
blocklisting again, so that the fence stays the only entry for the address:

```go
status, err := rbd.ImageClients(ctx, cluster, "krbd", "", "volume")
owner := status.ExclusiveOwner()
fence, err := override.AddBlocklist(ctx, cluster, owner.Address, 10*time.Minute)
// wait until rbd.ImageClients no longer lists owner.Address among the watchers
admin.Exec(ctx, []string{"rbd", "lock", "rm", "--rbd_blocklist_on_break_lock=false", "krbd/volume", owner.ID, owner.Locker})
// the replacement writes; the old writer's writes fail with an I/O error
err = oldMapping.Terminate(ctx) // unmap the old writer while the fence holds
err = fence.Restore(ctx)
```

Keep the fence until the old writer has been unmapped: a lifted fence lets
an old cooperative writer ask for the lock again and write. Do not mount a
filesystem read-write through two mappings of one image.

## Limits

- One filesystem, ext4, Btrfs or XFS, on the whole device. No partitions and no other
  filesystem; the fixture neither resizes nor grows it (see
  [Live growth](#live-growth)).
- The engine kernel mounts what the formatter makes: an older
  kernel may refuse the default features of a newer e2fsprogs, btrfs-progs or xfsprogs.
- The mapping belongs to the engine kernel, not to a container. A test
  process that dies leaves it mapped until `kernelclient.Recover`.
- Docker Desktop and Linux engines whose kernel registers the RBD driver.
  Validated on Docker Desktop 4.101.0 (Linux 7.0.14-linuxkit, arm64) with
  operator-loaded modules; see
  [Docker Desktop modules](desktop-modules.md#validation-on-the-investigated-target).
