# Loading your own kernel modules into Docker Desktop

Some fixtures need a kernel feature that the Docker Desktop VM does not
build, such as the device-mapper `delay` target or the kernel RBD and CephFS
clients (see [Testing](../contributing/testing.md#prerequisites)). The
opt-in `scripts/desktop/module_setup.py` loads modules that you build and
supply into the engine your tests use, and reports what stays resident. No
fixture, `Run` call or test invokes it, and ordinary fixture startup never
loads a module.

## Who owns what

| You (the operator) | This tool and its helper image |
| --- | --- |
| Choosing the source, configuration and toolchain, building the `.ko` files and keeping them | Sending the files you name to the selected engine without changing them |
| Their compatibility with the VM kernel, reassessed after every Desktop update | Checking the request against the running kernel and inserting in your order |
| The insertion order, dependencies first | Journaling each attempt and reporting what is resident |
| Deciding when the Desktop VM restarts | Verifying the restart and retiring the old journal |

The tool never builds, downloads or unloads a module, needs no build receipt
or fixed source revision, and changes no kernel or security setting. Any
provenance you give is recorded as your statement, unverified. A module the
kernel accepts is not proven compatible for its use, nor of trusted origin:
qualify the feature that needs it separately.

The helper is the insmoder image of `ceph-testcontainers-images`; its
[contract](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md#insmoder-helper-contract-1)
defines the input, checks, outcomes and journal that this guide relies on, and
the [Desktop module loading contract](../internals/desktop-module-loading.md)
defines what this tool owns when it runs the helper.
The published reference is
`ghcr.io/jsyoo5b/ceph-testcontainers-images:extension-insmoder-v1`. The tool
passes the reference you give to Docker unchanged and pulls it on the
selected engine only if that engine does not have it.

## Unloading is not available on the investigated target

On Docker Desktop 4.101.0 (247714) with Engine 29.10.1 on macOS arm64 (Linux
`7.0.14-linuxkit`), the VM kernel is built without `CONFIG_MODULE_UNLOAD`.
`insmod` succeeds there, but `rmmod` fails with `Module unloading is not
supported`. Every module you insert, including dependencies inserted before
a later failure, stays resident until the Desktop Linux VM restarts. Other
Desktop versions and backends have not been checked; `check` and `status`
report `module_unload` for the kernel you run.

The helper inserts and observes. It cannot unload a module or replace one
that is loaded, and a failed load does not roll back earlier insertions.
Keep three kinds of cleanup apart:

1. **Fixture and client cleanup**: unmap RBD devices, unmount CephFS, remove
   device-mapper tables and stop fixtures, through their owners' cleanup.
   This removes no module.
2. **Helper cleanup**: the tool removes its helper and staging containers and
   the input volume on every run. Removing them, or the files you supplied,
   does not undo an insertion. Restarting a helper or fixture container does
   not restart the VM kernel.
3. **Module removal**: on the investigated target only a restart of the
   Desktop Linux VM removes inserted modules. It stops every other container
   of that VM, so arrange it yourself (Docker Desktop's Restart, or
   `docker desktop restart`). The tool never restarts the VM.

## Select the engine

Run from the repository root. The tool selects the engine the way
testcontainers-go does (see
[Desktop setup](desktop-setup.md#find-the-engine-your-tests-use)) and pins
every later command to it:

```sh
python3 scripts/desktop/module_setup.py preflight
```

It prints the selected engine's backend, Desktop and Engine versions, kernel
and architecture, and changes nothing. A `tc.host` that names a stopped
engine makes every command fail with `the selected Docker engine is
unreachable`; your tests would use that engine too. Loading changes the
kernel for every container of the engine, so reserve it for this work and
use a VM that you can restart.

## Check, then load

Give each module as `--module NAME=PATH`, in insertion order with its
dependencies first. The name is the kernel module name (`dm_delay`, not
`dm-delay`). List dependencies that ELF metadata does not show as well: the
kernel RBD and CephFS clients need the `krb5enc` crypto template, which the
kernel loads on demand. A `--provenance` JSON file is optional.

```sh
image=ghcr.io/jsyoo5b/ceph-testcontainers-images:extension-insmoder-v1
python3 scripts/desktop/module_setup.py check --image "$image" \
  --module dm_delay=/path/to/dm_delay.ko
python3 scripts/desktop/module_setup.py load --image "$image" \
  --module dm_delay=/path/to/dm_delay.ko --provenance my-build.json \
  --confirm-engine-kernel
```

The kernel RBD client takes `--module krb5=... --module krb5enc=...
--module libceph=... --module rbd=...`; the CephFS client the same with
`ceph` in place of `rbd`. See
[The kernel RBD and CephFS clients](#the-kernel-rbd-and-cephfs-clients)
for using them.

Every command takes the canonical `ctg-desktop-modules-lock` container as an
engine-wide reservation. The engine may be remote, so the tool never
bind-mounts a path from your machine: it creates an input volume on the
engine, copies the plan and files into it with `docker cp` through a stopped
staging container, and mounts it read-only into the helper. The plan names
each file with its `sha256`, which the helper recomputes after the transfer.
The helper runs privileged with the host PID namespace, without a network,
with a read-only root filesystem.

`check` inserts nothing. It refuses a request whose files differ from the
plan, are not relocatable ELF objects for the VM's machine, name another
module, were built for another kernel release, or need a dependency that is
neither earlier in the order nor resident. It also reports the loading
prerequisites and `module_unload`. Passing it does not mean the kernel will
accept the modules: symbol versions, signatures and BTF are decided by the
kernel at insertion, and nothing bypasses them.

`load` repeats those checks, then inserts the modules that are not resident
yet, in order, and stops at the first one that does not become resident. The
journal lives in the engine's `ctg-desktop-insmoder-state-v1` volume. Run
`load` again with the same modules to finish after fixing a failure; modules
this setup already inserted in the same boot are skipped (`owned_resident`).

## Read the result

The tool prints the selected engine, the image reference, the plan
and the helper's JSON result on standard output, and a short summary on
standard error. Its exit status is the helper's:

| Exit | Meaning |
| --- | --- |
| 0 | Done: `checked`, `complete`, `observed`, `restart_verified` or `retired`. |
| 1 | The tool itself failed (engine unreachable, Docker error, unconfirmed helper exit, missing confirmation), or its cleanup failed after a helper result of 0 or 2. |
| 2 | Refused before any insertion; `kind` says why (`invalid_input`, `incompatible_input`, `missing_dependency`, `denied`, `busy`, `state_conflict`, ...). |
| 3 | An insertion failed (`partial` after earlier insertions, `failed` otherwise), or `verify-restart` found the restart incomplete. |
| 4 | An insertion was interrupted or timed out, or the helper failed after an insertion began (for example writing its journal); the outcome is `uncertain`. |

Per module, `inserted` and `owned_resident` are this setup's,
`already_resident` was resident before (only the name is known: not its
binary, origin or parameters), `resident_after_interruption` is resident
after an interrupted insertion of this setup (the binary is not
established), `denied` and `failed` are absent after `insmod` refused, and
`refused` means a different file was inserted under that name earlier in the
boot. In the summary, `added` lists this setup's additions and
`restart_required` says whether the current boot still holds them; after a
restart the summary names the additions that are absent in the current boot
instead of calling them resident.

```text
helper exit 3: partial
resident additions of this setup: krb5; cleaning up helpers or files does not remove them
removing them needs an operator-arranged restart of the engine VM (module_unload=n), then verify-restart and retire
```

```sh
python3 scripts/desktop/module_setup.py status --image "$image"
```

`status` reads the journal (the boot it belongs to, the baseline module list
and taint, every attempt with its provenance and per-module results) and the
current boot and module list. It never creates the state volume and inserts
nothing.

## If the tool is interrupted

The tool keeps the reservation until it has observed every helper it started
exit and removed its input volume. On a timeout or interruption it stops that
exact helper first. If the daemon cannot confirm the exit or the removal, or a
create reply was lost, it keeps the reservation, helpers and input volume and
names them in the error. When the helper had already reported, standard
output still carries its result, with a `cleanup` entry holding that error,
and a `partial` or `uncertain` load keeps its exit status 3 or 4: the resident
additions still need the restart below. Inspect the named
helper on the selected engine, stop it, confirm that it no longer runs and
remove it, then remove the input volume and the reservation container, and
run `status`. Never remove another setup's resources or prune the engine.

An insertion that was interrupted stays `uncertain` in the journal. The next
`load` records whether the module became resident, and keeps the outcome
uncertain, because residency does not show which file the kernel holds. On
this target, the only way to be certain is a restart and a fresh load.

## Restart, verify and retire

After a successful, partial or uncertain load, and before replacing a
module:

1. Stop the I/O that uses the modules, and unmap and unmount what you own.
2. Restart the Desktop Linux VM yourself.
3. Verify the restart and retire the journal:

   ```sh
   python3 scripts/desktop/module_setup.py verify-restart --image "$image"
   python3 scripts/desktop/module_setup.py retire --image "$image"
   ```

`verify-restart` succeeds only on a new boot in which no module that this
setup added is resident; it does not check your devices or mounts. `retire`
verifies the same, archives the journal in the state volume and lets a new
`load` start. Until then, `load` refuses a journal of an earlier boot with
`state_conflict`. After retiring, load the modules again before repeating the
tests that need them. Remove the state volume only when you no longer need its
archived journals.

A new ceph-testcontainers or Ceph image release does not by itself require new
modules or a restart. Replacing a loaded module does: follow the steps above,
then load the replacement and qualify its use again. A Desktop update that
changes the VM kernel needs modules built for it.

## The kernel RBD and CephFS clients

On the investigated target the VM kernel builds neither client. Both need
`libceph`, which needs `krb5`, and `libceph` uses the `krb5enc` crypto
template, which the kernel would otherwise try to load on demand. Load the
whole set at once, dependencies first:

```sh
python3 scripts/desktop/module_setup.py load --image "$image" --confirm-engine-kernel \
  --module krb5=/path/to/krb5.ko --module krb5enc=/path/to/krb5enc.ko \
  --module libceph=/path/to/libceph.ko --module rbd=/path/to/rbd.ko \
  --module ceph=/path/to/ceph.ko
```

Afterwards `/sys/bus/rbd` exists and `/proc/filesystems` lists `ceph`.
Nothing else changes for the fixtures: they keep using librbd and libcephfs,
and no fixture maps an image or mounts a filesystem through the kernel by
itself. A test that needs a kernel client starts a client container for it
from the cluster's client image, with the identity of
`Container.CreateClient` (`ClientConfig.WithIdentity`) and
`ceph.WithIdleEntrypoint()`:

- **krbd**: the container is privileged and binds the engine's `/dev`
  (`/dev:/dev`). It has no udev, and `rbd device map` requires the
  `/dev/rbdN` node that the kernel creates there. Map with
  `rbd device map -o noudev,ms_mode=prefer-crc --id <user> <pool>/<image>`
  and unmap with `rbd device unmap -o noudev /dev/rbdN`.
  `/sys/bus/rbd/devices/N` names the mapping's cluster FSID, pool, image,
  image ID and kernel client ID.
- **CephFS**: the container needs `CAP_SYS_ADMIN` and mounts with mount(2)
  type `ceph`, the Messenger v2 MON addresses from its `ceph.conf` and the
  options `name=<user>,secret=<key>,mds_namespace=<fs>,fsid=<fsid>,ms_mode=prefer-crc`.
  `/proc/self/mountinfo` shows type `ceph` (a `ceph-fuse` mount shows
  `fuse.ceph-fuse`), and the MDS session of a kernel client reports
  `kernel_version` instead of `ceph_version`.

Check that the client is registered before mapping or mounting. On a kernel
without it, `rbd device map` tries to load the `rbd` module and a mount of
type `ceph` makes the kernel request the `ceph` module, which loads it on an
engine whose kernel can find one. Before the cluster starts,
[`preflight.Observe`](../../ceph/preflight/README.md) with
`CapabilityKernelRBD` and `CapabilityKernelCephFS` at the helper level reads
the registration, the helper privileges and, for RBD, the `/dev` of this
configuration without mapping, mounting or loading anything. The tests of the optional `desktop_kernel_clients`
batch, `TestDesktopRBDKernelClient` and `TestDesktopCephFSKernelMount` in
`internal/integration`, do this and skip on such a kernel; they show the
complete use of both clients, including cleanup.

### Cleanup of mappings and mounts

Unmapping an RBD device, unmounting CephFS and removing the client or helper
containers do not unload a module. On the investigated target `rbd`, `ceph`,
`libceph`, `krb5enc` and `krb5` stay resident until the Desktop Linux VM
restarts (`CONFIG_MODULE_UNLOAD` is not set there); follow
[Restart, verify and retire](#restart-verify-and-retire) to clear them or to
replace one, and load them again after the restart before the tests that use
them. A new ceph-testcontainers or Ceph image release needs neither.

A kernel RBD mapping belongs to the VM kernel, not to the container that made
it: removing that container, and the cluster, leaves `/dev/rbdN` mapped.
Unmap every mapping you own while its cluster still runs. A mapping whose
cluster is gone can block its removal, even a forced one, until the VM
restarts. Identify your own mappings by the cluster FSID in
`/sys/bus/rbd/devices/N/cluster_fsid`, so that a cleanup leaves every other
mapping alone.

## Validation on the investigated target

On Docker Desktop 4.101.0 (247714), Engine 29.10.1, macOS arm64, Linux
`7.0.14-linuxkit` (backend reported as `desktop-macos`), with a separately
built `dm_delay.ko`:

- `check` of `rbd.ko` alone was refused with `missing_dependency`, and of
  `dm_delay.ko` passed with all prerequisites and `module_unload` `n`, with
  nothing inserted;
- `load` inserted `dm_delay` (`inserted`) and the device-mapper `delay` target
  appeared; a repeated `load` reported `owned_resident` and inserted nothing;
- `verify-restart` in the same boot reported `restart_not_verified` with
  `dm_delay` remaining, and `rmmod dm_delay` failed with `Module unloading is
  not supported`;
- after `docker desktop restart`, `load` was refused with `state_conflict`,
  `status` showed a new boot with `dm_delay` absent, and `verify-restart` and
  `retire` succeeded;
- every run left no helper, staging container or input volume behind.

This shows insertion, observation and restart handling only. It does not
qualify the device-mapper delay fault.

On the same Desktop, Engine and kernel, with `krb5`, `krb5enc`, `libceph`,
`rbd` and `ceph` built separately for that kernel, the Tentacle 20.2.4 role
images (`official-20.2.4-essential`, `-client` and `-cephfs`) and the default
bridge network:

- a `load` whose plan put a module with a failing init after `krb5` and
  `krb5enc` ended `partial` (exit 3), reported both as resident additions and
  `restart_required`; a `load` of the client set then reported them
  `owned_resident`, inserted `libceph`, `rbd` and `ceph` and completed;
- `TestDesktopRBDKernelClient` mapped a fixture image through krbd, matched
  the device's cluster FSID, pool, image and image ID and the image watcher's
  client ID, wrote 4 MiB with direct I/O and read it back, unmapped it while a
  second mapping and an unrelated mapping of another cluster stayed, and read
  the same bytes through librbd;
- `TestDesktopCephFSKernelMount` mounted a fixture filesystem with the kernel
  client (type `ceph`, the fixture's FSID, filesystem and user, a kernel MDS
  session), wrote 1 MiB and read it back with direct I/O and from the data
  object in RADOS, and unmounted it while a second mount and its session
  stayed;
- both passed as the `desktop_kernel_clients` batch under the CI pass rules;
  with a failure injected after the map or mount, their cleanup removed the
  test's mappings and mounts and reported them;
- after `docker desktop restart`, the VM had a new boot without `/sys/bus/rbd`,
  the `ceph` filesystem type or any of the five modules, `load` was refused with
  `state_conflict`, `verify-restart` and `retire` succeeded, and both tests
  skipped until the modules are loaded again.

The kernel clients used the cluster's default `aes256k` CephX keys.
Other Ceph releases, Messenger modes and network modes, other Desktop versions
or backends, amd64 and Windows are not qualified.
