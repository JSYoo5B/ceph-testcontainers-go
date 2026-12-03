# Fixed-environment Desktop module pilot

This opt-in setup supplies external kernel modules to Docker Desktop
4.101.0 (247714), Engine 29.10.1, macOS arm64, Linux
`7.0.14-linuxkit`, using **Apple Virtualization framework**. Confirm the
actual selection in Docker Desktop Settings > General > Virtual Machine
Manager. Pass `--vmm apple-virtualization-framework` only after checking that
setting. The option records operator evidence; it does not inspect the GUI.
Docker VMM, other backends, Windows and other Desktop versions are outside
this pilot. A Desktop update or VMM change needs new qualification.

Run from the repository root. `module_setup.py` resolves the engine with
the same selection as [Desktop setup](desktop-setup.md#find-the-engine-your-tests-use).
A local Docker context does not override `tc.host`; ensure that the test
process and setup tool select the same engine. No fixture calls this tool.

## Preflight and matching preparation

```sh
python3 scripts/desktop/module_setup.py preflight \
  --vmm apple-virtualization-framework
```

Without an image this reports the selected engine and pilot prerequisites,
and exits 1 because matching module inputs have not been checked. Unknown
VMM selection, another Desktop build, a remote engine or another architecture
refuses pilot admission. It never changes Desktop settings or loads a module.

Prepare the images with a checkout of `ceph-testcontainers-images` that
provides `image/desktop/build.py`:

```sh
docker pull alpine:3.24.2
python3 scripts/desktop/module_setup.py prepare \
  --vmm apple-virtualization-framework --confirm-engine-kernel \
  --images-source ../ceph-testcontainers-images --repository my-modules
```

Reserve the engine exclusively for setup and use a disposable VM that you
can restart. The confirmation covers that reservation. Preparation exports
the VM's source metadata, patches, configuration, headers and runtime BTF,
then builds on a case-sensitive Linux build filesystem. It obtains the
matching source and Alpine packages over the network. The source commit,
baseline configuration, non-generated headers, toolchain and regenerated
symbol versions are checked before producing external BTF-enabled modules.
An input-specific BuildKit cache shares the expensive core build among sets.
Preparation does not load a module. Export containers, their volume and
temporary host files are removed on completion or failure.

The build prints caller-local image references using
`desktop-modules-<input-revision>-arm64-<set>-v1` tags. The three sets are
`dm-delay`, `krbd` and `cephfs`. The latter two include krb5, krb5enc and
libceph; dm-delay includes no Ceph kernel client. A separate `source-v1`
image carries the patched source/configuration and license material.
The images repository owns the image contract, build and explicit publication
command. There is no automatic registry discovery or implicit image pull.

With the chosen reference already on the selected engine:

```sh
module_image=my-modules:desktop-modules-INPUT-arm64-dm-delay-v1
python3 scripts/desktop/module_setup.py preflight \
  --vmm apple-virtualization-framework --image "$module_image"
```

Replace `INPUT` with the revision printed by preparation. The full supplied
reference passes through unchanged. Preflight runs the image's read-only
`check` in a privileged host-PID helper without a network: it compares the
running kernel/configuration/BTF and all supplied input files, then reports
namespace, capability, seccomp and loading-policy prerequisites. It performs
no insertion. Matching checks do not establish kernel-client functionality.

## Explicit loading and observation

```sh
python3 scripts/desktop/module_setup.py load \
  --vmm apple-virtualization-framework --image "$module_image" \
  --confirm-engine-kernel
python3 scripts/desktop/module_setup.py status \
  --vmm apple-virtualization-framework --image "$module_image"
```

The helper reads the payload from its image and records ownership in the
engine's `ctg-desktop-modules-state-v1` volume. The canonical
`ctg-desktop-modules-lock` container reserves setup across module sets, and
the loader locks the shared state file. Every helper has a unique name and
recorded container ID. On a timeout or interrupted attach, setup stops that
exact helper and confirms its exit before releasing the reservation. If the
daemon cannot confirm termination or a create reply is lost, the reservation
stays in place and the error names the resources to reconcile. Keep the state
volume. Inspect the named helper and its reservation label on the selected
engine, stop it, verify it is no longer running and remove it before removing
the reservation container and invoking `status`. For an uncertain create,
reconcile the prospective name with the daemon first. Never remove another
setup's resources or infer exit from the local CLI ending. This reservation
is not a lock that unrelated applications honor.

The loader checks every module and all engine inputs before insertion. It
reconciles the entire shared journal and every requested resident before the
first syscall, so an unknown later provider or an unresolved intent in a
different module set prevents all new insertion. It
persists each load intent before the syscall, and records its error and live
residency afterwards. A failed load can leave providers resident; a lost
reply remains uncertain. Inspect `status` and retain the volume until restart
verification. A previous unresolved intent or an already-resident module
without matching successful same-boot records refuses further insertion.
Those modules are not claimed by this setup. No version, BTF or signature
check is bypassed, and no security policy is changed to obtain a pass.

`status` includes the complete durable `journal` with the ownership baseline,
per-module phase, exit status, error and attempt history. `recorded_boot`,
`current_boot` and `current_baseline` distinguish that evidence from current
residency, module-list and taint observations. A denied load stays visible
after a successful retry; an interrupted intent remains visible when inspecting
the record after a VM restart.

## Cleanup and restart

First remove all owned kernel mappings, mounts, dm/loop devices and fixture
containers using their owners' cleanup paths. Preserve unrelated resources.
Deleting an image, helper or volume does not unload a kernel module.
`CONFIG_MODULE_UNLOAD=n` requires a VM restart even after partial loading.

Restart the disposable VM through Docker Desktop. Then:

```sh
python3 scripts/desktop/module_setup.py verify-restart \
  --vmm apple-virtualization-framework --image "$module_image"
python3 scripts/desktop/module_setup.py retire \
  --vmm apple-virtualization-framework --image "$module_image" \
  --confirm-engine-kernel
```

Verification requires a different boot and absence of every module attempted
by this setup. It does not check consumer mounts or devices; the confirmation
for retirement asserts that their owned resources have been cleaned. Retirement
archives the old record in the state volume and permits a new explicit load.
The status/restart/retirement path remains available on the selected local
Desktop engine after an update, while new loading remains pilot-gated.
Remove the exact state volume only after retiring all obligations, if its
history is no longer needed. Never prune the engine to perform cleanup.

After restart, recheck inputs and explicitly reload before repeating fixture
qualification. Changed input fingerprints require fresh matching artifacts.
The [dm-delay recipe](desktop-dm-delay.md) remains a valid local-volume route.
Distribution-provided Linux modules remain usable without these images.
Kernel RBD mapping/I/O and CephFS kernel mounting/I/O require their separate
native qualification; a build, preflight pass or resident module is insufficient.
