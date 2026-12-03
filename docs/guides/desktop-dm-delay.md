# Preparing dm-delay on Docker Desktop

This explicit setup recipe builds `dm-delay.ko` against the selected Desktop
VM's source, patches, configuration and symbol versions. It does not replace
the kernel. Ordinary fixture startup never invokes it. Ceph role images and
the published blockio helper remain unchanged.

Reserve the engine exclusively for this work. Loading changes the kernel for
every container. Use a disposable Desktop VM that you can restart: this
kernel has `CONFIG_MODULE_UNLOAD=n`, so even a partially completed setup can
require a restart. Remove owned device-mapper and loop devices before that
restart. Do not alter security policy to make a refused load succeed.

The recipe is bounded to macOS arm64, Linux `7.0.14-linuxkit`, the VM-provided
Ubuntu `Ubuntu-7.0.0-33.33` source and Docker patches, GCC 15.2.0, binutils
2.45.1 and pahole 1.30. A release string alone is not compatibility evidence.
The loader also compares the full runtime configuration, headers archive,
source metadata, patch files and running-kernel BTF with the build inputs.
An update that changes any of these requires a fresh build and qualification.
Other architectures, backends and restrictive ECI configurations are not
qualified by this recipe.

The qualified configuration is Docker Desktop 4.101.0 (247714), Engine
29.10.1, macOS arm64, with 8 VM CPUs and 8 GiB configured memory. The running
virtualization process and Rosetta indicate Apple Virtualization framework;
the backend selector and administrative ECI settings were not independently
read. The helper ran in the initial user namespace with `CAP_SYS_MODULE`,
Seccomp mode 0 and `kernel.modules_disabled=0`. No host policy was changed.

On this configuration, Tentacle 20.2.4 essential/client role images and
`extension-blockio-v1` passed `TestBlockIOMainDeviceRecovery` in bridge mode
with delay required: baseline/delayed/restored I/O, payload readback, EIO and
OSD recovery, busy-consumer retention and final release. Input mismatch and
denied loading were also exercised. After device cleanup, restarting the VM
removed `dm_delay` and restored the original module list and taint value.
The build used about 6.2 GiB of source/build storage and took about 12 minutes
with a 6-CPU, 6-GiB builder. These observations do not qualify other Desktop
builds, Ceph releases, network modes or security configurations.

## Prepare matching artifacts

Run from the repository root. The selected Docker context must be the intended
local Desktop engine. Use the same selection throughout; an explicit
`--context` on every Docker command is useful when working with several
engines. The helper reference is caller-selected; the commands below use
Alpine for the checked toolchain. The builder needs network access for Alpine
packages and the official source repository. Export and load helpers have
no network access. Source and build files stay on a case-sensitive Docker
volume, not a macOS shared directory.

```sh
helper=alpine:3.24.2
docker pull "$helper"
dm_volume=$(docker volume create --label org.ceph-testcontainers.desktop-dm-delay=true)
dm_build=ctg-dm-delay-build-$$
docker create --name "$dm_build" --label org.ceph-testcontainers.desktop-dm-delay=true \
  --memory=6g --cpus=6 --mount "type=volume,src=$dm_volume,dst=/work" \
  --entrypoint sh "$helper" -c 'timeout 1800 sh /work/scripts/dm_delay_build.sh'
docker cp scripts/desktop "$dm_build:/work/scripts"
docker run --rm --privileged --pid=host --network=none \
  --mount "type=volume,src=$dm_volume,dst=/work" --entrypoint sh "$helper" \
  /work/scripts/dm_delay_inputs.sh export
docker start --attach "$dm_build"
docker inspect --format '{{.State.ExitCode}}' "$dm_build"
```

Require exit code zero. The script refuses a different toolchain/source,
configuration drift, missing or changed source headers, and mismatched
kernel-symbol CRCs imported by the VM's shipped `grpcfuse` module. That
cross-check covers those imports; it is not an independent comparison of
every running-kernel export. The kernel loader still checks the actual
module. The full core build generates `Module.symvers`; `modules_prepare`
alone cannot do that with `CONFIG_MODVERSIONS` enabled. See the
[kernel external-module build documentation](https://docs.kernel.org/kbuild/modules.html).

The final module is built in external-module mode and must contain
`.BTF.base`. The rebuilt kernel's BTF need not be identical to the VM's;
do not substitute the raw in-tree split-BTF artifact. No symbol-version,
signature or BTF check is bypassed. The module has no separate module
dependencies. No Ceph kernel-client modules are built or loaded.

Build success proves preparation only. It does not establish successful
module residency or the blockio client's response to injected delay.

## Load explicitly and verify the fixture

Confirm that no unrelated workload is using the engine. Keep the volume until
the entire sequence, including the restart check, is finished.

```sh
docker run --rm --privileged --pid=host --network=none \
  --mount "type=volume,src=$dm_volume,dst=/work" --entrypoint sh "$helper" \
  -c 'timeout 60 sh /work/scripts/dm_delay_load.sh --confirm-engine-kernel'
```

The loader refuses a changed input fingerprint or corrupted module before
calling `insmod`. If `dm_delay` was already resident, it reports that fact
and claims no ownership. Otherwise it writes the current boot ID and an
absent baseline to `load-state` before attempting the syscall, then records
whether the module is resident. A denied syscall leaves its error visible.
If the helper loses its reply, inspect the record and `/sys/module/dm_delay`
before deciding what happened; absence of a success message is not proof
that no module was loaded. A resident module is cleared by a VM restart,
not by deleting the build container or volume.

Prepare the batch's role images as described in
[Testing](../contributing/testing.md#reproducing-cis-role-images), selecting
`--roles essential,client` and release `20.2.4`. Export the resulting
`CEPH_TEST_ESSENTIAL_IMAGE` and `CEPH_TEST_CLIENT_IMAGE`.

First use `python3 scripts/desktop/desktop_setup.py plan` to confirm that
Testcontainers resolves the same engine as these Docker commands. Its
`tc.host` property takes priority over both `DOCKER_HOST` and the current
Docker context; preparing one engine and testing another proves nothing
about this setup. See [engine selection](desktop-setup.md#find-the-engine-your-tests-use).

Run the existing public fixture scenario with delay required:

```sh
CEPH_TEST_BLOCKIO_REQUIRE_DELAY=1 \
  python3 .github/scripts/tag_scenarios.py optional --batch block_io \
  --directory artifacts/desktop-blockio
```

Require actual baseline/delayed/restored I/O, unchanged payload readback,
recovery and release. A successful module insertion, accepted dm table or
environment-unavailable result is not functional qualification. The scenario
also exercises EIO; `Restore` does not resurrect a daemon that exited.
The [blockio guide](../../fault/blockio/README.md) describes the public
operation, retained cleanup ownership and explicit daemon recovery.

## Failure, restart and cleanup

On build failure, no module has been loaded. Inspect the build container's
logs, then remove only that container and its volume. On input mismatch or
denied loading, inspect `load-state` when present and compare the module
list with the baseline; do not infer a clean state from a nonzero exit alone.
A timed-out or interrupted load may have made the module resident.

After a fixture failure, preserve a retained blockio keeper while its device
has consumers. Use the fixture's retryable cleanup after terminating its
cluster, and verify the owned dm mapping and loop device are gone before
removing the keeper. Do not remove unrelated mappings, loops or containers.

Once all owned devices and test containers are gone, restart the disposable
Desktop VM through Docker Desktop. Read the boot ID and module list again:
the boot must change and a module introduced by this setup must be absent.
An already-resident module was not this setup's to remove. The build volume
survives a restart. Its artifacts may be loaded again only if the fingerprint
still matches; `load-state` from an earlier boot is historical, not current
module ownership. Loading and fixture qualification must be repeated after
restart; changed inputs require a new empty build volume and a fresh build.

Finally remove the exact resources created above:

```sh
docker rm "$dm_build"
docker volume rm "$dm_volume"
```

If a helper is still running, stop that owned helper first and inspect its
outcome. Do not force-remove a fixture keeper to make volume cleanup pass.
Keep relevant results with the implementation's issue or pull request, then
remove local logs and artifacts.
