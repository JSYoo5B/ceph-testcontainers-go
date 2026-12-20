# Desktop module loading contract

How explicit Docker Desktop setup loads kernel modules that an operator
supplies. The producer side, the insmoder helper image, its input, checks,
outcomes and journal, is
[insmoder contract 1](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/EXTENSIONS.md#insmoder-helper-contract-1)
in `ceph-testcontainers-images`. This page is the consumer side: what the
setup tool in `scripts/desktop` owns when it runs that helper. Both sides use
the same terms, and neither repeats the other.

No fixture, `Run` call or test loads a module. Loading is an explicit operator
command, run before the tests that need the module.

## Responsibilities

| Party | Owns |
| --- | --- |
| Operator | Source selection, configuration, toolchain and build of every `.ko`; custody of the files; their compatibility with the VM kernel, reassessed after every Desktop update; the insertion order, dependencies first; the decision to restart the Desktop Linux VM. |
| Setup tool (consumer) | The selected engine, the helper image reference it was given, the transfer of the operator's files, the engine reservation, every container and volume it creates, the state volume, and the report to the operator. |
| insmoder helper (producer) | The input and target checks, insertion in plan order, the journal and each module's outcome. |

The tool never builds, downloads, selects or unloads a module, and never
changes a kernel or security setting. It needs no build receipt, fixed source
revision, artifact catalogue or full source, configuration or BTF provenance.
Provenance that the operator gives is recorded as the operator's statement,
unverified. Kernel acceptance and residency prove neither functional
compatibility nor trusted origin; the feature that needs a module is qualified
separately.

## Target and input

- **Engine.** The tool checks `tc.host` in `~/.testcontainers.properties`,
  then `DOCKER_HOST`, then the current Docker CLI context. That last fallback
  is specific to the Desktop scripts. Testcontainers Go does not read the
  CLI context. The tool pins every later Docker command to the selected
  engine. If that engine is unreachable, the tool stops without trying
  another engine.
- **Helper image.** The operator gives the reference. The tool passes it to
  Docker unchanged and pulls it on the selected engine only when that engine
  does not have it. It never picks an image by itself.
- **Modules.** The operator lists each module as a kernel module name and a
  local file, in insertion order. The list includes dependencies that ELF
  metadata does not show, such as the `krb5enc` crypto template that the
  kernel RBD and CephFS clients load on demand. The tool builds the plan
  (`modules.json`) from that list, with the `sha256` of each file as the
  operator chose it, and adds the optional provenance unchanged.

Example: the kernel RBD client on a Desktop engine.

```json
{
  "contract": 1,
  "modules": [
    {"name": "krb5", "file": "krb5.ko", "sha256": "<64 hex>"},
    {"name": "krb5enc", "file": "krb5enc.ko", "sha256": "<64 hex>"},
    {"name": "libceph", "file": "libceph.ko", "sha256": "<64 hex>"},
    {"name": "rbd", "file": "rbd.ko", "sha256": "<64 hex>"}
  ],
  "provenance": {"note": "operator statement, recorded as given"}
}
```

## Transfer to a possibly remote engine

A path on the client is not a path on the daemon, so the tool never
bind-mounts one. For `check` and `load` it:

1. creates an input volume `ctg-desktop-modules-input-<uuid>` on the selected
   engine, owning it before the create request is sent;
2. creates a stopped staging container that mounts the volume writable;
3. copies `modules.json` and exactly the named files into it with `docker cp`,
   which works through the engine API;
4. removes the staging container;
5. mounts the volume read-only at `/input` in the helper, which recomputes
   every `sha256`.

The input volume is removed after the helper exits.

## Reservation, state and bounded execution

- **Reservation.** Every command first creates the canonical
  `ctg-desktop-modules-lock` container (label
  `org.ceph-testcontainers.desktop-modules=lock`). Its name serializes setups
  on the engine; a second setup fails to create it and changes nothing. Every
  container and volume of a run is labelled with the reservation's identity.
- **State.** The journal lives in the engine's `ctg-desktop-insmoder-state-v1`
  volume, mounted at `/state`. `load` creates it; `status`, `verify-restart`
  and `retire` require it and never create an empty one.
- **Helper.** The helper runs `--privileged --pid=host --network=none
  --read-only --tmpfs /tmp`, as the producer contract requires, with a bounded
  wait per command.
- **Interruption.** On a timeout or interruption the tool stops that exact
  helper and confirms that it no longer runs. If the daemon cannot confirm a
  helper's exit or a removal, or a create reply was lost, the tool keeps the
  reservation, the helper and the input volume and names them, so the operator
  can reconcile them. It never removes another setup's resources and never
  prunes the engine.

## Results

The tool reports the selected engine, the image reference, the plan and the
helper's JSON result, and exits with the helper's status (0, 2, 3 or 4, as the
producer contract defines them); 1 is the tool's own failure. A helper result
is known kernel state: when the helper has reported and a later cleanup step
fails, the result is still reported, with the cleanup failure next to it, and
a `partial` or `uncertain` load keeps its status 3 or 4. The summary names this
setup's resident additions and whether a restart is required, and never
presents helper cleanup as module removal.

## Module lifetime

The contract covers insertion and observation only: no unloading and no live
replacement. On the investigated target, Docker Desktop 4.101.0 (247714) with
Engine 29.10.1 on macOS arm64 (Linux `7.0.14-linuxkit`), the kernel is built
without `CONFIG_MODULE_UNLOAD`, so `rmmod` cannot remove a module. Every
inserted module, including dependencies left by a failed load, stays resident
until the Desktop Linux VM restarts. Other Desktop versions and backends have
not been checked; the helper reports `module_unload` for the running kernel.

Three operations stay distinct:

1. **Fixture and client cleanup**: unmapping RBD devices, unmounting CephFS,
   removing device-mapper tables and stopping fixtures. It removes no module.
2. **Helper cleanup**: the tool removing its helper and staging containers and
   the input volume. It does not undo an insertion, and restarting a helper or
   fixture container does not restart the kernel.
3. **Module removal**: on the investigated target, only a restart of the
   Desktop Linux VM, arranged by the operator because it stops every other
   container of that VM. The tool never restarts the VM.

After the restart, `verify-restart` confirms a new boot without this setup's
additions, and `retire` archives the journal so that a new `load` can start.
A ceph-testcontainers or Ceph image release does not by itself require new
modules or a restart. Replacing a loaded module does: clean up its users, have
the operator restart the VM, verify the restart, then load the replacement and
qualify its use again.
