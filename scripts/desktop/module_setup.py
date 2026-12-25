#!/usr/bin/env python3
"""Explicit loading and observation of operator-supplied kernel modules.

The operator builds the modules and keeps the files. This tool sends them to
the selected engine and runs the insmoder helper image there, which inserts
them in the given order and journals the outcome (contract: the insmoder
helper in ceph-testcontainers-images docs/EXTENSIONS.md). It never builds,
downloads or unloads a module, and it never restarts the engine.
"""

import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import uuid

import desktop_setup

LOCK = "ctg-desktop-modules-lock"
STATE = "ctg-desktop-insmoder-state-v1"
LABEL = "org.ceph-testcontainers.desktop-modules"
CONTRACT = 1
NAME = re.compile(r"[A-Za-z0-9_]{1,56}")
# Helper exit statuses of insmoder contract 1, passed through unchanged:
# 0 done, 2 refused before any insertion, 3 an insertion failed or a restart
# is not verified, 4 an insertion outcome is uncertain.
HELPER_EXITS = (0, 2, 3, 4)
SETUP_ERROR = 1
UNCERTAIN = 4
# Bounds of one helper run: the helper bounds each insertion itself.
LOAD_TIMEOUT = 2400
HELPER_TIMEOUT = 300


def run(command, capture=True, timeout=120):
    try:
        return subprocess.run(command, check=True, capture_output=capture, text=True, timeout=timeout)
    except subprocess.CalledProcessError as error:
        raise ValueError((error.stderr or error.stdout or "Docker command failed").strip()) from None


def select(system):
    """Pin every later command to the engine selected by the Desktop setup script."""
    selection, client, engine = desktop_setup.inspect_engine(system)
    if not engine["reachable"]:
        raise ValueError("the selected Docker engine is unreachable")
    # Keep the observed endpoint even if the active context changes later.
    command = ["docker", "--host", selection["endpoint"]] if selection["endpoint"] else selection["command"]
    report = {"engine": {key: engine[key] for key in ("backend", "selected_by", "context", "locality",
                                                      "desktop_version", "server_version", "kernel",
                                                      "architecture")},
              "client": {"os": client["os"], "architecture": client["architecture"]}}
    return command, report


def module_plan(specs, provenance=None):
    """The insmoder plan for NAME=PATH arguments in insertion order, and the files."""
    modules, files, names = [], {}, set()
    for spec in specs:
        name, separator, path = spec.partition("=")
        if not separator or not NAME.fullmatch(name) or name in names:
            raise ValueError("--module takes NAME=PATH with a unique module name: " + spec)
        path = Path(path).expanduser()
        if not path.is_file() or path.suffix != ".ko":
            raise ValueError("module file must be an existing .ko file: " + str(path))
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        names.add(name)
        files[name + ".ko"] = path
        modules.append({"name": name, "file": name + ".ko", "sha256": digest.hexdigest()})
    if not modules:
        raise ValueError("give each module with --module NAME=PATH, in insertion order")
    plan = {"contract": CONTRACT, "modules": modules}
    if provenance is not None:
        plan["provenance"] = provenance
    return plan, files


def obtain(docker, image):
    """Obtain the caller's image on the selected engine; the reference passes through unchanged."""
    try:
        run(docker + ["image", "inspect", image], timeout=30)
    except ValueError:
        run(docker + ["pull", image], capture=False, timeout=900)


class HelperReservation:
    """Keep the engine reserved until every owned daemon helper has exited."""

    def __init__(self, docker, identity):
        self.docker, self.identity = docker, identity
        self.helpers = {}
        self.volumes = set()

    def create_helper(self, args, name=None):
        name = name or "ctg-desktop-module-helper-" + uuid.uuid4().hex
        # A lost create reply is uncertain too: preserve its prospective name
        # and reservation rather than assume no container will appear.
        self.helpers[name] = None
        identity = run(self.docker + ["create", "--name", name, "--label", LABEL + ".reservation=" + self.identity] + args).stdout.strip()
        if not identity:
            raise ValueError("helper create returned no identity: " + name)
        self.helpers[name] = identity
        return name, identity

    def helper_state(self, identity):
        try:
            state = json.loads(run(self.docker + ["inspect", "--format", "{{json .State}}", identity], timeout=15).stdout)
            if not isinstance(state.get("Running"), bool):
                raise ValueError("helper state has no running observation")
            return state
        except (ValueError, OSError, subprocess.SubprocessError):
            # Distinguish a removed helper from an unreachable daemon. Only a
            # successful exact-ID listing can establish absence after inspect.
            remaining = run(self.docker + ["container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "id=" + identity], timeout=15).stdout.strip()
            if remaining:
                raise ValueError("helper state unavailable: " + identity) from None
            return None

    def stopped_state(self, name):
        """Confirm that a helper no longer runs and return its final state (None if it is gone)."""
        identity = self.helpers[name]
        if identity is None:
            raise ValueError("helper creation outcome is uncertain: " + name)
        state = self.helper_state(identity)
        if state is not None and state["Running"]:
            try:
                run(self.docker + ["stop", "--time", "10", identity], timeout=30)
            except (ValueError, OSError, subprocess.SubprocessError):
                pass
            state = self.helper_state(identity)
        if state is not None and state["Running"]:
            raise ValueError("helper is still running: " + identity)
        return state

    def finish_helper(self, name):
        state = self.stopped_state(name)
        if state is not None:
            run(self.docker + ["rm", self.helpers[name]], timeout=15)
        del self.helpers[name]
        return state

    def volume_absent(self, volume):
        """Only a successful listing establishes that a volume does not exist."""
        listed = run(self.docker + ["volume", "ls", "--quiet", "--filter", "name=" + volume], timeout=15).stdout.split()
        return volume not in listed

    def retained(self, what, items):
        return ValueError(what + "; retained reservation " + LOCK + " (" + self.identity + "), helpers " +
                          (", ".join(name + "=" + str(identity) for name, identity in self.helpers.items()) or "none") +
                          " and input volumes " + (", ".join(sorted(self.volumes)) or "none") +
                          " (unresolved: " + ", ".join(items) + "); keep the state volume and reconcile these "
                          "resources before removing the reservation")

    def release(self):
        unresolved = []
        for name in list(self.helpers):
            try:
                self.finish_helper(name)
            except (ValueError, OSError, subprocess.SubprocessError):
                unresolved.append(name + "=" + str(self.helpers[name]))
        if unresolved:
            raise self.retained("helper exit unconfirmed", unresolved)
        for volume in sorted(self.volumes):
            try:
                run(self.docker + ["volume", "rm", volume])
            except (ValueError, OSError, subprocess.SubprocessError):
                # A lost create reply may have left no volume; anything else stays owned.
                try:
                    absent = self.volume_absent(volume)
                except (ValueError, OSError, subprocess.SubprocessError):
                    absent = False
                if not absent:
                    unresolved.append(volume)
                    continue
            self.volumes.remove(volume)
        if unresolved:
            raise self.retained("input volume removal unconfirmed", unresolved)
        run(self.docker + ["rm", self.identity])


@contextmanager
def reservation(docker, image):
    # A canonical engine-wide container name serializes every setup on the
    # engine. A crash leaves the lock visible for reconciliation.
    identity = run(docker + ["create", "--pull=never", "--name", LOCK, "--label", LABEL + "=lock",
                             "--network=none", "--entrypoint", "true", image]).stdout.strip()
    owner = HelperReservation(docker, identity)
    try:
        yield owner
    finally:
        owner.release()


def stage(docker, image, owner, plan, files):
    """Copy the plan and files into a new volume on the selected engine.

    The engine may be remote, so a client path is never bind-mounted. A
    stopped staging container mounts the volume writable for docker cp and
    is removed before the helper mounts the same volume read-only."""
    volume = "ctg-desktop-modules-input-" + uuid.uuid4().hex
    # Owned before the create request: a lost reply may still have created it.
    owner.volumes.add(volume)
    run(docker + ["volume", "create", "--label", LABEL + "=input", "--label",
                  LABEL + ".reservation=" + owner.identity, volume])
    name, identity = owner.create_helper(["--pull=never", "--network=none", "--label", LABEL + "=staging",
                                          "--mount", "type=volume,src=" + volume + ",dst=/input",
                                          "--entrypoint", "true", image])
    with tempfile.TemporaryDirectory(prefix="ctg-module-plan-") as directory:
        path = Path(directory) / "modules.json"
        path.write_text(json.dumps(plan, sort_keys=True, indent=2))
        run(docker + ["cp", str(path), identity + ":/input/modules.json"])
    for file, source in files.items():
        run(docker + ["cp", str(source), identity + ":/input/" + file], timeout=300)
    owner.finish_helper(name)
    return volume


class HelperTimeout(Exception):
    """A started helper did not finish in time."""


def attach(docker, identity, timeout):
    """Start a created helper and wait for it; its own exit status is the result."""
    return subprocess.run(docker + ["start", "--attach", identity], capture_output=True, text=True,
                          timeout=timeout, check=False)


def invoke(docker, image, command, owner, input_volume=None, confirmed=False):
    """Run one insmoder command and return its exit status and JSON result."""
    args = ["--pull=never", "--read-only", "--network=none", "--privileged", "--pid=host",
            "--tmpfs", "/tmp", "--label", LABEL + "=helper"]
    if input_volume:
        args += ["--mount", "type=volume,src=" + input_volume + ",dst=/input,readonly"]
    if command != "check":
        args += ["--mount", "type=volume,src=" + STATE + ",dst=/state"]
    args += [image, command]
    if confirmed:
        args += ["--confirm-engine-kernel"]
    name, identity = owner.create_helper(args)
    try:
        reply = attach(docker, identity, LOAD_TIMEOUT if command == "load" else HELPER_TIMEOUT)
    except subprocess.TimeoutExpired:
        # The helper started and may still run; release() stops it and confirms its exit.
        raise HelperTimeout(name) from None
    # Read the exited helper's status without removing it: release() removes it,
    # so a failed removal cannot discard a result that is already known.
    state = owner.stopped_state(name)
    if state is None or state.get("ExitCode") not in HELPER_EXITS:
        raise ValueError("helper did not report a contract exit: " + (reply.stderr or reply.stdout).strip())
    try:
        result = json.loads(reply.stdout)
    except ValueError:
        raise ValueError("helper printed no result: " + (reply.stderr or reply.stdout).strip()) from None
    return state["ExitCode"], result


def explain(code, result):
    """One line for the operator, next to the JSON result."""
    lines = ["helper exit " + str(code) + ": " + str(result.get("result")) +
             (" (" + result["kind"] + ": " + str(result.get("reason")) + ")" if result.get("kind") else "")]
    report = result.get("report") or {}
    # After a verified restart the journal still lists this setup's additions,
    # but the current boot no longer holds them.
    resident_now = report.get("resident_now") or {}
    added = report.get("added") or []
    resident = [name for name in added if resident_now.get(name, True)]
    if resident:
        lines.append("resident additions of this setup: " + ", ".join(resident) +
                     "; cleaning up helpers or files does not remove them")
    if len(resident) < len(added):
        lines.append("additions of this setup absent in the current boot: " +
                     ", ".join(name for name in added if name not in resident))
    if report.get("unresolved"):
        lines.append("unresolved insertions: " + ", ".join(report["unresolved"]))
    if report.get("restart_required"):
        lines.append("removing them needs an operator-arranged restart of the engine VM (module_unload=" +
                     str(report.get("module_unload")) + "), then verify-restart and retire")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("preflight", "check", "load", "status", "verify-restart", "retire"))
    parser.add_argument("--image", help="insmoder image reference; passed to Docker unchanged")
    parser.add_argument("--module", action="append", default=[], metavar="NAME=PATH",
                        help="an operator-supplied module file; repeat in insertion order, dependencies first")
    parser.add_argument("--provenance", type=Path,
                        help="JSON file with the operator's statement about the modules, recorded unverified")
    parser.add_argument("--confirm-engine-kernel", action="store_true",
                        help="load: confirm VM-wide insertion on a reserved engine whose VM you can restart")
    args = parser.parse_args(argv)
    try:
        docker, report = select(desktop_setup.System())
        if args.command == "preflight":
            print(json.dumps(report, sort_keys=True, indent=2))
            return 0
        if not args.image:
            parser.error(args.command + " requires --image")
        if args.command in ("check", "load"):
            provenance = json.loads(args.provenance.read_text()) if args.provenance else None
            plan, files = module_plan(args.module, provenance)
        elif args.module or args.provenance:
            parser.error(args.command + " takes no module input")
        if args.command == "load" and not args.confirm_engine_kernel:
            raise ValueError("load needs --confirm-engine-kernel: inserted modules stay until the VM restarts")
        obtain(docker, args.image)
        report["image"] = args.image
        outcome = {}
        try:
            with reservation(docker, args.image) as owner:
                volume = None
                if args.command in ("check", "load"):
                    report["input"] = plan
                    volume = stage(docker, args.image, owner, plan, files)
                    if args.command == "load":
                        run(docker + ["volume", "create", "--label", LABEL + "=state", STATE])
                else:
                    # Never create an empty state volume for an observation.
                    run(docker + ["volume", "inspect", STATE])
                try:
                    outcome["code"], outcome["result"] = invoke(
                        docker, args.image, args.command, owner, volume,
                        args.command == "load" and args.confirm_engine_kernel)
                except HelperTimeout as timeout:
                    if args.command != "load":
                        raise ValueError("helper timed out: " + str(timeout)) from None
                    outcome["code"], outcome["result"] = UNCERTAIN, {"result": "uncertain",
                                                                     "reason": "helper timed out; see status"}
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            # A helper result is known kernel state: never lose it to a cleanup failure.
            if "result" not in outcome:
                raise
            report["cleanup"] = {"status": "failed", "error": str(error)}
        code, result = outcome["code"], outcome["result"]
        report["helper"] = result
        print(json.dumps(report, sort_keys=True, indent=2))
        print(explain(code, result), file=sys.stderr)
        if "cleanup" in report:
            print("Desktop module setup cleanup failed: " + report["cleanup"]["error"], file=sys.stderr)
            # Insertion outcomes (3, 4) outrank the cleanup failure in the exit status.
            return code if code in (3, 4) else SETUP_ERROR
        return code
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print("Desktop module setup failed: " + str(error), file=sys.stderr)
        return SETUP_ERROR


if __name__ == "__main__":
    sys.exit(main())
