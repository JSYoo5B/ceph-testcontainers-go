#!/usr/bin/env python3
"""Explicit fixed-environment Desktop module preflight, preparation and loading."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import uuid

import desktop_setup

PILOT = {"desktop": "Docker Desktop 4.101.0 (247714)", "engine": "29.10.1",
         "kernel": "7.0.14-linuxkit", "vmm": "apple-virtualization-framework"}
LOCK = "ctg-desktop-modules-lock"
STATE = "ctg-desktop-modules-state-v1"
LABEL = "org.ceph-testcontainers.desktop-modules"


def run(command, capture=True, timeout=120):
    try:
        return subprocess.run(command, check=True, capture_output=capture, text=True, timeout=timeout)
    except subprocess.CalledProcessError as error:
        raise ValueError((error.stderr or error.stdout or "Docker command failed").strip()) from None


def pilot(system, vmm):
    selection, client, engine = desktop_setup.inspect_engine(system)
    checks = {"local_macos_arm64": client["os"] == "darwin" and client["architecture"] in ("arm64", "aarch64")
              and engine["backend"] == "desktop-macos",
              "desktop": engine["desktop_version"] == PILOT["desktop"],
              "engine": engine["server_version"] == PILOT["engine"],
              "kernel": engine["kernel"] == PILOT["kernel"],
              "architecture": engine["architecture"] in ("arm64", "aarch64"),
              "vmm_operator_confirmed": vmm == PILOT["vmm"]}
    report = {"pilot": PILOT, "engine": engine, "checks": checks,
              "vmm_evidence": "operator-confirmed selection" if checks["vmm_operator_confirmed"] else "unverified",
              "preparation": "prepare matching images, then explicitly load on an exclusively reserved restartable VM",
              "functional_support": "module admission does not qualify krbd or CephFS"}
    # Pin subsequent helpers/builds to the observed endpoint, even if the
    # active Docker context changes while preparation is running.
    command = ["docker", "--host", selection["endpoint"]] if selection["endpoint"] else selection["command"]
    return command, report


class HelperReservation:
    """Keep the engine reserved until every owned daemon helper has exited."""

    def __init__(self, docker, identity):
        self.docker, self.identity = docker, identity
        self.helpers = {}
        self.build_volumes = set()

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

    def finish_helper(self, name):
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
        if state is not None:
            if state["Running"]:
                raise ValueError("helper is still running: " + identity)
            run(self.docker + ["rm", identity], timeout=15)
        del self.helpers[name]
        return state

    def release(self):
        unresolved = []
        for name in list(self.helpers):
            try:
                self.finish_helper(name)
            except (ValueError, OSError, subprocess.SubprocessError):
                unresolved.append(name + "=" + str(self.helpers[name]))
        if unresolved:
            raise ValueError("helper exit unconfirmed; retained reservation " + LOCK + " (" + self.identity +
                             ") and helpers " + ", ".join(unresolved) + "; build volumes " +
                             ", ".join(sorted(self.build_volumes)) + "; preserve the journal and reconcile these resources")
        for volume in list(self.build_volumes):
            run(self.docker + ["volume", "rm", volume])
            self.build_volumes.remove(volume)
        run(self.docker + ["rm", self.identity])


@contextmanager
def reservation(docker, image):
    # A canonical engine-wide container name serializes even different state
    # volumes and module sets. A crash leaves the lock visible for reconciliation.
    identity = run(docker + ["create", "--pull=never", "--name", LOCK, "--label", LABEL + "=lock",
                             "--network=none", "--entrypoint", "true", image]).stdout.strip()
    owner = HelperReservation(docker, identity)
    try:
        yield owner
    finally:
        owner.release()


def invoke(docker, image, command, owner, confirmed=False):
    args = ["--pull=never", "--read-only", "--network=none", "--privileged", "--pid=host",
                     "--tmpfs", "/tmp", "--label", LABEL + "=helper"]
    if command in ("load", "status", "verify-restart", "retire"):
        args += ["--mount", "type=volume,src=" + STATE + ",dst=/state"]
    args += [image, command]
    if confirmed:
        args += ["--confirm-engine-kernel"]
    name, identity = owner.create_helper(args)
    reply = run(docker + ["start", "--attach", identity])
    state = owner.finish_helper(name)
    if state is None or state.get("ExitCode") != 0:
        raise ValueError((reply.stderr or reply.stdout or "helper did not report successful exit").strip())
    return json.loads(reply.stdout)


def prepare(docker, args, report, owner):
    source = args.images_source.resolve()
    driver = source / "image/desktop/build.py"
    if not driver.is_file():
        raise ValueError("images source must provide image/desktop/build.py")
    suffix = uuid.uuid4().hex
    volume = "ctg-desktop-module-build-" + suffix
    container = "ctg-desktop-module-export-" + suffix
    run(docker + ["volume", "create", "--label", LABEL + "=build", volume])
    owner.build_volumes.add(volume)
    try:
        _, identity = owner.create_helper(["--pull=never", "--label", LABEL + "=export", "--privileged", "--pid=host",
                      "--network=none", "--mount", "type=volume,src=" + volume + ",dst=/work",
                      "--entrypoint", "sh", args.helper_image, "/work/scripts/dm_delay_inputs.sh", "export"], name=container)
        run(docker + ["cp", str(Path(__file__).parent), identity + ":/work/scripts"])
        run(docker + ["start", "--attach", identity], capture=False)
        status = run(docker + ["inspect", "--format", "{{.State.ExitCode}}", identity]).stdout.strip()
        if status != "0":
            raise ValueError("VM input export failed")
        with tempfile.TemporaryDirectory(prefix="ctg-module-inputs-") as directory:
            inputs = Path(directory)
            run(docker + ["cp", identity + ":/work/inputs/.", directory])
            lines = (inputs / "fingerprint").read_text().splitlines()
            fingerprint = {"architecture": lines[0], "release": lines[1], "version": lines[2],
                           "config": lines[3], "runtime_btf": lines[4],
                           "inputs": {line.split()[1]: line.split()[0] for line in lines[5:]}}
            (inputs / "fingerprint.json").write_text(json.dumps(fingerprint, sort_keys=True))
            (inputs / "pilot.json").write_text(json.dumps(report, sort_keys=True))
            # Give the image builder the exact same endpoint selection. Do not
            # let an unrelated ambient Docker context choose a different engine.
            environment = dict(os.environ)
            if "--host" in docker:
                environment["DOCKER_HOST"] = docker[docker.index("--host") + 1]
                environment.pop("DOCKER_CONTEXT", None)
            process = subprocess.Popen([sys.executable, str(driver), "build", "--inputs", directory,
                                        "--repository", args.repository], env=environment, start_new_session=True)
            try:
                status = process.wait(timeout=3600)
                if status:
                    raise ValueError("module image build failed")
            except BaseException:
                # Cancel the builder and Docker CLI together before releasing
                # the engine reservation. Killing only the Python parent can
                # leave a native build running after its lock is removed.
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                raise
    finally:
        if container in owner.helpers:
            owner.finish_helper(container)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("preflight", "prepare", "load", "status", "verify-restart", "retire"))
    parser.add_argument("--vmm", choices=(PILOT["vmm"], "docker-vmm", "other"),
                        help="actual selection checked in Desktop Settings; required for pilot admission")
    parser.add_argument("--image", help="caller-selected prepared module image; never selected or pulled implicitly")
    parser.add_argument("--confirm-engine-kernel", action="store_true",
                        help="confirm exclusive use of a disposable, restartable VM and engine-wide loading")
    parser.add_argument("--images-source", type=Path)
    parser.add_argument("--repository", help="local repository for the three built module images")
    parser.add_argument("--helper-image", default="alpine:3.24.2")
    args = parser.parse_args()
    try:
        docker, report = pilot(desktop_setup.System(), args.vmm)
        cleanup = args.command in ("status", "verify-restart", "retire")
        # Preserve the ability to inspect/retire old state after an update.
        admitted = all(report["checks"].values()) if not cleanup else report["checks"]["local_macos_arm64"]
        if not admitted:
            print(json.dumps(report, sort_keys=True, indent=2))
            return 2
        if args.command == "preflight":
            if args.image:
                with reservation(docker, args.image) as owner:
                    report["module_inputs"] = invoke(docker, args.image, "check", owner)
            else:
                report["module_inputs"] = "unverified: supply --image after explicit preparation"
            print(json.dumps(report, sort_keys=True, indent=2))
            return 0 if args.image and all(report["module_inputs"]["loading_prerequisites"].values()) else 1
        if args.command in ("prepare", "load", "retire") and not args.confirm_engine_kernel:
            raise ValueError("confirm an exclusively reserved restartable engine with --confirm-engine-kernel")
        if args.command == "prepare":
            if not args.images_source or not args.repository:
                parser.error("prepare requires --images-source and --repository")
            with reservation(docker, args.helper_image) as owner:
                prepare(docker, args, report, owner)
        else:
            if not args.image:
                parser.error("this command requires --image")
            with reservation(docker, args.image) as owner:
                if args.command == "load":
                    run(docker + ["volume", "create", "--label", LABEL + "=state", STATE])
                else:
                    # Never create an empty state volume for a status request.
                    run(docker + ["volume", "inspect", STATE])
                result = invoke(docker, args.image, args.command, owner, args.confirm_engine_kernel)
            print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print("Desktop module setup failed: " + str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
