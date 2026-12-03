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


@contextmanager
def reservation(docker, image):
    # A canonical engine-wide container name serializes even different state
    # volumes and module sets. A crash leaves the lock visible for reconciliation.
    identity = run(docker + ["create", "--pull=never", "--name", LOCK, "--label", LABEL + "=lock",
                             "--network=none", "--entrypoint", "true", image]).stdout.strip()
    try:
        yield
    finally:
        run(docker + ["rm", identity])


def invoke(docker, image, command, confirmed=False):
    args = docker + ["run", "--pull=never", "--rm", "--read-only", "--network=none", "--privileged", "--pid=host",
                     "--tmpfs", "/tmp", "--label", LABEL + "=helper"]
    if command in ("load", "status", "verify-restart", "retire"):
        args += ["--mount", "type=volume,src=" + STATE + ",dst=/state"]
    args += [image, command]
    if confirmed:
        args += ["--confirm-engine-kernel"]
    return json.loads(run(args).stdout)


def prepare(docker, args, report):
    source = args.images_source.resolve()
    driver = source / "image/desktop/build.py"
    if not driver.is_file():
        raise ValueError("images source must provide image/desktop/build.py")
    suffix = uuid.uuid4().hex
    volume = "ctg-desktop-module-build-" + suffix
    container = "ctg-desktop-module-export-" + suffix
    run(docker + ["volume", "create", "--label", LABEL + "=build", volume])
    created = False
    try:
        run(docker + ["create", "--pull=never", "--name", container, "--label", LABEL + "=export", "--privileged", "--pid=host",
                      "--network=none", "--mount", "type=volume,src=" + volume + ",dst=/work",
                      "--entrypoint", "sh", args.helper_image, "/work/scripts/dm_delay_inputs.sh", "export"])
        created = True
        run(docker + ["cp", str(Path(__file__).parent), container + ":/work/scripts"])
        run(docker + ["start", "--attach", container], capture=False)
        status = run(docker + ["inspect", "--format", "{{.State.ExitCode}}", container]).stdout.strip()
        if status != "0":
            raise ValueError("VM input export failed")
        with tempfile.TemporaryDirectory(prefix="ctg-module-inputs-") as directory:
            inputs = Path(directory)
            run(docker + ["cp", container + ":/work/inputs/.", directory])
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
        if created:
            # Export helper has no kernel-loading operation. Its lifetime can
            # safely be bounded and removed even after a failed export.
            run(docker + ["rm", "-f", container])
        run(docker + ["volume", "rm", volume])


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
                with reservation(docker, args.image):
                    report["module_inputs"] = invoke(docker, args.image, "check")
            else:
                report["module_inputs"] = "unverified: supply --image after explicit preparation"
            print(json.dumps(report, sort_keys=True, indent=2))
            return 0 if args.image and all(report["module_inputs"]["loading_prerequisites"].values()) else 1
        if args.command in ("prepare", "load", "retire") and not args.confirm_engine_kernel:
            raise ValueError("confirm an exclusively reserved restartable engine with --confirm-engine-kernel")
        if args.command == "prepare":
            if not args.images_source or not args.repository:
                parser.error("prepare requires --images-source and --repository")
            with reservation(docker, args.helper_image):
                prepare(docker, args, report)
        else:
            if not args.image:
                parser.error("this command requires --image")
            with reservation(docker, args.image):
                if args.command == "load":
                    run(docker + ["volume", "create", "--label", LABEL + "=state", STATE])
                else:
                    # Never create an empty state volume for a status request.
                    run(docker + ["volume", "inspect", STATE])
                print(json.dumps(invoke(docker, args.image, args.command, args.confirm_engine_kernel), sort_keys=True, indent=2))
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print("Desktop module setup failed: " + str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
