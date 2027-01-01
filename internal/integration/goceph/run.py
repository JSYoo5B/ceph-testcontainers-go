#!/usr/bin/env python3
"""Run the go-ceph client and test-runner images entirely on Linux.

make goceph-images builds both images from this checkout for one Ceph release.
The harness neither builds images nor pulls missing client/runner images.
"""

import argparse
import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / ".github/scripts"))
import tests  # noqa: E402  the supported releases and their role images


IMAGE = "ceph-testcontainers-goceph:%s-%s"  # release and target, as in the Makefile
GO_CEPH = "github.com/ceph/go-ceph"


# Keep quotes on tokens so a quoted parenthesis cannot close a directive block.
# The receipt reader accepts plain double-quoted fields. Escaped fields need
# Go string decoding and are explicitly refused before reporting a release.
MOD_TOKEN = re.compile(r"""[ \t\r]+|//.*|"[^"\\]*"|[()[\]{},]|(?:(?!//|/\*)[^\s()[\]{},"'`\\])+""")


def module_tokens(line, go_mod, number):
    tokens = []
    pos = 0
    while pos < len(line):
        match = MOD_TOKEN.match(line, pos)
        if not match:
            raise RuntimeError(f"{go_mod}:{number}: unsupported go.mod token or quoted escape")
        token = match[0]
        if token.startswith("//"):
            break
        if not token.isspace():
            tokens.append(token)
        pos = match.end()
    return tokens


def pinned_go_ceph(go_mod):
    """Read the released go-ceph requirement from the probe module."""
    versions = []
    block = None
    for number, line in enumerate(go_mod.read_text().split("\n"), 1):
        tokens = module_tokens(line, go_mod, number)
        if not tokens:
            continue
        if tokens == [")"]:
            block = None
            continue
        if block is None:
            directive, *tokens = tokens
            if tokens == ["("]:
                block = directive
                continue
        else:
            directive = block
        tokens = [token.strip('"') for token in tokens]
        if not tokens or tokens[0] != GO_CEPH:
            continue
        if directive == "replace":
            raise RuntimeError(str(go_mod) + " replaces go-ceph; a replaced module has no comparable version")
        if directive == "require":
            if len(tokens) != 2 or not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tokens[1]):
                raise RuntimeError(str(go_mod) + " must require a released go-ceph version")
            versions.append(tokens[1])
    if len(versions) != 1:
        raise RuntimeError(str(go_mod) + " must require go-ceph exactly once with a released version")
    return versions[0]


def parse_arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker", default="docker")
    parser.add_argument("--release", default=tests.RELEASES[0],
                        help="Ceph release of the clusters and of the two images (default: %(default)s)")
    parser.add_argument("--client-image", default=os.environ.get("CEPH_TEST_GOCEPH_CLIENT_IMAGE"),
                        help="Existing Linux image containing /usr/local/bin/go-ceph-probe"
                             " (default: the one that make goceph-images builds for the release)")
    parser.add_argument("--runner-image", default=os.environ.get("CEPH_TEST_GOCEPH_RUNNER_IMAGE"),
                        help="Existing Linux image containing this checkout's integration test binary (default: likewise)")
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--test-run", default="^TestGoCephLinux$")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.release):
        parser.error("--release must be a Ceph release such as " + tests.RELEASES[0])
    for target in ("client", "runner"):
        option = target + "_image"
        if not (getattr(args, option) or "").strip():
            setattr(args, option, IMAGE % (args.release, target))
    return args


def cluster_images(release, environment):
    """The image variables of the clusters: the role images of the release, each
    unless the caller names another one. CEPH_TEST_IMAGE alone selects an
    aggregate image for every role, as roleLayout in internal/integration/harness
    does. Without an essential image that harness would use its own default release."""
    roles = tests.image_environment(release)
    chosen = {name: environment[name] for name in ("SCENARIO_IMAGE_LAYOUT", "CEPH_TEST_IMAGE", *roles) if environment.get(name)}
    layout = "CEPH_TEST_ESSENTIAL_IMAGE" in chosen or chosen.get("SCENARIO_IMAGE_LAYOUT") == "roles"
    if "CEPH_TEST_IMAGE" in chosen and not layout:
        return chosen
    return {**roles, **chosen}


def execution_evidence(text, selection):
    """Require the selected scenario and every started mode to finish."""
    top = "TestGoCephLinux"
    started = re.findall(r"^=== RUN\s+(TestGoCephLinux(?:/[^\s]+)?)\s*$", text, re.M)
    results = re.findall(r"^\s*--- (PASS|FAIL|SKIP): (TestGoCephLinux(?:/[^\s]+)?) \([^\n]*\)$", text, re.M)
    modes = [name for name in started if name != top]
    status = "no_execution" if top not in started else "incomplete"
    passed = {name for outcome, name in results if outcome == "PASS"}
    failed = any(outcome == "FAIL" for outcome, _ in results)
    expected = {top + "/bridge", top + "/host"}
    complete = (started.count(top) == 1 and modes and len(started) == len(set(started))
                and set(modes) <= expected and set(started) == passed
                and len(results) == len(started) and re.search(r"^PASS$", text, re.M))
    if selection == "^TestGoCephLinux$":
        complete = complete and set(modes) == expected
    if failed:
        status = "native_failure"
    elif complete:
        status = "completed"
    return {"status": status, "started_tests": started,
            "completed_modes": sorted(name.split("/")[1] for name in passed if "/" in name),
            "selection": selection}


def main(argv=None):
    args = parse_arguments(argv)
    fixture = Path(__file__).resolve().parent
    go_ceph = pinned_go_ceph(fixture / "probe" / "go.mod")
    root = fixture.parents[2]
    output = args.output_dir or root / "artifacts" / (
        "go-ceph-linux-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "-" + uuid.uuid4().hex[:8])
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    session = uuid.uuid4().hex
    summary = {"started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
               "source_image": None, "source_images": None, "session_id": session,
               "client_image_reference": args.client_image, "runner_image_reference": args.runner_image,
               "release": args.release, "expected_go_ceph": go_ceph, "commands": [], "passed": False}

    def capture(arguments):
        return subprocess.check_output([args.docker, *arguments], text=True).strip()

    def run(arguments, logfile):
        command = [args.docker, *arguments]
        started = time.monotonic()
        with (output / logfile).open("w") as log:
            process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       text=True, bufsize=1)
            for line in process.stdout:
                log.write(line)
                log.flush()
                print(line, end="", flush=True)
            code = process.wait()
        summary["commands"].append({"argv": command, "exit_code": code,
                                    "seconds": round(time.monotonic() - started, 3), "log": logfile})
        if code:
            raise subprocess.CalledProcessError(code, command)

    try:
        info = json.loads(capture(["info", "--format", "{{json .}}"] ))
        if info.get("OSType") != "linux":
            raise RuntimeError("this fixture requires a Docker Linux engine")
        summary["docker"] = {key: info.get(key) for key in
                             ("ServerVersion", "OSType", "Architecture", "NCPU", "MemTotal")}
        images = {}
        for target, image in (("client", args.client_image), ("runner", args.runner_image)):
            try:
                inspected = json.loads(capture(["image", "inspect", "--", image]))[0]
            except subprocess.CalledProcessError as error:
                raise RuntimeError(target + " image " + image + " is unavailable locally; run make goceph-images RELEASE=" +
                                   args.release + " first") from error
            if inspected.get("Os") != "linux" or not re.fullmatch(r"sha256:[a-f0-9]{64}", inspected.get("Id", "")):
                raise RuntimeError(target + " image must be an existing Linux image with an immutable image ID")
            summary[target + "_image"] = inspected
            images[target] = inspected["Id"]
        env = {"TESTCONTAINERS_SESSION_ID": session,
               "DOCKER_HOST": "unix:///var/run/docker.sock",
               "TESTCONTAINERS_HOST_OVERRIDE": "127.0.0.1",
               "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE": "/var/run/docker.sock",
               "CEPH_TEST_GOCEPH_CLIENT_IMAGE": images["client"], "CEPH_TEST_GOCEPH_VERSION": go_ceph}
        env.update(cluster_images(args.release, os.environ))
        cidfile = output / "runner.cid"
        arguments = ["run", "--pull=never", "--rm", "--network=host", "--cidfile", str(cidfile),
                     "--mount", "type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock"]
        for name, value in env.items():
            arguments.extend(["-e", name + "=" + value])
        run([*arguments, images["runner"], "-test.v", "-test.failfast", "-test.timeout=40m", "-test.run=" + args.test_run],
            "integration.log")
        summary["execution"] = execution_evidence((output / "integration.log").read_text(), args.test_run)
        if summary["execution"]["status"] != "completed":
            raise RuntimeError("go-ceph scenario " + summary["execution"]["status"])
        summary["passed"] = True
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        summary["error"] = str(error)
        print(str(error), file=sys.stderr)
    finally:
        # Inspect only containers created by this run; never prune other work.
        logpath = output / "integration.log"
        summary.setdefault("execution", execution_evidence(
            logpath.read_text() if logpath.exists() else "", args.test_run))
        clients = re.findall(r"GOCEPH_CLIENT id=([a-f0-9]{64}) essential=(\S+) client=(\S+) cephfs=(\S+)$",
                             logpath.read_text() if logpath.exists() else "", re.M)
        ids = {client[0] for client in clients}
        sources = {client[1:] for client in clients}
        if len(sources) == 1:
            essential, client, cephfs = sources.pop()
            summary["source_image"] = essential
            summary["source_images"] = {"essential": essential, "client": client, "cephfs": cephfs}
        elif summary["passed"]:
            summary["passed"] = False
            summary["error"] = "missing or inconsistent go-ceph client evidence"
        cidfile = output / "runner.cid"
        if cidfile.exists():
            ids.add(cidfile.read_text().strip())
        summary["owned_container_ids"] = sorted(ids)
        try:
            # Ryuk exits after its reconnect grace period. Allow that normal
            # shutdown to finish before interpreting containers as leaks.
            deadline = time.monotonic() + 30
            while True:
                remaining = set(capture(["ps", "-aq", "--no-trunc", "--filter",
                                         "label=org.testcontainers.sessionId=" + session]).splitlines())
                remaining.update(ids.intersection(capture(["ps", "-aq", "--no-trunc"]).splitlines()))
                if not remaining or time.monotonic() >= deadline:
                    break
                time.sleep(1)
            summary["remaining_owned_container_ids"] = sorted(remaining)
            if summary["remaining_owned_container_ids"]:
                summary["passed"] = False
        except (OSError, subprocess.CalledProcessError) as error:
            summary["cleanup_inspection_error"] = str(error)
            summary["passed"] = False
        summary["finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print("Linux go-ceph result: " + ("PASS" if summary["passed"] else "FAIL") + "; " + str(output), flush=True)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
