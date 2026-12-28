#!/usr/bin/env python3
"""Pick integration tests by name, split them over runners, run one share.

File names say what a test needs (internal/testgate):

  *_integration_test.go  starts containers; CI runs it by itself
  *_manual_test.go       needs a prepared host or a long run; only by name

A selection is a list of words. Each is one of

  smoke          one short test per product
  all            every *_integration_test.go test
  rgw, rbd, ...  the tests of internal/integration/<area>; cluster is the rest
  TestRGW*       a test name or a pattern of names, manual tests included

Try it locally:

  tests.py list rgw                          what the words mean
  tests.py list --changed origin/develop     what a pull request runs, and why
  tests.py run TestRGWS3 --release 19.2.8    run like CI, with the role images
"""
import argparse
import collections
import fnmatch
import functools
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION = "internal/integration"

# Supported releases. Pull requests to develop use the first one. Any other
# published patch can be named too; published_releases() asks the registry.
RELEASES = ("20.2.6", "21.2.2", "19.2.8")
ROLES = ("essential", "client", "cephfs", "rbd-aux", "rgw", "mgr-modules")
REGISTRY = "ghcr.io/jsyoo5b/ceph-testcontainers-"
# Releases that need a bug compatibility build (docs/guides/bug-compatibility.md).
BUG_TAGS = {"17.2.2": "ceph_bug_55304", "19.2.6": "ceph_bug_74579,ceph_bug_79803"}

SMOKE = re.compile(r"Test(ClusterLifecycle|RBDLifecycle|CephFSFilesystem|RGWS3|ManagerLifecycle|MultiCluster"
                   r"(RBDBackup|RBDSnapshotMirror|CephFSSnapshotMirrorAndBackup|RGWMultisite))")
# Tests of two clusters run in a pull request that touches replication.
REPLICATION = re.compile(r"mirror|multisite|multicluster")

RUNNER = "ubuntu-24.04"
RUNNERS = 32              # at once; the account has 40, for every repository
SHARE_MINUTES = 25        # test time per runner; two tests run at once
UNKNOWN_SECONDS = 120     # a test that no recorded run has timed
GO_TIMEOUT = "100m"       # below the job timeout of run-tests.yml
NOT_APPLICABLE = "not applicable: "  # the only reason to skip that CI accepts


# --- What exists -----------------------------------------------------------

class Test:
    def __init__(self, name, path):
        self.name, self.path = name, path
        self.package = "./" + str(Path(path).parent)
        self.manual = path.endswith("_manual_test.go")
        self.area = area_of(path)
        # The first word of the file name behind the area: rgw/rgw_sync_x_integration_test.go is "sync".
        self.topic = next(word for word in Path(path).name.split("_") if word != self.area)


@functools.cache
def areas():
    """Directories of internal/integration that hold integration tests."""
    return {path.parent.name for path in (ROOT / INTEGRATION).glob("*/*_integration_test.go")}


def area_of(path):
    """rgw for rgw/..., internal/integration/rgw/... and harness/rgw_..., else cluster."""
    first = path.removeprefix(INTEGRATION + "/").removeprefix("harness/")
    first = re.split("[/_]" if "/harness/" in path else "/", first)[0]
    return first if first in areas() else "cluster"


def find_tests():
    tests = {}
    for path in sorted([*ROOT.rglob("*_integration_test.go"), *ROOT.rglob("*_manual_test.go")]):
        source, path = path.read_text(encoding="utf-8"), path.relative_to(ROOT).as_posix()
        for name in re.findall(r"^func (Test\w+)\(\w+ \*testing\.T\)", source, re.MULTILINE):
            tests[name] = Test(name, path)
    return tests


# --- What to run -----------------------------------------------------------

def select(words, tests):
    """{test name: why} for a selection. An unknown word is an error."""
    chosen = {}
    for word in words:
        if word == "smoke":
            found = [name for name in tests if SMOKE.fullmatch(name)]
        elif word == "all":
            found = [name for name, test in tests.items() if not test.manual]
        elif word == "cluster" or word in areas():
            found = [name for name, test in tests.items() if test.area == word and not test.manual]
        else:
            found = [name for name in tests if fnmatch.fnmatchcase(name, word)]
        if not found:
            raise ValueError("no test matches " + repr(word))
        for name in found:
            chosen.setdefault(name, word)
    return chosen


def is_document(path):
    return path.endswith(".md") or path == "LICENSE"


def select_changed(paths, tests):
    """{test name: why} for a pull request that changes these paths.

    An integration test file runs its own tests, and foo_helpers_test.go the
    tests of foo*.go beside it. Any other source runs the area of its directory.
    """
    if all(is_document(path) for path in paths):
        return {}
    chosen = select(["smoke"], tests)
    for path in paths:
        if path.startswith((".", "scripts/", "internal/tools/")) or is_document(path):
            continue  # tooling and text: smoke shows that the tooling still works
        kind = re.search(r"(_integration|_manual|_integration_helpers|_helpers|_fixture|)_test\.go$", path)
        if kind and kind[1] in ("_fixture", "_manual", ""):
            continue  # Code checks run it, or it needs a request by name
        found = []
        if kind:
            stem = path.removesuffix(kind[0])
            found = [test for test in tests.values() if test.path.startswith(stem) and not test.manual]
        if not found:
            found = [test for test in tests.values() if test.area == area_of(path) and not test.manual
                     and ("MultiCluster" not in test.name or REPLICATION.search(path))]
        for test in found:
            chosen.setdefault(test.name, path)
    return chosen


def changed_paths(base):
    return subprocess.run(["git", "diff", "--name-only", "--no-renames", base + "...HEAD"], cwd=ROOT,
                          check=True, capture_output=True, text=True).stdout.split("\n")[:-1]


# --- How to split it -------------------------------------------------------

def load_seconds(path):
    """The longest recorded time of each test, from the ledger of periodic.py."""
    seconds = {}
    if path and Path(path).is_file():
        for cell in json.loads(Path(path).read_text(encoding="utf-8")).values():
            for name, record in cell.items():
                seconds[name] = max(seconds.get(name, 0), record["seconds"])
    return seconds


def split(names, tests, seconds, release, network="", source="pruned", runner=RUNNER):
    """Shares of about SHARE_MINUTES, each from one area, in the order of the files.
    "rgw sync +5 more" holds mostly rgw/sync_*.go or rgw/rgw_sync_*.go."""
    shares, used = [], collections.Counter()
    for area in sorted({tests[name].area for name in names}):
        ordered = sorted((name for name in names if tests[name].area == area), key=lambda name: (tests[name].path, name))
        cost = {name: seconds.get(name, UNKNOWN_SECONDS) for name in ordered}
        total, before, parts = sum(cost.values()), 0, {}
        count = max(1, math.ceil(total / 60 / SHARE_MINUTES))
        for name in ordered:  # the middle of a test decides its share
            parts.setdefault(int((before + cost[name] / 2) * count / total), []).append(name)
            before += cost[name]
        for members in parts.values():
            (topic, most), = collections.Counter(tests[name].topic for name in members).most_common(1)
            label = "%s %s" % (area, topic)
            used[label] += 1
            label += " %d" % used[label] if used[label] > 1 else ""
            label += " +%d more" % (len(members) - most) if len(members) > most else ""
            shares.append(share(members, label, release, network, source, runner,
                                manual=any(tests[name].manual for name in members)))
    return shares


def share(names, label, release, network="", source="pruned", runner=RUNNER, manual=False):
    """One job. It prints this, so it holds all that a rerun needs."""
    return {"name": label, "tests": " ".join(sorted(names)), "release": release,
            "source": source, "network": network, "runner": runner, "manual": manual}


def ceph_name(release, source):
    return "Ceph " + release + ("" if source == "pruned" else " " + source)


def plans(groups):
    """What run-tests.yml takes, one entry per (name, shares). Jobs appear on
    GitHub as "workflow / plan name / share name". The plans divide RUNNERS."""
    groups, saved = [(name, shares) for name, shares in groups if shares], collections.Counter()
    for _, shares in groups:
        for item in shares:
            artifact = ceph_name(item["release"], item["source"]) + " " + item["name"]
            saved[artifact] += 1
            item["artifact"] = artifact + (" (%d)" % saved[artifact] if saved[artifact] > 1 else "")
    return [{"name": name, "max_parallel": max(1, RUNNERS // len(groups)), "shares": shares} for name, shares in groups]


# --- Running one share -----------------------------------------------------

def image_environment(release, source="pruned"):
    """The image of each role, by the tag it is published under."""
    images = {role: "quay.io/ceph/ceph:v" + release if source == "upstream"
              else REGISTRY + role + ":official-" + release for role in ROLES}
    return {"CEPH_TEST_" + role.upper().replace("-", "_") + "_IMAGE": image for role, image in images.items()}


def published_releases():
    """Every patch that ceph-testcontainers-images publishes, oldest first."""
    repository = REGISTRY.removeprefix("ghcr.io/") + "essential"
    with urllib.request.urlopen("https://ghcr.io/token?scope=repository:%s:pull" % repository, timeout=30) as reply:
        token = json.load(reply)["token"]
    request = urllib.request.Request("https://ghcr.io/v2/%s/tags/list?n=10000" % repository,
                                     headers={"Authorization": "Bearer " + token})
    with urllib.request.urlopen(request, timeout=30) as reply:
        found = re.findall(r"^official-(\d+\.\d+\.\d+)$", "\n".join(json.load(reply)["tags"]), re.MULTILINE)
    return sorted(found, key=lambda release: [int(part) for part in release.split(".")])


def helper_images():
    """Images that the tests start beside Ceph and most shares need."""
    source = (ROOT / "fault/network_delay.go").read_text(encoding="utf-8")
    return re.findall(r'NetemHelperImage = "([^"]+)"', source)


def pull(image, attempts=4):
    """docker pull with retries: a registry error must not look like a test failure."""
    for attempt in range(1, attempts + 1):
        if subprocess.run(["docker", "pull", "--quiet", image], stdout=subprocess.DEVNULL).returncode == 0:
            return
        if attempt < attempts:
            time.sleep(5 * attempt)
    raise SystemExit("cannot pull " + image)


def check_release(image, release):
    """The image under the tag holds that release."""
    version = subprocess.run(["docker", "run", "--rm", "--entrypoint", "ceph", image, "--version"],
                             check=True, capture_output=True, text=True).stdout.strip()
    print(image, "is", version, flush=True)
    if version.split()[2:3] != [release]:
        raise SystemExit("the image does not hold Ceph " + release)


def docker_resources():
    commands = (("container", "ls", "--all"), ("network", "ls"), ("volume", "ls"))
    return {command[0] + " " + name for command in commands
            for name in subprocess.run(["docker", *command, "--quiet"], check=True,
                                       capture_output=True, text=True).stdout.split()}


def leftovers(before, seconds=60):
    """What the tests left behind once Ryuk had time to remove it."""
    deadline = time.monotonic() + seconds
    while (left := docker_resources() - before) and time.monotonic() < deadline:
        time.sleep(2)
    return sorted(left)


def go_test(names, tests, tags, environment, evidence=None):
    """Run go test, print its usual output, return {test: record} and the exit code.
    evidence is the directory that keeps what failed tests saved."""
    packages = sorted({tests[name].package for name in names})
    command = ["go", "test", "-json", "-count=1", "-p=1", "-timeout=" + GO_TIMEOUT,
               "-run", "^(" + "|".join(sorted(names)) + ")$"]
    command += ["-tags=" + tags] if tags else []
    command += ["-artifacts", "-outputdir=%s" % evidence] if evidence else []
    command += packages
    print("+", " ".join(command), flush=True)
    records = {name: {"result": "missing", "seconds": 0, "output": [], "skipped": []} for name in names}
    said = {}
    with subprocess.Popen(command, cwd=ROOT, env=environment, stdout=subprocess.PIPE, text=True,
                          encoding="utf-8", errors="replace") as process:
        for line in process.stdout:
            try:
                event = json.loads(line)
            except ValueError:
                print(line, end="", flush=True)
                continue
            print(event.get("Output", ""), end="", flush=True)
            name = event.get("Test", "").split("/")[0]
            if name not in records:
                continue
            if event["Action"] == "output":
                records[name]["output"].append(event["Output"])
                said.setdefault(event["Test"], []).append(event["Output"])
                continue
            if event["Action"] == "skip":  # the reason is the last line before "--- SKIP"
                reason = [line.strip() for line in said.get(event["Test"], []) if not re.match(r"\s*(===|---) ", line)]
                records[name]["skipped"].append("%s: %s" % (event["Test"], reason[-1] if reason else "no reason"))
            if event["Test"] == name and event["Action"] in ("pass", "fail", "skip"):
                records[name].update(result=event["Action"], seconds=round(event["Elapsed"]))
    return records, process.returncode


def run(entry, tests, output=None):
    """Run one share. Returns the problems, one line each."""
    names, release = entry["tests"].split(), entry["release"]
    images = image_environment(release, entry["source"])
    for image in sorted(set(images.values())) + helper_images():
        pull(image)
    check_release(images["CEPH_TEST_ESSENTIAL_IMAGE"], release)
    environment = {**os.environ, "CGO_ENABLED": "0", **images}
    environment.setdefault("CEPH_TEST_PARALLEL", "2")
    if entry["network"]:
        environment["CEPH_TEST_NETWORK"] = entry["network"]
    evidence = Path(output).resolve().parent if output else None
    if evidence:
        evidence.mkdir(parents=True, exist_ok=True)
    before = docker_resources()
    records, code = go_test(names, tests, BUG_TAGS.get(release, ""), environment, evidence)
    problems = [name + (" failed" if record["result"] == "fail" else " did not finish")
                for name, record in sorted(records.items()) if record["result"] in ("fail", "missing")]
    if code and not problems:
        problems.append("go test exited with %d" % code)
    # On a desk a missing kernel module is a fact, and other work looks like a leftover.
    if os.environ.get("CI"):
        problems += ["skipped " + skip for record in records.values() for skip in record["skipped"]
                     if NOT_APPLICABLE not in skip]
        problems += ["left behind: " + item for item in leftovers(before)]
    report(entry, records, problems)
    if output:
        kept = {name: {"result": record["result"], "seconds": record["seconds"]} for name, record in records.items()}
        Path(output).write_text(json.dumps({**entry, "results": kept}, indent=1) + "\n", encoding="utf-8")
    return problems


def report(entry, records, problems):
    """Say what failed where a reader looks first: annotations and the summary."""
    heading = ceph_name(entry["release"], entry["source"]) + " " + entry["name"]
    lines = ["### %s: %s" % (heading, "failed" if problems else "passed"), ""]
    lines += ["- " + problem for problem in problems]
    lines += ["- skipped " + skip for record in records.values() for skip in record["skipped"] if NOT_APPLICABLE in skip]
    for name, record in sorted(records.items()):
        if record["result"] in ("fail", "missing"):
            again = "python3 .github/scripts/tests.py run %s --release %s" % (name, entry["release"])
            again += " --source upstream" if entry["source"] == "upstream" else ""
            again += " --network " + entry["network"] if entry["network"] else ""
            lines += ["", "<details><summary>%s</summary>" % name, "", "Run it again: `%s`" % again, "", "```",
                      "".join(record["output"][-60:]).rstrip(), "```", "</details>"]
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write("\n".join(lines) + "\n")
    for problem in problems:
        print(("::error title=%s::%s" if os.environ.get("CI") else "%s: %s") % (heading, problem), flush=True)


# --- Commands --------------------------------------------------------------

def choose(args, tests):
    if args.changed:
        return select_changed(changed_paths(args.changed), tests)
    return select(args.words, tests)


def write_output(name, value):
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write("%s=%s\n" % (name, value))
    else:
        print(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for command, text in (("list", "print the chosen tests"), ("plan", "print the jobs of a CI run"),
                          ("run", "run the chosen tests here"), ("share", "run one share of a plan")):
        child = commands.add_parser(command, help=text)
        if command == "share":
            child.add_argument("json", help="one entry of the plan")
            child.add_argument("--output", help="write the results to this file, and what failed tests saved beside it")
            continue
        child.add_argument("words", nargs="*", help="smoke, all, an area or a test name pattern")
        if command != "run":
            child.add_argument("--changed", metavar="BASE", help="what a pull request onto BASE runs")
        child.add_argument("--release", action="append", help="Ceph release, or all; default " + RELEASES[0])
        child.add_argument("--source", choices=("pruned", "upstream"), default="pruned")
        child.add_argument("--network", choices=("default", "host", "bridge"), default="",
                           help="one network mode; without it a test runs in each of its modes")
        if command == "plan":
            child.add_argument("--runner", default=RUNNER)
            child.add_argument("--ledger", help="recorded test times (periodic.json)")
    args = parser.parse_args(argv)
    tests = find_tests()
    if args.command == "share":
        return 1 if run(json.loads(args.json), tests, args.output) else 0
    try:
        chosen = choose(args, tests) if args.command != "run" else select(args.words, tests)
    except ValueError as error:
        parser.error(str(error))
    releases = [r for value in args.release or RELEASES[:1] for r in (RELEASES if value == "all" else (value,))]
    if args.command == "list":
        for name in sorted(chosen, key=lambda name: (tests[name].area, name)):
            print("%-8s %-60s %s" % (tests[name].area, name, chosen[name]))
        print("%d tests" % len(chosen))
        return 0
    if args.command == "run":
        if not chosen:
            parser.error("name the tests to run")
        failed = [run(share(chosen, "%d tests" % len(chosen), release, args.network, args.source), tests) for release in releases]
        return 1 if any(failed) else 0
    seconds = load_seconds(args.ledger)
    write_output("plans", json.dumps(plans(
        (ceph_name(release, args.source),
         split(chosen, tests, seconds, release, args.network, args.source, args.runner)) for release in releases)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
