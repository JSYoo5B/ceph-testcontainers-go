#!/usr/bin/env python3
"""Pick integration tests by name, make one job of each topic, run one job.

File names say what a test needs (internal/testgate):

  *_integration_test.go  starts containers; CI runs it by itself
  *_manual_test.go       needs a prepared host or a long run; only by name

The directory and the first word say what it is about, and so do the first two
words outside the directories rgw, rbd and cephfs. A hyphen joins words that
count as one and becomes a space in the topic. Each topic is one job:

  internal/integration/rgw/sync_watch_integration_test.go         rgw sync
  internal/integration/rgw/sync-owned_policy_integration_test.go  rgw sync owned
  internal/integration/osd_storage_volume_integration_test.go     osd storage

A selection is a list of words. Each is one of

  smoke           one short test per product
  all             every *_integration_test.go test
  rgw, osd, ...   the tests whose topic starts with this word
  cluster         the tests outside the directories rgw, rbd and cephfs
  TestRGW*        a test name or a pattern of names, manual tests included

A test that runs two Ceph releases together names them in its first lines, as
release lines or as fixed patches, the older one first:

  older, newer := harness.ReleasePair(t, "19+20", "20+21")

It runs in the jobs of these pairs and in no other, and such a job runs no other
test. A line stands for its patch in RELEASES, so the pairs move with that list.

Try it locally:

  tests.py list rgw                          what the words mean
  tests.py list --changed origin/develop     what a pull request runs, and why
  tests.py run TestRGWS3 --release 19.2.8    run like CI, with the role images
  tests.py run TestRollingUpgradeSquidToUmbrella --release 19.2.8+21.2.2
"""
import argparse
import collections
from concurrent.futures import ThreadPoolExecutor
import fnmatch
import functools
import itertools
import json
import os
from pathlib import Path
import platform
import re
import shlex
import subprocess
import sys
import time
import urllib.request

import expected_failures
import path_groups

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION = "internal/integration"
EXTERNAL_IMAGES = INTEGRATION + "/harness/external_images.go"

# Supported releases. Pull requests to develop use the first one. Any other
# published patch can be named too; published_releases() asks the registry.
RELEASES = ("20.2.6", "21.2.2", "19.2.8")
# The role images, each with a program in it that reports its Ceph release.
ROLES = {"essential": "ceph", "client": "ceph", "cephfs": "ceph-mds", "rbd-aux": "rbd-mirror",
         "rgw": "radosgw", "mgr-modules": "ceph-mgr"}
REGISTRY = "ghcr.io/jsyoo5b/ceph-testcontainers-"
# Releases that need a bug compatibility build (docs/guides/bug-compatibility.md).
# Only published patches. The Quincy source tag 17.2.9 has no official
# image and Reef 18.2.3 was retagged as 18.2.4.
BUG_TAGS = {
    **{f"17.2.{patch}": "ceph_bug_63373" for patch in (0, 1, 3, 4, 5, 6, 7)},
    "17.2.2": "ceph_bug_55304,ceph_bug_63373",
    "17.2.8": "ceph_bug_63373,ceph_bug_68853",
    **{f"18.2.{patch}": "ceph_bug_63373" for patch in (0, 1, 2)},
    **{f"18.2.{patch}": "ceph_bug_63373,ceph_bug_68853" for patch in (4, 5, 6, 7, 8)},
    **{f"19.2.{patch}": "ceph_bug_68853" for patch in (0, 1, 2)},
    "19.2.6": "ceph_bug_74579,ceph_bug_79803",
    "20.2.0": "ceph_bug_72380",
}
# Additional tags for defects of the arm64 images alone.
ARM64_BUG_TAGS = {"20.2.0": "ceph_bug_76967", "20.2.1": "ceph_bug_76967", "20.2.2": "ceph_bug_76967"}

# Tests that start one fixed Ceph image whatever the job says, and the release
# and image source they belong to. A plan runs each of them once, there. Both
# are the control "this Ceph has no key type option" and take their image from
# tentacleWithoutKeyTypes in internal/integration.
FIXED = dict.fromkeys(("TestAuthCiphersWithoutKeyTypeOption", "TestMessengerClientProfileWithoutKeyTypes"),
                      ("20.2.3", "upstream"))

# Manual tests that Periodic does not run, and why. It runs every other one.
NOT_PERIODIC = {
    "TestFailureArchiveProof": "It fails on purpose, to show what a failed job keeps.",
    "TestMessengerClientProfileShortTickets": "A Ceph MGR can abort with tickets this short.",
    "TestTentacleHeldSessionRecovery": "Its timing was measured on 20.2.5, which is no supported patch, and it skips on any other.",
    "TestDesktopRBDOverNBD": "It needs the nbd module, which no job loads.",
    "TestGoCephLinux": "It needs two images that make goceph-images builds.",
    **dict.fromkeys(("TestCephFSCloneTimingQualification", "TestCephFSPinTimingQualification", "TestRBDJournalPollingTiming",
                     "TestRGWIncrementalPollTimingQualification"),
                    "It measures times for a decision about a setting and checks nothing that an automatic test does not."),
    **dict.fromkeys(("TestOSDMemoryOOMStep", "TestMemoryPressureScratchMechanism", "TestDaemonMemoryQualification",
                     "TestDaemonMemoryFiniteRoundtrip"),
                    "TestMemoryLimitLiveDaemons covers the public operation, and issue 2220 removes this test."),
}

SMOKE = re.compile(r"Test(ClusterLifecycle|RBDLifecycle|CephFSFilesystem|RGWS3|ManagerLifecycle|MultiCluster"
                   r"(RBDBackup|RBDSnapshotMirror|CephFSSnapshotMirrorAndBackup|RGWMultisite))")
# Code of replication and of the faults between two sites. A change of other library
# code leaves out the tests of two clusters, which have MultiCluster in their name.
REPLICATION = re.compile(r"mirror|multisite|multicluster|fault/site|cluster_replication_")
# The functions of the harness that start two clusters. A test of one of them needs that name.
TWO_CLUSTERS = ("harness.NewMultiClusterPair", "harness.NewMultiClusterPairWithContext", "harness.SiteCluster")
ANALYSIS_SECONDS = 180    # for the program that finds the users of a file; Plan has five minutes

RUNNER = "ubuntu-24.04"
MATRIX = 256              # the jobs that GitHub accepts in one matrix
GO_TIMEOUT = "100m"       # below the job timeout in the workflows
NOT_APPLICABLE = "not applicable: "  # the only reason to skip that CI accepts
# What t.Skip and t.Log print before a message: four spaces and the source position.
TEST_LOG = re.compile(r" {4}(?=[^\s:]+\.go:\d+: )")
# What a test of two releases calls, with its pairs.
PAIR_CALL = re.compile(r'\bharness\.ReleasePair\(t((?:, "[^"]*")*)\)')


# --- Two releases together -------------------------------------------------

def numbers(release):
    return [int(part) for part in release.split(".")]


def release_pairs():
    """The pairs of supported releases that Ceph can upgrade: neighbours, and two
    releases apart. The older release is always the first."""
    return ["+".join(pair) for pair in itertools.combinations(sorted(RELEASES, key=numbers), 2)
            if numbers(pair[1])[0] - numbers(pair[0])[0] <= 2]


def check_pair(release):
    """Refuse a pair in the wrong order, or one that Ceph cannot upgrade."""
    parts = release.split("+")
    if len(parts) == 1:
        return
    if len(parts) == 2 and all(re.fullmatch(r"\d+\.\d+\.\d+", part) for part in parts):
        older, newer = map(numbers, parts)
        if older < newer and newer[0] - older[0] <= 2:
            return
    raise ValueError("%s is not an older release and a newer one, at most two releases apart; the supported pairs are %s"
                     % (release, ", ".join(release_pairs())))


def resolve(spec):
    """The pair that "19+20" or "20.2.3+20" means now, or None without a supported patch."""
    found = [part if "." in part else next((release for release in RELEASES if release.split(".")[0] == part), None)
             for part in spec.split("+")]
    return "+".join(found) if all(found) else None


def fits(release, spec):
    """Whether this pair of patches is what the test asked for."""
    parts, wanted = release.split("+"), spec.split("+")
    return len(parts) == len(wanted) and all(part == want or part.startswith(want + ".") and "." not in want
                                             for part, want in zip(parts, wanted))


@functools.cache
def mixed_in(root):
    return {name: test.pairs for name, test in find_tests().items() if test.pairs}


def mixed():
    """{test name: its pairs as written} of the tests that run two releases."""
    return mixed_in(ROOT)


def pairs_of(names):
    """The pairs that these tests run on now, the oldest first."""
    found = {resolve(spec) for name in names for spec in mixed().get(name, ())} - {None}
    return sorted(found, key=lambda pair: [numbers(release) for release in pair.split("+")])


def belongs(name, release, source):
    """Whether the jobs of this release, or pair of releases, run the test."""
    if name in FIXED:
        return FIXED[name] == (release, source)
    specs = mixed().get(name)
    return any(fits(release, spec) for spec in specs) if specs else "+" not in release


# --- What exists -----------------------------------------------------------

class Test:
    def __init__(self, name, path, pairs=()):
        self.name, self.path, self.pairs = name, path, pairs
        self.package = "./" + str(Path(path).parent)
        self.manual = path.endswith("_manual_test.go")
        self.area = area_of(path)
        words = re.sub(r"_(integration|manual)_test\.go$", "", Path(path).name).split("_")
        self.topic = " ".join(words[:2] if self.area == "cluster" else [self.area, words[0]]).replace("-", " ")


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
        for name, body in re.findall(r"^func (Test\w+)\(\w+ \*testing\.T\)(.*?)(?=^func |\Z)", source, re.MULTILINE | re.DOTALL):
            call = PAIR_CALL.search(body)
            tests[name] = Test(name, path, tuple(re.findall(r'"([^"]*)"', call[1])) if call else ())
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
        elif word.startswith("Test"):
            found = [name for name in tests if fnmatch.fnmatchcase(name, word)]
        else:
            found = [name for name, test in tests.items()
                     if word in (test.area, test.topic.split()[0]) and not test.manual]
        if not found:
            raise ValueError("no test matches " + repr(word))
        for name in found:
            chosen.setdefault(name, word)
    return chosen


def is_document(path):
    return path.endswith(".md") or path == "LICENSE"


# Who uses a file, from internal/tools/testusers: {file: [tests]} of every Go file
# that a Linux build holds, and the same for a few declarations. Without them,
# problem says why.
Users = collections.namedtuple("Users", "files declarations problem", defaults=({}, {}, ""))

# What a pull request runs, {test: the path that chose it}, and what it only
# names: manual tests that use a changed file, and tests left out of a plan.
Changed = collections.namedtuple("Changed", "chosen manual left_out problem")


@functools.cache
def users_in(root):
    tags = sorted({tag for table in (BUG_TAGS, ARM64_BUG_TAGS) for chosen in table.values() for tag in chosen.split(",")})
    command = ["go", "run", "./internal/tools/testusers", "-tags", ",".join(tags)]
    for name in (*TWO_CLUSTERS, *path_groups.BUILT_BY.values()):
        command += ["-uses", name]
    try:
        found = subprocess.run(command, cwd=root, check=True, capture_output=True, text=True, timeout=ANALYSIS_SECONDS)
        return Users(**json.loads(found.stdout))
    except subprocess.CalledProcessError as error:
        return Users(problem=error.stderr.strip() or "testusers exited with %d" % error.returncode)
    except (OSError, ValueError, TypeError, subprocess.TimeoutExpired) as error:
        return Users(problem=str(error))


def users():
    return users_in(ROOT)


def embedding(path):
    """The Go files that embed this file. A pattern counts only for a file that no
    directive names, because the evidence of the messenger tests embeds whole
    directories to hash them."""
    named, matched = [], []
    for directory in Path(path).parents:
        for source in sorted((ROOT / directory).glob("*.go")):
            for line in re.findall(r"^//go:embed (.+)$", source.read_text(encoding="utf-8"), re.MULTILINE):
                relative = Path(path).relative_to(directory).as_posix()
                if relative in line.split():
                    named.append(source.relative_to(ROOT).as_posix())
                elif any(relative.count("/") == pattern.count("/") and fnmatch.fnmatchcase(relative, pattern) for pattern in line.split()):
                    matched.append(source.relative_to(ROOT).as_posix())
    return list(dict.fromkeys(named or matched))


def is_public(path):
    """Code that a user of the library can import, or that only such code holds."""
    return not path.endswith("_test.go") and not path.startswith("internal/")


def area_tests(path, tests):
    return [test.name for test in tests.values() if test.area == area_of(path) and not test.manual]


def too_slow(test, path):
    """Whether a change of library code leaves this test to release pull requests and
    Periodic: two clusters are slow, and a test of two releases upgrades a whole one."""
    return ("MultiCluster" in test.name and not REPLICATION.search(path)) or bool(test.pairs and test.area == "cluster")


def tests_by_name(path, tests):
    """What a change runs by the rules about names, for a branch that does not compile.

    foo_integration_test.go and foo_helpers_test.go run the tests of foo*.go beside
    them. Any other source, and a helper that no test file starts with, runs the
    area of its directory."""
    kind = re.search(r"(_integration|_manual|_integration_helpers|_helpers|_fixture|)_test\.go$", path)
    if kind and kind[1] in ("_fixture", "_manual", ""):
        return []
    beside = [test.name for test in tests.values() if kind and test.path.startswith(path.removesuffix(kind[0]))]
    return [name for name in beside if not tests[name].manual] or (
        [] if beside else [name for name in area_tests(path, tests) if not too_slow(tests[name], path)])


def tests_of(path, tests, paths=()):
    """(automatic, manual, left out) test names of one changed path. paths are all
    that the pull request changes.

      a Go file             the tests that reach one of its declarations
      of a public package   also the area of its directory, without the slow tests
      that most tests use   only the area of its directory
      an embedded file      what the Go file that embeds it runs
      a program of BUILT_BY the tests that use the declaration that builds it
      anything else         the area of its directory

    A document adds nothing, and neither does a file that no Ceph test can see."""
    if is_document(path) or path_groups.needs_no_ceph(path):
        return [], [], []
    sources = [] if path.endswith(".go") else embedding(path)
    if sources:
        found = [tests_of(source, tests, paths) for source in sources]
        return tuple(list(dict.fromkeys(itertools.chain.from_iterable(part))) for part in zip(*found))
    builder = next((name for directory, name in path_groups.BUILT_BY.items() if path_groups.under(path, [directory])), None)
    known = users()
    if known.problem:
        return tests_by_name(path, tests), [], []
    if builder:
        using = known.declarations[builder]
    elif path in known.files:
        using = known.files[path]
    elif path.endswith(".go") and (ROOT / path).exists():
        return [], [], []  # no Linux build holds it
    elif path.endswith("_test.go") and not re.search(r"_(integration|helpers)_test\.go$", path):
        return [], [], []  # a deleted unit test
    elif path.endswith(".go") and any(other != path and other in known.files and Path(other).parent == Path(path).parent for other in paths):
        return [], [], []  # deleted, and what used it changed too
    else:
        using = None
    automatic = [name for name in using or () if name in tests and not tests[name].manual]
    manual = [name for name in using or () if name in tests and tests[name].manual]
    if using is not None and 2 * len(automatic) > sum(1 for test in tests.values() if not test.manual):
        using, automatic, manual = None, [], []
    if using is not None and not is_public(path):
        return automatic, manual, []
    found = dict.fromkeys(area_tests(path, tests) + automatic)
    slow = [name for name in found if too_slow(tests[name], path)]
    return [name for name in found if name not in slow], manual, slow


def select_changed(paths, tests):
    """What a pull request that changes these paths runs, and why."""
    if all(is_document(path) for path in paths):
        return Changed({}, {}, {}, "")
    chosen, manual, left_out = select(["smoke"], tests), {}, {}
    for path in paths:
        for names, place in zip(tests_of(path, tests, paths), (chosen, manual, left_out)):
            for name in names:
                place.setdefault(name, path)
    # Tests of one fixed image share the helper that names it.
    for name in [name for name in chosen if name in FIXED]:
        for other in FIXED:
            if other in tests and FIXED[other] == FIXED[name]:
                chosen.setdefault(other, chosen[name])
    problem = users().problem if any(not is_document(path) and not path_groups.needs_no_ceph(path) for path in paths) else ""
    return Changed(chosen, manual, {name: path for name, path in left_out.items() if name not in chosen}, problem)


def patterns(names, tests):
    """Few words for /ci that match these tests and no other."""
    found = []
    for name in sorted(names):
        if any(fnmatch.fnmatchcase(name, word) for word in found):
            continue
        ends = [match.end() for match in re.finditer(r"[A-Z]+(?![a-z])|[A-Z][a-z]*|[^A-Z]+", name)]
        for word in [name[:end] + "*" for end in ends[1:-1]] + [name]:
            matched = [other for other in tests if fnmatch.fnmatchcase(other, word)]
            if set(matched) <= set(names) and (len(matched) > 1 or word == name):
                found.append(word)
                break
    return found


def remarks(change, tests):
    """What a person should know about the plan of a pull request, in Markdown."""
    lines = []
    if change.problem:
        lines += ["The users of the changed files are not known, so this plan follows the names of the files:", "",
                  "```", change.problem, "```", ""]
    if change.manual:
        lines += ["%d manual tests use a changed file. Comment on the pull request to run them:" % len(change.manual), "", "```text"]
        lines += ["/ci run " + " ".join(patterns(change.manual, tests)), "```", ""]
    if change.left_out:
        lines += ["Left out, because they start two clusters or upgrade one: " + ", ".join(sorted(change.left_out)) + ".", ""]
    return "\n".join(lines)


def changed_paths(base):
    return subprocess.run(["git", "diff", "-z", "--name-only", "--no-renames", base + "...HEAD"], cwd=ROOT,
                          check=True, capture_output=True, text=True).stdout.split("\0")[:-1]


# --- The jobs --------------------------------------------------------------

def job(names, topic, release, network="", source="pruned", runner=RUNNER, manual=False):
    """One job. It prints this, so it holds all that a rerun needs."""
    return {"name": topic, "tests": " ".join(sorted(names)), "release": release,
            "source": source, "network": network, "runner": runner, "manual": manual}


def split(names, tests, release, network="", source="pruned", runner=RUNNER):
    """One job for each topic. If a job takes much longer than 20 minutes, give
    some of its files a topic of their own."""
    topics = collections.defaultdict(list)
    for name in names:
        topics[tests[name].topic].append(name)
    return [job(members, topic, release, network, source, runner, any(tests[name].manual for name in members))
            for topic, members in sorted(topics.items())]


def release_name(release, source):
    return release + ("" if source == "pruned" else " " + source)


def expand(words, names):
    """The releases that --release words mean for these tests. Nothing means the
    default release and all means every supported one, each with the pairs of the
    tests that run two releases."""
    found = []
    for word in words or [RELEASES[0]]:
        check_pair(word)
        found += RELEASES if word == "all" else (word,)
    return list(dict.fromkeys(found + (pairs_of(names) if not words or "all" in words else [])))


def homes(names, releases, source="pruned"):
    """{(release, source): [test]}: every test on each of the releases, a test of
    two releases on each of its pairs, and a test with a fixed image once, where
    it belongs. names can say which word chose each test. A word none of whose
    tests runs on these releases is an error."""
    places = {(release, source): [name for name in names if name not in FIXED and belongs(name, release, source)]
              for release in releases}
    for name in names:
        if name in FIXED:
            places.setdefault(FIXED[name], []).append(name)
    if isinstance(names, dict):
        planned = {names[name] for members in places.values() for name in members}
        for word in dict.fromkeys(names.values()):
            if word not in planned:
                raise ValueError("%s runs on %s, not on %s" % (
                    word, where([name for name in names if names[name] == word]), ", ".join(releases)))
    return {place: members for place, members in places.items() if members}


def where(names):
    """The releases that these tests can be asked for, in words."""
    single = ["one release"] if any(not mixed().get(name) for name in names) else []
    return ", ".join(single + pairs_of(names))


def plan(names, tests, releases, network="", source="pruned", runner=RUNNER):
    """The (group, jobs) pairs of a run, one group for each release."""
    return [(release_name(*place), split(members, tests, place[0], network, place[1], runner))
            for place, members in homes(names, releases, source).items()]


def matrix(groups):
    """The matrix of a workflow, from (group, jobs) pairs. GitHub shows each job
    as "workflow / group / topic", such as "Tests / 20.2.6 / rgw sync"."""
    entries, saved = [], collections.Counter()
    for group, jobs in groups:
        for entry in jobs:
            artifact = release_name(entry["release"], entry["source"]) + " " + entry["name"]
            saved[artifact] += 1
            entries.append({**entry, "title": group + " / " + entry["name"],
                            "artifact": artifact + (" (%d)" % saved[artifact] if saved[artifact] > 1 else "")})
    if len(entries) > MATRIX:
        raise ValueError("%d jobs are more than the %d of one run" % (len(entries), MATRIX))
    return entries


# --- Running one job -------------------------------------------------------

def image_environment(release, source="pruned"):
    """The image of each role, by the tag it is published under. A pair has the
    newer release in a second set, which harness.ReleasePair reads."""
    images = {}
    for prefix, each in zip(("CEPH_TEST_", "CEPH_TEST_OTHER_"), release.split("+")):
        images.update({prefix + role.upper().replace("-", "_") + "_IMAGE":
                       "quay.io/ceph/ceph:v" + each if source == "upstream" else REGISTRY + role + ":official-" + each
                       for role in ROLES})
    return images


def published_releases():
    """Every patch that ceph-testcontainers-images publishes, oldest first."""
    repository = REGISTRY.removeprefix("ghcr.io/") + "essential"
    with urllib.request.urlopen("https://ghcr.io/token?scope=repository:%s:pull" % repository, timeout=30) as reply:
        token = json.load(reply)["token"]
    request = urllib.request.Request("https://ghcr.io/v2/%s/tags/list?n=10000" % repository,
                                     headers={"Authorization": "Bearer " + token})
    with urllib.request.urlopen(request, timeout=30) as reply:
        found = re.findall(r"^official-(\d+\.\d+\.\d+)$", "\n".join(json.load(reply)["tags"]), re.MULTILINE)
    return sorted(found, key=numbers)


class PreparationError(Exception):
    """The job stopped before go test."""


def helper_images():
    """Images that the tests start beside Ceph and most shares need."""
    try:
        source = (ROOT / "fault/network_profile.go").read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise PreparationError(f"cannot read netem image in fault/network_profile.go ({type(error).__name__})") from None
    return re.findall(r'NetemHelperImage = "([^"]+)"', source)


def go_constant(name, source):
    """The text of a Go string constant that the declaration of external images
    names: one of its own, or pkg.Name of a package that it imports."""
    package, _, name = name.rpartition(".")
    sources = [source]
    if package:
        directory = re.search(r'^\t"github\.com/JSYoo5B/ceph-testcontainers-go/((?:[^"]+/)?%s)"$' % package, source, re.MULTILINE)
        sources = [path.read_text(encoding="utf-8") for path in sorted((ROOT / directory[1]).glob("*.go"))] if directory else []
    found = [value for text in sources
             for value in re.findall(r'^(?:const |\t)%s\s*= "([^"]+)"$' % re.escape(name), text, re.MULTILINE)]
    if len(found) != 1:
        raise PreparationError("expected one constant %s for %s" % (name, EXTERNAL_IMAGES))
    return found[0]


def declared_images():
    """(image, environment variable, test name patterns) of each external image."""
    try:
        source = (ROOT / EXTERNAL_IMAGES).read_text(encoding="utf-8")
        entries = re.findall(r'^\t\{image: ([\w.]+)(?:, variable: "(\w+)")?, tests: "([^"]+)"\},$', source, re.MULTILINE)
        if not entries or len(entries) != len(re.findall(r"^\s*\{image:", source, re.MULTILINE)):
            raise PreparationError("cannot read every entry of " + EXTERNAL_IMAGES)
        return [(go_constant(name, source), variable, patterns.split()) for name, variable, patterns in entries]
    except (OSError, UnicodeError) as error:
        raise PreparationError("cannot read %s (%s)" % (EXTERNAL_IMAGES, type(error).__name__)) from None


def on_engine(image):
    return subprocess.run(["docker", "image", "inspect", image], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL).returncode == 0


def external_images(names, release):
    """The images that these tests start beside Ceph, without duplicates. An
    environment variable replaces the declared image, as it does in the test."""
    images = []
    for image, variable, patterns in declared_images():
        if not any(fnmatch.fnmatchcase(name, pattern) for name in names for pattern in patterns):
            continue
        replacement = os.environ.get(variable) if variable else None
        # On a desk the replacement can be a local build that no registry has.
        if replacement and not os.environ.get("CI") and on_engine(replacement):
            continue
        # The official Ceph image is declared without its release.
        official = [image + each for each in release.split("+")] if image.endswith(":v") else [image]
        images += [replacement] if replacement else official
    return list(dict.fromkeys(images))


def preparation_command(step, command, **options):
    """Keep stderr in the job log. Only the step and status go into the report."""
    print("+", shlex.join(command), flush=True)
    name = " ".join(command[:2])
    try:
        return subprocess.run(command, **options)
    except subprocess.CalledProcessError as error:
        raise PreparationError(f"{step} ({name}) exited with {error.returncode}") from None
    except subprocess.TimeoutExpired as error:
        raise PreparationError(f"{step} ({name}) timed out after {error.timeout}s") from None
    except OSError as error:
        raise PreparationError(f"{step}: cannot start {name}: {error.strerror}") from None
    except UnicodeError:
        raise PreparationError(f"{step}: cannot decode output from {name}") from None


def ryuk_image():
    """Read the default used by the testcontainers-go version in this build."""
    # Package lookup downloads the source even on a runner with an empty module cache.
    package = "github.com/testcontainers/testcontainers-go/internal/config"
    command = ["go", "list", "-find", "-f", "{{.Dir}}", package]
    listed = preparation_command("Ryuk lookup", command, cwd=ROOT, check=True, stdout=subprocess.PIPE,
                                 text=True, timeout=60)
    directory = Path(listed.stdout.strip())
    if not directory.is_absolute():
        raise PreparationError("cannot locate the Ryuk configuration in " + package)
    try:
        source = (directory / "config.go").read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise PreparationError("cannot read the Ryuk configuration in %s (%s)" % (package, type(error).__name__)) from None
    images = re.findall(r'^const\s+ReaperDefaultImage\s*=\s*"([a-z0-9][a-z0-9./_-]*:[A-Za-z0-9._-]+)"[ \t]*$',
                        source, re.MULTILINE)
    if len(images) != 1:
        raise PreparationError("expected one tagged Ryuk image in " + package + "/config.go")
    return images[0]


def pull(image, attempts=4):
    """docker pull with retries: a registry error must not look like a test failure."""
    command = ["docker", "pull", "--quiet", image]
    for attempt in range(1, attempts + 1):
        if preparation_command("Image pull", command, stdout=subprocess.DEVNULL).returncode == 0:
            return
        if attempt < attempts:
            time.sleep(5 * attempt)
    raise PreparationError("cannot pull " + image)


def pull_all(images):
    """Pull at the same time, and name every image that could not be pulled."""
    def problem(image):
        try:
            pull(image)
        except PreparationError as error:
            return str(error)
        return None
    with ThreadPoolExecutor(len(images)) as pool:
        problems = [found for found in pool.map(problem, images) if found]
    if problems:
        raise PreparationError("; ".join(dict.fromkeys(problems)))


def check_releases(release, source):
    """Every role image of the job holds the release of its tag. One image of
    several roles is checked once."""
    programs = {}
    for each in release.split("+"):
        for program, image in zip(ROLES.values(), image_environment(each, source).values()):
            programs.setdefault(image, (program, each))
    for image, (program, each) in programs.items():
        check_release(image, program, each)


def check_release(image, program, release):
    command = ["docker", "run", "--rm", "--entrypoint", program, image, "--version"]
    version = preparation_command("Ceph release check", command, check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
    print(image, "is", version, flush=True)
    if version.split()[2:3] != [release]:
        raise PreparationError("%s does not hold Ceph %s" % (image, release))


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


def skip_reason(output):
    """The last message that a skipped test logged. Containers can print after it,
    because cleanup runs after t.Skip, and before it on the same line.

    A source position after eight spaces is a further line of a message, or a new
    message after output that holds only spaces. Two positions in a line are as
    unclear. Neither is taken as a reason, so that CI rejects the skip."""
    logged = [line for line in output.split("\n") if TEST_LOG.search(line)]
    if not logged:
        return "no reason"
    _, *messages = TEST_LOG.split(logged[-1])
    if len(messages) > 1 or logged[-1].startswith(" " * 8):
        return "unclear reason, a source position inside a message or after spaces"
    return messages[0].strip()


def go_test(names, tests, tags, environment, evidence=None):
    """Run go test, print its usual output, return {test: record}, the exit code and
    how each package ended.
    evidence is the directory that keeps what failed tests saved."""
    packages = sorted({tests[name].package for name in names})
    command = ["go", "test", "-json", "-count=1", "-p=1", "-timeout=" + GO_TIMEOUT,
               "-run", "^(" + "|".join(sorted(names)) + ")$"]
    command += ["-tags=" + tags] if tags else []
    command += ["-artifacts", "-outputdir=%s" % evidence] if evidence else []
    command += packages
    print("+", " ".join(command), flush=True)
    records = {name: {"result": "missing", "seconds": 0, "output": [], "skipped": []} for name in names}
    said, ended = {}, {}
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
            if not name and event["Action"] in ("pass", "fail", "skip"):
                ended[event.get("Package", "")] = event["Action"]
            if name not in records:
                continue
            if event["Action"] == "output":
                records[name]["output"].append(event["Output"])
                said.setdefault(event["Test"], []).append(event["Output"])
                continue
            if event["Action"] == "skip":
                records[name]["skipped"].append("%s: %s" % (event["Test"], skip_reason("".join(said.get(event["Test"], [])))))
            if event["Test"] == name and event["Action"] in ("pass", "fail", "skip"):
                records[name].update(result=event["Action"], seconds=round(event["Elapsed"]))
    return records, process.returncode, ended


def bug_tags(release, machine):
    """The build tags for the releases of one job on this machine, separated by commas."""
    tables = (BUG_TAGS, ARM64_BUG_TAGS) if machine in ("arm64", "aarch64") else (BUG_TAGS,)
    chosen = [table[each] for each in release.split("+") for table in tables if each in table]
    return ",".join(dict.fromkeys(tag for tags in chosen for tag in tags.split(",")))


def accepted_skip(skip, release):
    """Whether CI accepts this skip. A test in the job of a pair asked for that
    pair, so that only the network mode can have nothing to test."""
    return NOT_APPLICABLE in skip and ("+" not in release or NOT_APPLICABLE + "CEPH_TEST_NETWORK=" in skip)


def run(entry, tests, output=None):
    """Run one job. Returns the problems, one line each."""
    names, release = entry["tests"].split(), entry["release"]
    images = image_environment(release, entry["source"])
    evidence = Path(output).resolve().parent if output else None
    if evidence:
        evidence.mkdir(parents=True, exist_ok=True)
    try:
        ryuk = ryuk_image()
        print("Preparing Ryuk:", ryuk, flush=True)
        pull_all(list(dict.fromkeys([ryuk, *sorted(set(images.values())), *helper_images(),
                                     *external_images(names, release)])))
        check_releases(release, entry["source"])
    except PreparationError as error:
        reason = str(error)
        problem = "Image preparation failed, go test did not run: " + reason
        report({**entry, "preparation_error": reason}, {}, [problem], output)
        raise SystemExit(problem) from None
    environment = {**os.environ, "CGO_ENABLED": "0", **images}
    environment.setdefault("CEPH_TEST_PARALLEL", "2")
    if entry["network"]:
        environment["CEPH_TEST_NETWORK"] = entry["network"]
    before = docker_resources()
    records, code, ended = go_test(names, tests, bug_tags(release, platform.machine()), environment, evidence)
    if entry.get("discovery"):
        for name, record in records.items():
            found = expected_failures.classify(name, record, release, entry["network"])
            if found:
                record["classification"] = found
    problems, explained = [], set()
    for name, record in sorted(records.items()):
        if expected(record):
            explained.add(tests[name].package)
        elif record["result"] == "missing":
            problems.append(name + " did not finish")
        elif record["result"] == "fail":
            reaper = any("reaper: new reaper:" in line for line in record["output"])
            problems.append(name + (" failed during Ryuk startup" if reaper else " failed"))
        elif record["result"] == "pass":
            problems += ["%s passed without a result for the %s network" % (name, found["network"])
                         for found in record.get("classification", []) if found["class"] == "no result"]
    if explained and not problems:
        problems += unexplained(code, ended, {tests[name].package for name in names}, explained)
    elif code and not problems:
        problems.append("go test exited with %d" % code)
    # On a desk a missing kernel module is a fact, and other work looks like a leftover.
    if os.environ.get("CI"):
        problems += ["skipped " + skip for record in records.values() for skip in record["skipped"]
                     if not accepted_skip(skip, release)]
        problems += ["left behind: " + item for item in leftovers(before)]
    report(entry, records, problems, output)
    return problems


def unexplained(code, ended, packages, explained):
    """What expected failures do not explain. Every package of the job must report
    its end, and only those with an expected failure may fail."""
    ends = {package: [end for path, end in ended.items() if path.endswith(package.removeprefix("."))] for package in packages}
    lost = ["go test did not report the end of " + package for package, end in sorted(ends.items()) if not end]
    failing = {package for package, end in ends.items() if "fail" in end}
    if lost or (code == 1 and failing == explained and list(ended.values()).count("fail") == len(explained)):
        return lost
    return ["go test exited with %d" % code]


def expected(record):
    """Whether Discovery recognised everything in this failure as documented."""
    return expected_failures.explains(record.get("classification", []))


def report(entry, records, problems, output):
    """Save the Go test records and describe failures in the annotations and summary."""
    if output:
        kept = {name: {key: record[key] for key in ("result", "seconds", "classification") if key in record}
                for name, record in records.items()}
        saved = {**entry, "attempt": int(os.environ.get("GITHUB_RUN_ATTEMPT", 1)), "results": kept}
        Path(output).write_text(json.dumps(saved, indent=1) + "\n", encoding="utf-8")
    heading = release_name(entry["release"], entry["source"]) + " " + entry["name"]
    known = [(name, found) for name, record in sorted(records.items()) for found in record.get("classification", [])]
    count = sum(1 for record in records.values() if expected(record))
    verdict = ("failed" if problems else "passed") + (", %d expected to fail" % count if count else "")
    lines = ["### %s: %s" % (heading, verdict), ""]
    for name, found in known:
        if found["class"] == "expected failure":
            lines.append("- XFAIL %s (%s network), [known issue](%s): %s. Not verified: %s."
                         % (name, found["network"], found["issue"], found["reason"], found["unverified"]))
        elif found["class"] in expected_failures.UNEXPLAINED:
            lines.append("- %s (%s network): %s, not the [known issue](%s)." % (name, found["network"], found["class"], found["issue"]))
        else:
            lines.append("- XPASS %s (%s network) passed although a [known issue](%s) says that %s. "
                         "Review its entry in expected_failures.py." % (name, found["network"], found["issue"], found["reason"]))
    lines += ["- " + problem for problem in problems]
    lines += ["- skipped " + skip for record in records.values() for skip in record["skipped"] if accepted_skip(skip, entry["release"])]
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
    for name, found in known:
        if found["class"] in expected_failures.UNEXPLAINED:
            continue  # the problems below report the test
        text = "%s (%s network): %s (%s)" % (name, found["network"], found["class"], found["issue"])
        level = "notice" if found["class"] == "expected failure" else "warning"
        print(("::" + level + " title=%s::%s" if os.environ.get("CI") else "%s: %s") % (heading, text), flush=True)
    for problem in problems:
        print(("::error title=%s::%s" if os.environ.get("CI") else "%s: %s") % (heading, problem), flush=True)


# --- Commands --------------------------------------------------------------

def summarize(text):
    """Add to the summary page of the workflow run."""
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(text + "\n")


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
                          ("run", "run the chosen tests here"), ("job", "run one job of a plan")):
        child = commands.add_parser(command, help=text)
        if command == "job":
            child.add_argument("json", help="one entry of the plan")
            child.add_argument("--output", help="write the results to this file, and what failed tests saved beside it")
            continue
        child.add_argument("words", nargs="*", help="smoke, all, the first word of a topic, or a test name pattern")
        if command != "run":
            child.add_argument("--changed", metavar="BASE", help="what a pull request onto BASE runs")
        child.add_argument("--release", action="append", help="Ceph release, older+newer for a test of two releases, or all; "
                           "default " + RELEASES[0] + " and every pair of the chosen tests")
        child.add_argument("--source", choices=("pruned", "upstream"), default="pruned")
        child.add_argument("--network", choices=("default", "host", "bridge"), default="",
                           help="one network mode; without it a test runs in each of its modes")
        if command == "plan":
            child.add_argument("--runner", default=RUNNER)
            child.add_argument("--also", nargs=2, action="append", default=[], metavar=("TEST", "RELEASE"),
                               help="one more test, on a release of its own")
            child.add_argument("--discovery", action="store_true",
                               help="tell the failures in expected_failures.py from new ones")
    args = parser.parse_args(argv)
    tests = find_tests()
    if args.command == "job":
        return 1 if run(json.loads(args.json), tests, args.output) else 0
    try:
        change = select_changed(changed_paths(args.changed), tests) if getattr(args, "changed", None) else None
        chosen = change.chosen if change else select(args.words, tests)
        releases = expand(args.release, chosen)
        places = homes(chosen, releases, args.source)
        groups = [] if args.command != "plan" else plan(chosen, tests, releases, args.network, args.source, args.runner)
        for word, release in args.also if args.command == "plan" else ():
            groups += plan(select([word], tests), tests, [release], args.network, args.source, args.runner)
    except ValueError as error:
        parser.error(str(error))
    if args.command == "list":
        for name in sorted(chosen, key=lambda name: (tests[name].topic, name)):
            print("%-32s %-60s %s" % (tests[name].topic, name, chosen[name]))
        print("%d tests" % len(chosen))
        if change and (text := remarks(change, tests)):
            print("\n" + text)
        return 0
    if args.command == "run":
        if not chosen:
            parser.error("name the tests to run")
        for name in chosen:
            if name in FIXED:
                print("%s always runs Ceph %s" % (name, release_name(*FIXED[name])), flush=True)
        failed = [run(job(names, "%d tests" % len(names), release, args.network, source), tests)
                  for (release, source), names in places.items()]
        return 1 if any(failed) else 0
    entries = matrix(groups)
    if args.discovery:
        entries = [{**entry, "discovery": True} for entry in entries]
    write_output("jobs", json.dumps(entries))
    if change and (text := remarks(change, tests)):
        summarize("### About this plan\n\n" + text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
