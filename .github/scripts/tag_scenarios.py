#!/usr/bin/env python3
"""Discover, compile-check and execute source-owned Go test tag profiles.

Build tags own the complete runtime inventory and source metadata owns its
upper time bounds. An explicit sampled parent selection remains within that
compiled inventory, records its partial scope and may lower the time bound.
"""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import contextlib
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

import go_test_log
import registry_pull
import run_image_matrix as images
import runner_stall


ROOT = Path(__file__).resolve().parents[2]
CATEGORIES = ("code", "environment", "short", "topology", "multicluster", "recovery")
RUNTIME_CATEGORIES = tuple(category for category in CATEGORIES if category != "code")
CAPABILITY_TAGS = ("integration", "auth", "features", "topology", "hostnetwork", "multicluster", "diagnostics")
CHECKERS = {
    "quiescence": ("check_scenario_quiescence", "TestMultiClusterCephFSOriginalProcessQuiescence"),
    "recovery": ("check_scenario_recovery", "TestMultiClusterCephFSOriginalProcessQuiescenceRecovery"),
    "receivers": ("check_scenario_receivers", "TestMultiClusterRBDReceiverReadiness"),
}
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*\Z")
# Published role images, in the order of their CEPH_TEST_* variables. A Ceph
# batch that declares no image-roles gets all five dependency roles; an
# optional role (mgr-modules) only by declaring it.
DEFAULT_IMAGE_ROLES = ("essential", "client", "cephfs", "rbd-aux", "rgw")
IMAGE_ROLES = DEFAULT_IMAGE_ROLES + ("mgr-modules",)
# Docker network modes a test can declare with networkModes(t, ...).
NETWORKS = ("host", "bridge")
NETWORK_SCOPES = ("default", "all")
# Themes of the representative set (//ci: representative=<theme>) that the
# periodic campaign repeats; the set must cover every theme.
REPRESENTATIVE_THEMES = ("topology", "auth", "mirroring", "recovery", "flaky")
# Native target architectures of a plan. Every required category runs on
# the default; another architecture runs only the batches whose //ci: line
# declares it (architecture=<goarch>), its qualification cohort, so the
# default architecture's acceptance stays independently attributable.
GOOS = "linux"
DEFAULT_GOARCH = "amd64"
ARCHITECTURE_COHORTS = ("arm64",)
GOARCHES = (DEFAULT_GOARCH, *ARCHITECTURE_COHORTS)
# Bounds of one representative campaign: repetitions of each batch, matrix
# jobs (GitHub allows 256 per matrix) and summed job-timeout minutes.
MAX_REPETITIONS = 10
MAX_CAMPAIGN_JOBS = 100
MAX_CAMPAIGN_MINUTES = 3000
DURATION = re.compile(r"([1-9][0-9]*)(ms|s|m|h)\Z")
SCHEMA = "ceph-tag-scenarios/v1"
DISPATCH_SCHEMA = "ceph-tag-dispatch/v1"
# The matrix fields that identify a dispatched entry; the other fields are
# the profile's own and stay in tag-plan.json.
DISPATCH_FIELDS = ("id", "name", "category", "batch", "package", "network", "tests", "repetition",
                   "artifact_suffix", "job_timeout")
# Workflow metadata that binds a dispatch inventory to its caller and attempt.
DISPATCH_CONTEXT = (("repository", "GITHUB_REPOSITORY"), ("sha", "GITHUB_SHA"), ("run_id", "GITHUB_RUN_ID"),
                    ("run_attempt", "GITHUB_RUN_ATTEMPT"), ("category", "SCENARIO_CATEGORY"),
                    ("release", "SCENARIO_RELEASE"))
# Bounds of the two preparation phases. Module preparation is the only phase
# that reaches the network; the compile then reads the module cache.
MODULES_TIMEOUT_SECONDS = 300
COMPILE_TIMEOUT_SECONDS = 180
GO_EXECUTION_ENV = {"CGO_ENABLED": "0", "GOFLAGS": "-mod=readonly", "GOWORK": "off"}
# Native execution formats: the go test driver, or the compile phase's test
# binary run directly (run --binary).
GO_TEST, TEST_BINARY = "go-test", "test-binary"
EXECUTIONS = (GO_TEST, TEST_BINARY)
# The directory, under a native run's output, that Go's -artifacts flag
# fills with each test's retained ArtifactDir.
TEST_ARTIFACTS = "test-artifacts"
# GitHub's limit of a job's timeout-minutes on a hosted runner.
MAX_JOB_TIMEOUT = 360
# A release candidate runs the parent tests that failed in a native run once
# more, in the same job, when the first run proves which tests failed and
# that every other test passed (docs/contributing/ci.md, "Release retry" and
# "Runner storage stalls").
RETRY_SCHEMA = SCHEMA + "/retry"
RETRYABLE = ("native-test-failure", "native-registry-transport")
# The margin of the retry budget for the steps after the native phase.
RETRY_MARGIN_SECONDS = 300
# How long a retry waits for the first run's labelled containers to go.
RETRY_SETTLE_SECONDS = 120
# The integration test packages: ./internal/integration and the test packages
# under it. Their runtime profiles need Ceph, and internal/tools/batchselect
# analyses their batches together with the shared harness, whose
# declarations join each graph. The bound covers the first run, which
# compiles the export data of every dependency.
INTEGRATION_ROOT = "./internal/integration"
INTEGRATION_HARNESS = ("internal/integration/harness",)
# Experiment case packages: cross-build characterizations and upstream bug
# reproducers, one package per case directory.
EXPERIMENTS_ROOT = INTEGRATION_ROOT + "/experiments"
DECLARATION_TIMEOUT_SECONDS = 600


def integration_package(package):
    """Whether package is an integration test package."""
    return package == INTEGRATION_ROOT or package.startswith(INTEGRATION_ROOT + "/")
# The files that a build reads from each package that go list -deps -test
# reports. The test variants of the profile's package already carry its test
# files; the Test* fields of a dependency are not part of this build.
BUILD_FILE_FIELDS = ("GoFiles", "CgoFiles", "CFiles", "CXXFiles", "MFiles", "HFiles", "FFiles", "SFiles",
                     "SwigFiles", "SwigCXXFiles", "SysoFiles", "EmbedFiles")
GO_PLATFORMS = frozenset((
    "aix", "android", "darwin", "dragonfly", "freebsd", "illumos", "ios", "js", "linux", "netbsd",
    "openbsd", "plan9", "solaris", "wasip1", "windows", "386", "amd64", "arm", "arm64", "loong64",
    "mips", "mipsle", "mips64", "mips64le", "ppc64", "ppc64le", "riscv64", "s390x", "wasm",
))
GO_TOOL_TAGS = frozenset(("cgo", "gc", "gccgo", "unix", "race", "msan", "asan", "boringcrypto"))
# The verbose result lines of one test or subtest; scenario_history.py reads
# the same lines for per-test durations.
RUN_LINE = go_test_log.RUN_LINE
RESULT_LINE = go_test_log.RESULT_LINE
# go test -v names the test whose output follows.
TEST_MARKER = re.compile(r"=== (?:RUN|CONT|NAME|PAUSE)\s+(Test\S+)\s*")
# Ceph bug compatibility tags (docs/guides/bug-compatibility.md) select
# an implementation path, never tests. Only an explicit, registered selection
# enables one; discovery never collects them as capabilities.
BUG_TAG_PREFIX = "ceph_bug_"
BUG_TAG = re.compile(r"ceph_bug_[a-z0-9]+(?:_[a-z0-9]+)*\Z")
BUG_REGISTRY = ROOT / "docs/guides/bug-compatibility-tags.json"
BUG_REGISTRY_SCHEMA = "ceph-bug-compatibility-tags/v1"
BUG_STATUSES = ("supported", "retired")
# A file names a few bug tags at most; its branches are enumerated.
MAX_FILE_BUG_TAGS = 4
GO_BUILD_LINE = re.compile(r"^//go:build\s+(.+)$", re.MULTILINE)
NO_BUGS = {"registered": frozenset(), "retired": frozenset(), "selected": (), "conflicts": frozenset()}


def go_environment():
    # A nonempty GOFLAGS also overrides persisted GOENV flags such as -overlay.
    # Keep proxy/cache settings, Docker connectivity and supplied role images.
    return os.environ | GO_EXECUTION_ENV


def reserved_go_tag(value):
    return (value in GO_PLATFORMS or value in GO_TOOL_TAGS or re.fullmatch(r"go1\.[0-9]+", value) is not None
            or any(value.startswith(architecture + ".") for architecture in GO_PLATFORMS))


def bug_registry(document):
    """Validate the bug compatibility catalogue's machine-readable record."""
    if not isinstance(document, dict) or document.get("schema") != BUG_REGISTRY_SCHEMA:
        raise ValueError("bug compatibility registry has an unknown schema")
    if set(document) != {"schema", "tags", "conflicts"} or not isinstance(document["tags"], list) \
            or not isinstance(document["conflicts"], list):
        raise ValueError("bug compatibility registry needs exactly schema, tags and conflicts")
    entries = {}
    for entry in document["tags"]:
        if not isinstance(entry, dict) or set(entry) != {"tag", "tracker", "status", "sources"}:
            raise ValueError("bug compatibility entry needs exactly tag, tracker, status and sources")
        name = entry["tag"]
        if not isinstance(name, str) or not BUG_TAG.fullmatch(name):
            raise ValueError("bug compatibility tag must be ceph_bug_<id>: " + repr(name))
        if name in entries:
            raise ValueError("bug compatibility tag is registered twice: " + name)
        if not isinstance(entry["tracker"], str) or not re.fullmatch(r"https://\S+", entry["tracker"]):
            raise ValueError(name + ": bug compatibility entry needs its https tracker link")
        if entry["status"] not in BUG_STATUSES:
            raise ValueError(name + ": bug compatibility status is one of " + ", ".join(BUG_STATUSES))
        sources = entry["sources"]
        if entry["status"] == "supported" and (not isinstance(sources, list) or not sources):
            raise ValueError(name + ": a supported bug compatibility tag names its source files")
        if not isinstance(sources, list) or len(sources) != len(set(sources)) or any(
                not isinstance(path, str) or not path.endswith(".go") or Path(path).is_absolute()
                or ".." in Path(path).parts for path in sources):
            raise ValueError(name + ": bug compatibility sources are distinct repository Go files")
        entries[name] = entry
    conflicts = set()
    for pair in document["conflicts"]:
        if (not isinstance(pair, list) or len(pair) != 2 or pair[0] == pair[1]
                or any(name not in entries for name in pair)):
            raise ValueError("a bug compatibility conflict names two distinct registered tags")
        if frozenset(pair) in conflicts:
            raise ValueError("a bug compatibility conflict is declared twice")
        conflicts.add(frozenset(pair))
    return {"tags": entries, "conflicts": conflicts}


def bug_registry_sources(registry, root=ROOT):
    """Each supported tag's source files exist and name it in //go:build.

    Go accepts an unused tag, so the registry, not a successful build, ties
    a tag to the files it selects."""
    for name, entry in sorted(registry["tags"].items()):
        if entry["status"] != "supported":
            continue
        for path in entry["sources"]:
            try:
                text = (Path(root) / path).read_text(encoding="utf-8")
            except OSError:
                raise ValueError(name + ": registered source is missing: " + path) from None
            lines = GO_BUILD_LINE.findall(text)
            if len(lines) != 1 or name not in re.findall(r"[A-Za-z0-9_.]+", lines[0]):
                raise ValueError(name + ": registered source does not constrain on the tag: " + path)


# Directories Go itself ignores, plus fixture and third-party trees, hold no
# maintained build constraint.
BUG_SOURCE_SKIPPED_DIRECTORIES = frozenset({"testdata", "vendor", "node_modules"})
GO_LEGACY_BUILD_LINE = re.compile(r"^//\s*\+build\s+(.+)$")


def go_constraint_lines(text):
    """The //go:build and // +build lines of a Go file's leading comments.

    Only the header before the first declaration is a constraint; the same
    words in a later comment or string literal are not."""
    lines = []
    in_block = False
    for line in text.splitlines():
        stripped = line.strip()
        if in_block:
            in_block = "*/" not in stripped
            continue
        if not stripped:
            continue
        if stripped.startswith("/*"):
            in_block = "*/" not in stripped[2:]
            continue
        if not stripped.startswith("//"):
            break
        match = re.match(r"^//go:build\s+(.+)$", stripped) or GO_LEGACY_BUILD_LINE.match(stripped)
        if match:
            lines.append(match.group(1))
    return lines


def bug_retired_sources(registry, root=ROOT):
    """No maintained Go file still constrains on a retired tag.

    The test catalogue reads only test files and the planner only files that
    declare tests, so a production, platform or helper file would keep a
    retired tag unnoticed. Scan every Go file in the maintained tree, including
    inactive ones, and name each offending path."""
    retired = {name for name, entry in registry["tags"].items() if entry["status"] == "retired"}
    if not retired:
        return
    root = Path(root)
    found = []
    for directory, names, files in os.walk(root):
        names[:] = sorted(name for name in names if name not in BUG_SOURCE_SKIPPED_DIRECTORIES
                          and not name.startswith((".", "_")))
        for filename in sorted(files):
            if not filename.endswith(".go") or filename.startswith((".", "_")):
                continue
            path = Path(directory) / filename
            try:
                text = path.read_text(encoding="utf-8-sig")  # Go accepts one leading BOM
            except (OSError, UnicodeDecodeError):
                raise ValueError("Go source is unreadable: " + path.relative_to(root).as_posix()) from None
            words = {word for line in go_constraint_lines(text) for word in re.findall(r"[A-Za-z0-9_.]+", line)}
            found.extend(path.relative_to(root).as_posix() + " (" + name + ")" for name in sorted(retired & words))
    if found:
        raise ValueError("retired bug compatibility tag still constrains source: " + ", ".join(found))


def load_bug_registry(path=BUG_REGISTRY):
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError("bug compatibility registry is unreadable: " + str(error)) from None
    return bug_registry(document)


def bug_selection(registry, selection):
    """The explicit bug compatibility selection, validated before any build.

    Unknown, misspelled, retired, repeated or conflicting tags refuse the
    selection; no tag selects every ordinary path."""
    names = [name.strip() for name in selection.split(",") if name.strip()]
    if len(names) != len(set(names)):
        raise ValueError("bug compatibility selection names a tag twice")
    for name in names:
        if not name.startswith(BUG_TAG_PREFIX):
            raise ValueError("not a bug compatibility tag: " + name)
        entry = registry["tags"].get(name)
        if entry is None:
            raise ValueError("unregistered bug compatibility tag: " + name)
        if entry["status"] != "supported":
            raise ValueError("retired bug compatibility tag: " + name)
    for pair in sorted(registry["conflicts"], key=sorted):
        if pair <= set(names):
            raise ValueError("conflicting bug compatibility tags: " + ", ".join(sorted(pair)))
    return {"registered": frozenset(name for name, entry in registry["tags"].items() if entry["status"] == "supported"),
            "retired": frozenset(name for name, entry in registry["tags"].items() if entry["status"] != "supported"),
            "selected": tuple(sorted(names)), "conflicts": frozenset(registry["conflicts"])}


def file_bug_tags(file, bugs):
    """The bug compatibility tags in a file's constraint, all registered."""
    names = sorted(tag for tag in file["tags"] if tag.startswith(BUG_TAG_PREFIX))
    for name in names:
        if name in bugs["retired"]:
            raise ValueError(file["path"] + ": retired bug compatibility tag still guards a test: " + name)
        if name not in bugs["registered"]:
            raise ValueError(file["path"] + ": unregistered bug compatibility tag: " + name)
    if len(names) > MAX_FILE_BUG_TAGS:
        raise ValueError(file["path"] + ": a test file names more than " + str(MAX_FILE_BUG_TAGS)
                         + " bug compatibility tags")
    return names


def any_bug_branch(file, tags, bugs):
    """Whether tags compile the file under some selection of its bug tags.

    A file that only another selection compiles is the other path of a bug.
    Its tests must not disappear from the profile: discover proves that the
    inventory is the same under either selection."""
    names = file_bug_tags(file, bugs)
    base = {tag for tag in tags if not tag.startswith(BUG_TAG_PREFIX)}
    return any(evaluate(file["constraint"], base | {name for bit, name in enumerate(names) if mask >> bit & 1})
               for mask in range(1 << len(names)))


def evaluate(expression, tags):
    if expression is None:
        return True
    op = expression["op"]
    children = expression.get("children", [])
    if op == "tag":
        return expression["tag"] in tags
    if op == "not" and len(children) == 1:
        return not evaluate(children[0], tags)
    if op in ("and", "or") and len(children) == 2:
        left, right = (evaluate(child, tags) for child in children)
        return (left and right) if op == "and" else (left or right)
    raise ValueError("invalid Go build expression catalog")


def parse_metadata(file):
    rows = file.get("metadata", [])
    if len(rows) != 1:
        raise ValueError(file["path"] + ": runtime test needs exactly one //ci: metadata line")
    values = {}
    for word in rows[0].split():
        if word.count("=") != 1:
            raise ValueError(file["path"] + ": malformed CI metadata")
        key, value = word.split("=", 1)
        if (key not in ("timeout", "job-timeout", "checker", "case", "image-roles", "representative", "architecture")
                or key in values or not value):
            raise ValueError(file["path"] + ": unknown, duplicate or empty CI metadata")
        values[key] = value
    if not {"timeout", "job-timeout"} <= values.keys():
        raise ValueError(file["path"] + ": missing CI execution budget")
    duration = DURATION.fullmatch(values["timeout"])
    if duration is None:
        raise ValueError(file["path"] + ": invalid Go process timeout")
    seconds = int(duration[1]) * {"ms": .001, "s": 1, "m": 60, "h": 3600}[duration[2]]
    if not 1 <= seconds <= 6 * 3600:
        raise ValueError(file["path"] + ": process timeout is outside the runner budget")
    if not re.fullmatch(r"[1-9][0-9]{0,2}", values["job-timeout"]):
        raise ValueError(file["path"] + ": invalid job timeout")
    job_timeout = int(values["job-timeout"])
    if not 1 <= job_timeout <= MAX_JOB_TIMEOUT or seconds >= job_timeout * 60:
        raise ValueError(file["path"] + ": job timeout must exceed the process timeout")
    checker = values.get("checker", "none")
    case = values.get("case", "")
    if checker == "none":
        if case:
            raise ValueError(file["path"] + ": checker case requires a checker")
    else:
        if checker not in CHECKERS:
            raise ValueError(file["path"] + ": unknown completion checker")
        if not file.get("networks"):
            raise ValueError(file["path"] + ": a checker test takes its network mode from networkModes")
        for network in file["networks"]:
            checker_case(checker, network, case, file["path"])
        if file["tests"] != [CHECKERS[checker][1]]:
            raise ValueError(file["path"] + ": isolated checker must own only its original parent")
    representative = values.get("representative", "")
    if representative and representative not in REPRESENTATIVE_THEMES:
        raise ValueError(file["path"] + ": representative takes one of " + ", ".join(REPRESENTATIVE_THEMES))
    architecture = values.get("architecture", "")
    if architecture and architecture not in ARCHITECTURE_COHORTS:
        raise ValueError(file["path"] + ": architecture takes one of " + ", ".join(ARCHITECTURE_COHORTS))
    image_roles = None
    if "image-roles" in values:
        roles = values["image-roles"].split(",")
        if (any(role not in IMAGE_ROLES for role in roles) or len(roles) != len(set(roles))
                or "essential" not in roles):
            raise ValueError(file["path"] + ": image-roles must list distinct roles of "
                             + ",".join(IMAGE_ROLES) + ", essential included")
        image_roles = ",".join(role for role in IMAGE_ROLES if role in roles)
    return {"timeout": values["timeout"], "job_timeout": job_timeout,
            "retry_job_timeout": min(MAX_JOB_TIMEOUT, 2 * job_timeout),
            "checker": checker, "case": case, "image_roles": image_roles, "representative": representative,
            "architecture": architecture}


def checker_case(checker, network, kind, path="checker"):
    """The checker's case for one network mode and receipt kind of a batch.

    A checker validates one mode's run of its parent. The batch declares the
    receipt kind, if the checker has kinds, and its test declares the modes,
    so each matrix entry of the batch checks its own mode.
    """
    module = importlib.import_module(CHECKERS[checker][0])
    if checker == "receivers":
        case = network if not kind else ""
    else:
        case = "process-" + checker + "-" + network + "-" + kind
    if case not in (module.NETWORKS if checker == "receivers" else module.CASES):
        raise ValueError(path + ": unknown completion checker case")
    return case


def resolve_image_roles(profile):
    """Give a Ceph profile its declared roles, or all five; others get none."""
    declared = profile["image_roles"]
    if not profile["requires_ceph"]:
        if declared is not None:
            raise ValueError(profile["profile"] + ": image-roles needs a Ceph runtime profile")
        profile["image_roles"] = ""
    elif declared is None:
        profile["image_roles"] = ",".join(DEFAULT_IMAGE_ROLES)


def package_path(file):
    path = Path(file["path"])
    if path.is_absolute() or ".." in path.parts or not file["path"].endswith("_test.go"):
        raise ValueError("invalid source package path")
    parent = path.parent.as_posix()
    if not re.fullmatch(r"[A-Za-z0-9_./-]+", parent):
        raise ValueError("unsupported source package path")
    return "./" + parent if parent != "." else "."


def capability_tags(catalog):
    # Capability tags come from source too. Adding a new capability does not
    # require changing this runner, a Make selector or a workflow matrix.
    tags = set(CAPABILITY_TAGS)
    for file in catalog:
        if not file["tests"] or "ci_optional" in file["tags"] or "ci_sdk" in file["tags"]:
            continue
        if any(reserved_go_tag(tag) for tag in file["tags"]):
            raise ValueError(file["path"] + ": platform/toolchain tags cannot be forced as CI capability tags")
        suffixes = Path(file["path"]).name[:-len("_test.go")].split("_")[-2:]
        if file.get("metadata") and any(suffix in GO_PLATFORMS for suffix in suffixes):
            raise ValueError(file["path"] + ": platform-specific runtime files need a separate runner policy")
        tags.update(tag for tag in file["tags"] if tag not in ("all", "ci", "native_regression", "goceph")
                    and not tag.startswith("ci_") and not tag.startswith(BUG_TAG_PREFIX))
    return tuple(sorted(tags))


def native_tags(category, batch, capabilities=CAPABILITY_TAGS, bugs=()):
    return ",".join((*capabilities, "ci", "ci_" + category, "ci_batch", "ci_batch_" + batch, *bugs))


def same_inventory_under_bugs(catalog, package, tags, bugs, label):
    """Check that toggling each bug tag preserves the compiled test names.

    Paired tests can require different outcomes under the same name, such
    as a known failure on an affected build and success on an unaffected
    build. Skip toggles that would activate a declared conflict because
    bug_selection rejects those combinations."""
    names = sorted({name for file in catalog if file["tests"] and package_path(file) == package
                    for name in file_bug_tags(file, bugs)})
    if not names:
        return
    selected = set(tags)
    expected = selected_tests(catalog, package, ",".join(sorted(selected)))
    for name in names:
        toggled = selected ^ {name}
        if any(pair <= toggled for pair in bugs["conflicts"]):
            continue
        if selected_tests(catalog, package, ",".join(sorted(toggled))) != expected:
            raise ValueError(label + ": bug compatibility tag " + name + " changes the selected tests; "
                             "both paths must keep the same test names")


def discover(catalog, bugs=NO_BUGS):
    """Build profiles and reject missing/overlapping ownership before execution."""
    profiles, owners, aggregates, all_parents = {}, defaultdict(list), {}, defaultdict(set)
    sources, networks, network_tests = defaultdict(set), defaultdict(set), defaultdict(set)
    capabilities = capability_tags(catalog)
    selected_bugs = tuple(bugs["selected"])
    all_tags = {"all", *selected_bugs}
    for file in catalog:
        if not file["tests"]:
            if file.get("metadata"):
                raise ValueError(file["path"] + ": helper file must not declare CI test metadata")
            if file.get("networks"):
                raise ValueError(file["path"] + ": networkModes belongs in the file that declares the test")
            continue
        tags = set(file["tags"])
        package = package_path(file)
        file_bug_tags(file, bugs)
        if "ci_optional" in tags or "ci_sdk" in tags:
            if any_bug_branch(file, {"all"}, bugs):
                raise ValueError(file["path"] + ": optional or SDK test must require an explicit extra tag")
            continue
        category_tags = {tag for tag in tags if tag.startswith("ci_") and not tag.startswith("ci_batch_")}
        category_tags.discard("ci_batch")
        if category_tags - {"ci_" + category for category in CATEGORIES}:
            raise ValueError(file["path"] + ": unknown CI category tag")
        # Ordinary untagged tests remain in code-check and may execute cheaply
        # beside Dockerbridge fixtures; they do not own runtime batches.
        if not tags and not file.get("metadata"):
            continue
        if not category_tags:
            if any_bug_branch(file, set(capabilities) | {"ci"}, bugs):
                raise ValueError(file["path"] + ": required test is missing a CI category")
            if evaluate(file["constraint"], all_tags):
                for test in file["tests"]:
                    key = (package, test)
                    if key in aggregates:
                        raise ValueError("duplicate all-tag aggregate parent: " + str(key))
                    aggregates[key] = file
                    all_parents[package].add(test)
            continue
        if len(category_tags) != 1:
            raise ValueError(file["path"] + ": a test file must have one CI category")
        batches = {tag[len("ci_batch_"):] for tag in tags if tag.startswith("ci_batch_")}
        if not batches and not file.get("metadata") and any_bug_branch(file, {"all"}, bugs):
            if not evaluate(file["constraint"], all_tags):
                continue
            for test in file["tests"]:
                key = (package, test)
                if key in aggregates:
                    raise ValueError("duplicate all-tag aggregate parent: " + str(key))
                aggregates[key] = file
                all_parents[package].add(test)
            continue
        if len(batches) != 1 or not IDENTIFIER.fullmatch(next(iter(batches), "")):
            raise ValueError(file["path"] + ": a test file must have one valid CI batch")
        category, batch = next(iter(category_tags))[3:], next(iter(batches))
        profile_tags = native_tags(category, batch, capabilities, selected_bugs)
        active = evaluate(file["constraint"], set(profile_tags.split(",")))
        if not active and not any_bug_branch(file, set(profile_tags.split(",")), bugs):
            raise ValueError(file["path"] + ": declared profile excludes its test file")
        metadata = parse_metadata(file)
        key = (category, batch, package)
        profile = {"category": category, "batch": batch, "package": package,
                   "tags": profile_tags, **metadata}
        if key in profiles and profiles[key] != profile:
            raise ValueError(file["path"] + ": one batch has conflicting budgets, checker scope or image roles")
        profiles[key] = profile
        sources[key].add(file["path"])
        if file.get("networks"):
            networks[key].add(tuple(file["networks"]))
            network_tests[key].update(file.get("network_tests", ()))
        if not active:
            # The other path of a bug: its batch lists it as a source, and
            # the active path owns the same tests.
            continue
        for test in file["tests"]:
            owners[(package, test)].append((key, file, metadata))
            if evaluate(file["constraint"], all_tags):
                all_parents[package].add(test)
    if not profiles:
        raise ValueError("no required tagged runtime profiles were found")
    for key, assignments in owners.items():
        if len(assignments) == 1 and key not in aggregates:
            if not evaluate(assignments[0][1]["constraint"], all_tags):
                raise ValueError(assignments[0][1]["path"] + ": required test is missing from the all tag")
            continue
        checker_names = {assignment[2]["checker"] for assignment in assignments}
        if len(checker_names) != 1 or "none" in checker_names or key not in aggregates:
            raise ValueError("overlapping runtime parent ownership: " + str(key))
        checker = next(iter(checker_names))
        module = importlib.import_module(CHECKERS[checker][0])
        expected = set(module.NETWORKS if checker == "receivers" else module.CASES)
        actual = [checker_case(checker, network, assignment[2]["case"])
                  for assignment in assignments for network in assignment[1]["networks"]]
        if len(actual) != len(set(actual)) or set(actual) != expected:
            raise ValueError("isolated checker scopes do not cover the original aggregate: " + str(key))
    if set(aggregates) - set(owners):
        raise ValueError("all-tag aggregate has no required runtime owner: " + str(sorted(set(aggregates) - set(owners))))
    # Evaluate every profile against every source file. Metadata is an assertion
    # about compiled ownership, not a second manual test-name selector.
    for profile in profiles.values():
        selected = set(profile["tags"].split(","))
        for file in catalog:
            if not file["tests"] or package_path(file) != profile["package"]:
                continue
            if not evaluate(file["constraint"], selected):
                continue
            if "ci_optional" in file["tags"] or "ci_sdk" in file["tags"]:
                raise ValueError(file["path"] + ": optional test leaked into a required profile")
            if file["tags"]:
                own = (profile["category"], profile["batch"], profile["package"])
                if any(not any(assignment[0] == own and assignment[1]["path"] == file["path"]
                               for assignment in owners[(profile["package"], test)]) for test in file["tests"]):
                    raise ValueError(file["path"] + ": test tags overlap another runtime profile")
        same_inventory_under_bugs(catalog, profile["package"], selected, bugs,
                                  profile["category"] + "/" + profile["batch"])
    for package in sorted({profile["package"] for profile in profiles.values()}):
        same_inventory_under_bugs(catalog, package, all_tags, bugs, "all/" + package)
    # A file that declares only testify suite methods is test code of the
    # batches whose tests run that suite, so a change to it selects them.
    suite_owners = defaultdict(set)
    for file in catalog:
        for test, kinds in file.get("suite_runs", {}).items():
            for key, _, _ in owners.get((package_path(file), test), ()):
                for kind in kinds:
                    suite_owners[(package_path(file), kind)].add(key)
    for file in catalog:
        if file["tests"]:
            continue
        for case in file.get("suite_cases", ()):
            for key in suite_owners[(package_path(file), case.split(".", 1)[0])]:
                sources[key].add(file["path"])
    result = [profiles[key] for key in sorted(profiles)]
    for key in sorted(profiles):
        # The files that declare the batch's tests or its suite methods;
        # shared helpers are not listed because every batch compiles them.
        profiles[key]["sources"] = sorted(sources[key])
        profiles[key]["networks"] = batch_networks(key, networks[key])
        profiles[key]["network_tests"] = sorted(network_tests[key])
    for profile in result:
        profile["profile"] = profile["category"] + "/" + profile["batch"] + "/" + profile["package"][2:].replace("/", "-")
        suffix = hashlib.sha256(profile["profile"].encode()).hexdigest()[:8]
        profile["id"] = (profile["category"] + "-" + profile["batch"])[:70] + "-" + suffix
        profile["requires_ceph"] = integration_package(profile["package"]) and profile["category"] != "code"
        profile["bug_compatibility"] = list(selected_bugs)
        resolve_image_roles(profile)
    return {"schema": SCHEMA, "coverage_scope": "required", "include": result,
            "required_parents": {package: sorted(names) for package, names in sorted(all_parents.items())},
            "required_executions": sum(len(assignments) for assignments in owners.values()),
            "required_profiles": len(result), "capability_tags": list(capabilities),
            "bug_compatibility": list(selected_bugs)}


def batch_networks(key, declared):
    """The network modes of a batch: its test files that declare modes
    declare the same ones, so the batch has one default mode."""
    if not declared:
        return []
    if len(declared) != 1:
        raise ValueError("/".join(key[:2]) + ": the test files of a batch declare different networkModes")
    modes = list(next(iter(declared)))
    if any(mode not in NETWORKS for mode in modes) or len(modes) != len(set(modes)):
        raise ValueError("/".join(key[:2]) + ": networkModes takes distinct modes of " + ", ".join(NETWORKS))
    return modes


def network_matrix(profiles, scope):
    """One matrix entry per profile and network mode of the scope.

    The default scope runs a batch's first mode, as pull requests do; the all
    scope also runs the others. The default entry runs the whole batch and
    keeps the profile's name and ID, so its job and artifact names do not
    change; another mode's entry runs only the tests that declare modes.
    """
    if scope not in NETWORK_SCOPES:
        raise ValueError("unknown network scope")
    entries = []
    for profile in profiles:
        modes = profile.get("networks") or [""]
        for index, mode in enumerate(modes if scope == "all" else modes[:1]):
            entry = {**profile, "network": mode, "name": profile["batch"], "tests": "",
                     "repetition": "1", "artifact_suffix": ""}
            if index:
                entry["name"] += " (" + mode + ")"
                entry["id"] = profile["id"] + "-" + mode
                entry["tests"] = ",".join(profile["network_tests"])
            entries.append(entry)
    return entries


def periodic_matrix(catalog, profiles, release):
    """Partition each full-mode network entry into runnable and documented parents."""
    import periodic_contracts

    if release not in images.ROLE_IMAGES:
        raise ValueError("unknown Periodic representative")
    entries = network_matrix(profiles, "all")
    if not periodic_contracts.has_release_limits(release):
        return entries, []
    runtime, excluded = [], []
    for entry in entries:
        parents = (entry["tests"].split(",") if entry["tests"] else
                   selected_tests(catalog, entry["package"], entry["tags"]))
        limits = periodic_contracts.release_exclusions(release, entry["batch"], parents)
        if limits:
            excluded.extend(dict(row, release=release, batch=entry["batch"], network=entry["network"],
                                 id=entry["id"]) for row in limits)
            remaining = sorted(set(parents) - {row["parent"] for row in limits})
            if not remaining:
                continue
            if entry["checker"] != "none":
                raise ValueError("Periodic cannot split a checker contract")
            entry["tests"] = ",".join(remaining)
        runtime.append(entry)
    return runtime, excluded


def dispatch_order(entries, category, slots, workflow):
    """Use declared job budgets as a duration proxy for bounded Short."""
    if workflow == "Short" and category == "short" and 0 < slots < len(entries):
        return sorted(entries, key=lambda entry: entry["job_timeout"], reverse=True)
    return entries


def dispatch_inventory(report, runtime, networks, repetitions, environment=None):
    """The expanded matrix that is sent to GitHub, as a versioned document.

    It is built from the same runtime value as the matrix output, after
    network and repetition expansion and their budget checks, so the base plan
    alone cannot stand for it: tag-plan.json records the selected profiles,
    not the network scope or the repetitions. An empty selection is a valid
    inventory with count 0; a failed expansion raises before this is built."""
    environment = os.environ if environment is None else environment
    return {"schema": DISPATCH_SCHEMA, "networks": networks, "repetitions": repetitions,
            "selected_profiles": len(report["include"]),
            "context": {key: environment.get(name) or None for key, name in DISPATCH_CONTEXT},
            "count": len(runtime),
            "entries": [{field: entry[field] for field in DISPATCH_FIELDS} for entry in runtime]}


def select_required_plan(plan, category=None):
    """Select one workflow's matrix without narrowing required coverage facts."""
    if category is None:
        return dict(plan)
    if category not in RUNTIME_CATEGORIES:
        raise ValueError("unsupported required runtime category")
    selected = [profile for profile in plan["include"] if profile["category"] == category]
    if not selected:
        raise ValueError("requested required runtime category is empty")
    return {**plan, "include": selected, "required_include": plan["include"],
            "selected_category": category, "selected_profiles": len(selected)}


def partition_runtime_batches(report, available, include, exclude):
    """Split a category's dispatched batches while retaining its source inventory."""
    batches = set((include or exclude).split(","))
    unknown = batches - {profile["batch"] for profile in available}
    if unknown:
        raise ValueError("unknown runtime batch(es): " + ", ".join(sorted(unknown)))
    selection = [profile for profile in report["include"] if (profile["batch"] in batches) == bool(include)]
    return {**report, "include": selection, "selected_profiles": len(selection)}


def select_representative_plan(plan):
    """The batches that declare a representative theme, across categories.

    The representative campaign repeats only these. Scheduled Periodic
    samples batches. A manual full matrix covers all required batches."""
    selected = [profile for profile in plan["include"] if profile.get("representative")]
    missing = sorted(set(REPRESENTATIVE_THEMES) - {profile["representative"] for profile in selected})
    if missing:
        raise ValueError("the representative set lacks the theme(s) " + ", ".join(missing))
    if any(profile["category"] == "code" for profile in selected):
        raise ValueError("a code batch cannot be representative")
    return {**plan, "include": selected, "required_include": plan["include"], "selected_scope": "representative",
            "selected_profiles": len(selected)}


def select_architecture_plan(plan, goarch):
    """The qualification cohort of a native architecture other than the
    default: the batches that declare it, across categories.

    The cohort claims only its own batches on that architecture; the
    category workflows keep the default architecture's acceptance."""
    if goarch not in ARCHITECTURE_COHORTS:
        raise ValueError("an architecture cohort needs one of " + ", ".join(ARCHITECTURE_COHORTS)
                         + "; " + DEFAULT_GOARCH + " acceptance is the ordinary categories")
    selected = [profile for profile in plan["include"] if profile.get("architecture") == goarch]
    if not selected:
        raise ValueError("no batch declares the " + goarch + " architecture cohort")
    if any(profile["category"] == "code" for profile in selected):
        raise ValueError("a code batch cannot be an architecture cohort")
    return {**plan, "coverage_scope": "architecture", "include": selected, "required_include": plan["include"],
            "selected_scope": "architecture", "selected_profiles": len(selected)}


def target_matrix(entries, goarch):
    """Each matrix entry with the native architecture its job must build and
    run on; the compile phase refuses a runner of another architecture."""
    if goarch not in GOARCHES:
        raise ValueError("unsupported target architecture " + str(goarch))
    return [{**entry, "goarch": goarch} for entry in entries]


def repeat_matrix(entries, repetitions):
    """Each matrix entry once per repetition, with its repetition ID.

    Every attempt is its own job on a fresh runner with its own artifact
    names; the profile ID stays the entry's, so history rows of one batch
    differ only by repetition ID. The campaign is bounded in jobs and in
    summed job budgets."""
    if not isinstance(repetitions, int) or not 1 <= repetitions <= MAX_REPETITIONS:
        raise ValueError("repetitions must be 1 to " + str(MAX_REPETITIONS))
    if repetitions == 1:
        return entries
    # Repetition-major order spreads one batch's attempts over the run.
    repeated = [{**entry, "repetition": str(index), "artifact_suffix": "-r" + str(index),
                 "name": entry["name"] + " #" + str(index)}
                for index in range(1, repetitions + 1) for entry in entries]
    if len(repeated) > MAX_CAMPAIGN_JOBS:
        raise ValueError("the campaign would run " + str(len(repeated)) + " jobs; the bound is "
                         + str(MAX_CAMPAIGN_JOBS))
    minutes = sum(entry["job_timeout"] for entry in repeated)
    if minutes > MAX_CAMPAIGN_MINUTES:
        raise ValueError("the campaign's job budgets sum to " + str(minutes) + " minutes; the bound is "
                         + str(MAX_CAMPAIGN_MINUTES))
    return repeated


RELEASE_SCOPES = ("all", "others", "rehearsal")
# What a promotion rehearsal runs instead of the release matrix: one category
# on the current release, beside the environment caller. It exercises the
# candidate record and the reuse decision, not the coverage of a release.
REHEARSAL_CATEGORY = "multicluster"
# Runner budgets, measured with ci_measurements.py (docs/contributing/ci.md,
# "Runner budget"). A job that waited for a runner started when 39 of this
# account's jobs ran, so 40 hosted jobs run at once, across every repository
# of the account.
#
# The Release matrix gates a release during a merge window, so it takes
# every runner except OTHER_REPOSITORY_RUNNERS, which stay free for the
# account's other repositories; it leaves none for this repository's pull
# requests. Its share is divided between the release callers in proportion
# to RELEASE_CALLER_RUNNER_MINUTES, the runner time one caller of each
# category took, so that the callers of a run end at about the same time.
#
# Periodic searches for flaky tests and must never take the account: its
# full matrix runs PERIODIC_CALLERS release callers at once with
# PERIODIC_MAX_PARALLEL runtime jobs each, and every mode together stays
# within PERIODIC_RUNNERS. The full matrix and the representative campaign
# run in separate concurrency groups (PERIODIC_GROUP_SUFFIX), so that neither
# replaces the other's waiting run; a run of each can be in progress at once
# and periodic_runner_budget adds the groups up.
#
# A pull request has no reserved share. Its runtime caller of each category
# runs at most PULL_REQUEST_MAX_PARALLEL jobs at once. The category budget
# excludes the separate Required Short job, which can use one more runner.
RUNNER_LIMIT = 40
OTHER_REPOSITORY_RUNNERS = 8
RELEASE_CALLER_RUNNER_MINUTES = {"short": 325, "topology": 335, "multicluster": 195, "recovery": 230}
ENVIRONMENT_MAX_PARALLEL = 1
PERIODIC_RUNNERS = 8
PERIODIC_CALLERS = 4
PERIODIC_MAX_PARALLEL = 1
CAMPAIGN_MAX_PARALLEL = 3
# A storage qualification dispatch and the daily sample share the full
# matrix's group, so they wait for it instead of adding to it.
STORAGE_MAX_PARALLEL = 5
SAMPLE_MAX_PARALLEL = 1
PERIODIC_GROUP_SUFFIX = {"full": "", "representative": "-campaign", "storage": "", "sample": ""}
PULL_REQUEST_MAX_PARALLEL = {"short": 8, "topology": 3, "multicluster": 2, "recovery": 2, "environment": 1}
PULL_REQUESTS_AT_ONCE = 2
ALLOCATIONS = ("release", "periodic")


def release_max_parallel(releases=None, share=None, minutes=None):
    """max-parallel of a Release matrix caller of each category.

    The share (every runner but OTHER_REPOSITORY_RUNNERS) less the
    environment caller is split evenly between the releases, and a release's
    part between its callers in proportion to minutes, the runner time of
    one caller per category. Whole runners go by largest remainder, ties in
    category order, and every caller keeps at least one."""
    releases = len(images.qualifying_versions()) if releases is None else releases
    share = RUNNER_LIMIT - OTHER_REPOSITORY_RUNNERS if share is None else share
    minutes = RELEASE_CALLER_RUNNER_MINUTES if minutes is None else minutes
    categories = [category for category in RUNTIME_CATEGORIES if category != "environment"]
    if sorted(minutes) != sorted(categories) or any(value <= 0 for value in minutes.values()):
        raise ValueError("runner minutes must be positive for exactly the release-bound categories")
    if releases < 1:
        raise ValueError("no release to allocate runners to")
    part = (share - ENVIRONMENT_MAX_PARALLEL) // releases
    if part < len(categories):
        raise ValueError("a share of " + str(share) + " runners leaves a release's " + str(len(categories))
                         + " callers fewer than one runner each")
    total = sum(minutes.values())
    exact = {category: part * minutes[category] / total for category in categories}
    caps = {category: max(1, int(exact[category])) for category in categories}
    # Raising a caller to its minimum of one can use more than the floors
    # did; the callers with the most runners then give the excess back.
    while sum(caps.values()) > part:
        caps[max(categories, key=lambda category: (caps[category], -categories.index(category)))] -= 1
    by_remainder = sorted(categories, key=lambda category: (-(exact[category] - int(exact[category])),
                                                            categories.index(category)))
    for category in by_remainder[:part - sum(caps.values())]:
        caps[category] += 1
    return caps


def selected_releases(scope, allocation, current=None):
    """Select independently of the generated callers so a lost line fails coverage."""
    if scope not in RELEASE_SCOPES:
        raise ValueError("unknown release scope")
    if allocation not in ALLOCATIONS:
        raise ValueError("unknown runner allocation")
    current = images.RELEASE if current is None else current
    if current not in images.qualifying_versions():
        raise ValueError("current release " + current + " is not a supported release")
    rows = images.release_rows(qualification=allocation == "release")
    return {release: codename for release, codename, _ in rows
            if scope == "all" or (scope == "others" and release != current)
            or (scope == "rehearsal" and release == current)}


def release_matrix(scope, check_prefix, current=None, allocation="release"):
    """One caller per selected line and category, plus a separate environment job."""
    selected = selected_releases(scope, allocation, current)
    caps = release_max_parallel() if allocation == "release" else None
    if scope == "rehearsal" and caps:
        caps = dict.fromkeys(caps, RUNNER_LIMIT - OTHER_REPOSITORY_RUNNERS - ENVIRONMENT_MAX_PARALLEL)
    entries = []
    for release, codename in selected.items():
        for category in RUNTIME_CATEGORIES:
            if category != "environment" and (scope != "rehearsal" or category == REHEARSAL_CATEGORY):
                entries.append({"release": release, "codename": codename, "category": category,
                                "title": codename.capitalize() + " " + category,
                                "check_name": check_prefix + " " + codename + " " + category,
                                "max_parallel": caps[category] if caps else PERIODIC_MAX_PARALLEL})
    return entries


def runner_budget(entries):
    """The runners that the Release matrix callers entries and the
    environment caller hold at most at once, against the account's limit
    less what stays free for its other repositories."""
    used = sum(entry["max_parallel"] for entry in entries) + ENVIRONMENT_MAX_PARALLEL
    available = RUNNER_LIMIT - OTHER_REPOSITORY_RUNNERS
    return {"runners": used, "available": available, "passed": used <= available}


def periodic_runner_budget(entries, campaign=None, groups=None, storage=None, callers=None):
    """The runners that Periodic holds at most at once, over all its
    concurrency groups, against PERIODIC_RUNNERS.

    Each mode (the full matrix, which runs callers of the release callers
    entries at once beside the environment caller; the representative
    campaign with max-parallel campaign; a storage qualification dispatch
    with max-parallel storage; the daily sample) runs in the group that its
    suffix in groups names. A group runs one run at a time and lets the next
    wait, so modes that share a group hold the larger of their budgets, and
    separate groups add up."""
    campaign = CAMPAIGN_MAX_PARALLEL if campaign is None else campaign
    storage = STORAGE_MAX_PARALLEL if storage is None else storage
    callers = PERIODIC_CALLERS if callers is None else callers
    groups = PERIODIC_GROUP_SUFFIX if groups is None else groups
    largest = sorted((entry["max_parallel"] for entry in entries), reverse=True)[:callers]
    modes = {"full": sum(largest) + ENVIRONMENT_MAX_PARALLEL, "representative": campaign, "storage": storage,
             "sample": SAMPLE_MAX_PARALLEL}
    held = {}
    for mode, runners in modes.items():
        held[groups[mode]] = max(held.get(groups[mode], 0), runners)
    used = sum(held.values())
    return {"runners": used, "available": PERIODIC_RUNNERS, "modes": modes,
            "groups": {"periodic" + suffix: runners for suffix, runners in held.items()},
            "passed": used <= PERIODIC_RUNNERS}


def pull_request_budget(limits=None):
    """Check the combined category limits against each PR's share of runners.

    Required Short runs outside these category limits."""
    limits = PULL_REQUEST_MAX_PARALLEL if limits is None else limits
    used = sum(limits.values())
    available = (RUNNER_LIMIT - OTHER_REPOSITORY_RUNNERS) // PULL_REQUESTS_AT_ONCE
    return {"runners": used, "available": available,
            "passed": sorted(limits) == sorted(RUNTIME_CATEGORIES) and min(limits.values()) >= 1 and used <= available}


def releases_report(plan, scope, check_prefix, allocation="release", catalog=None):
    """Prove coverage and runner bounds, accounting for Periodic exclusions.

    The default network covers all parents. Only a reason for every one
    of them can remove a profile from the expected cells.
    """
    entries = release_matrix(scope, check_prefix, allocation=allocation)
    releases = list(selected_releases(scope, allocation))
    callers = [(entry["release"], entry["category"]) for entry in entries]
    environment = [(None, "environment")] if scope != "others" else []
    if scope == "rehearsal":
        # A rehearsal claims no release coverage: it covers what it runs.
        expected = runtime_cells(plan, [(images.RELEASE, REHEARSAL_CATEGORY)] + environment)
    else:
        expected = required_cells(plan, releases)
    # A duplicated source profile cannot justify duplicate execution.
    expected = Counter({cell: 1 for cell in expected})
    if scope == "others":
        expected = expected - runtime_cells(plan, [(None, "environment")])
    actual = runtime_cells(plan, callers + environment)
    exclusions = []
    if allocation == "periodic":
        catalog = load_catalog() if catalog is None else catalog
        for release in releases:
            profiles = [p for p in plan["include"] if (release, p["id"]) in expected]
            runtime, omitted = periodic_matrix(catalog, profiles, release)
            exclusions.extend(omitted)
            dispatched = {entry["profile"] for entry in runtime}
            for profile in profiles:
                cell = (release, profile["id"])
                if profile["profile"] not in dispatched:
                    del actual[cell]
                excluded = {row["parent"] for row in omitted if row["id"] == profile["id"]}
                if excluded and excluded == set(selected_tests(catalog, profile["package"], profile["tags"])):
                    del expected[cell]
    difference = coverage_difference(expected, actual)
    budget = periodic_runner_budget(entries) if allocation == "periodic" else runner_budget(entries)
    references = release_images(releases)
    return {"schema": SCHEMA, "scope": scope, "allocation": allocation, "include": entries, "releases": releases,
            "cells": sum(expected.values()), "runner_budget": budget, "images": references,
            "coverage": {"cells": sum(expected.values()), "callers": len(entries) + len(environment),
                         "digest": coverage_digest(expected, references, exclusions)},
            **({"release_exclusions": exclusions} if allocation == "periodic" else {}),
            "passed": not difference["missing"] and not difference["extra"] and budget["passed"], **difference}


def release_images(releases):
    """The image references that the matrix of releases pulls: each
    release's official image and its published role images."""
    return {release: {"official": images.ROLE_IMAGES[release],
                      "roles": images.image_references("official", "roles", release)}
            for release in releases}


def coverage_digest(cells, references, exclusions=()):
    """One digest of what a release matrix covers: every required cell
    (release, profile ID) with its multiplicity and every image reference.
    Two matrices with the same digest ran the same profiles on the same
    releases with the same image references. A profile ID hashes the category,
    batch name and package only. Periodic also binds its excluded parents
    and networks. Tests and budgets can otherwise change independently."""
    canonical = {"cells": sorted([release or "", profile, count] for (release, profile), count in cells.items()),
                 "images": references}
    if exclusions:
        canonical["release_exclusions"] = exclusions
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def runtime_cells(plan, callers):
    """The multiset of (release, profile ID) runtime cells that callers run.

    Each caller is (release, category) as a tagged-runtime caller passes it.
    An environment profile needs no Ceph release, so its cell has none.
    """
    cells = Counter()
    for release, category in callers:
        if category != "environment" and release not in images.ROLE_IMAGES:
            raise ValueError("caller release " + str(release) + " is not a supported release")
        for profile in select_required_plan(plan, category)["include"]:
            cells[(None if category == "environment" else release, profile["id"])] += 1
    return cells


def required_cells(plan, releases):
    """Every release-bound required profile on each release, and every
    environment profile once."""
    callers = [(release, category) for release in releases
               for category in RUNTIME_CATEGORIES if category != "environment"]
    return runtime_cells(plan, callers + [(None, "environment")])


def coverage_difference(required, actual):
    """Missing and extra cells of actual against required, as sorted lists.
    Both are multisets, so a duplicated cell is extra."""
    key = lambda cell: (cell[0] or "", cell[1])
    return {"missing": sorted((required - actual).elements(), key=key),
            "extra": sorted((actual - required).elements(), key=key)}


def experiment_case_directory(package):
    """The directory of an experiment case package, or None.

    Each case under internal/integration/experiments is one package that owns
    its test files, case-local helpers and manual, so any change inside it is
    a change to the case."""
    if package.startswith(EXPERIMENTS_ROOT + "/"):
        return package[len("./"):] + "/"
    return None


def select_changed_plan(plan, changed):
    """Keep only the batches whose own test files a change touched.

    This is the pull request scope of the categories that do not gate every
    merge. A change to a shared helper, a public package or anything else
    selects nothing here. Scheduled Periodic can sample these batches.
    Any change inside an experiment case directory selects that case.
    """
    changed = {path.strip() for path in changed if path.strip()}

    def touched(profile):
        case = experiment_case_directory(profile.get("package", ""))
        return bool(changed & set(profile["sources"])) or (case is not None and any(path.startswith(case) for path in changed))

    selected = [profile for profile in plan["include"] if touched(profile)]
    return {**plan, "include": selected, "selected_scope": "changed",
            "changed_files": sorted(changed), "selected_profiles": len(selected)}


def changed_comparison(base, root=ROOT, requested_head="", checkout="HEAD"):
    """Changed paths with explicit checkout/PR-parent provenance.

    An event's base can precede the first parent of the tested PR merge.
    Attribute only the merge result relative to that actual base parent, but
    only after proving the requested PR head is the other parent and the
    supplied base belongs to the actual base parent's history. checkout
    names the tested commit; it is the working tree's HEAD unless a caller
    proves another commit before checking it out.
    """
    def git(*arguments):
        result = subprocess.run(["git", *arguments], cwd=root, text=True, capture_output=True, timeout=60)
        if result.returncode:
            raise ValueError("cannot establish changed-file comparison: git " + arguments[0])
        return result.stdout.strip()

    def commit(value):
        resolved = git("rev-parse", "--verify", "--end-of-options", value + "^{commit}")
        if not re.fullmatch(r"[0-9a-f]{40}", resolved):
            raise ValueError("changed-file comparison needs one resolved commit")
        return resolved

    supplied, actual = commit(base), commit(checkout)
    headers = git("cat-file", "-p", actual).split("\n\n", 1)[0]
    parents = [line.split(" ", 1)[1] for line in headers.splitlines() if line.startswith("parent ")]
    requested = commit(requested_head) if requested_head else None
    if requested and actual != requested:
        if len(parents) != 2 or parents[1] != requested or parents[0] == requested:
            raise ValueError("checkout is neither the requested PR head nor its two-parent test merge")
        ancestor = subprocess.run(["git", "merge-base", "--is-ancestor", supplied, parents[0]], cwd=root,
                                  text=True, capture_output=True, timeout=60)
        if ancestor.returncode != 0:
            raise ValueError("supplied PR base is not proven in the actual merge base parent's history")
        comparison_base, mode = parents[0], "pr-test-merge"
    elif requested:
        bases = git("merge-base", "--all", supplied, actual).splitlines()
        if len(bases) != 1:
            raise ValueError("changed-file comparison has no unique merge base")
        comparison_base, mode = bases[0], "pr-head"
    else:
        # Preserve the manual three-dot behavior; no PR-parent proof is
        # inferred when the caller did not identify a requested PR head.
        comparison_base, mode = git("merge-base", supplied, actual), "legacy-merge-base"
    comparison_range = (comparison_base + ".." + actual if requested else supplied + "..." + actual)
    changed = git("diff", "--name-only", "--no-renames", "--no-ext-diff", comparison_range, "--").splitlines()
    return changed, {"mode": mode, "requested_pr_head": requested, "supplied_base": base,
                     "resolved_supplied_base": supplied, "checkout_commit": actual, "checkout_parents": parents,
                     "comparison_base": comparison_base, "comparison_head": actual,
                     "comparison_range": comparison_range}


COMMIT_ID = re.compile(r"[0-9a-f]{40}")
# The fixed metadata of a test merge that Plan builds. Every runtime job
# rebuilds the same commit from the same parents and merge base, so the
# commit ID itself shows that both tested the same tree.
TEST_MERGE_IDENTITY = {"GIT_AUTHOR_NAME": "ceph-tag-scenarios", "GIT_AUTHOR_EMAIL": "test-merge@invalid",
                       "GIT_COMMITTER_NAME": "ceph-tag-scenarios", "GIT_COMMITTER_EMAIL": "test-merge@invalid",
                       "GIT_AUTHOR_DATE": "@0 +0000", "GIT_COMMITTER_DATE": "@0 +0000"}


def _test_merge_git(root, timeout=120):
    def git(*arguments, env=None):
        result = subprocess.run(["git", *arguments], cwd=root, text=True, capture_output=True, timeout=timeout,
                                env=None if env is None else {**os.environ, **env})
        if result.returncode:
            raise ValueError("cannot build the test merge: git " + arguments[0])
        return result.stdout.strip()
    return git


def _commit_ids(**commits):
    for name, value in commits.items():
        if not COMMIT_ID.fullmatch(value or ""):
            raise ValueError("test merge " + name + " must be a full commit ID")


def _fetch_missing(git, root, commits, depth=None):
    """Fetch the commits the repository lacks; a shallow runtime checkout
    needs only the commits themselves."""
    missing = [commit for commit in commits
               if subprocess.run(["git", "cat-file", "-e", commit + "^{commit}"], cwd=root,
                                 capture_output=True, timeout=60).returncode]
    if missing:
        git("fetch", "--no-tags", "--quiet", *(["--depth=" + str(depth)] if depth else []), "origin", *missing)


def build_test_merge(base, head, merge_base, root=ROOT):
    """The two-parent merge of head into base over merge_base, as one
    deterministic commit. A conflict refuses the pair."""
    _commit_ids(base=base, head=head, merge_base=merge_base)
    git = _test_merge_git(root)
    result = subprocess.run(["git", "merge-tree", "--write-tree", "--no-messages", "--merge-base=" + merge_base,
                             base, head], cwd=root, text=True, capture_output=True, timeout=120)
    if result.returncode:
        raise ValueError("the PR head does not merge into the base without conflicts")
    tree = result.stdout.split("\n", 1)[0].strip()
    return git("commit-tree", tree, "-p", base, "-p", head, "-m", "Test merge of " + head + " into " + base,
               env=TEST_MERGE_IDENTITY)


def resolve_test_merge(base, requested_head, root=ROOT):
    """Check out a commit whose ancestry proves the PR base and head pair.

    A pull_request event carries the test merge GitHub had when it sent the
    event. After a retarget that can be the merge with the previous base,
    which changed_comparison rejects, and GitHub may keep that merge as the
    pull request's merge ref. Keep the event's checkout when it is proven;
    otherwise build the merge of the requested head into the supplied base
    over their only merge base, and check it out once changed_comparison
    proves it. The proof itself is unchanged: unrelated or ambiguous
    histories and conflicts are refused.
    """
    git = _test_merge_git(root)
    event = git("rev-parse", "--verify", "HEAD^{commit}")
    try:
        changed_comparison(base, root, requested_head)
        return {"checkout_commit": event, "event_commit": event, "built": False}
    except ValueError as error:
        refused = "event checkout " + event + ": " + str(error)
    try:
        _commit_ids(base=base, head=requested_head)
        _fetch_missing(git, root, (base, requested_head))
        # merge-base exits 1 for histories without a common commit.
        found = subprocess.run(["git", "merge-base", "--all", base, requested_head], cwd=root, text=True,
                               capture_output=True, timeout=120)
        if found.returncode not in (0, 1):
            raise ValueError("cannot build the test merge: git merge-base")
        bases = found.stdout.split()
        if len(bases) != 1:
            raise ValueError("the base and head have no unique merge base")
        merge = build_test_merge(base, requested_head, bases[0], root)
        changed_comparison(base, root, requested_head, checkout=merge)
    except ValueError as error:
        raise ValueError("no checkout proves the PR base and head: " + refused + "; built merge: " + str(error))
    git("checkout", "--quiet", "--detach", merge)
    return {"checkout_commit": merge, "event_commit": event, "built": True, "merge_base": bases[0]}


def reproduce_test_merge(base, requested_head, merge_base, expected, root=ROOT):
    """Rebuild the test merge Plan built and check it out, refusing any
    other commit than the one Plan selected from."""
    _commit_ids(base=base, head=requested_head, merge_base=merge_base, expected=expected)
    git = _test_merge_git(root)
    _fetch_missing(git, root, (base, requested_head, merge_base), depth=1)
    merge = build_test_merge(base, requested_head, merge_base, root)
    if merge != expected:
        raise ValueError("the rebuilt test merge " + merge + " is not the commit Plan selected from, " + expected)
    git("checkout", "--quiet", "--detach", merge)
    return {"checkout_commit": merge, "merge_base": merge_base}


def run_batchselect(batches, base, root=ROOT, head=None, tool=None, package=INTEGRATION_ROOT, goarch=DEFAULT_GOARCH):
    """Run internal/tools/batchselect for batches of one integration package,
    with the shared harness in the same graph.

    Without head, root is a checkout and the diff ends at its working tree;
    with head, root holds that commit's exported tree and ROOT is the
    repository."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "batches.json"
        path.write_text(json.dumps(batches))
        command = [str(tool)] if tool else ["go", "run", "-mod=readonly", "./internal/tools/batchselect"]
        command += ["-root", str(root), "-base", base, "-package", package, "-with", ",".join(INTEGRATION_HARNESS),
                    "-goos", GOOS, "-goarch", goarch, "-batches", str(path)]
        if head:
            command += ["-head", head, "-repo", str(ROOT)]
        result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True,
                                timeout=DECLARATION_TIMEOUT_SECONDS, env=go_environment())
    if result.returncode:
        raise ValueError("declaration selection failed: " + result.stderr.strip())
    return json.loads(result.stdout)


def declaration_selection(profiles, base, root=ROOT, runner=None, goarch=DEFAULT_GOARCH):
    """Advisory selection of profiles by declaration reachability.

    It is recorded beside the plan and never changes which profiles run.
    A profile outside the analysed package, or any failure of the analysis,
    counts as selected with the reason."""
    runner = runner or run_batchselect
    packages = sorted({profile["package"] for profile in profiles if integration_package(profile["package"])})
    record = {"advisory": True, "base": base, "goos": GOOS, "goarch": goarch, "packages": packages, "fallback": [],
              "changed_declarations": [], "selected": {}, "excluded": {}}
    batches, unavailable = {}, ""
    try:
        # One graph per test package; each package's fallback selects only
        # its own batches.
        for package in packages:
            analysed = [profile for profile in profiles if profile["package"] == package]
            result = runner([{"id": profile["id"], "tags": profile["tags"]} for profile in analysed], base, root,
                            package=package, goarch=goarch)
            found = {batch["id"]: batch for batch in result.get("batches", [])}
            if sorted(found) != sorted(profile["id"] for profile in analysed):
                raise ValueError("declaration selection does not report every analysed profile of " + package)
            batches.update(found)
            record["merge_base"] = result.get("merge_base", "")
            record["fallback"] += [reason for reason in result.get("fallback", []) if reason not in record["fallback"]]
            record["changed_declarations"] += [label for label in result.get("changed_declarations", [])
                                               if label not in record["changed_declarations"]]
    except (ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError) as error:
        batches, unavailable = {}, str(error)
        record["error"] = unavailable
    for profile in profiles:
        if not integration_package(profile["package"]):
            record["selected"][profile["id"]] = "package " + profile["package"] + " is not analysed"
        elif unavailable:
            record["selected"][profile["id"]] = "analysis unavailable: " + unavailable
        elif batches[profile["id"]]["selected"]:
            record["selected"][profile["id"]] = batches[profile["id"]]["reason"]
        else:
            record["excluded"][profile["id"]] = batches[profile["id"]]["reason"]
    record["selected_profiles"], record["total_profiles"] = len(record["selected"]), len(profiles)
    return record


def apply_declaration_selection(plan, selection):
    """Keep only the profiles that the declaration selection selected: the
    pull request scope of a gating category. Short runs its full plan on
    pushes to develop. The scoped categories skip pushes."""
    selected = [profile for profile in plan["include"] if profile["id"] in selection["selected"]]
    return {**plan, "include": selected, "selected_scope": "declarations", "selected_profiles": len(selected),
            "declaration_selection": {**selection, "advisory": False}}


def declaration_summary(selection, category):
    """Markdown for the job summary: every selected and excluded profile
    with its reason."""
    def cell(text):
        return text.replace("|", "\\|").replace("\n", " ")
    lines = ["### Declaration selection: " + category, "",
             str(selection["selected_profiles"]) + " of " + str(selection["total_profiles"])
             + " batches selected since " + cell(selection.get("merge_base") or selection["base"]) + "."]
    if not selection.get("advisory", True):
        lines += ["", "Only the selected batches run here, by opt-in. The selection is advisory: "
                      "pushes to develop run every batch."]
    if selection.get("error"):
        lines += ["", "Every batch runs: the analysis failed: " + cell(selection["error"])]
    for reason in selection["fallback"]:
        lines += ["", "Every batch runs: " + cell(reason)]
    lines += ["", "| Batch | Runs | Reason |", "| --- | --- | --- |"]
    for verdict, items in (("yes", selection["selected"]), ("no", selection["excluded"])):
        lines += ["| " + profile + " | " + verdict + " | " + cell(reason) + " |" for profile, reason in sorted(items.items())]
    return "\n".join(lines) + "\n"


def load_catalog(root=ROOT):
    result = subprocess.run(["go", "run", "-mod=readonly", str(ROOT / "internal/tools/tagcatalog/main.go"), str(root)],
                            cwd=root, text=True, capture_output=True, timeout=180,
                            env=go_environment())
    if result.returncode:
        raise ValueError("Go AST test catalog failed: " + result.stderr.strip())
    return json.loads(result.stdout)


# Optional batches whose hosted runners need RBD and CephFS modules.
KERNEL_CLIENT_BATCHES = ("cephfs_kernel_mount", "kernel_client_diagnostics", "kernel_client_recovery",
                         "krbd_filesystem", "krbd_fixture")


def discover_optional(catalog, bugs=NO_BUGS):
    """Keep native defect regressions explicitly outside required coverage."""
    profiles = {}
    capabilities = (*capability_tags(catalog), "native_regression", "role_images")
    selected_bugs = tuple(bugs["selected"])
    for file in catalog:
        if not file["tests"] or "ci_optional" not in file["tags"]:
            continue
        file_bug_tags(file, bugs)
        if any(reserved_go_tag(tag) for tag in file["tags"]):
            raise ValueError(file["path"] + ": optional profile cannot force platform/toolchain tags")
        batches = {tag[len("ci_batch_"):] for tag in file["tags"] if tag.startswith("ci_batch_")}
        if len(batches) != 1 or not IDENTIFIER.fullmatch(next(iter(batches), "")):
            raise ValueError(file["path"] + ": optional test must declare one valid batch")
        batch = next(iter(batches))
        package = package_path(file)
        profile = {"kernel_clients": batch in KERNEL_CLIENT_BATCHES, "category": "optional", "batch": batch, "package": package,
                   "tags": native_tags("optional", batch, capabilities, selected_bugs), **parse_metadata(file)}
        if profile["representative"]:
            raise ValueError(file["path"] + ": an optional batch cannot be representative")
        if profile["architecture"]:
            raise ValueError(file["path"] + ": an optional batch cannot be an architecture cohort")
        if not any_bug_branch(file, set(profile["tags"].split(",")), bugs):
            raise ValueError(file["path"] + ": declared optional profile excludes its file")
        if any_bug_branch(file, {"all"}, bugs):
            raise ValueError(file["path"] + ": optional test leaked into the normal all tag")
        key = (batch, package)
        if key in profiles and profiles[key] != profile:
            raise ValueError(file["path"] + ": optional batch has conflicting execution metadata")
        profiles[key] = profile
    for profile in profiles.values():
        selected = set(profile["tags"].split(","))
        for file in catalog:
            if not file["tests"] or package_path(file) != profile["package"] or not evaluate(file["constraint"], selected):
                continue
            if file["tags"] and ("ci_optional" not in file["tags"]
                                 or "ci_batch_" + profile["batch"] not in file["tags"]):
                raise ValueError(file["path"] + ": optional tags overlap a different source profile")
        same_inventory_under_bugs(catalog, profile["package"], selected, bugs, "optional/" + profile["batch"])
        profile["bug_compatibility"] = list(selected_bugs)
        profile["profile"] = "optional/" + profile["batch"] + "/" + profile["package"][2:].replace("/", "-")
        suffix = hashlib.sha256(profile["profile"].encode()).hexdigest()[:8]
        profile["id"] = ("optional-" + profile["batch"])[:70] + "-" + suffix
        profile["requires_ceph"] = bool(profile["image_roles"]) or integration_package(profile["package"])
        resolve_image_roles(profile)
    return {"schema": SCHEMA, "coverage_scope": "optional",
            "include": [profiles[key] for key in sorted(profiles)], "bug_compatibility": list(selected_bugs)}


def select_optional_plan(plan, batch):
    """An explicit source-owned optional batch never claims required coverage."""
    if not batch or not IDENTIFIER.fullmatch(batch):
        raise ValueError("optional plan needs a valid explicit batch")
    selected = [profile for profile in plan["include"] if profile["batch"] == batch]
    if not selected:
        raise ValueError("requested optional batch is unsupported or empty")
    return {**plan, "include": selected, "selected_batch": batch, "selected_profiles": len(selected)}


def select_profiles_plan(plan, optional, identifiers):
    """The runtime profiles named by ID, of any category or optional: the
    plan of a pull request comment command (ci_command.py). It claims
    no coverage; an unknown, duplicate or code profile ID refuses the plan."""
    names = [name.strip() for name in identifiers.split(",") if name.strip()]
    if not names:
        raise ValueError("plan --profiles needs at least one profile ID")
    if len(names) != len(set(names)):
        raise ValueError("plan --profiles names a profile ID twice")
    available = [profile for profile in plan["include"] + optional["include"] if profile["category"] != "code"]
    unknown = sorted(set(names) - {profile["id"] for profile in available})
    if unknown:
        raise ValueError("unknown runtime profile ID(s): " + ", ".join(unknown))
    selected = [profile for profile in available if profile["id"] in names]
    return {**plan, "coverage_scope": "selected", "include": selected, "required_include": plan["include"],
            "selected_scope": "profiles", "selected_profiles": len(selected)}


def vocabulary(plan, optional):
    """The names a pull request comment command may use: every profile with
    its category, batch and package, and the supported releases."""
    fields = ("id", "profile", "category", "batch", "package")
    return {"schema": SCHEMA,
            "profiles": [{field: profile[field] for field in fields}
                         for profile in plan["include"] + optional["include"]],
            "releases": [{"release": release, "codename": codename}
                         for release, codename, _ in images.SUPPORTED_RELEASES],
            "default_release": images.RELEASE}


def selected_tests(catalog, package, tags):
    tests = []
    for file in catalog:
        if package_path(file) == package and evaluate(file["constraint"], set(tags.split(","))):
            tests.extend(file["tests"])
    if len(tests) != len(set(tests)):
        raise ValueError("duplicate test declaration in compiled tag profile")
    return sorted(tests)


def selected_suite_cases(catalog, package, tags, expected):
    """The testify suite methods that this execution runs, each with the
    tests that run its suite type. suite.Run discovers the methods by
    reflection, wherever in the package they are declared, so the native log
    must show each one as a passed leaf under one of those tests."""
    methods, runners = defaultdict(set), defaultdict(set)
    for file in catalog:
        if package_path(file) != package or not evaluate(file["constraint"], set(tags.split(","))):
            continue
        for case in file.get("suite_cases", ()):
            kind, method = case.split(".", 1)
            methods[kind].add(method)
        for test, kinds in file.get("suite_runs", {}).items():
            if test in expected:
                for kind in kinds:
                    runners[kind].add(test)
    return sorted((tuple(sorted(runners[kind])), method)
                  for kind in methods if runners[kind] for method in methods[kind])


def compile_inventory(package, tags, root=ROOT):
    command = ["go", "test", "-mod=readonly", "-tags=" + tags, "-list=.", package]
    result = subprocess.run(command, cwd=root, text=True, capture_output=True, timeout=180,
                            env=go_environment())
    if result.returncode:
        raise ValueError("tag profile did not compile: " + tags + "\n" + result.stdout + result.stderr)
    tests = re.findall(r"^Test[^\s/]+$", result.stdout, re.MULTILINE)
    if not tests or len(tests) != len(set(tests)):
        raise ValueError("compiled tag profile is empty or has duplicate tests")
    return sorted(tests)


def compile_workers():
    """Compilations to run at once. Each go test already uses several cores
    for a package's dependencies, so half the cores keeps them busy through
    the single-threaded links without starving a call of its 180 s bound."""
    return max(1, min(4, (os.cpu_count() or 2) // 2))


def compile_each(jobs, root=ROOT, progress=None):
    """Compile every (package, tags) of jobs, a few at once, and yield the
    inventories one by one in the order of jobs, each as soon as it and all
    before it are compiled. A failed compilation is raised at its position.

    Every job is queued at once and at most compile_workers() of them run at
    a time, so jobs after the one being yielded may already be running. When
    the generator ends, is closed or raises, the jobs not yet started are
    cancelled and the running ones are waited for: no compilation of this
    call is running once control is back with the caller. A caller that
    stops early must close the generator to get that.

    Each finished compilation writes one whole progress line (position,
    package, tags, seconds) to progress, standard error by default, so a run
    that is cut off shows how far it came and whether every compilation was
    slow. Lines of concurrent compilations never mix."""
    writing = threading.Lock()

    def one(index, package, tags):
        started = time.monotonic()
        tests = compile_inventory(package, tags, root)
        line = "compiled %d/%d %s tags=%s %.1fs\n" % (index + 1, len(jobs), package, tags, time.monotonic() - started)
        with writing:
            stream = sys.stderr if progress is None else progress
            stream.write(line)
            stream.flush()
        return tests
    pool = ThreadPoolExecutor(max_workers=compile_workers())
    try:
        futures = [pool.submit(one, index, package, tags) for index, (package, tags) in enumerate(jobs)]
        for future in futures:
            yield future.result()
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def verify(catalog, plan, root=ROOT, optional=None):
    """Compile every required profile, and every optional one when optional
    is given, and require each compiled test inventory to match its AST
    source. An optional batch compiles only with its own batch tag, so no
    other check builds it. The checks are judged in their order, so the
    first one that does not compile or differs is the one reported. The
    builds that had yet to start by then are dropped, and those already
    running have ended when this returns or raises."""
    packages = sorted({profile["package"] for profile in plan["include"]})
    bugs = tuple(plan.get("bug_compatibility", ()))
    all_tags = ",".join(("all", *bugs))
    # (package, tags, what differs when the inventory is not its AST source)
    checks = [(package, all_tags, "all-tag compiled inventory differs from its AST source: " + package)
              for package in packages]
    for category in CATEGORIES:
        for package in packages:
            if not any(profile["category"] == category and profile["package"] == package for profile in plan["include"]):
                continue
            tags = ",".join((*plan["capability_tags"], "ci", "ci_" + category, *bugs))
            checks.append((package, tags, "category compiled inventory differs from its AST source: " + category))
    for profile in plan["include"] + (optional["include"] if optional else []):
        checks.append((profile["package"], profile["tags"],
                       "compiled profile differs from its AST source: " + profile["profile"]))
    observations = []
    with contextlib.closing(compile_each([check[:2] for check in checks], root)) as inventories:
        for (package, tags, difference), actual in zip(checks, inventories):
            if actual != selected_tests(catalog, package, tags):
                raise ValueError(difference)
            observations.append({"package": package, "tags": tags, "tests": actual})
    return {"schema": SCHEMA, "passed": True, "profiles": observations}


def completion(log, expected, package, execution=GO_TEST, cases=()):
    """Check the RUN/PASS proof of one native log.

    cases are (parents, method) pairs of testify suites: each method must
    have run and passed as a leaf under one of its parents, because a suite's
    parent can pass without running a method that a filter or a setup
    failure skipped.

    A go test log ends its package with PASS and then the driver's
    "ok <package>" line. A test binary run directly prints the same results
    and PASS, but no ok line: its PASS must be the last line, and the caller
    proves the package binding and the process exit status separately."""
    if execution not in EXECUTIONS:
        raise ValueError("unknown native execution format")
    parsed = go_test_log.Log(log.splitlines())
    runs, passes, failures, skips = parsed.runs, parsed.passes, parsed.failures, parsed.skips
    run_positions, pass_positions = parsed.run_positions, parsed.pass_positions
    package_passes = parsed.package_passes
    errors = []
    parent_runs = Counter(name for name in runs if "/" not in name)
    parent_passes = Counter(name for name in passes if "/" not in name)
    if parent_runs != Counter(expected) or parent_passes != Counter(expected):
        errors.append("native parent RUN/PASS inventory differs from the compiled profile")
    if Counter(runs) != Counter(passes) or any(count != 1 for count in Counter(runs).values()):
        errors.append("a started native test or leaf lacks exactly one completed PASS")
    for parents, case in cases:
        if not any(name.endswith("/" + case) and any(name.startswith(parent + "/") for parent in parents)
                   for name in passes if name in runs):
            errors.append("suite case " + case + " of " + "/".join(parents) + " did not run and pass")
    if failures:
        errors.append("native log contains failed tests or package failure")
    if skips:
        errors.append("native log contains skipped tests")
    if not parsed.completed(package, execution):
        errors.append("native log lacks exactly one successful Go package completion")
    elif any(run_positions[name] >= pass_positions.get(name, -1)
             or pass_positions.get(name, package_passes[0]) >= package_passes[0] for name in runs):
        errors.append("native tests did not finish after RUN and before package completion")
    return {"passed": not errors, "errors": errors, "execution": execution, "observed_runs": runs,
            "observed_passes": passes, "failed_tests": failures, "skipped_tests": skips}


def strict_completion(log, profile, network, execution=GO_TEST):
    if profile["checker"] == "none":
        return None
    module = importlib.import_module(CHECKERS[profile["checker"]][0])
    case = checker_case(profile["checker"], network, profile["case"])
    if execution == GO_TEST:
        return module.validate(log, case)
    return module.validate(log, case, execution=execution)


def registry_transport(log, failed_tests):
    """The failed tests whose own output carries a Docker daemon registry
    transport error, such as testcontainers-go failing to pull Ryuk or a
    test's image, and whether these explain every failure.

    A failed test with a failed subtest is explained by its subtests. A panic
    or a Go timeout is never explained."""
    found, current = {}, None
    lines = log.splitlines()
    for line in lines:
        marker = TEST_MARKER.fullmatch(line)
        if marker:
            current = marker[1]
            continue
        if current is not None and current not in found:
            failure = registry_pull.daemon_transport_failure(line)
            if failure is not None:
                found[current] = failure
    failed = [name for name in failed_tests if name != "package failure"]
    leaves = [name for name in failed if not any(other.startswith(name + "/") for other in failed)]
    tests = {name: found[name] for name in leaves if name in found}
    panicked = any(line.startswith("panic:") for line in lines)
    return {"tests": tests, "explains_every_failure": bool(leaves) and len(tests) == len(leaves) and not panicked}


def failure_kind(exit_code, report, strict, transport=None):
    if exit_code == 0 and report["passed"] and (strict is None or strict["passed"]):
        return "passed"
    if exit_code != 0 and not report["failed_tests"]:
        return "process-or-build-failure"
    if report["skipped_tests"]:
        return "incomplete-skipped-fixture"
    if report["failed_tests"]:
        # No Ceph assertion ran in a test that failed reaching a registry.
        if transport and transport["explains_every_failure"]:
            return "native-registry-transport"
        return "native-test-failure"
    return "incomplete-native-proof"


def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def binary_name(package):
    """The compiled binary's file name in a compile directory."""
    return (package[2:].replace("/", "-") if package != "." else "root") + ".test"


def build_key(profile, root=ROOT):
    """What besides the sources decides the compiled binary."""
    result = subprocess.run(["go", "env", "-json", "GOVERSION", "GOOS", "GOARCH"], cwd=root, text=True,
                            capture_output=True, timeout=60, env=go_environment())
    if result.returncode:
        raise ValueError("go env failed: " + result.stderr.strip())
    values = json.loads(result.stdout)
    return {"package": profile["package"], "tags": profile["tags"], "go_environment": dict(GO_EXECUTION_ENV),
            "go_version": values["GOVERSION"], "goos": values["GOOS"], "goarch": values["GOARCH"]}


def build_sources(profile, root=ROOT):
    """SHA-256 of every main-module file that the profile's test build reads,
    with go.mod and go.sum, by path relative to root."""
    command = ["go", "list", "-mod=readonly", "-tags=" + profile["tags"], "-deps", "-test", "-json", profile["package"]]
    result = subprocess.run(command, cwd=root, text=True, capture_output=True, timeout=180, env=go_environment())
    if result.returncode:
        raise ValueError("go list of the build inputs failed: " + result.stderr.strip())
    root = Path(root).resolve()
    paths = {root / "go.mod", root / "go.sum"}
    decoder, text, index = json.JSONDecoder(), result.stdout.strip(), 0
    while index < len(text):
        package, index = decoder.raw_decode(text, index)
        index = len(text) - len(text[index:].lstrip())
        if not (package.get("Module") or {}).get("Main"):
            continue
        for field in BUILD_FILE_FIELDS:
            for name in package.get(field) or ():
                path = (Path(package["Dir"]) / name).resolve()
                # The generated test main lives in the build cache.
                if path.is_relative_to(root):
                    paths.add(path)
    return {path.relative_to(root).as_posix(): file_sha256(path) for path in sorted(paths) if path.is_file()}


def binary_inventory(binary, cwd):
    """The top-level tests that a test binary lists; it runs none of them."""
    result = subprocess.run([str(binary), "-test.list=."], cwd=cwd, text=True, capture_output=True, timeout=60,
                            env=go_environment())
    if result.returncode:
        raise ValueError("compiled test binary could not list its tests\n" + result.stdout + result.stderr)
    tests = re.findall(r"^Test[^\s/]+$", result.stdout, re.MULTILINE)
    if not tests or len(tests) != len(set(tests)):
        raise ValueError("compiled test binary is empty or lists duplicate tests")
    return sorted(tests)


def binary_receipt(profile, binary, root=ROOT):
    """The record that lets a later phase run this binary instead of building."""
    return {"binary": binary.name, "sha256": file_sha256(binary), "build_key": build_key(profile, root),
            "sources": build_sources(profile, root),
            "tests": binary_inventory(binary, Path(root) / profile["package"])}


def verified_binary(directory, profile, expected, root=ROOT):
    """The compile phase's binary for profile, after proving it still is.

    Every check fails closed: a missing or failed receipt, another profile,
    a changed binary, build key, source or inventory never falls back to a
    new build."""
    directory = Path(directory)
    try:
        report = json.loads((directory / "compile-report.json").read_text())
    except (OSError, ValueError) as error:
        raise ValueError("compiled binary receipt is missing or unreadable: " + str(error)) from None
    if not isinstance(report, dict):
        report = {}
    receipt = report.get("binary")
    if report.get("schema") != SCHEMA or report.get("passed") is not True or not isinstance(receipt, dict):
        raise ValueError("compile receipt did not record a successful binary")
    compiled = report.get("profile") or {}
    if compiled.get("id") != profile["id"] or compiled.get("tags") != profile["tags"]:
        raise ValueError("compiled binary belongs to another profile")
    name = receipt.get("binary")
    if name != binary_name(profile["package"]):
        raise ValueError("compile receipt names an unexpected binary")
    binary = (directory / name).resolve()
    if not binary.is_file() or file_sha256(binary) != receipt.get("sha256"):
        raise ValueError("compiled binary is missing or its sha256 differs from its receipt")
    if build_key(profile, root) != receipt.get("build_key"):
        raise ValueError("compiled binary's build key differs from this toolchain, platform or profile")
    if build_sources(profile, root) != receipt.get("sources"):
        raise ValueError("compiled binary was built from different source files")
    if receipt.get("tests") != expected:
        raise ValueError("compiled binary's recorded inventory differs from its AST source")
    if binary_inventory(binary, Path(root) / profile["package"]) != expected:
        raise ValueError("compiled binary's own inventory differs from its AST source")
    return binary, receipt


def matrix_tags(profile, tags):
    """Refuse a profile whose recomputed tags differ from its matrix entry's.

    A runtime job recomputes its plan from source and its own bug
    compatibility selection; the matrix entry carries the Plan job's tags.
    When the two selections differ, nothing is built or run."""
    if tags is not None and tags != profile["tags"]:
        raise ValueError("the matrix entry's tags differ from this job's recomputed profile tags "
                         "(Plan and this job selected different bug compatibility paths): "
                         + tags + " != " + profile["tags"])


# Local upstream aggregate diagnostics only. These versions do not belong
# to the release matrix. Keep exclusions at parent granularity: other tests
# in the same binary can still exercise the selected release.
DIAGNOSTIC_EXCLUSIONS = {
    "TestAuthCiphersWithoutKeyTypeOption": "pins Tentacle 20.2.3",
    "TestMessengerClientProfileWithoutKeyTypes": "pins Tentacle 20.2.3",
    "TestCephFSAuthorizationIsolation": "pins Squid 19.2.2",
    "TestRGWSinglePartMultipartNumberedRead": "pins 19.1.0",
    "TestDashboardEssentialMGRRefused": "requires a minimal essential image without Dashboard",
}


def diagnostic_selection(tests, environ, profile):
    """Apply the same filter after network or explicit selection in both phases."""
    release = environ.get("CEPH_TEST_DIAGNOSTIC_RELEASE")
    if not release:
        return tests, None
    if release not in images.QUINCY and release != "18.2.8":
        raise ValueError("unknown aggregate diagnostic release")
    aggregate = "quay.io/ceph/ceph:v" + release
    for role in images.parse_roles(profile["image_roles"]):
        if environ.get(images.DECLARABLE_ROLE_ENV[role]) != aggregate:
            raise ValueError("diagnostic requires " + aggregate + " for " + role)
    excluded = {name: DIAGNOSTIC_EXCLUSIONS[name] for name in tests if name in DIAGNOSTIC_EXCLUSIONS}
    eligible = sorted(name for name in tests if name not in excluded)
    if not eligible:
        raise ValueError("no eligible diagnostic parents: " + json.dumps(excluded))
    if profile["checker"] != "none" and excluded:
        raise ValueError("diagnostics must preserve complete checker contracts")
    return eligible, {"release": release, "aggregate": aggregate, "excluded": excluded}


def run_profile(catalog, plan, category, batch, package, directory, root=ROOT, tests="", binary=None,
                profile_tags=None, selected_tests_text="", timeout_seconds=None):
    """Run a profile or the network and release subset selected by its matrix.

    With binary, a compile directory, run the test binary that the compile
    phase built there instead of building with go test again."""
    matches = [profile for profile in plan["include"] if profile["category"] == category
               and profile["batch"] == batch and (package is None or profile["package"] == package)]
    if len(matches) != 1:
        raise ValueError("requested category/batch/package is unsupported or ambiguous")
    profile = matches[0]
    matrix_tags(profile, profile_tags)
    expected = selected_tests(catalog, profile["package"], profile["tags"])
    if not expected:
        raise ValueError("requested runtime profile is empty")
    if tests and selected_tests_text:
        raise ValueError("network and explicit test selections cannot be combined")
    selection = tests.split(",") if tests else []
    periodic = os.environ.get("SCENARIO_PERIODIC_RELEASE")
    if periodic:
        entries, _ = periodic_matrix(catalog, [profile], periodic)
        network = os.environ.get("CEPH_TEST_NETWORK", "")
        if selected_tests_text or not any(e["network"] == network and e["tests"] == tests for e in entries):
            raise ValueError("test selection differs from Periodic full coverage")
    elif selection and (len(selection) != len(set(selection))
                        or not set(selection) <= set(profile.get("network_tests", ()))
                        or (profile["checker"] != "none" and set(selection) != set(expected))):
        raise ValueError("a test selection names only tests of the profile that declare network modes")
    if selected_tests_text:
        selection = selected_tests_text.split(",")
        if (len(selection) != len(set(selection)) or not set(selection) <= set(expected)
                or (profile["checker"] != "none" and set(selection) != set(expected))):
            raise ValueError("explicit selection must name compiled tests and preserve complete checker contracts")
    eligible, diagnostic = diagnostic_selection(selection or expected, os.environ, profile)
    if diagnostic:
        selection = eligible
    if timeout_seconds is not None and (not isinstance(timeout_seconds, int) or timeout_seconds <= 0
                                        or timeout_seconds > duration_seconds(profile["timeout"])):
        raise ValueError("native timeout must be positive and no larger than the source timeout")
    timeout = str(timeout_seconds) + "s" if timeout_seconds is not None else profile["timeout"]
    # A checker validates one mode's run, so its batch runs in one mode: the
    # matrix entry's, or the default when no entry selected one.
    network = os.environ.get("CEPH_TEST_NETWORK", "")
    if profile["checker"] != "none":
        network = network or profile["networks"][0]
        if network not in profile["networks"]:
            raise ValueError("CEPH_TEST_NETWORK names a network mode that the checker batch does not declare")
    # Reject malformed source metadata and empty profile before allocating an
    # artifact or starting Go. Reconfirm the actual compiled inventory next.
    if binary is None:
        execution, receipt, cwd = GO_TEST, None, root
        actual = compile_inventory(profile["package"], profile["tags"], root)
        if actual != expected:
            raise ValueError("compiled profile differs from its AST source")
        command = ["go", "test", "-mod=readonly", "-tags=" + profile["tags"], "-count=1", "-v",
                   "-timeout=" + timeout, profile["package"]]
    else:
        # go test runs a test binary in its package directory.
        execution, cwd = TEST_BINARY, Path(root) / profile["package"]
        path, receipt = verified_binary(binary, profile, expected, root)
        command = [str(path), "-test.v", "-test.count=1", "-test.timeout=" + timeout]
    directory.mkdir(parents=True, exist_ok=False)
    # Go's -artifacts keeps each test's ArtifactDir, where a ceph
    # Finalization writes its failure archive, under this directory, which
    # the runtime job uploads. Its files are listed in the report; that a
    # file exists here does not show that the upload succeeded.
    artifacts = (directory / TEST_ARTIFACTS).resolve()
    artifacts.mkdir()
    if execution == GO_TEST:
        command[-1:-1] = ["-artifacts", "-outputdir=" + str(artifacts)]
    else:
        command += ["-test.artifacts", "-test.outputdir=" + str(artifacts)]
    if selection:
        expected = sorted(selection)
        pattern = "^(" + "|".join(expected) + ")$"
        if execution == GO_TEST:
            command[-1:-1] = ["-run", pattern]
        else:
            command.append("-test.run=" + pattern)
    # Only a hosted runner's stall is told apart; Docker-free tests need none.
    probe, times = None, runner_stall.TestTimes()
    if os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted" and category != "code":
        probe = runner_stall.WriteProbe((directory, tempfile.gettempdir())).start()
    started = time.time()
    with (directory / "native.log").open("w", encoding="utf-8") as log:
        environment = go_environment()
        environment.pop("CEPH_TEST_RBD_CLIENT_IMAGE", None)
        if network:
            environment["CEPH_TEST_NETWORK"] = network
        child = subprocess.Popen(command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 text=True, encoding="utf-8", errors="replace",
                                 env=environment)
        try:
            (directory / "started.json").write_text(json.dumps({"started_at": time.time(), "tests": expected}) + "\n")
        except BaseException:
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
            raise
        with child.stdout:
            for line in child.stdout:
                if probe is not None:
                    times.line(line, probe.now())
                log.write(line)
                log.flush()
                print(line, end="", flush=True)
        exit_code = child.wait()
    latency = probe.stop() if probe is not None else None
    text = (directory / "native.log").read_text(encoding="utf-8")
    module = re.search(r"^module\s+(\S+)\s*$", (root / "go.mod").read_text(), re.MULTILINE)
    if module is None:
        raise ValueError("source go.mod has no module declaration")
    native_package = module[1] + ("/" + profile["package"][2:] if profile["package"] != "." else "")
    cases = selected_suite_cases(catalog, profile["package"], profile["tags"], expected)
    completed = completion(text, expected, native_package, execution, cases)
    strict = strict_completion(text, profile, network, execution)
    transport = registry_transport(text, completed["failed_tests"])
    for name, failure in transport["tests"].items():
        print("Registry transport before Ceph assertions: %s at the %s %s" % (name, failure["stage"],
                                                                            registry_pull.describe(failure)))
    result = {"schema": SCHEMA, "profile": profile, "command": command, "execution": execution,
              "network": network, "elapsed_seconds": round(time.time() - started, 3), "exit_code": exit_code,
              "go_environment": dict(GO_EXECUTION_ENV),
              "selection_scope": "explicit_sample" if selected_tests_text else "profile",
              "source_tests": selected_tests(catalog, profile["package"], profile["tags"]),
              "compiled_tests": expected, "completion": completed, "strict_completion": strict,
              "classification": failure_kind(exit_code, completed, strict, transport),
              "registry_transport": transport["tests"], "write_latency": latency,
              "source": [{"path": file["path"], "sha256": file["sha256"]} for file in catalog]}
    if diagnostic:
        result.update(selection_scope="aggregate_diagnostic", diagnostic=diagnostic)
    result["test_artifacts"] = test_artifacts(artifacts)
    if receipt is not None:
        result["binary"] = {"directory": str(binary), "binary": receipt["binary"], "sha256": receipt["sha256"],
                            "build_key": receipt["build_key"]}
    result["passed"] = result["classification"] == "passed"
    if probe is not None and result["classification"] in RETRYABLE:
        if any(ABNORMAL_END.match(line) for line in text.splitlines()):
            result["runner_stall"] = {"stalled": False, "reason": "the test process crashed or timed out", "tests": {}}
        else:
            result["runner_stall"] = runner_stall.verdict(latency, times.windows, completed["failed_tests"])
        runner_stall.record_verdict(directory, result)
    (directory / "report.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def retry_selection(report, compiled, log=""):
    """The parent tests that a retry of the first native report runs, and
    the reason a retry is refused (None when it is not).

    A retry needs a first run whose failure is attributed to named tests:
    no build or process failure, no skipped fixture, a process that ended
    as Go ends failed tests (exit status 1 and a final FAIL) without a
    panic, fatal runtime error or signal, and every compiled parent that did
    not fail has run and passed. A checker profile retries
    all of its parents, because its checker validates one complete run."""
    if report.get("classification") not in RETRYABLE:
        return [], "first run is " + str(report.get("classification")) + ", not a failure of named tests"
    completed = report.get("completion") or {}
    failed = [name for name in completed.get("failed_tests") or [] if name != "package failure"]
    parents = sorted({name.split("/", 1)[0] for name in failed})
    if not parents or not set(parents) <= set(compiled):
        return [], "first run names no failed compiled parent test"
    if completed.get("skipped_tests"):
        return [], "first run skipped tests"
    if report.get("exit_code") != 1 or not ordinary_failure_end(log, report.get("execution", TEST_BINARY)):
        return [], "first run did not end as an ordinary test failure (exit status 1 and a final FAIL)"
    if any(ABNORMAL_END.match(line) for line in log.splitlines()):
        return [], "first run crashed or panicked, so its process failed beyond its failed tests"
    passes = Counter(name for name in completed.get("observed_passes") or [] if "/" not in name)
    if any(passes[name] != 1 for name in compiled if name not in parents):
        return [], "a parent test that did not fail lacks exactly one PASS"
    if (report.get("profile") or {}).get("checker", "none") != "none":
        return sorted(compiled), None
    return parents, None


# Lines of a Go test process that ended abnormally: a panic (a test timeout
# included), a fatal runtime error such as concurrent map writes, or a signal.
ABNORMAL_END = re.compile(r"^(?:panic: |fatal error: |SIG[A-Z]+: )")


def ordinary_failure_end(log, execution):
    """Whether a native log ends as Go ends a run whose tests failed: a test
    binary prints FAIL last; go test prints FAIL, the package's FAIL line and
    a final FAIL."""
    lines = [line for line in log.splitlines() if line.strip()]
    if not lines or lines[-1] != "FAIL":
        return False
    if execution == TEST_BINARY:
        return True
    return len(lines) >= 3 and re.fullmatch(r"FAIL\s+\S+\s+[0-9.]+s", lines[-2]) is not None and lines[-3] == "FAIL"


def leftover_containers(output):
    """The IDs in docker ps output of ID and Ryuk label lines whose container
    is not Ryuk. An ordinary testcontainers container has no Ryuk label."""
    leftover = []
    for line in output.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[1:] != ["true"]:
            leftover.append(fields[0])
    return leftover


def settle_engine(timeout=RETRY_SETTLE_SECONDS, docker="docker"):
    """Wait until the engine runs no testcontainers container except Ryuk,
    so that a retry starts from the state the first run started from."""
    deadline = time.monotonic() + timeout
    while True:
        listed = subprocess.run([docker, "ps", "--filter", "label=org.testcontainers=true",
                                 "--format", '{{.ID}} {{.Label "org.testcontainers.ryuk"}}'],
                                capture_output=True, text=True, timeout=30)
        if listed.returncode != 0:
            return "docker ps failed: " + listed.stderr.strip()[:200]
        leftover = leftover_containers(listed.stdout)
        if not leftover:
            return None
        if time.monotonic() >= deadline:
            return ("testcontainers containers of the first run remain after " + str(timeout) + " s: "
                    + " ".join(leftover[:10]))
        time.sleep(5)


def retry_profile(catalog, plan, category, batch, package, first, directory, binary=None, profile_tags=None,
                  root=ROOT, settle=settle_engine, run=None):
    """Run the failed parent tests of the native run in first once more.

    The first run's receipts stay as they are; the retry writes its own run
    under directory/attempt and a report that names both. passed is true
    only when the retry ran and passed. A refused retry is recorded with its
    reason and fails."""
    run = run or run_profile
    report = json.loads((first / "report.json").read_text(encoding="utf-8"))
    log = (first / "native.log").read_text(encoding="utf-8", errors="replace")
    compiled = report.get("compiled_tests") or []
    tests, reason = retry_selection(report, compiled, log)
    timeout = 0
    if reason is None:
        matches = [profile for profile in plan["include"] if profile["category"] == category
                   and profile["batch"] == batch and (package is None or profile["package"] == package)]
        if len(matches) != 1:
            raise ValueError("requested category/batch/package is unsupported or ambiguous")
        profile = matches[0]
        budget = (profile["retry_job_timeout"] - profile["job_timeout"]) * 60
        timeout = min(duration_seconds(profile["timeout"]), budget - RETRY_MARGIN_SECONDS)
        if timeout <= 0:
            reason = "the job's retry budget leaves no time for a retry"
    if reason is None:
        reason = settle()
    directory.mkdir(parents=True, exist_ok=False)
    result = {"schema": RETRY_SCHEMA, "first_classification": report.get("classification"),
              "first_failed_tests": (report.get("completion") or {}).get("failed_tests") or [],
              "first_runner_stall": report.get("runner_stall"),
              "retried_tests": tests if reason is None else [], "refused": reason, "passed": False}
    if reason is None:
        whole = sorted(tests) == sorted(compiled)
        attempt = run(catalog, plan, category, batch, package, directory / "attempt", root=root,
                      binary=binary, profile_tags=profile_tags, timeout_seconds=timeout,
                      selected_tests_text="" if whole else ",".join(tests),
                      tests=os.environ.get("SCENARIO_TESTS", "") if whole else "")
        result["timeout_seconds"] = timeout
        result["attempt_classification"] = attempt["classification"]
        result["passed"] = attempt["passed"] is True
    (directory / "report.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def duration_seconds(value):
    """The integer seconds of a source-owned Go test timeout."""
    parts = re.findall(r"(\d+)(h|m|s)", value)
    if not parts or "".join(number + unit for number, unit in parts) != value:
        raise ValueError("invalid source timeout")
    return sum(int(number) * {"h": 3600, "m": 60, "s": 1}[unit] for number, unit in parts)


def test_artifacts(directory):
    """The files that the tests left in their artifact directories, by path
    relative to directory. This records local file creation only."""
    files = []
    for path in sorted(directory.rglob("*")):
        if path.is_file() and not path.is_symlink():
            files.append({"path": path.relative_to(directory).as_posix(), "bytes": path.stat().st_size})
    return {"directory": TEST_ARTIFACTS, "files": files,
            "manifests": sum(1 for file in files if file["path"].endswith("/manifest.json"))}


def bounded_go(command, root, timeout):
    """Run a go command in its own process group within timeout seconds.

    At the deadline the whole group is killed, so no compiler or download
    process outlives the phase, and the output written until then is kept.
    exit_code is None for a command that timed out."""
    started = time.monotonic()
    child = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                             encoding="utf-8", errors="replace", env=go_environment(), start_new_session=True)
    try:
        stdout, stderr = child.communicate(timeout=timeout)
        timed_out = False
    except subprocess.TimeoutExpired:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = child.communicate()
        timed_out = True
    outcome = {"exit_code": None if timed_out else child.returncode, "timed_out": timed_out,
               "timeout_seconds": timeout, "elapsed_seconds": round(time.monotonic() - started, 3)}
    return outcome, (stdout or "") + (stderr or "")


def prepare_modules(directory, root=ROOT):
    """Download every module that the build list needs into the module cache."""
    directory.mkdir(parents=True, exist_ok=False)
    command = ["go", "mod", "download"]
    outcome, output = bounded_go(command, root, MODULES_TIMEOUT_SECONDS)
    (directory / "modules.log").write_text(output)
    passed = outcome["exit_code"] == 0
    report = {"schema": SCHEMA, "command": command, **outcome, "go_environment": dict(GO_EXECUTION_ENV),
              "module_cache_restored": os.environ.get("SCENARIO_MODULE_CACHE_HIT", "") == "true",
              "passed": passed,
              "classification": "prepared" if passed else "modules-timeout" if outcome["timed_out"] else "modules-failure"}
    (directory / "modules-report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report


def native_platform(root=ROOT):
    """The host and target platform of this job's Go toolchain."""
    result = subprocess.run(["go", "env", "-json", "GOHOSTOS", "GOHOSTARCH", "GOOS", "GOARCH"], cwd=root, text=True,
                            capture_output=True, timeout=60, env=go_environment())
    if result.returncode:
        raise ValueError("go env failed: " + result.stderr.strip())
    values = json.loads(result.stdout)
    return {"host": values["GOHOSTOS"] + "/" + values["GOHOSTARCH"], "target": values["GOOS"] + "/" + values["GOARCH"]}


def target_platform(goarch, root=ROOT, platform=None):
    """Refuse a job whose Go toolchain does not natively build the planned
    architecture. A cross-compiled or emulated binary is other evidence."""
    if goarch not in GOARCHES:
        raise ValueError("unsupported target architecture " + str(goarch))
    observed = platform or native_platform(root)
    planned = GOOS + "/" + goarch
    if observed["host"] != planned or observed["target"] != planned:
        raise ValueError("planned native " + planned + " but this runner's Go toolchain is host " + observed["host"]
                         + ", target " + observed["target"])
    return {"planned": planned, **observed}


def compile_profile(plan, category, batch, package, directory, root=ROOT, profile_tags=None, goarch=None,
                    platform=None):
    """Compile one profile's test binary. With goarch, the planned native
    architecture, a runner of another architecture builds nothing."""
    matches = [profile for profile in plan["include"] if profile["category"] == category
               and profile["batch"] == batch and (package is None or profile["package"] == package)]
    if len(matches) != 1:
        raise ValueError("requested category/batch/package is unsupported or ambiguous")
    profile = matches[0]
    matrix_tags(profile, profile_tags)
    target = target_platform(goarch, root, platform) if goarch is not None else None
    directory.mkdir(parents=True, exist_ok=False)
    binary = (directory / binary_name(profile["package"])).resolve()
    command = ["go", "test", "-mod=readonly", "-tags=" + profile["tags"], "-c", "-o", str(binary), profile["package"]]
    outcome, output = bounded_go(command, root, COMPILE_TIMEOUT_SECONDS)
    (directory / "compile.log").write_text(output)
    passed = outcome["exit_code"] == 0
    classification = "compiled" if passed else "compile-timeout" if outcome["timed_out"] else "compile-failure"
    report = {"schema": SCHEMA, "profile": profile, "command": command, **outcome,
              "go_environment": dict(GO_EXECUTION_ENV)}
    if target is not None:
        report["platform"] = target
    if passed:
        # The receipt lets run --binary execute this binary instead of
        # building again; without it the binary is not reusable.
        try:
            report["binary"] = binary_receipt(profile, binary, root)
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            passed, classification = False, "compile-receipt-failure"
            report["errors"] = [str(error)]
    report |= {"passed": passed, "classification": classification}
    (directory / "compile-report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report


def warm_build_cache(plan, directory, root=ROOT):
    """Fill the Go build cache with one runtime profile of each package.

    Every profile of a package builds the same dependencies, so one compile
    leaves only the package's own tests to compile for the others: on four
    CPUs, ./internal/integration compiled in 18 s with an empty cache and in
    3.4 s with the cache of another tag set. The binaries are discarded;
    each runtime job still compiles, records and verifies its own."""
    directory.mkdir(parents=True, exist_ok=False)
    packages = {}
    for profile in plan["include"]:
        if profile["category"] != "code":
            packages.setdefault(profile["package"], profile)
    if not packages:
        raise ValueError("no runtime profile was found to warm the build cache")
    results = []
    with tempfile.TemporaryDirectory() as scratch:
        for package, profile in sorted(packages.items()):
            binary = Path(scratch) / binary_name(package)
            command = ["go", "test", "-mod=readonly", "-tags=" + profile["tags"], "-c", "-o", str(binary), package]
            outcome, output = bounded_go(command, root, COMPILE_TIMEOUT_SECONDS)
            (directory / (binary_name(package)[:-len(".test")] + ".log")).write_text(output)
            results.append({"package": package, "profile": profile["id"], "command": command, **outcome,
                            "passed": outcome["exit_code"] == 0})
    report = {"schema": SCHEMA, "packages": results, "go_environment": dict(GO_EXECUTION_ENV),
              "passed": all(result["passed"] for result in results)}
    (directory / "buildcache-report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report


def report_stall(report):
    """Name the runner's part in a failed native run on the job's page."""
    text = runner_stall.summary(report)
    if text and os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
            output.write(text)
    if (report.get("runner_stall") or {}).get("stalled"):
        print("::warning title=Runner storage stall::The runner's storage stalled during every failed test. Profile: "
              + report["profile"]["id"] + ". See the job summary.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    # The same selection must reach plan, compile and run: a profile's tags
    # carry it, so a binary of another selection fails its receipt check.
    selection = argparse.ArgumentParser(add_help=False)
    selection.add_argument("--bug-compatibility", default="", metavar="TAGS",
                           help="Comma-separated registered ceph_bug_<id> tags; empty selects every ordinary path")
    # A runtime job also names its matrix entry's tags, so that a job whose
    # selection differs from the Plan job's fails before building.
    entry = argparse.ArgumentParser(add_help=False)
    entry.add_argument("--profile-tags", metavar="TAGS",
                       help="The matrix entry's tags; refuse a recomputed profile with other tags")
    for name in ("plan", "verify"):
        command = commands.add_parser(name, parents=[selection])
        command.add_argument("--output", type=Path)
        if name == "plan":
            command.add_argument("--github-output", type=Path)
            command.add_argument("--dispatch-output", type=Path,
                                 help="With --github-output: also save the expanded dispatched matrix here")
            command.add_argument("--verify", action="store_true")
            command.add_argument("--category", choices=RUNTIME_CATEGORIES)
            command.add_argument("--optional", action="store_true")
            command.add_argument("--representative", action="store_true",
                                 help="Select the representative batches of every category")
            command.add_argument("--goarch", choices=GOARCHES, default=DEFAULT_GOARCH,
                                 help="Native target architecture of the plan: its source analysis and every "
                                      "matrix entry's runner")
            command.add_argument("--architecture-cohort", action="store_true",
                                 help="Select the batches that declare --goarch, an architecture other than "
                                      + DEFAULT_GOARCH)
            command.add_argument("--repetitions", type=int, default=1,
                                 help="Run each matrix entry this many times (representative only)")
            command.add_argument("--batch")
            command.add_argument("--include-batches", default="")
            command.add_argument("--exclude-batches", default="")
            command.add_argument("--profiles", default="", metavar="IDS",
                                 help="Comma-separated runtime profile IDs of any category or optional batch")
            command.add_argument("--changed-files", type=Path,
                                 help="File with one changed path per line; keep only batches whose test files changed")
            command.add_argument("--changed-since", default="",
                                 help="Base commit; keep only batches whose test files changed since it. Empty keeps all")
            command.add_argument("--changed-head", default="", metavar="HEAD",
                                 help="Requested PR head; with --changed-since, prove the tested merge parents "
                                      "and compare against its actual base parent")
            command.add_argument("--select-declarations", default="", metavar="BASE",
                                 help="Base commit; record which batches reach a declaration changed since it. "
                                      "Advisory unless --apply-declarations")
            command.add_argument("--apply-declarations", action="store_true",
                                 help="Keep only the batches that --select-declarations selects")
            command.add_argument("--summary", type=Path,
                                 help="Append the declaration selection as Markdown, such as $GITHUB_STEP_SUMMARY")
            command.add_argument("--networks", choices=NETWORK_SCOPES, default="default",
                                 help="Run each batch in its default network mode, or in every mode it declares")
    for name in ("compile", "run"):
        command = commands.add_parser(name, parents=[selection, entry])
        command.add_argument("--category", required=True,
                             choices=(*CATEGORIES, "optional") if name == "compile" else CATEGORIES)
        command.add_argument("--batch", required=True)
        command.add_argument("--package")
        command.add_argument("--directory", required=True, type=Path)
        if name == "compile":
            command.add_argument("--goarch", choices=GOARCHES,
                                 help="The plan's native target architecture; refuse a runner of another one")
        if name == "run":
            command.add_argument("--tests", default="",
                                 help="Comma-separated network or Periodic full matrix selection")
            command.add_argument("--selected-tests", default="",
                                 help="Explicit sampled parent inventory; never complete profile coverage")
            command.add_argument("--timeout-seconds", type=int,
                                 help="Bound a sampled execution within its source-owned timeout")
            command.add_argument("--binary", type=Path,
                                 help="Compile directory; run its verified test binary instead of go test")
    command = commands.add_parser("retry", parents=[selection, entry])
    command.add_argument("--category", required=True, choices=(*CATEGORIES, "optional"))
    command.add_argument("--batch", required=True)
    command.add_argument("--package")
    command.add_argument("--first", required=True, type=Path, help="Directory of the failed native run")
    command.add_argument("--directory", required=True, type=Path)
    command.add_argument("--binary", type=Path,
                         help="Compile directory; run its verified test binary instead of go test")
    command = commands.add_parser("releases")
    command.add_argument("--scope", choices=RELEASE_SCOPES, required=True)
    command.add_argument("--check-prefix", required=True)
    command.add_argument("--allocation", choices=ALLOCATIONS, required=True)
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("vocabulary")
    command.add_argument("--output", type=Path)
    command = commands.add_parser("code", parents=[selection])
    command.add_argument("--directory", required=True, type=Path)
    command = commands.add_parser("modules")
    command.add_argument("--directory", required=True, type=Path)
    command = commands.add_parser("test-merge",
                                  help="Check out a test merge whose parents prove the PR base and head")
    command.add_argument("--base", required=True, help="Base commit of the pull request event")
    command.add_argument("--head", required=True, help="Requested PR head")
    command.add_argument("--merge-base", help="Rebuild Plan's test merge over this merge base (with --expect)")
    command.add_argument("--expect", help="The test merge Plan selected from (with --merge-base)")
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("buildcache", parents=[selection])
    command.add_argument("--directory", required=True, type=Path)
    command = commands.add_parser("optional", parents=[selection, entry])
    command.add_argument("--batch", required=True)
    command.add_argument("--package")
    command.add_argument("--directory", required=True, type=Path)
    command.add_argument("--binary", type=Path,
                         help="Compile directory; run its verified test binary instead of go test")
    commands.add_parser("kernel-clients", help="List batches requiring kernel module preparation")
    args = parser.parse_args(argv)
    try:
        if args.command == "kernel-clients":
            print(json.dumps(KERNEL_CLIENT_BATCHES))
            return 0
        if args.command == "plan":
            if args.include_batches and args.exclude_batches:
                raise ValueError("runtime batch inclusion and exclusion cannot be combined")
            if (args.include_batches or args.exclude_batches) and (
                    args.category is None or args.verify or args.optional or args.profiles
                    or args.representative or args.architecture_cohort):
                raise ValueError("runtime batch partition requires an ordinary category plan")
            if args.optional and (not args.batch or args.category is not None or args.verify):
                raise ValueError("optional plan requires --batch and excludes --category and --verify")
            if args.representative and (args.optional or args.category is not None or args.verify
                                        or args.changed_files is not None or args.changed_since
                                        or args.select_declarations):
                raise ValueError("plan --representative excludes --category, --optional, --verify and selections")
            if args.profiles and (args.optional or args.representative or args.category is not None or args.verify
                                  or args.changed_files is not None or args.changed_since
                                  or args.select_declarations):
                raise ValueError("plan --profiles excludes --category, --optional, --representative, --verify "
                                 "and selections")
            if args.architecture_cohort and (args.optional or args.representative or args.profiles
                                             or args.category is not None or args.verify
                                             or args.changed_files is not None or args.changed_since
                                             or args.select_declarations):
                raise ValueError("plan --architecture-cohort excludes --category, --optional, --representative, "
                                 "--profiles, --verify and selections")
            if args.goarch != DEFAULT_GOARCH and not args.architecture_cohort:
                raise ValueError("plan --goarch " + args.goarch + " requires --architecture-cohort: another "
                                 "architecture runs only its declared cohort")
            if args.repetitions != 1 and not args.representative:
                raise ValueError("plan --repetitions requires --representative")
            if not 1 <= args.repetitions <= MAX_REPETITIONS:
                raise ValueError("repetitions must be 1 to " + str(MAX_REPETITIONS))
            if args.batch is not None and not args.optional:
                raise ValueError("plan --batch requires explicit --optional")
            if args.changed_head and not args.changed_since:
                raise ValueError("plan --changed-head requires --changed-since")
            if args.changed_files is not None and args.changed_since:
                raise ValueError("plan takes --changed-files or --changed-since, not both")
            if (args.changed_files is not None or args.changed_since) and (args.optional or args.verify or args.category is None):
                raise ValueError("plan --changed-files requires --category and excludes --optional and --verify")
            if args.select_declarations and args.optional:
                raise ValueError("plan --select-declarations excludes --optional")
            if args.apply_declarations and (not args.select_declarations or args.category is None or args.verify
                                            or args.changed_files is not None or args.changed_since):
                raise ValueError("plan --apply-declarations requires --select-declarations and --category, "
                                 "and excludes --verify and a changed-file selection")
        if args.command == "test-merge":
            if (args.merge_base is None) != (args.expect is None):
                raise ValueError("test-merge --merge-base and --expect go together")
            if args.merge_base is not None:
                report = reproduce_test_merge(args.base, args.head, args.merge_base, args.expect)
            else:
                report = resolve_test_merge(args.base, args.head)
                if args.github_output is not None:
                    # A built merge exists only in this job: runtime jobs
                    # check out the base and rebuild it over merge_base.
                    with args.github_output.open("a", encoding="utf-8") as output:
                        output.write("ref=" + report["checkout_commit"] + "\n")
                        output.write("checkout=" + (args.base if report["built"] else report["checkout_commit"]) + "\n")
                        output.write("merge_base=" + report.get("merge_base", "") + "\n")
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0
        if args.command == "modules":
            report = prepare_modules(args.directory)
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0 if report["passed"] else 1
        registry = load_bug_registry()
        bugs = bug_selection(registry, getattr(args, "bug_compatibility", ""))
        bug_registry_sources(registry)
        bug_retired_sources(registry)
        catalog = load_catalog()
        plan = discover(catalog, bugs)
        if args.command == "releases":
            report = releases_report(plan, args.scope, args.check_prefix, args.allocation, catalog)
            if args.github_output is not None:
                with args.github_output.open("a", encoding="utf-8") as output:
                    output.write("matrix=" + json.dumps({"include": report["include"]}, separators=(",", ":")) + "\n")
                    output.write("count=" + str(len(report["include"])) + "\n")
                    output.write("coverage_digest=" + report["coverage"]["digest"] + "\n")
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0 if report["passed"] else 1
        if args.command == "vocabulary":
            report = vocabulary(plan, discover_optional(catalog, bugs))
            if args.output is not None:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0
        if args.command == "buildcache":
            report = warm_build_cache(plan, args.directory)
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0 if report["passed"] else 1
        if args.command == "retry":
            selected_plan = discover_optional(catalog, bugs) if args.category == "optional" else plan
            report = retry_profile(catalog, selected_plan, args.category, args.batch, args.package, args.first, args.directory,
                                   binary=args.binary, profile_tags=args.profile_tags)
        elif args.command == "run":
            report = run_profile(catalog, plan, args.category, args.batch, args.package, args.directory,
                                 tests=args.tests, binary=args.binary, profile_tags=args.profile_tags,
                                 selected_tests_text=args.selected_tests, timeout_seconds=args.timeout_seconds)
        elif args.command == "compile":
            selected_plan = discover_optional(catalog, bugs) if args.category == "optional" else plan
            report = compile_profile(selected_plan, args.category, args.batch, args.package, args.directory,
                                     profile_tags=args.profile_tags, goarch=args.goarch)
        elif args.command == "code":
            profiles = [profile for profile in plan["include"] if profile["category"] == "code"]
            if not profiles:
                raise ValueError("no code tag profile was found")
            args.directory.mkdir(parents=True, exist_ok=False)
            results = [run_profile(catalog, plan, "code", profile["batch"], profile["package"],
                                   args.directory / profile["id"]) for profile in profiles]
            report = {"schema": SCHEMA, "passed": all(result["passed"] for result in results), "profiles": results}
            (args.directory / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        elif args.command == "optional":
            optional = discover_optional(catalog, bugs)
            report = run_profile(catalog, optional, "optional", args.batch, args.package, args.directory,
                                 binary=args.binary, profile_tags=args.profile_tags)
        else:
            if args.command == "plan":
                if args.optional:
                    report = select_optional_plan(discover_optional(catalog, bugs), args.batch)
                elif args.profiles:
                    report = select_profiles_plan(plan, discover_optional(catalog, bugs), args.profiles)
                elif args.representative:
                    report = select_representative_plan(plan)
                    report["repetitions"] = args.repetitions
                elif args.architecture_cohort:
                    report = select_architecture_plan(plan, args.goarch)
                else:
                    report = select_required_plan(plan, args.category)
                    available = report["include"]
                    if args.select_declarations:
                        # Advisory unless applied: recorded, the matrix stays as is.
                        selection = declaration_selection(report["include"], args.select_declarations,
                                                          goarch=args.goarch)
                        report["declaration_selection"] = selection
                        if args.apply_declarations:
                            report = apply_declaration_selection(report, selection)
                        if args.summary is not None:
                            with args.summary.open("a", encoding="utf-8") as summary:
                                summary.write(declaration_summary(report["declaration_selection"], args.category))
                    if args.changed_files is not None:
                        report = select_changed_plan(report, args.changed_files.read_text().splitlines())
                    elif args.changed_since:
                        changed, comparison = changed_comparison(args.changed_since, requested_head=args.changed_head)
                        report = select_changed_plan(report, changed)
                        report["changed_selection"] = comparison
                    if args.include_batches or args.exclude_batches:
                        report = partition_runtime_batches(report, available, args.include_batches, args.exclude_batches)
                    if args.verify:
                        # The source filter affects workflow execution only;
                        # verification always proves the whole required suite.
                        report["compiled_coverage"] = verify(catalog, plan, optional=discover_optional(catalog, bugs))
                report["goos"], report["goarch"] = GOOS, args.goarch
                profiles = [p for p in report["include"] if p["category"] != "code"]
                periodic = os.environ.get("SCENARIO_PERIODIC_RELEASE")
                if periodic:
                    if args.networks != "all":
                        raise ValueError("Periodic full requires all networks")
                    runtime, report["release_exclusions"] = periodic_matrix(catalog, profiles, periodic)
                else:
                    runtime = network_matrix(profiles, args.networks)
            else:
                report = verify(catalog, plan, optional=discover_optional(catalog, bugs))
            if args.output is not None:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
            if args.command == "plan" and args.dispatch_output is not None and args.github_output is None:
                raise ValueError("plan --dispatch-output requires --github-output")
            if args.command == "plan" and args.github_output is not None:
                runtime = target_matrix(repeat_matrix(runtime, args.repetitions), args.goarch)
                # GitHub exposes the caller workflow name inside reusable workflows.
                runtime = dispatch_order(runtime, args.category, int(os.environ.get("SCENARIO_MAX_PARALLEL", "256")),
                                         os.environ.get("GITHUB_WORKFLOW"))
                if args.dispatch_output is not None:
                    args.dispatch_output.parent.mkdir(parents=True, exist_ok=True)
                    args.dispatch_output.write_text(json.dumps(
                        dispatch_inventory(report, runtime, args.networks, args.repetitions),
                        indent=2, sort_keys=True) + "\n")
                with args.github_output.open("a", encoding="utf-8") as output:
                    output.write("matrix=" + json.dumps({"include": runtime}, separators=(",", ":")) + "\n")
                    output.write("count=" + str(len(runtime)) + "\n")
        print(json.dumps(report, indent=2, sort_keys=True))
        if args.command in ("run", "optional"):
            report_stall(report)
        return 0 if report.get("passed", True) else 1
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(json.dumps({"schema": SCHEMA, "passed": False, "errors": [str(error)]}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
