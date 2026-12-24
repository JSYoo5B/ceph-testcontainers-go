#!/usr/bin/env python3
"""Pull the images that a runtime batch's tests would pull themselves.

testcontainers-go pulls an absent image when a test creates its container:
Ryuk for the reaper, and every image that a test names besides its role
images, such as an older official release, a netem helper or busybox. Docker
reports a registry transport error of such a pull as HTTP 500, which
testcontainers-go does not retry, so the test fails before its own assertions
(issue 381). This script pulls those images before the tests start, through
registry_pull's bounded retry of transport failures, and records them.

The images come from the source, not from a list: batchselect -images walks
the declarations reachable from the batch's compiled tests and reports each
image reference among their constants, and a reference prefix that a test
completes with the Ceph version at run time. A published role tag that a test
names itself, such as the role images of another release, is one of those
constants and is pulled by its tag. Ryuk is the ReaperDefaultImage of the
testcontainers-go version in go.mod. Nothing here creates a container or
removes an image.

For a local diagnostic, set CEPH_TEST_DIAGNOSTIC_RELEASE to 17.2.8 or
18.2.8 for both preparation and tag_scenarios.py run. Use the matching
--release, SCENARIO_IMAGE_LAYOUT=roles and the upstream aggregate
quay.io/ceph/ceph:v<release> for every role declared by the profile.
Pass the same parent subset to both steps. A wholly excluded selection
is inapplicable and must not be launched.

A discovery cell (--discovery) runs every role from one aggregate of a
single release and image source. Random samples allow explicit references
only when the selected cell already prepared them. Targeted discovery
refuses test-named Ceph images. In either case, the harness role fallback stays replaced by the cell's
roles. Images that hold no Ceph daemon or client, such as an extension helper
of ceph-testcontainers-images or a test's service under test, are prepared
as on any other job, and a failed pull of one stays a preparation failure.
"""

import argparse
import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import registry_pull
import run_image_matrix as matrix
import tag_scenarios


ROOT = Path(__file__).resolve().parents[2]
SCHEMA = 1
TESTCONTAINERS = "github.com/testcontainers/testcontainers-go"
# testcontainers-go names its Ryuk image in this file and constant.
REAPER_SOURCE = "internal/config/config.go"
REAPER_CONSTANT = re.compile(r'^\s*const\s+ReaperDefaultImage\s*=\s*"([a-z0-9][a-z0-9./_-]*:[A-Za-z0-9._-]+)"',
                             re.MULTILINE)
ANALYSIS_SCHEMA = "ceph-test-images/v1"
# ceph-testcontainers-images publishes helpers, which hold no Ceph daemon or
# client, under extension-<name>-v<N> tags beside its role and aggregate tags.
EXTENSION_TAG = "extension-"
ANALYSIS_SECONDS = 600
COMMAND_SECONDS = 60


def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def run(command, timeout=COMMAND_SECONDS):
    return subprocess.run(command, cwd=ROOT, text=True, capture_output=True, timeout=timeout, check=False)


def reaper_reference(listed):
    """The Ryuk image of the testcontainers-go module directory that
    `go list -m -f '{{.Dir}}'` printed as listed."""
    directory = Path(listed.strip())
    if not directory.is_absolute():
        raise ValueError("go list printed no module directory for " + TESTCONTAINERS)
    try:
        text = (directory / REAPER_SOURCE).read_text(encoding="utf-8")
    except OSError as error:
        raise ValueError("cannot read the Ryuk image of " + TESTCONTAINERS + ": " + type(error).__name__) from None
    found = REAPER_CONSTANT.findall(text)
    if len(found) != 1:
        raise ValueError(TESTCONTAINERS + " names no single ReaperDefaultImage in " + REAPER_SOURCE)
    return found[0]


def compiled_profile(directory, selection):
    """Profile, the tests that this job runs and the binary's GOOS and
    GOARCH, from the compile receipt; selection, when not empty, is the
    matrix entry's subset."""
    report = json.loads((Path(directory) / "compile-report.json").read_text(encoding="utf-8"))
    binary = report.get("binary") if isinstance(report, dict) else None
    if not isinstance(binary, dict) or report.get("passed") is not True:
        raise ValueError("the compile receipt records no built binary")
    profile, tests, key = report.get("profile") or {}, binary.get("tests"), binary.get("build_key") or {}
    if not isinstance(profile.get("package"), str) or not isinstance(profile.get("tags"), str) \
            or not isinstance(tests, list) or not tests:
        raise ValueError("the compile receipt names no package, tags or tests")
    if key.get("goos") != tag_scenarios.GOOS or key.get("goarch") not in tag_scenarios.GOARCHES:
        raise ValueError("the compile receipt names no supported GOOS and GOARCH")
    if selection:
        chosen = selection.split(",")
        if not set(chosen) <= set(tests):
            raise ValueError("the test selection names tests that were not compiled")
        tests = chosen
    return profile, sorted(tests), key["goos"] + "/" + key["goarch"]


def analysis_command(package, tags, tests, platform):
    """The image analysis of the build that runs: the binary's platform
    decides which source files the tests reach."""
    goos, _, goarch = platform.partition("/")
    command = ["go", "run", "-mod=readonly", "./internal/tools/batchselect", "-root", str(ROOT),
               "-package", package, "-goos", goos, "-goarch", goarch, "-images", tags, "-tests", ",".join(tests)]
    if tag_scenarios.integration_package(package):
        command += ["-with", ",".join(tag_scenarios.INTEGRATION_HARNESS)]
    return command


def validate_analysis(analysis, package, tests):
    if (not isinstance(analysis, dict) or analysis.get("schema") != ANALYSIS_SCHEMA
            or analysis.get("package") != package or analysis.get("tests") != tests
            or not isinstance(analysis.get("images"), list)):
        raise ValueError("the image analysis does not describe this package and these tests")
    for use in analysis["images"]:
        if not isinstance(use, dict) or use.get("kind") not in ("image", "prefix") \
                or not isinstance(use.get("tests"), list) \
                or ("role_fallback" in use and not isinstance(use["role_fallback"], bool)):
            raise ValueError("the image analysis has an invalid entry")
    return analysis["images"]


def repository_and_tag(reference):
    name = reference.split("@", 1)[0]
    repository, separator, tag = name.rpartition(":")
    if not separator or "/" in tag:
        return name, ""
    return repository, tag


def ceph_dependency(reference):
    """Whether reference names a Ceph daemon or client image: the upstream
    repository of the supported releases' official images, or any image of
    ceph-testcontainers-images except an extension helper."""
    repository, tag = repository_and_tag(reference)
    upstream = {repository_and_tag(image)[0] for image in matrix.ROLE_IMAGES.values()}
    return repository in upstream or (repository == matrix.REGISTRY and not tag.startswith(EXTENSION_TAG))


def sample_reference(use, release):
    """Resolve only known Ceph dependencies, never arbitrary dynamic tags."""
    ref = use["reference"]
    if use.get("role_fallback") or not ceph_dependency(ref):
        return None
    if use["kind"] == "prefix":
        if ref != "quay.io/ceph/ceph:v":
            raise ValueError("cannot resolve test image prefix " + ref)
        return ref + release
    return ref


def plan_images(uses, release, roles_prepared, discovery=False, sample_images=(), diagnostic=None):
    """(planned, skipped): the references to prepare, each with the
    analysis entries that named it, and the entries that need none."""
    planned, skipped = {}, []
    published = matrix.published_references() if roles_prepared else set()

    def add(reference, use, note=None):
        entry = planned.setdefault(reference, {"reference": reference, "kinds": [], "tests": [], "positions": []})
        for field, value in (("kinds", use["kind"]), ("positions", use.get("position"))):
            if value and value not in entry[field]:
                entry[field].append(value)
        entry["tests"] = sorted(set(entry["tests"]) | set(use["tests"]))
        if note:
            entry["note"] = note

    for use in uses:
        reference = use.get("reference", "")
        required = sample_reference(use, release) if sample_images else None
        if required:
            if required not in sample_images:
                raise ValueError("sample image differs from prepared cell: " + required)
            skipped.append({"reference": required, "position": use["position"],
                            "reason": "already prepared for the sample cell"})
            continue
        if discovery and (use["kind"] == "prefix"
                          or (use.get("role_fallback") is not True and ceph_dependency(reference))):
            # Helpers pass; a Ceph image would add a release or source.
            raise ValueError("discovery contract needs a Ceph image outside its single-release aggregate: %s (%s)"
                             % (reference, use.get("position")))
        if use["kind"] == "image":
            if roles_prepared and use.get("role_fallback") is True and reference in published:
                # Only source-proven harness fallbacks are replaced by prepared
                # roles. A test can explicitly require the same published tag.
                skipped.append({"reference": reference, "position": use.get("position"),
                                "reason": "published role image; the job's role images replace it"})
                continue
            if diagnostic and ceph_dependency(reference) and reference != diagnostic["aggregate"]:
                raise ValueError("foreign diagnostic Ceph image: " + reference)
            add(reference, use)
        elif use["kind"] == "prefix":
            official = diagnostic["aggregate"] if diagnostic else matrix.ROLE_IMAGES[release]
            if reference + release != official:
                raise ValueError("a test completes the image prefix %r at run time (%s), which this preparation "
                                 "cannot name" % (reference, use.get("position")))
            # The test names the tag, so the tag is pulled.
            add(official, use, "official image of " + release + " by tag")
    return list(planned.values()), skipped


def prepare(arguments, environ=os.environ, runner=run, sleep=None):
    directory = Path(arguments.directory)
    directory.mkdir(parents=True, exist_ok=False)
    summary = {"schema": SCHEMA, "started_at": timestamp(), "release": arguments.release, "passed": False,
               "commands": [], "pulls": {}, "images": [], "skipped": []}

    def capture(command, timeout=COMMAND_SECONDS):
        record = {"argv": command, "exit_code": None}
        summary["commands"].append(record)
        result = runner(command, timeout)
        record["exit_code"] = result.returncode
        return result

    code = 1
    try:
        discovery = getattr(arguments, "discovery", False)
        target = environ.get("CEPH_TEST_DIAGNOSTIC_RELEASE")
        if target:
            if discovery or getattr(arguments, "sample", False) or target != arguments.release:
                raise ValueError("diagnostic requires a matching standalone release")
        elif discovery:
            from periodic_selection import patch_inventory
            if arguments.release not in patch_inventory():
                raise ValueError("unknown discovery patch")
        elif arguments.release not in matrix.ROLE_IMAGES:
            raise ValueError("unsupported release " + arguments.release)
        roles_prepared = environ.get("SCENARIO_IMAGE_LAYOUT") == "roles"
        profile, tests, build_platform = compiled_profile(arguments.compile, arguments.tests)
        package, tags = profile["package"], profile["tags"]
        tests, diagnostic = tag_scenarios.diagnostic_selection(tests, environ, profile)
        if diagnostic:
            if not roles_prepared:
                raise ValueError("diagnostic requires prepared roles")
            summary["diagnostic"] = diagnostic
        summary |= {"package": package, "tags": tags, "tests": tests, "roles_prepared": roles_prepared,
                    "build_platform": build_platform}
        analysed = capture(analysis_command(package, tags, tests, build_platform), ANALYSIS_SECONDS)
        if analysed.returncode:
            raise ValueError("the image analysis failed: " + analysed.stderr.strip()[-500:])
        uses = validate_analysis(json.loads(analysed.stdout), package, tests)
        summary["analysis"] = uses
        selected = ()
        if getattr(arguments, "sample", False):
            selected = tuple(environ[matrix.DECLARABLE_ROLE_ENV[role]]
                             for role in matrix.parse_roles(environ["SCENARIO_IMAGE_ROLES"]))
            if not roles_prepared or not selected:
                raise ValueError("missing prepared sample images")
        planned, summary["skipped"] = plan_images(uses, arguments.release, roles_prepared, discovery, selected, diagnostic)
        listed = capture(["go", "list", "-m", "-f", "{{.Dir}}", TESTCONTAINERS])
        if listed.returncode:
            raise ValueError("go list cannot locate " + TESTCONTAINERS)
        reaper = reaper_reference(listed.stdout)
        info = capture(["docker", "info", "--format", "{{json .}}"])
        if info.returncode:
            raise ValueError("Docker engine info failed")
        platform = matrix.native_platform(json.loads(info.stdout))
        summary["platform"] = platform
        if platform != build_platform:
            raise ValueError("the Docker engine is " + platform + " but the tests were built for " + build_platform
                             + "; emulation is not native evidence")

        def resolve(name, reference):
            def attempt(number):
                log = "pull-" + name + (".log" if number == 1 else "-" + str(number) + ".log")
                result = capture(["docker", "pull", "--platform", platform, reference], None)
                text = (result.stdout or "") + (result.stderr or "")
                (directory / log).write_text(text, encoding="utf-8")
                print(text, end="", flush=True)
                return result.returncode, text

            return registry_pull.resolve(name, reference, platform,
                                         lambda value: capture(["docker", "image", "inspect", "--", value]),
                                         attempt, summary["pulls"], sleep=sleep)

        # Ryuk is no test's image: every testcontainers-go session starts it.
        summary["reaper"] = resolve("reaper", reaper)
        for index, entry in enumerate(planned, 1):
            summary["images"].append(entry | resolve("image-" + str(index), entry["reference"]))
        summary["passed"] = True
        code = 0
    except registry_pull.PreparationError as error:
        summary["error"] = str(error)
        if error.failure:
            summary["classification"] = "registry-transport"
            summary["registry_failure"] = error.failure
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        summary["error"] = str(error)
        if isinstance(error, ValueError) and str(error).startswith(("discovery contract needs", "no eligible diagnostic parents")):
            summary["classification"] = "contract_inapplicable"
    finally:
        summary["finished_at"] = timestamp()
        with (directory / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(summary, output, indent=2)
            output.write("\n")
    if code:
        print("Test image preparation FAIL: " + summary["error"], file=sys.stderr)
    else:
        print("Test image preparation PASS: Ryuk and %d test image(s), %d skipped; %s"
              % (len(summary["images"]), len(summary["skipped"]), directory / "summary.json"), flush=True)
    return code


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compile", type=Path, required=True, help="The compile directory with compile-report.json")
    parser.add_argument("--tests", default="", help="The matrix entry's comma-separated test selection")
    parser.add_argument("--release", required=True)
    parser.add_argument("--sample", action="store_true", help="Bind explicit Ceph images to prepared sample roles")
    parser.add_argument("--discovery", action="store_true", help="Use the separate patch inventory; refuse test-named Ceph images, prepare helpers")
    parser.add_argument("--directory", type=Path, required=True, help="New directory for the receipt and pull logs")
    return prepare(parser.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
