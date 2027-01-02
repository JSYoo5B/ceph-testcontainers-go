"""Every place that names the default Ceph patch names RELEASES[0].

Which patch a place must name depends on what the place is:

  a default        Code that a reader copies or a test starts. It moves with
                   RELEASES: an image reference in a Go test file that has an
                   Example function or an example file name, in a walkthrough, in example code of a Go comment, or in a code
                   block of a Markdown page, and the places in FIXED_PLACES.
  an observation   What was seen on one patch. It stays: a patch or an image in
                   prose, in an ordinary comment, in test data or in a unit test.

So write an observation as prose, not as code to copy. A page that explains how
to choose another release (OTHER_RELEASES) can show one in code. If that is a
supported line, it must be the supported patch of that line.
docs/contributing/ci.md#supported-releases lists what else a new patch needs.
"""
from pathlib import Path
import re
import subprocess
import unittest

import tests

HARNESS = "internal/integration/harness/"
ROOT = Path(__file__).resolve().parents[2]
PATCH = r"(\d+\.\d+\.\d+)(?!\.?\d)"
# quay.io/ceph/ceph:v20.2.6, registry.example.com/ceph-core:20.2.6, a tag such
# as official-20.2.6 alone, the package repository rpm-20.2.6 and the field
# Release: "20.2.6" of a resource estimate.
REFERENCE = re.compile(r"(?:\bceph[\w./<>-]*:v?|\bofficial-|\brpm-|\bRelease: \")" + PATCH)
OTHER_RELEASES = ("docs/guides/releases-and-images.md",)
# Defaults that no pattern below finds: a file, and a pattern that finds the
# patch and must match at least once.
FIXED_PLACES = (
    (".github/ISSUE_TEMPLATE/bug_report.yml", r"placeholder: " + PATCH),
    (".github/ISSUE_TEMPLATE/bug_report.yml", r"official-" + PATCH),
    ("docs/contributing/module-contracts.md", r"`quay\.io/ceph/ceph:v" + PATCH),
    ("docs/contributing/module-contracts.md", r"ceph-testcontainers-all:official-" + PATCH),
    ("docs/contributing/testing.md", r"ceph-testcontainers-all:official-" + PATCH),
    ("internal/integration/harness/services_integration.go", r"const DefaultImage = \".*:official-" + PATCH),
)
SUPPORTED_TABLE = "docs/guides/releases-and-images.md"


# Go names every supported patch for a desk run of a test of two releases, and
# the newest one as the image that refuses an upgrade from Reef.
SUPPORTED_IN_GO = HARNESS + "release_pair_integration_helpers.go"
REFUSED_IN_GO = HARNESS + "external_images.go"


def line_of(release):
    return release.rsplit(".", 1)[0]


def code_lines(path, text):
    """(line number, line) of what a reader copies from this file."""
    lines = list(enumerate(text.splitlines(), 1))
    example = re.search(r"(^|[/_])examples?_test\.go$", path) or path.endswith("_test.go") and re.search(r"^func Example", text, re.MULTILINE)
    if path.startswith("walkthrough/") or example:
        return lines
    if path.endswith(".go"):
        return [(number, line) for number, line in lines if re.match(r"\s*//\t", line)] if not path.endswith("_test.go") else []
    if not path.endswith(".md"):
        return []
    found, fence = [], None
    for number, line in lines:
        mark = re.match(r"\s*(`{3,}|~{3,})", line)
        if fence is None:
            fence = mark[1] if mark else None
        elif mark and mark[1].startswith(fence) and not line.strip().strip(fence[0]):
            fence = None
        else:
            found.append((number, line))
    return found


def stale(path, text, releases):
    """The places of one file that name another patch than they must."""
    current = {line_of(release): release for release in releases}
    problems = []

    def check(number, patch, want):
        if patch != want:
            problems.append("%s:%d names %s, want %s" % (path, number, patch, want))

    for number, line in code_lines(path, text):
        for patch in REFERENCE.findall(line):
            check(number, patch, current.get(line_of(patch), patch) if path in OTHER_RELEASES else releases[0])
    for place, pattern in FIXED_PLACES:
        if place == path:
            matches = list(re.finditer(pattern, text))
            if not matches:
                problems.append("%s: nothing matches %s; update FIXED_PLACES" % (path, pattern))
            for match in matches:
                check(text.count("\n", 0, match.start(1)) + 1, match[1], releases[0])
    if path == SUPPORTED_IN_GO:
        listed = re.search(r"supportedReleases = .*?\{(.*?)\}", text, re.DOTALL)
        found = re.findall(r'"' + PATCH + '"', listed[1]) if listed else []
        if sorted(found) != sorted(releases):
            problems.append("%s: supportedReleases has %s, want %s" % (path, found, sorted(releases)))
    if path == REFUSED_IN_GO:
        newest = max(releases, key=tests.numbers)
        for match in re.finditer(r"RefusedUpgradeImage += \".*:official-" + PATCH, text):
            check(text.count("\n", 0, match.start(1)) + 1, match[1], newest)
    if path == SUPPORTED_TABLE:
        rows = {row[1]: row for row in re.finditer(r"^\| \w+ (\d+\.\d+)\.x \| ([^|]*) \| ([^|]*) \|$", text, re.MULTILINE)}
        if set(rows) != set(current):
            problems.append("%s: the table of supported releases has %s, want %s" % (path, sorted(rows), sorted(current)))
        for line in sorted(set(rows) & set(current)):
            number = text.count("\n", 0, rows[line].start()) + 1
            check(number, (re.findall(r"\bon " + PATCH, rows[line][2]) or ["no patch"])[0], current[line])
            for patch in REFERENCE.findall(rows[line][3]):
                check(number, patch, current[line])
    return problems


def repository():
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT,
                            check=True, capture_output=True, text=True).stdout.split("\0")[:-1]
    for path in listed:
        if path.endswith((".go", ".md", ".yml", "Dockerfile")) and (ROOT / path).is_file():
            yield path, (ROOT / path).read_text(encoding="utf-8")


def all_stale(releases):
    return [problem for path, text in FILES for problem in stale(path, text, releases)]


FILES = list(repository())


class Defaults(unittest.TestCase):
    def test_every_place_names_the_current_patch(self):
        problems = all_stale(tests.RELEASES)
        self.assertFalse(problems, "\n%d places to change:\n%s" % (len(problems), "\n".join(problems)))

    def test_a_new_default_finds_every_kind_of_place_at_once(self):
        moved = (line_of(tests.RELEASES[0]) + ".99", *tests.RELEASES[1:])
        found = {problem.split(":")[0] for problem in all_stale(moved)}
        walkthroughs = {path for path, text in FILES if path.startswith("walkthrough/") and re.search(r"^const image = ", text, re.MULTILINE)}
        self.assertTrue(walkthroughs)
        self.assertLessEqual(walkthroughs | {place for place, _ in FIXED_PLACES} | {
            "walkthrough/README.md", "config/README.md", "ceph/clock.go",
            "ceph/examples_test.go", "cephfs/timing_example_test.go", "ceph/preflight/sizing_example_test.go",
            "ceph/preflight/regional_sizing_example_test.go", "docs/best-practices/README.md", SUPPORTED_TABLE}, found)

    def test_another_supported_release_is_checked_where_it_is_listed(self):
        moved = (*tests.RELEASES[:-1], line_of(tests.RELEASES[-1]) + ".99")
        found = set(all_stale(moved)) - set(all_stale(tests.RELEASES))
        self.assertEqual({problem.split(":")[0] for problem in found}, {SUPPORTED_TABLE, SUPPORTED_IN_GO})
        newest = max(tests.RELEASES, key=tests.numbers)
        moved = tuple(line_of(release) + ".99" if release == newest else release for release in tests.RELEASES)
        self.assertIn(REFUSED_IN_GO, {problem.split(":")[0] for problem in all_stale(moved)})


class FixedPatches(unittest.TestCase):
    """An integration test that names one patch stays on it when RELEASES moves.
    The reason is a comment beside the patch, and the patch is listed here."""

    KNOWN = {
        ("cluster_client_auth_ciphers_integration_helpers_test.go", "20.2.3"),  # tests.FIXED plans it
        ("cephfs/mds_image_integration_test.go", "20.2.3"),
        ("messenger_tentacle_recovery_manual_test.go", "20.2.5"),
        ("rolling-upgrade_releases_integration_test.go", "20.2.3"),
        ("rolling-upgrade_releases_integration_test.go", "18.2.8"),
        # Names that no image is started from.
        ("mgr_modules_image_integration_helpers_test.go", "19.2.5"),
        ("mgr_modules_image_integration_helpers_test.go", "20.2.4"),
        # These follow RELEASES, which Defaults checks.
        ("harness/services_integration.go", tests.RELEASES[0]),
        ("harness/external_images.go", max(tests.RELEASES, key=tests.numbers)),
        *(("harness/release_pair_integration_helpers.go", release) for release in tests.RELEASES),
    }

    def test_no_other_integration_test_fixes_a_patch(self):
        found, package = set(), tests.ROOT / tests.INTEGRATION
        for path in package.rglob("*.go"):
            name = path.relative_to(package).as_posix()
            if name.endswith("_fixture_test.go") or name.startswith("harness/") and name.endswith("_test.go"):
                continue  # unit tests
            for line in path.read_text(encoding="utf-8").splitlines():
                code = re.sub(r"(^|\s)//.*", "", line)
                if "NeedsCeph(" not in code:  # the first patch with a feature
                    found |= {(name, patch) for literal in re.findall(r'"([^"\s]*)"', code)
                              for patch in re.findall(r"(?<![\d.])(?:1[7-9]|2\d)\.2\.\d+(?![\d.])", literal)}
        self.assertEqual(found, self.KNOWN, "take the release from harness.ReleasePair or the test run, or list the patch with its reason")


class Rule(unittest.TestCase):
    RELEASES = ("20.2.7", "19.2.8")

    def patches(self, path, text):
        return [re.search(r":(\d+) names (\S+),", problem)[2] for problem in stale(path, text, self.RELEASES)]

    def test_a_default_is_found_without_an_entry(self):
        image = 'const image = "quay.io/ceph/ceph:v20.2.6"\n'
        for path, text in (("new/new_example_test.go", image), ("new/new_test.go", image + "\nfunc ExampleNew() {}\n"), ("walkthrough/new/new_test.go", image),
                           ("new/doc.go", "// Use it:\n//\n//\t" + image), ("docs/new.md", "```go\n" + image + "```\n"),
                           ("walkthrough/Dockerfile", "RUN dnf --repo https://download.ceph.com/rpm-20.2.6/el9\n"),
                           ("docs/new.md", '```sh\nIMAGE=x/ceph-goceph:20.2.6-client\n```\n')):
            with self.subTest(path=path, text=text):
                self.assertEqual(self.patches(path, text), ["20.2.6"])
                self.assertEqual(self.patches(path, text.replace("20.2.6", "20.2.7")), [])

    def test_an_observation_stays(self):
        for path, text in (("docs/new.md", "On 20.2.5 (`quay.io/ceph/ceph:v20.2.5`) the MDS refused it.\n"),
                           ("new/new.go", "// quay.io/ceph/ceph:v20.2.4 logged this line.\n"),
                           ("new/new_test.go", 'const image = "quay.io/ceph/ceph:v20.2.4"\n'),
                           ("docs/new.md", "```text\nosd.0 v2:10.20.2.5:3300 runs 20.2.5\n```\n")):
            with self.subTest(path=path, text=text):
                self.assertEqual(self.patches(path, text), [])

    def test_only_the_page_about_releases_shows_another_one(self):
        text = "```go\nceph:v19.2.8 ceph:v17.2.0\n```\n"
        self.assertEqual(self.patches("docs/new.md", text), ["19.2.8", "17.2.0"])
        table = "| Tentacle 20.2.x | on 20.2.7 | x |\n| Squid 19.2.x | on 19.2.8 | x |\n"
        self.assertEqual(self.patches(OTHER_RELEASES[0], table + text), [])
        self.assertEqual(self.patches(OTHER_RELEASES[0], table + text.replace("19.2.8", "19.2.7")), ["19.2.7"])


if __name__ == "__main__":
    unittest.main()
