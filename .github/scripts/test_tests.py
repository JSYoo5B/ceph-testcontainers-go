import contextlib
import io
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import unittest
from unittest import mock

import tests


class Selection(unittest.TestCase):
    """Uses the tests of this repository, so it also checks the naming rules."""

    @classmethod
    def setUpClass(cls):
        cls.tests = tests.find_tests()

    def changed(self, *paths):
        return set(tests.select_changed(paths, self.tests))

    def area(self, name):
        return {test.name for test in self.tests.values() if test.area == name and not test.manual}

    def smoke(self):
        return set(tests.select(["smoke"], self.tests))

    def test_smoke_covers_every_area(self):
        self.assertEqual({self.tests[name].area for name in self.smoke()}, tests.areas() | {"cluster"})

    def test_all_is_every_area_and_no_manual_test(self):
        chosen = set(tests.select(["all"], self.tests))
        self.assertEqual(chosen, set().union(*(self.area(name) for name in tests.areas() | {"cluster"})))
        self.assertFalse([name for name in chosen if self.tests[name].manual])

    def test_a_pattern_reaches_manual_tests(self):
        manual = next(name for name, test in self.tests.items() if test.manual)
        self.assertEqual(list(tests.select([manual], self.tests)), [manual])

    def test_an_unknown_word_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no test matches 'TestNothing"):
            tests.select(["smoke", "TestNothing*"], self.tests)

    def test_documents_run_nothing(self):
        self.assertEqual(self.changed("README.md", "docs/a/b.md", "LICENSE"), set())

    def test_tooling_and_unit_tests_run_smoke(self):
        self.assertEqual(self.changed(".github/workflows/x.yml", "scripts/x.py", "internal/tools/x/main.go",
                                      "rgw/client_test.go", "rgw/x_fixture_test.go", "docs/a.md"), self.smoke())

    def test_a_test_file_runs_its_own_tests(self):
        test = self.tests["TestRGWS3"]
        own = {other.name for other in self.tests.values() if other.path == test.path}
        chosen = self.changed(test.path) - self.smoke()
        self.assertLessEqual(own - self.smoke(), chosen)
        self.assertLess(len(chosen), len(self.area("rgw")))

    def test_shared_helpers_run_the_area_of_their_directory(self):
        path = tests.INTEGRATION + "/rgw/nothing_starts_with_this_helpers_test.go"
        expected = {name for name in self.area("rgw") if "MultiCluster" not in name}
        self.assertEqual(self.changed(path), expected | self.smoke())

    def test_a_library_change_runs_its_area(self):
        for path, area in (("rgw/client.go", "rgw"), ("rbd/image.go", "rbd"), ("ceph/cluster.go", "cluster"),
                           ("go.mod", "cluster"), (tests.INTEGRATION + "/harness/rgw_gateway.go", "rgw"),
                           (tests.INTEGRATION + "/harness/services.go", "cluster")):
            with self.subTest(path):
                expected = {name for name in self.area(area) if "MultiCluster" not in name}
                self.assertEqual(self.changed(path), expected | self.smoke())

    def test_replication_code_also_runs_tests_of_two_clusters(self):
        self.assertEqual(self.changed("rgw/multisite/x.go"), self.area("rgw") | self.smoke())


class Splitting(unittest.TestCase):
    def setUp(self):
        self.tests = {name: tests.Test(name, path) for name, path in {
            "TestA": "internal/integration/osd_a_integration_test.go", "TestB": "internal/integration/osd_b_integration_test.go",
            "TestC": "internal/integration/pool_integration_test.go", "TestR": "internal/integration/rgw/sync_manual_test.go",
        }.items()}

    def split(self, seconds, **options):
        return tests.split(list(self.tests), self.tests, seconds, "20.2.6", **options)

    def test_every_topic_has_its_own_shares(self):
        shares = self.split({"TestA": 1700, "TestB": 800, "TestC": 700, "TestR": 60})
        self.assertEqual([(share["name"], share["tests"], share["manual"]) for share in shares],
                         [("cluster osd 1", "TestA", False), ("cluster osd 2", "TestB", False),
                          ("cluster pool", "TestC", False), ("rgw sync", "TestR", True)])

    def test_a_long_test_leaves_no_empty_share(self):
        shares = self.split({"TestA": 9000, "TestB": 1, "TestC": 1, "TestR": 1})
        self.assertTrue(all(share["tests"] for share in shares))
        self.assertEqual(sorted(" ".join(share["tests"] for share in shares).split()), sorted(self.tests))

    def test_plans_divide_the_runners_and_name_every_artifact_once(self):
        shares = self.split({})
        plans = tests.plans([("rgw on 20.2.6", shares[-1:]), ("TestR* on 20.2.6", [dict(shares[-1])]), ("empty", [])])
        self.assertEqual([(plan["name"], plan["max_parallel"]) for plan in plans],
                         [("rgw on 20.2.6", 16), ("TestR* on 20.2.6", 16)])
        self.assertEqual([share["artifact"] for plan in plans for share in plan["shares"]],
                         ["Ceph 20.2.6 rgw sync", "Ceph 20.2.6 rgw sync (2)"])

    def test_job_names_are_short_and_unique(self):
        found = tests.find_tests()
        names = [share["name"] for share in tests.split(tests.select(["all"], found), found, {}, "20.2.6")]
        self.assertEqual(len(names), len(set(names)))
        self.assertLessEqual(max(map(len, names)), 25)

    def test_a_missing_ledger_is_not_an_error(self):
        self.assertEqual(tests.load_seconds(None), {})
        self.assertEqual(tests.load_seconds("/nonexistent.json"), {})


class Images(unittest.TestCase):
    def test_each_role_has_an_image(self):
        images = tests.image_environment("18.2.4")
        self.assertEqual(images["CEPH_TEST_RBD_AUX_IMAGE"], tests.REGISTRY + "rbd-aux:official-18.2.4")
        self.assertEqual(len(images), len(tests.ROLES))
        self.assertEqual(set(tests.image_environment("18.2.4", "upstream").values()), {"quay.io/ceph/ceph:v18.2.4"})

    def test_the_helper_image_is_still_declared(self):
        self.assertEqual(len(tests.helper_images()), 1)


class BugTags(unittest.TestCase):
    """The catalogue of ceph_bug_ build tags, the source and the guide agree."""

    @classmethod
    def setUpClass(cls):
        guides = tests.ROOT / "docs/guides"
        cls.catalogue = json.loads((guides / "bug-compatibility-tags.json").read_text(encoding="utf-8"))
        cls.guide = (guides / "bug-compatibility.md").read_text(encoding="utf-8")
        cls.supported = {entry["tag"]: entry for entry in cls.catalogue["tags"] if entry["status"] == "supported"}
        cls.constrained = {}
        for path in tests.ROOT.rglob("*.go"):
            for line in re.findall(r"^//go:build .*", path.read_text(encoding="utf-8"), re.MULTILINE):
                for tag in re.findall(r"ceph_bug_\w+", line):
                    cls.constrained.setdefault(tag, set()).add(path.relative_to(tests.ROOT).as_posix())

    def test_entries_are_complete_and_unique(self):
        spellings = [entry["tag"] for entry in self.catalogue["tags"]]
        self.assertEqual(len(spellings), len(set(spellings)))
        for entry in self.catalogue["tags"]:
            self.assertEqual(set(entry), {"tag", "tracker", "status", "sources"})
            self.assertRegex(entry["tag"], r"^ceph_bug_[a-z0-9]+(_[a-z0-9]+)*$")
            self.assertRegex(entry["tracker"], r"^https://\S+$")
            self.assertIn(entry["status"], ("supported", "retired"))

    def test_source_uses_the_supported_tags_and_no_other(self):
        self.assertEqual(self.constrained, {tag: set(entry["sources"]) for tag, entry in self.supported.items()})

    def test_the_guide_describes_every_tag(self):
        self.assertEqual(set(re.findall(r"^### `(ceph_bug_\w+)`", self.guide, re.MULTILINE)),
                         {entry["tag"] for entry in self.catalogue["tags"]})

    def test_ci_selects_supported_tags_without_a_conflict(self):
        for release, selection in tests.BUG_TAGS.items():
            with self.subTest(release):
                chosen = set(selection.split(","))
                self.assertLessEqual(chosen, set(self.supported))
                self.assertFalse([pair for pair in self.catalogue["conflicts"] if set(pair) <= chosen])


class Running(unittest.TestCase):
    """Runs share with small programs in place of docker and go."""

    def run_share(self, events, code=0, left="", version="20.2.6"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "events").write_text("\n".join(json.dumps(event) for event in events) + "\n")
            (root / "left").write_text(left)
            programs = {"go": 'echo "$@" > %s/args; cat %s/events; exit %d' % (root, root, code), "docker": """
case "$1 $2" in
  "run --rm") echo "ceph version %s (abc) tentacle (stable)" ;;
  "container ls") if [ -e %s/args ]; then cat %s/left; fi ;;
esac""" % (version, root, root)}
            for name, body in programs.items():
                (root / name).write_text("#!/bin/sh\n" + body + "\n")
                (root / name).chmod(stat.S_IRWXU)
            found = {name: tests.Test(name, "internal/integration/x_integration_test.go") for name in ("TestA", "TestB")}
            printed, output, summary = io.StringIO(), root / "out/results.json", root / "summary.md"
            environment = {"PATH": "%s:%s" % (root, os.environ["PATH"]), "CI": "true", "GITHUB_STEP_SUMMARY": str(summary)}
            leftovers = tests.leftovers
            with mock.patch.dict(os.environ, environment), contextlib.redirect_stdout(printed), \
                    mock.patch.object(tests, "leftovers", lambda before: leftovers(before, seconds=0)):
                problems = tests.run(tests.share(found, "x", "20.2.6", "default"), found, output)
            return (problems, json.loads(output.read_text())["results"], (root / "args").read_text(),
                    summary.read_text(), printed.getvalue())

    @staticmethod
    def event(action, name, **fields):
        return {"Action": action, "Test": name, "Package": "p", **fields}

    def test_a_pass_records_each_test(self):
        problems, results, arguments, summary, _ = self.run_share([
            self.event("pass", "TestA/sub", Elapsed=1), self.event("pass", "TestA", Elapsed=61.4),
            self.event("output", "TestB", Output="    x_test.go:3: not applicable: Ceph 20.2.6 lacks x\n"),
            self.event("output", "TestB", Output="--- SKIP: TestB (0.00s)\n"), self.event("skip", "TestB", Elapsed=0)])
        self.assertEqual(problems, [])
        self.assertIn("- skipped TestB: x_test.go:3: not applicable: Ceph 20.2.6 lacks x", summary)
        self.assertEqual(results, {"TestA": {"result": "pass", "seconds": 61}, "TestB": {"result": "skip", "seconds": 0}})
        self.assertIn("-run ^(TestA|TestB)$ -artifacts -outputdir=", arguments)

    def test_a_failure_says_how_to_run_it_again(self):
        problems, _, _, summary, printed = self.run_share([
            self.event("output", "TestA/sub", Output="    x_test.go:3: wrong\n"), self.event("fail", "TestA/sub", Elapsed=1),
            self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)], code=1)
        self.assertEqual(problems, ["TestA failed"])
        self.assertIn("tests.py run TestA --release 20.2.6 --network default", summary)
        self.assertIn("x_test.go:3: wrong", summary)
        self.assertIn("::error title=Ceph 20.2.6 x::TestA failed", printed)

    def test_a_runner_that_lacks_something_is_a_problem(self):
        problems = self.run_share([
            self.event("output", "TestA/sub", Output="    x_test.go:3: no RBD driver\n"), self.event("skip", "TestA/sub", Elapsed=0),
            self.event("pass", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)])[0]
        self.assertEqual(problems, ["skipped TestA/sub: x_test.go:3: no RBD driver"])

    def test_a_test_that_never_reported_is_a_problem(self):
        self.assertEqual(self.run_share([self.event("pass", "TestA", Elapsed=2)])[0], ["TestB did not finish"])

    def test_a_failure_outside_a_test_is_a_problem(self):
        passed = [self.event("pass", name, Elapsed=2) for name in ("TestA", "TestB")]
        self.assertEqual(self.run_share(passed, code=1)[0], ["go test exited with 1"])

    def test_a_leftover_container_is_a_problem(self):
        passed = [self.event("pass", name, Elapsed=2) for name in ("TestA", "TestB")]
        self.assertEqual(self.run_share(passed, left="abc\n")[0], ["left behind: container abc"])

    def test_an_image_of_another_release_stops_the_share(self):
        with self.assertRaisesRegex(SystemExit, "does not hold Ceph 20.2.6"):
            self.run_share([], version="20.2.5")


if __name__ == "__main__":
    unittest.main()
