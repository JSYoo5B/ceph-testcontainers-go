import contextlib
import errno
import io
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock

import tests


class Selection(unittest.TestCase):
    """Uses the tests of this repository, so it also checks the naming rules."""

    @classmethod
    def setUpClass(cls):
        cls.tests = tests.find_tests()

    def changed(self, *paths):
        return set(tests.select_changed(paths, self.tests).chosen)

    def added(self, path):
        """What a change of this file runs beside smoke. The file must exist."""
        self.assertTrue((tests.ROOT / path).is_file(), path)
        return self.changed(path) - self.smoke()

    def users(self, path):
        """The automatic tests that use this file, by the analysis."""
        return {name for name in tests.users().files[path] if not self.tests[name].manual}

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

    def test_periodic_leaves_out_manual_tests_for_a_reason(self):
        for name, reason in tests.NOT_PERIODIC.items():
            with self.subTest(name):
                self.assertTrue(name in self.tests and self.tests[name].manual, "no such manual test")
                self.assertRegex(reason, r"^[A-Z].*\.$")
                self.assertEqual(list(tests.select([name], self.tests)), [name])  # /ci run reaches it

    def test_an_unknown_word_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no test matches 'TestNothing"):
            tests.select(["smoke", "TestNothing*"], self.tests)

    def test_documents_run_nothing(self):
        self.assertEqual(self.changed("README.md", "docs/a/b.md", "LICENSE"), set())

    def test_what_no_ceph_test_reads_runs_smoke(self):
        self.assertEqual(self.changed(".github/workflows/x.yml", "scripts/x.py", "internal/tools/x/main.go", "docs/a.md",
                                      "walkthrough/go.mod", "walkthrough/s3/upload_test.go"), self.smoke())
        for path in ("Makefile", "docs/guides/bug-compatibility-tags.json", "config/examples/minimal.json",
                     "internal/apiinventory/catalogue/store.go", "internal/integration/goceph/run.py", "rbd/mirror/image_name_rule_test.go",
                     "internal/integration/shared_cluster_gate_fixture_test.go"):
            with self.subTest(path):
                self.assertEqual(self.added(path), set())
        self.assertEqual(self.changed("rgw/rate_limit.go", "internal/apiinventory/catalogues/rgw/review.json"),
                         self.changed("rgw/rate_limit.go"))

    def test_a_test_file_runs_its_own_tests(self):
        for name in ("TestRGWS3", "TestRADOSPoolCases", "TestRollingUpgradeTentaclePatch"):
            with self.subTest(name):
                path = self.tests[name].path
                own = {other.name for other in self.tests.values() if other.path == path and not other.manual}
                self.assertEqual(self.added(path), own - self.smoke())

    def test_a_shared_helper_runs_its_users(self):
        for path, names in {
            "cluster_daemon_key_rotation_integration_helpers_test.go": {
                "TestClientKeyReplacement", "TestClientRevocation", "TestDaemonKeyRotation", "TestNetworkDelay",
                "TestNetworkDirectionAndPhase", "TestRADOSMutationOutcomes"},
            "cluster_client_rados_client_fixtures_integration_test.go": {"TestRADOSPoolCases"},
            "cluster_client_rados_object_receipts_integration_test.go": {"TestRADOSPoolCases"},
            "cluster_client_rados_object_receipts_integration_helpers_test.go": {"TestRADOSPoolCases"},
            "pool_placement_identity_integration_test.go": {"TestRADOSPoolCases"},
            "mgr_dashboard_certificate_integration_helpers_test.go": {"TestDashboardStoredCertificate"},
            "cluster_start_service_packages_oracle_helpers_test.go": {"TestServicePackages"},
            "rgw/s3_server_policies_integration_helpers_test.go": {"TestRGWS3ClientFeatures"},
            "cephfs/unsafe_client_kill_integration_helpers_test.go": {"TestCephFSClientKilledDuringUnsafeRequest"},
            "cephfs/dentry_lease_integration_helpers_test.go": {"TestCephFSDentryLeaseRecall"},
            "cephfs/grant_cleanup_integration_helpers_test.go": {"TestCephFSSubvolumeClientAuthorization"},
            "rgw/translation_supported_cases_helpers_test.go": {
                "TestMultiClusterRGWSyncTranslationFiltering", "TestHostNetworkMultiClusterRGWSyncTranslationFiltering"},
            "testdata/messenger_coverage.json": {"TestTargetedCommandRecipe"},
            "testdata/messenger_evidence.json": {"TestTargetedCommandRecipe"},
            "harness/shell_supervisor.go": {"TestCephFSJournalExportToolAvailability",
                                            "TestMultiClusterCephFSDirectoryRemovalRelease", "TestMultiClusterCephFSPeerRemovalDrain"},
            "harness/layout_receipt_integration_helpers.go": {"TestCephFSLayoutReceipt", "TestRBDImageIdentity", "TestRBDLayoutReceipt"},
        }.items():
            with self.subTest(path):
                self.assertEqual(self.added(tests.INTEGRATION + "/" + path), names)

    def test_no_user_of_a_file_is_left_out(self):
        automatic = sum(1 for test in self.tests.values() if not test.manual)
        seen = 0
        for path in tests.users().files:
            if "internal" not in Path(path).parts or path.startswith("internal/tools/") \
                    or path.endswith("_test.go") and not path.startswith(tests.INTEGRATION):
                continue
            using = self.users(path)
            if 2 * len(using) > automatic:
                continue
            seen += 1
            chosen, manual, left_out = tests.tests_of(path, self.tests)
            self.assertLessEqual(using, set(chosen), path)
            self.assertEqual((set(manual), left_out), (set(tests.users().files[path]) - using, []), path)
        self.assertGreater(seen, 500)

    def test_a_file_that_most_tests_use_runs_its_area(self):
        cluster = {name for name in self.area("cluster") if "MultiCluster" not in name and not self.tests[name].pairs}
        for path in ("ceph/pool.go", tests.INTEGRATION + "/harness/services_integration.go", "go.mod"):
            with self.subTest(path):
                self.assertEqual(self.added(path), cluster - self.smoke())

    def test_a_shared_internal_package_runs_the_service_tests_that_use_it(self):
        for package in ("internal/rbdobservation", "rgw/internal/rgwhook", "internal/perfcounter", "internal/mgrcommand"):
            files = [path for path in tests.users().files if Path(path).parent.as_posix() == package and not path.endswith("_test.go")]
            self.assertTrue(files, package)
            with self.subTest(package):
                users = set().union(*map(self.users, files))
                self.assertTrue({self.tests[name].area for name in users} & tests.areas())
                self.assertLessEqual(users, self.changed(*files))

    def test_library_code_runs_its_area_and_its_users_elsewhere(self):
        for path, area in (("rgw/rate_limit.go", "rgw"), ("rbd/immutable_object_cache.go", "rbd"), ("cephfs/expect/mds.go", "cephfs")):
            with self.subTest(path):
                expected = {name for name in self.area(area) | self.users(path) if "MultiCluster" not in name
                            and not (self.tests[name].pairs and self.tests[name].area == "cluster")}
                self.assertEqual(self.added(path), expected - self.smoke())
        self.assertIn("TestImmutableObjectCache", self.changed("rbd/immutable_object_cache.go"))

    def test_only_replication_code_runs_tests_of_two_clusters(self):
        two = {name for names in map(tests.users().declarations.get, tests.TWO_CLUSTERS) for name in names} \
            | {name for name in self.tests if "MultiCluster" in name}
        for path in ("rgw/rate_limit.go", "rbd/pool.go", "cephfs/expect/mds.go", "ceph/pool.go"):
            with self.subTest(path):
                change = tests.select_changed([path], self.tests)
                self.assertEqual((set(change.chosen) - self.smoke()) & two, set())
                self.assertTrue(set(change.left_out) & two)
        self.assertLessEqual(self.area("rgw"), self.changed("rgw/multisite/x.go"))
        for path in ("fault/site_link.go", "rbd/mirror/mirror.go"):
            self.assertIn("TestMultiClusterSiteReplication", self.added(path))
        pairs = self.added(tests.INTEGRATION + "/harness/multicluster_integration.go")
        self.assertEqual({self.tests[name].area for name in pairs}, tests.areas() | {"cluster"})

    def test_a_test_of_two_clusters_says_so_in_its_name(self):
        for function in tests.TWO_CLUSTERS:
            names = [name for name in tests.users().declarations[function] if not self.tests[name].manual]
            self.assertTrue(names)
            self.assertEqual([name for name in names if "MultiCluster" not in name], [], "these call " + function)

    def test_a_program_runs_the_tests_that_build_it(self):
        self.assertEqual(self.added(tests.INTEGRATION + "/awssdk/probe/go.mod"), {
            "TestRGWS3KeyRotation", "TestRGWOwnedRole", "TestRGWWebIdentity", "TestRGWPublicSDKConsumer", "TestRGWStableEndpoint"})
        self.assertEqual(self.added("internal/consumerevidence/ipcfixture/main.go"), {"TestConsumerEvidenceIPCFixture"})

    def test_an_embedded_file_runs_what_its_go_file_runs(self):
        for path, source in ((tests.INTEGRATION + "/rbd/scripts/image_identity.py", "rbd/image_identity_integration_helpers_test.go"),
                             (tests.INTEGRATION + "/harness/scripts/cephfs_intercluster.py", "harness/cephfs_multicluster_integration_helpers.go"),
                             (tests.INTEGRATION + "/scripts/mon_loss_fake_rados.py", "mon_recovery_majority_loss_client_fixture_test.go"),
                             ("ceph/internal/scripts/capacity.py", "../../ceph/ceph.go"), ("internal/blockio/control.py", "../blockio/script.go")):
            with self.subTest(path):
                source = os.path.normpath(tests.INTEGRATION + "/" + source)
                self.assertEqual(tests.embedding(path), [source])
                self.assertEqual(self.added(path), self.added(source))
        entry = "ceph/internal/scripts/" + next((tests.ROOT / "ceph/internal/scripts").glob("*.sh")).name
        self.assertEqual(tests.embedding(entry), ["ceph/ceph.go"])  # by a pattern
        nowhere = tests.INTEGRATION + "/rgw/scripts/nothing_embeds_this.py"
        self.assertEqual(self.changed(nowhere) - self.smoke(), {name for name in self.area("rgw") if "MultiCluster" not in name} - self.smoke())

    def test_a_deleted_file_counts_only_if_nothing_else_of_its_package_changed(self):
        gone = tests.INTEGRATION + "/rgw/gone_integration_helpers_test.go"
        beside = tests.INTEGRATION + "/rgw/s3_server_policies_integration_helpers_test.go"
        self.assertEqual(self.changed(gone), {name for name in self.area("rgw") if "MultiCluster" not in name} | self.smoke())
        self.assertEqual(self.changed(gone, beside), self.changed(beside))
        self.assertEqual(self.changed("rgw/gone_test.go"), self.smoke())

    def test_a_change_names_the_manual_tests_that_use_it(self):
        krbd = {name for name in self.tests if re.match("Test(HostNetwork)?KRBD", name)}
        for path in ("rbd/krbd/krbd.go", "cephfs/kernelmount/kernelmount.go", "ceph/kernelclient/kernelclient.go"):
            with self.subTest(path):
                self.assertTrue(tests.select_changed([path], self.tests).manual)
        change = tests.select_changed(["rbd/krbd/krbd.go"], self.tests)
        self.assertLessEqual(krbd, set(change.manual))
        self.assertRegex(tests.remarks(change, self.tests), r"(?m)^/ci run .*\bTestKRBD\*")
        path = self.tests["TestKRBDFixture"].path
        change = tests.select_changed([path], self.tests)
        self.assertEqual(set(change.manual), {name for name in krbd if self.tests[name].path == path})
        for path in ("desktop_nbd_helpers_test.go", "cluster_daemon_oom_native_helpers_test.go", "rbd/krbd_fixture_integration_helpers_test.go"):
            with self.subTest(path):
                self.assertEqual(self.added(tests.INTEGRATION + "/" + path), set())
                self.assertTrue(tests.select_changed([tests.INTEGRATION + "/" + path], self.tests).manual)

    def test_the_words_for_a_comment_match_these_tests_only(self):
        some = {name: tests.Test(name, "x_manual_test.go") for name in ("TestKRBDOne", "TestKRBDTwo", "TestKernelA", "TestKernelB", "TestOther")}
        self.assertEqual(tests.patterns(["TestKRBDOne", "TestKRBDTwo", "TestKernelA"], some), ["TestKRBD*", "TestKernelA"])

    def test_a_branch_that_does_not_compile_is_planned_by_name(self):
        helper = tests.INTEGRATION + "/cluster_client_auth_integration_helpers_test.go"
        with tempfile.TemporaryDirectory() as directory:
            program = Path(directory, "internal/tools/testusers/main.go")
            program.parent.mkdir(parents=True)
            Path(directory, "go.mod").write_text("module example.invalid\n\ngo 1.26\n")
            program.write_text('package main\n\nimport "os"\n\nfunc main() { println("x.go:1:1: syntax error"); os.Exit(1) }\n')
            broken = tests.users_in(Path(directory))
        self.assertIn("x.go:1:1: syntax error", broken.problem)
        with mock.patch.object(tests, "users", return_value=broken):
            change = tests.select_changed([helper, "rgw/client.go", tests.INTEGRATION + "/rbd/krbd_fixture_integration_helpers_test.go"], self.tests)
            self.assertIn("TestAuthCiphersAndTicketLifetimes", change.chosen)  # a file beside it that starts with its name
            self.assertIn("TestRGWS3", change.chosen)
            self.assertNotIn("TestRBDPools", change.chosen)  # a manual test starts with the name of that helper
            self.assertIn("syntax error", tests.remarks(change, self.tests))
            self.assertEqual(tests.select_changed(["Makefile"], self.tests).problem, "")

    def test_a_changed_path_is_the_name_of_the_file(self):
        name = "rgw/테스트.go"
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(tests, "ROOT", Path(directory)):
            def git(*arguments):
                subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.com", *arguments],
                               cwd=directory, check=True)
            git("init", "-q")
            git("config", "core.quotePath", "true")
            git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "base")
            (Path(directory) / name).parent.mkdir()
            (Path(directory) / name).touch()
            git("add", ".")
            git("commit", "-q", "--no-gpg-sign", "-m", "change")
            self.assertEqual(tests.changed_paths("HEAD^"), [name])


class Fixed(unittest.TestCase):
    """Tests that start one fixed Ceph image whatever the job says."""

    def setUp(self):
        self.tests = tests.find_tests()

    def planned(self, *arguments):
        with mock.patch.object(tests, "write_output") as write:
            tests.main(["plan", *arguments])
        return json.loads(write.call_args[0][1])

    def places(self, jobs, name):
        return [(job["release"], job["source"]) for job in jobs if name in job["tests"].split()]

    def test_the_declaration_matches_the_image_in_the_source(self):
        package = tests.ROOT / tests.INTEGRATION
        text = {path: path.read_text(encoding="utf-8") for path in package.glob("*_test.go")}
        images = [found for body in text.values() for found in re.findall(r'^const tentacleWithoutKeyTypes = "(.*)"$', body, re.MULTILINE)]
        self.assertEqual(images, [tests.image_environment(*place)["CEPH_TEST_ESSENTIAL_IMAGE"] for place in set(tests.FIXED.values())])
        users = {name for body in text.values()
                 for name, code in re.findall(r"^func (Test\w+)\(.*?\{\n(.*?)^\}", body, re.MULTILINE | re.DOTALL)
                 if "tentacleWithoutKeyTypes" in code}
        self.assertEqual(users, set(tests.FIXED))

    def test_a_plan_has_each_of_them_once_where_it_belongs(self):
        for arguments in (["all", "--release", "all"], ["cluster"], [*tests.FIXED, "--release", "19.2.8", "--release", "20.2.3"],
                          ["all", "--release", "20.2.3", "--source", "upstream"]):
            jobs = self.planned(*arguments)
            self.assertEqual(len({job["title"] for job in jobs}), len(jobs))
            for name, place in tests.FIXED.items():
                with self.subTest(arguments, name=name):
                    self.assertEqual(self.places(jobs, name), [place])
        self.assertEqual(len(self.places(self.planned("all", "--release", "all"), "TestRGWS3")), len(tests.RELEASES))

    def test_a_change_of_one_or_of_its_helper_runs_them_with_the_default_plan(self):
        paths = [self.tests[name].path for name in tests.FIXED]
        paths.append(tests.INTEGRATION + "/cluster_client_auth_ciphers_integration_helpers_test.go")
        for path in paths:
            with self.subTest(path), mock.patch.object(tests, "changed_paths", return_value=[path]):
                jobs = self.planned("--changed", "base", "--network", "default")
                for name, place in tests.FIXED.items():
                    self.assertEqual(self.places(jobs, name), [place])

    def test_a_local_run_says_which_release_it_uses(self):
        name, printed = next(iter(tests.FIXED)), io.StringIO()
        with mock.patch.object(tests, "run", return_value=[]) as run, contextlib.redirect_stdout(printed):
            tests.main(["run", name, "--release", "19.2.8"])
        self.assertEqual([(call[0][0]["release"], call[0][0]["source"]) for call in run.call_args_list], [tests.FIXED[name]])
        self.assertIn(name + " always runs Ceph 20.2.3 upstream", printed.getvalue())

    def test_one_more_test_can_have_a_release_of_its_own(self):
        jobs = self.planned("TestRGWS3", "--also", "TestRBDLifecycle", "20.2.2", "--runner", "arm")
        self.assertEqual([(job["tests"], job["release"], job["runner"]) for job in jobs],
                         [("TestRGWS3", tests.RELEASES[0], "arm"), ("TestRBDLifecycle", "20.2.2", "arm")])


class TwoReleases(unittest.TestCase):
    """Tests that run an older and a newer release together."""

    @classmethod
    def setUpClass(cls):
        cls.tests = tests.find_tests()
        cls.mixed = {name: test.pairs for name, test in cls.tests.items() if test.pairs}

    def planned(self, *arguments):
        with mock.patch.object(tests, "write_output") as write:
            tests.main(["plan", *arguments])
        return json.loads(write.call_args[0][1])

    def places(self, jobs):
        found = {}
        for job in jobs:
            for name in job["tests"].split():
                found.setdefault(name, []).append(job["release"])
        return found

    def test_the_planner_finds_every_call(self):
        calls = {}
        for path in (tests.ROOT / tests.INTEGRATION).rglob("*.go"):
            count = len(re.findall(r"\bharness\.ReleasePair\(", path.read_text(encoding="utf-8")))
            if count:
                calls[path.relative_to(tests.ROOT).as_posix()] = count
        found = {}
        for name in self.mixed:
            found[self.tests[name].path] = found.get(self.tests[name].path, 0) + 1
        self.assertEqual(calls, found, "write harness.ReleasePair(t, \"19+20\") on one line in the body of the Test function")

    def test_every_pair_of_a_test_has_a_supported_patch(self):
        for name, specs in self.mixed.items():
            for spec in specs:
                with self.subTest(name, spec=spec):
                    self.assertIsNotNone(tests.resolve(spec), "no release in RELEASES for " + spec)
                    tests.check_pair(tests.resolve(spec))

    def test_the_pairs_come_from_the_supported_releases(self):
        with mock.patch.object(tests, "RELEASES", ("20.2.6", "21.2.2", "19.2.8", "18.2.8")):
            self.assertEqual(tests.release_pairs(), ["18.2.8+19.2.8", "18.2.8+20.2.6", "19.2.8+20.2.6", "19.2.8+21.2.2", "20.2.6+21.2.2"])

    def test_a_new_patch_moves_the_pairs_and_keeps_the_tests(self):
        before = self.places(self.planned("all", "--release", "all"))
        old = tests.RELEASES[0]
        new = old.rsplit(".", 1)[0] + ".99"
        with mock.patch.object(tests, "RELEASES", (new, *tests.RELEASES[1:])):
            after = self.places(self.planned("all", "--release", "all"))
        for name in self.mixed:
            self.assertEqual(after[name], ["+".join(new if each == old else each for each in pair.split("+")) for pair in before[name]])

    def test_a_plan_has_each_of_them_once_on_each_pair(self):
        for arguments in (["all", "--release", "all"], ["all"], list(self.mixed)):
            with self.subTest(arguments[:3]):
                jobs = self.planned(*arguments)
                places = self.places(jobs)
                for name in self.mixed:
                    self.assertEqual(sorted(places[name]), sorted(tests.pairs_of([name])))
                for job in jobs:
                    self.assertEqual({name in self.mixed for name in job["tests"].split()}, {"+" in job["release"]})

    def test_an_upgrade_from_a_fixed_patch_is_planned_once(self):
        places = self.places(self.planned("all", "--release", "all"))
        self.assertEqual(places["TestRollingUpgradeTentaclePatch"], ["20.2.3+" + tests.resolve("19+20").split("+")[1]])
        self.assertEqual(places["TestRollingUpgradeRefusesThreeReleases"], ["18.2.8+" + tests.resolve("19+20").split("+")[1]])

    def test_smoke_runs_no_pair(self):
        self.assertFalse([name for name in tests.select(["smoke"], self.tests) if name in self.mixed])

    def test_a_change_of_their_file_runs_them_on_every_pair(self):
        for name in self.mixed:
            with self.subTest(name), mock.patch.object(tests, "changed_paths", return_value=[self.tests[name].path]):
                self.assertEqual(self.places(self.planned("--changed", "base"))[name], tests.pairs_of([name]))

    def test_one_release_or_a_wrong_pair_is_refused(self):
        name = "TestRollingUpgradeSquidToUmbrella"
        for release, message in (("19.2.8", "runs on 19.2.8+21.2.2, not on 19.2.8"), ("21.2.2+19.2.8", "the supported pairs are"),
                                 ("18.2.8+21.2.2", "the supported pairs are"), ("19+21", "the supported pairs are"),
                                 ("19.2.8+20.2.6", "runs on 19.2.8+21.2.2, not on 19.2.8+20.2.6")):
            printed = io.StringIO()
            with self.subTest(release), contextlib.redirect_stderr(printed), self.assertRaises(SystemExit):
                tests.main(["plan", name, "--release", release])
            self.assertIn(message, printed.getvalue())

    def test_another_patch_of_the_same_lines_can_be_named(self):
        jobs = self.planned("TestRollingUpgradeSquidToTentacle", "--release", "19.2.3+20.2.1")
        self.assertEqual([job["release"] for job in jobs], ["19.2.3+20.2.1"])


class Jobs(unittest.TestCase):
    def setUp(self):
        self.tests = {name: tests.Test(name, "internal/integration/" + path) for name, path in {
            "TestA": "osd_storage_a_integration_test.go", "TestB": "osd_storage_integration_test.go",
            "TestC": "osd_recovery_integration_test.go", "TestO": "rgw/sync-owned_policy_integration_test.go", "TestR": "rgw/sync_policy_manual_test.go"}.items()}

    def test_every_topic_is_one_job(self):
        self.assertEqual([(job["name"], job["tests"], job["manual"]) for job in tests.split(self.tests, self.tests, "20.2.6")],
                         [("osd recovery", "TestC", False), ("osd storage", "TestA TestB", False),
                          ("rgw sync", "TestR", True), ("rgw sync owned", "TestO", False)])

    def test_the_first_word_of_a_topic_selects_it(self):
        self.assertEqual(set(tests.select(["osd"], self.tests)), {"TestA", "TestB", "TestC"})
        self.assertEqual(set(tests.select(["rgw"], self.tests)), {"TestO"})  # only a name reaches a manual test

    def test_a_job_shows_its_group_and_saves_its_own_artifact(self):
        sync = tests.split(["TestR"], self.tests, "20.2.6")
        found = tests.matrix([("rgw on 20.2.6", sync), ("TestR* on 20.2.6", sync)])
        self.assertEqual([(job["title"], job["artifact"]) for job in found],
                         [("rgw on 20.2.6 / rgw sync", "20.2.6 rgw sync"), ("TestR* on 20.2.6 / rgw sync", "20.2.6 rgw sync (2)")])

    def test_more_jobs_than_github_accepts_are_refused(self):
        with self.assertRaisesRegex(ValueError, "257 jobs"):
            tests.matrix([("x", [tests.job(["TestA"], "x", "20.2.6")] * 257)])

    def test_names_are_short_and_every_release_fits_one_run(self):
        found = tests.find_tests()
        names = tests.select(["all"], found)
        jobs = tests.matrix(tests.plan(names, found, tests.expand(["all"], names)))
        self.assertLessEqual(len(jobs), tests.MATRIX)
        self.assertFalse([job["name"] for job in jobs if not re.fullmatch(r"[a-z0-9]+( [a-z0-9]+)*", job["name"]) or len(job["name"]) > 32])


class Images(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tests = tests.find_tests()

    def test_each_role_has_an_image(self):
        images = tests.image_environment("18.2.4")
        self.assertEqual(images["CEPH_TEST_RBD_AUX_IMAGE"], tests.REGISTRY + "rbd-aux:official-18.2.4")
        self.assertEqual(len(images), len(tests.ROLES))
        self.assertEqual(set(tests.image_environment("18.2.4", "upstream").values()), {"quay.io/ceph/ceph:v18.2.4"})

    def test_the_helper_image_is_still_declared(self):
        self.assertEqual(len(tests.helper_images()), 1)

    def planned(self, word, release="20.2.6", **environment):
        """The external images of the jobs that a selection plans."""
        with mock.patch.dict(os.environ, {"CI": "true", **environment}):
            for variable in {variable for _, variable, _ in tests.declared_images()} - {"", *environment}:
                os.environ.pop(variable, None)
            return {image for _, jobs in tests.plan(tests.select([word], self.tests), self.tests, [release])
                    for job in jobs for image in tests.external_images(job["tests"].split(), release)}

    def test_a_plan_contains_the_external_images_of_its_tests(self):
        helper = tests.REGISTRY + "%s:v1"
        for word, images in (
            ("TestRGWBrokerNotifications", {"apache/kafka:4.4.0", "rabbitmq:4.4.2-management-alpine"}),
            ("TestRGWWebIdentity", {"quay.io/keycloak/keycloak:26.8.4"}),
            ("TestRGWExternalKMS", {"hashicorp/vault:1.21.4"}),
            ("TestCaptureTargetTraffic", {helper % "capture", "busybox:1.37.0"}),
            ("TestClockOffsetMonitors", {helper % "clock"}),
            ("TestBlockIOMainDeviceRecovery", {helper % "blockio"}),
            ("TestRGWS3", set()),
        ):
            with self.subTest(word=word):
                self.assertEqual(self.planned(word), images)

    def test_the_official_image_has_the_release_of_the_job(self):
        self.assertEqual(self.planned("TestMGRImageOfficialSlot", "19.2.8"), {"quay.io/ceph/ceph:v19.2.8"})

    def test_every_declared_pattern_names_a_test(self):
        for image, _, patterns in tests.declared_images():
            for pattern in patterns:
                with self.subTest(image=image, pattern=pattern):
                    self.assertTrue(tests.select([pattern], self.tests))

    def test_the_job_of_a_pair_has_both_releases(self):
        for source, older, newer in (("pruned", tests.REGISTRY + "rgw:official-19.2.8", tests.REGISTRY + "rgw:official-20.2.6"),
                                     ("upstream", "quay.io/ceph/ceph:v19.2.8", "quay.io/ceph/ceph:v20.2.6")):
            images = tests.image_environment("19.2.8+20.2.6", source)
            self.assertEqual(len(images), 2 * len(tests.ROLES))
            self.assertEqual((images["CEPH_TEST_RGW_IMAGE"], images["CEPH_TEST_OTHER_RGW_IMAGE"]), (older, newer))
        declared = [("quay.io/ceph/ceph:v", "", ["TestA"])]
        with mock.patch.object(tests, "declared_images", lambda: declared):
            self.assertEqual(tests.external_images(["TestA"], "19.2.8+20.2.6"), ["quay.io/ceph/ceph:v19.2.8", "quay.io/ceph/ceph:v20.2.6"])

    def test_a_variable_replaces_the_declared_image(self):
        for variable, word in (("CEPH_TEST_VAULT_IMAGE", "TestRGWExternalKMS"),
                               ("CEPH_TEST_BLOCKIO_HELPER_IMAGE", "TestBlockIOMainDeviceRecovery")):
            with self.subTest(variable=variable):
                self.assertEqual(self.planned(word, **{variable: "example.invalid/mine:1"}), {"example.invalid/mine:1"})

    def test_only_a_desk_uses_a_replacement_that_the_engine_has(self):
        with mock.patch.object(tests, "on_engine", return_value=True):
            for ci, images in (("", set()), ("true", {"mine:dev"})):
                with self.subTest(ci=ci):
                    self.assertEqual(self.planned("TestRGWExternalKMS", CI=ci, CEPH_TEST_VAULT_IMAGE="mine:dev"), images)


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

    def test_local_checks_exercise_each_supported_tag(self):
        commands = subprocess.check_output(["make", "-n", "test", "compile-check"], cwd=tests.ROOT, text=True, timeout=30)
        # What a build tests is the tags that change the package, so one build can hold several of them.
        builds = {}
        for tags, packages in re.findall(r"\bgo test .*?-tags=(\S+) (.*)", commands):
            for package in packages.split():
                changing = {tag for tag in tags.split(",")
                            if any(str(Path(source).parent) == str(Path(package)) for source in self.supported[tag]["sources"])}
                builds.setdefault(package, []).append(changing)
        for tag, package in {"ceph_bug_55304": "./ceph/", "ceph_bug_68853": "./cephfs/mirror/", "ceph_bug_72380": "./internal/integration/",
                             "ceph_bug_76967": "./rbd/mirror/", "ceph_bug_63373": "./rgw/multisite/",
                             "ceph_bug_74579": "./rgw/multisite/", "ceph_bug_79803": "./rgw/multisite/"}.items():
            self.assertIn({tag}, builds[package])
        self.assertEqual(set(self.supported), {tag for built in builds.values() for tags in built for tag in tags})
        for together in ({"ceph_bug_74579", "ceph_bug_79803"}, {"ceph_bug_63373", "ceph_bug_74579", "ceph_bug_79803"}):
            self.assertIn(together, builds["./rgw/multisite/"])
        checked = [set(tags.split(",")) for tags in re.findall(r"\bgo vet .*?-tags=(\S+)", commands)]
        self.assertIn(set(self.supported), checked)

    def test_ci_selects_supported_tags_without_a_conflict(self):
        for release in {**tests.BUG_TAGS, **tests.ARM64_BUG_TAGS}:
            with self.subTest(release):
                chosen = set(tests.bug_tags(release, "aarch64").split(","))
                self.assertLessEqual(chosen, set(self.supported))
                self.assertFalse([pair for pair in self.catalogue["conflicts"] if set(pair) <= chosen])

    def test_ci_selects_an_arm64_tag_on_arm64_only(self):
        for machine, want in {"aarch64": "ceph_bug_76967", "arm64": "ceph_bug_76967", "x86_64": ""}.items():
            self.assertEqual(tests.bug_tags("20.2.0", machine), "ceph_bug_72380" + ("," + want if want else ""))
            self.assertEqual(tests.bug_tags("20.2.1", machine), want)
            self.assertEqual(tests.bug_tags("20.2.6", machine), "")

    def test_a_pair_gets_the_tags_of_both_releases_without_a_conflict(self):
        self.assertEqual(tests.bug_tags("18.2.8+19.2.6", "x86_64").split(","),
                         list(dict.fromkeys(",".join((tests.BUG_TAGS["18.2.8"], tests.BUG_TAGS["19.2.6"])).split(","))))
        self.assertEqual(tests.bug_tags("18.2.8+20.2.6", "x86_64"), tests.BUG_TAGS["18.2.8"])
        planned = tests.pairs_of(tests.find_tests())
        self.assertTrue(planned)
        for pair in planned:
            with self.subTest(pair):
                chosen = set(tests.bug_tags(pair, "aarch64").split(","))
                self.assertFalse([tags for tags in self.catalogue["conflicts"] if set(tags) <= chosen])

    def test_fifo_selection_covers_published_quincy_and_reef_only(self):
        affected = {f"17.2.{patch}" for patch in range(9)} | {f"18.2.{patch}" for patch in range(9) if patch != 3}
        for machine in ("x86_64", "aarch64", "arm64"):
            selected = {release for release in tests.BUG_TAGS
                        if "ceph_bug_63373" in tests.bug_tags(release, machine).split(",")}
            self.assertEqual(selected, affected)
            self.assertEqual(tests.bug_tags("17.2.2", machine), "ceph_bug_55304,ceph_bug_63373")
            self.assertEqual(tests.bug_tags("19.2.6", machine), "ceph_bug_74579,ceph_bug_79803")
            self.assertEqual(tests.bug_tags("19.2.8", machine), "")

    def test_directory_descriptor_selection_covers_the_affected_patches_only(self):
        affected = {"17.2.8", *(f"18.2.{patch}" for patch in range(4, 9)), "19.2.0", "19.2.1", "19.2.2"}
        self.assertEqual({release for release, chosen in tests.BUG_TAGS.items() if "ceph_bug_68853" in chosen.split(",")},
                         affected)


class Running(unittest.TestCase):
    """Runs a job with small programs in place of docker and go."""

    ryuk = "testcontainers/ryuk:1.2.3"
    config = 'const ReaperDefaultImage = "' + ryuk + '"\n'

    def run_job(self, events, code=0, left="", version="20.2.6", source="pruned", config=config, fail_pull="",
                release="20.2.6", discovery=False, classify=None, newer="", wrong="none"):
        root = self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "events").write_text("\n".join(json.dumps(event) for event in events) + "\n")
        (root / "left").write_text(left)
        (root / "config.go").write_text(config)
        programs = {"go": """
case "$1" in
  list) case "$*" in *github.com/testcontainers/testcontainers-go/internal/config) ;; *) exit 1 ;; esac
        echo "$FAKE_DIR" ;;
  test) echo "$@" > "$FAKE_DIR/args"
        cat "$FAKE_DIR/pulls" > "$FAKE_DIR/prepared"
        cat "$FAKE_DIR/events"; exit %d ;;
  *) exit 1 ;;
esac""" % code, "docker": """
case "$1 $2" in
  "pull --quiet")
    echo "$3" >> "$FAKE_DIR/pulls"
    case "|$FAIL_PULL|" in *"|$3|"*) exit 1 ;; esac ;;
  "run --rm") echo "$4 $5" >> "$FAKE_DIR/checks"
    case "$*" in *"$WRONG"*) echo "ceph version 1.2.3 (abc) tentacle (stable)" ;; *20.2.6*) echo "ceph version ${NEWER:-%s} (abc) tentacle (stable)" ;;
      *) echo "ceph version %s (abc) tentacle (stable)" ;; esac ;;
  "container ls") if [ -e "$FAKE_DIR/args" ]; then cat "$FAKE_DIR/left"; fi ;;
esac""" % (version, version)}
        for name, body in programs.items():
            (root / name).write_text("#!/bin/sh\n" + body + "\n")
            (root / name).chmod(stat.S_IRWXU)
        found = {name: tests.Test(name, "internal/integration/x_integration_test.go") for name in ("TestA", "TestB")}
        printed, output, summary = io.StringIO(), root / "out/results.json", root / "summary.md"
        environment = {"PATH": "%s:%s" % (root, os.environ["PATH"]), "CI": "true", "GITHUB_STEP_SUMMARY": str(summary),
                       "FAKE_DIR": str(root), "FAIL_PULL": fail_pull, "NEWER": newer, "WRONG": wrong}
        leftovers = tests.leftovers
        with mock.patch.dict(os.environ, environment), contextlib.redirect_stdout(printed), \
                mock.patch.object(tests.time, "sleep"), \
                mock.patch.object(tests, "leftovers", lambda before: leftovers(before, seconds=0)):
            entry = tests.job(found, "x", release, "default", source)
            if discovery:
                entry["discovery"] = True
            with mock.patch.object(tests.expected_failures, "classify", classify or tests.expected_failures.classify):
                problems = tests.run(entry, found, output)
        return (problems, json.loads(output.read_text())["results"], (root / "args").read_text(),
                summary.read_text(), printed.getvalue())

    def test_go_test_receives_the_release_tags_for_both_image_sources(self):
        for source in ("pruned", "upstream"):
            for release, want in (("17.2.2", ["-tags=ceph_bug_55304,ceph_bug_63373"]),
                                  ("18.2.0", ["-tags=ceph_bug_63373"]),
                                  ("18.2.2", ["-tags=ceph_bug_63373"]),
                                  ("19.2.0", ["-tags=ceph_bug_68853"]),
                                  ("19.2.3", [])):
                with self.subTest(source=source, release=release):
                    events = [self.event("pass", name, Elapsed=1) for name in ("TestA", "TestB")]
                    problems, _, args, _, _ = self.run_job(events, source=source, version=release, release=release)
                    self.assertEqual(problems, [])
                    self.assertEqual([arg for arg in args.split() if arg.startswith("-tags")], want)

    def test_both_sources_prepare_the_module_reaper_and_all_other_images_before_go_test(self):
        for source in ("pruned", "upstream"):
            with self.subTest(source=source):
                self.run_job([self.event("pass", name, Elapsed=1) for name in ("TestA", "TestB")], source=source)
                roles = set(tests.image_environment("20.2.6", source).values())
                prepared = (self.root / "prepared").read_text().splitlines()
                self.assertCountEqual(prepared, [*roles, *tests.helper_images(), self.ryuk])

    def test_cannot_resolve_one_tagged_reaper(self):
        for config in ("", self.config * 2, 'const ReaperDefaultImage = "testcontainers/ryuk"'):
            with self.subTest(config=config):
                with self.assertRaisesRegex(SystemExit, "Ryuk"):
                    self.run_job([], config=config)
                self.assertFalse((self.root / "args").exists())

    def test_preparation_command_errors_stay_in_the_log_and_identify_the_step(self):
        job = tests.job(["TestRGWS3"], "rgw s3", "20.2.6")
        for failure, command, diagnostic, reason in (
            ("lookup", "go list -find", "connection refused", "Ryuk lookup (go list) exited with 1"),
            ("release", "docker run --rm --entrypoint ceph", "exec format error",
             "Ceph release check (docker run) exited with 125"),
            ("missing", "docker pull --quiet", os.strerror(errno.ENOENT), "cannot start docker pull"),
        ):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "config.go").write_text(self.config)
                (root / "go").write_text("""#!/bin/sh
if [ "$1" = test ]; then echo ran > "$FAKE_DIR/ran"; exit 1; fi
if [ "$FAIL" = lookup ]; then echo "module download: connection refused" >&2; exit 1; fi
echo "$FAKE_DIR"
""")
                (root / "go").chmod(stat.S_IRWXU)
                if failure != "missing":
                    (root / "docker").write_text("""#!/bin/sh
if [ "$1" = run ]; then echo "exec format error" >&2; exit 125; fi
""")
                    (root / "docker").chmod(stat.S_IRWXU)
                summary, output = root / "summary", root / "results.json"
                env = {**os.environ, "PATH": directory, "FAKE_DIR": directory, "FAIL": failure,
                       "CI": "true", "GITHUB_STEP_SUMMARY": str(summary)}
                result = subprocess.run([sys.executable, tests.__file__, "job", json.dumps(job), "--output", str(output)],
                                        env=env, text=True, capture_output=True, timeout=30)
                self.assertEqual(result.returncode, 1)
                self.assertIn("+ " + command, result.stdout)
                self.assertIn(diagnostic, result.stderr)
                self.assertFalse((root / "ran").exists())
                artifact = json.loads(output.read_text())
                self.assertEqual(artifact["results"], {})
                self.assertIn(reason, artifact["preparation_error"])
                self.assertIn("go test did not run: " + artifact["preparation_error"], result.stdout)
                self.assertIn(reason, summary.read_text())
                if failure != "missing":
                    self.assertNotIn(diagnostic, result.stdout)
                    self.assertNotIn(diagnostic, summary.read_text())
                    self.assertNotIn(diagnostic, output.read_text())

    def test_reaper_pull_failure_is_bounded_and_has_no_test_results(self):
        with self.assertRaisesRegex(SystemExit, "cannot pull " + self.ryuk):
            self.run_job([], fail_pull=self.ryuk)
        self.assertFalse((self.root / "args").exists())
        self.assertEqual((self.root / "pulls").read_text().splitlines().count(self.ryuk), 4)
        artifact = json.loads((self.root / "out/results.json").read_text())
        self.assertEqual(artifact["results"], {})
        self.assertIn("cannot pull " + self.ryuk, artifact["preparation_error"])
        self.assertIn("go test did not run", (self.root / "summary.md").read_text())

    def test_an_external_image_that_cannot_be_pulled_stops_the_job(self):
        declared = [("example.invalid/broker:1", "", ["TestA"]), ("example.invalid/other:1", "", ["TestOther"])]
        with mock.patch.object(tests, "declared_images", lambda: declared):
            with self.assertRaisesRegex(SystemExit, "Image preparation failed.*cannot pull example.invalid/broker:1"):
                self.run_job([], fail_pull="example.invalid/broker:1")
        self.assertFalse((self.root / "args").exists())
        pulls = (self.root / "pulls").read_text().splitlines()
        self.assertEqual(pulls.count("example.invalid/broker:1"), 4)
        self.assertNotIn("example.invalid/other:1", pulls)
        artifact = json.loads((self.root / "out/results.json").read_text())
        self.assertEqual(artifact["preparation_error"], "cannot pull example.invalid/broker:1")
        self.assertEqual(artifact["results"], {})

    def test_every_image_that_cannot_be_pulled_is_named(self):
        with self.assertRaisesRegex(SystemExit, "cannot pull ghcr.io/.*cephfs:official-20.2.6; cannot pull ghcr.io/.*rgw:official-20.2.6"):
            self.run_job([], fail_pull="ghcr.io/jsyoo5b/ceph-testcontainers-cephfs:official-20.2.6|ghcr.io/jsyoo5b/ceph-testcontainers-rgw:official-20.2.6")
        pulls = (self.root / "pulls").read_text().splitlines()
        self.assertEqual(sorted({pulls.count(image) for image in pulls}), [1, 4])

    def test_images_are_pulled_at_the_same_time(self):
        both = threading.Barrier(2, timeout=10)  # one pull after another would never meet
        with mock.patch.object(tests, "pull", lambda image: both.wait()):
            tests.pull_all(["a", "b"])

    def test_reaper_start_failure_after_pull_keeps_the_real_results(self):
        problems, results, _, summary, _ = self.run_job([
            self.event("output", "TestA", Output="    x_test.go:3: reaper: new reaper: run container: error\n"),
            self.event("fail", "TestA", Elapsed=1), self.event("pass", "TestB", Elapsed=2)], code=1)
        self.assertEqual(problems, ["TestA failed during Ryuk startup"])
        self.assertIn("TestA failed during Ryuk startup", summary)
        self.assertEqual(results, {"TestA": {"result": "fail", "seconds": 1}, "TestB": {"result": "pass", "seconds": 2}})

    @staticmethod
    def event(action, name, **fields):
        return {"Action": action, "Test": name, "Package": "p", **fields}

    def test_a_pass_records_each_test(self):
        problems, results, arguments, summary, _ = self.run_job([
            self.event("pass", "TestA/sub", Elapsed=1), self.event("pass", "TestA", Elapsed=61.4),
            self.event("output", "TestB", Output="    x_test.go:3: not applicable: Ceph 20.2.6 lacks x\n"),
            self.event("output", "TestB", Output="--- SKIP: TestB (0.00s)\n"), self.event("skip", "TestB", Elapsed=0)])
        self.assertEqual(problems, [])
        self.assertIn("- skipped TestB: x_test.go:3: not applicable: Ceph 20.2.6 lacks x", summary)
        self.assertEqual(results, {"TestA": {"result": "pass", "seconds": 61}, "TestB": {"result": "skip", "seconds": 0}})
        self.assertIn("-run ^(TestA|TestB)$ -artifacts -outputdir=", arguments)

    def test_a_failure_says_how_to_run_it_again(self):
        problems, _, _, summary, printed = self.run_job([
            self.event("output", "TestA/sub", Output="    x_test.go:3: wrong\n"), self.event("fail", "TestA/sub", Elapsed=1),
            self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)], code=1)
        self.assertEqual(problems, ["TestA failed"])
        self.assertIn("tests.py run TestA --release 20.2.6 --network default", summary)
        self.assertIn("x_test.go:3: wrong", summary)
        self.assertIn("::error title=20.2.6 x::TestA failed", printed)

    def test_a_runner_that_lacks_something_is_a_problem(self):
        problems = self.run_job([
            self.event("output", "TestA/sub", Output="    x_test.go:3: no RBD driver\n"), self.event("skip", "TestA/sub", Elapsed=0),
            self.event("pass", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)])[0]
        self.assertEqual(problems, ["skipped TestA/sub: x_test.go:3: no RBD driver"])

    def test_a_missing_kernel_client_is_a_problem(self):
        found = {}
        for path in (tests.ROOT / tests.INTEGRATION).rglob("*.go"):
            for reason in re.findall(r't\.Skip\("([^"]*the engine kernel has no [^"]*)"', path.read_text(encoding="utf-8")):
                found[reason] = path.name
        for driver in ("RBD driver", "ceph filesystem type"):
            self.assertTrue([reason for reason in found if driver + " registered" in reason], driver)
        for reason, name in found.items():
            with self.subTest(name, reason=reason):
                line = "x_test.go:3: %s stat /sys/bus/rbd: no such file" % reason
                problems = self.run_job([*self.skip("TestA", "    %s\n" % line), self.event("pass", "TestB", Elapsed=2)])[0]
                self.assertEqual(problems, ["skipped TestA: " + line])

    def skip(self, name, *output):
        """A test that prints these lines before go test reports its skip."""
        return [*(self.event("output", name, Output=line) for line in output),
                self.event("output", name, Output="--- SKIP: %s (0.14s)\n" % name), self.event("skip", name, Elapsed=0.14)]

    def test_cleanup_output_does_not_replace_the_reason_of_a_skip(self):
        cleanup = ("2027/01/02 03:04:05 Terminating container: abc\n", "2027/01/02 03:04:05 Container terminated: abc\n")
        reason = "x_test.go:3: not applicable: the profile refuses Ceph 20.2.6"
        for name in ("TestA", "TestA/sub"):
            for lines in (["    %s\n" % reason], ["    %s\n" % reason, "        second line\n"],
                          ["no newline    %s\n" % reason], ["no newline     %s\n" % reason], ["     %s\n" % reason]):
                with self.subTest(name, lines=lines):
                    events = self.skip(name, "    x_test.go:2: probe\n", *lines, *cleanup)
                    events += [self.event("pass", "TestA", Elapsed=1)] if name != "TestA" else []
                    problems, _, _, summary, _ = self.run_job([*events, self.event("pass", "TestB", Elapsed=2)])
                    self.assertEqual(problems, [])
                    self.assertIn("- skipped %s: %s\n" % (name, reason), summary)

    def test_an_earlier_line_does_not_excuse_a_skip(self):
        earlier = "    x_test.go:2: not applicable: another check\n"
        cleanup = "2027/01/02 03:04:05 Container terminated: abc\n"
        unclear = "unclear reason, a source position inside a message or after spaces"
        for lines, reason in (
                ([earlier, "    x_test.go:3: no RBD driver\n", cleanup], "x_test.go:3: no RBD driver"),
                ([earlier, "no newline    x_test.go:3: no RBD driver\n", cleanup], "x_test.go:3: no RBD driver"),
                ([earlier, "no newline     x_test.go:3: no RBD driver\n", cleanup], "x_test.go:3: no RBD driver"),
                ([earlier, "     x_test.go:3: no RBD driver\n", cleanup], "x_test.go:3: no RBD driver"),
                ([earlier, "    x_test.go:3: \n", cleanup], "x_test.go:3:"),
                ([earlier, "no new", "line    x_test", ".go:3: no RBD driver\n", cleanup], "x_test.go:3: no RBD driver"),
                ([earlier, "        x_test.go:3: no RBD driver\n", cleanup], unclear),
                ([earlier, "          x_test.go:3: no RBD driver\n", cleanup], unclear),
                (["    y.go:2: not applicable: printed    x_test.go:3: no RBD driver\n", cleanup], unclear),
                (["not applicable: printed by a container\n", cleanup], "no reason")):
            with self.subTest(lines=lines):
                problems = self.run_job([*self.skip("TestA", *lines), self.event("pass", "TestB", Elapsed=2)])[0]
                self.assertEqual(problems, ["skipped TestA: " + reason])

    def test_a_valid_skip_hides_no_other_problem(self):
        skipped = self.skip("TestA", "    x_test.go:3: not applicable: x\n", "Container terminated: abc\n")
        passed = self.event("pass", "TestB", Elapsed=2)
        for events, options, problem in (
                (skipped, {}, "TestB did not finish"),
                ([*skipped, passed], {"left": "abc\n"}, "left behind: container abc"),
                ([*skipped, self.event("fail", "TestB", Elapsed=2)], {"code": 1}, "TestB failed"),
                ([self.event("output", "TestA", Output="    x_test.go:3: not applicable: x\n"),
                  self.event("output", "TestA", Output="    testing.go:9: terminate container: error\n"),
                  self.event("fail", "TestA", Elapsed=1), passed], {"code": 1}, "TestA failed")):
            with self.subTest(problem):
                self.assertEqual(self.run_job(events, **options)[0], [problem])

    def test_a_test_that_never_reported_is_a_problem(self):
        self.assertEqual(self.run_job([self.event("pass", "TestA", Elapsed=2)])[0], ["TestB did not finish"])

    def test_a_failure_outside_a_test_is_a_problem(self):
        passed = [self.event("pass", name, Elapsed=2) for name in ("TestA", "TestB")]
        self.assertEqual(self.run_job(passed, code=1)[0], ["go test exited with 1"])

    def test_a_leftover_container_is_a_problem(self):
        passed = [self.event("pass", name, Elapsed=2) for name in ("TestA", "TestB")]
        self.assertEqual(self.run_job(passed, left="abc\n")[0], ["left behind: container abc"])

    def discover(self, events, code=1, left="", known=("TestA",), **options):
        """Run a Discovery job in which the failure or pass of these tests is documented."""
        def classify(name, record, release, network):
            kind = {"fail": "expected failure", "pass": "unexpected pass"}.get(record["result"])
            return [{"class": kind, "issue": "https://issue/1", "network": "host", "reason": "the reason",
                     "unverified": "the rest"}] if name in known and kind else []
        return self.run_job(events, code, left, discovery=True, classify=classify, **options)

    def test_discovery_reports_an_expected_failure_without_failing(self):
        problems, results, _, summary, printed = self.discover([
            self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2), self.package("fail")])
        self.assertEqual(problems, [])
        self.assertEqual(results["TestA"]["result"], "fail")  # the raw result stays
        self.assertEqual(results["TestA"]["classification"][0]["issue"], "https://issue/1")
        self.assertNotIn("classification", results["TestB"])
        self.assertIn("### 20.2.6 x: passed, 1 expected to fail", summary)
        self.assertIn("XFAIL TestA (host network), [known issue](https://issue/1): the reason. Not verified: the rest.", summary)
        self.assertIn("<details><summary>TestA</summary>", summary)
        self.assertIn("::notice title=20.2.6 x::TestA (host network): expected failure", printed)
        self.assertNotIn("::error", printed)

    def test_an_expected_failure_hides_no_other_problem(self):
        known, passed = self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)
        for events, options, problem in (
                ([known, self.event("fail", "TestB", Elapsed=2)], {}, "TestB failed"),
                ([known], {}, "TestB did not finish"),
                ([known, passed, self.package("fail")], {"left": "abc\n"}, "left behind: container abc"),
                ([known, passed, self.package("fail"), self.package("fail", "m/other")], {}, "go test exited with 1"),
                ([known, passed, self.package("fail")], {"code": 2}, "go test exited with 2"),
                ([known, passed, self.package("fail")], {"code": 0}, "go test exited with 0"),
                ([known, passed], {}, "go test did not report the end of ./internal/integration"),
                ([known, passed, self.package("fail", "m/other")], {}, "go test did not report the end of ./internal/integration"),
                ([known, passed, self.package("pass")], {}, "go test exited with 1")):
            with self.subTest(problem):
                self.assertEqual(self.discover(events, **options)[0], [problem])

    def test_discovery_shows_an_unexpected_pass(self):
        problems, results, _, summary, printed = self.discover(
            [self.event("pass", name, Elapsed=2) for name in ("TestA", "TestB")], code=0)
        self.assertEqual(problems, [])
        self.assertEqual(results["TestA"]["classification"][0]["class"], "unexpected pass")
        self.assertIn("XPASS TestA", summary)
        self.assertIn("::warning title=20.2.6 x::TestA (host network): unexpected pass", printed)

    def test_each_network_mode_counts_for_itself(self):
        def finding(kind, network):
            return {"class": kind, "issue": "https://issue/1", "network": network, "reason": "the reason", "unverified": "the rest"}

        xfail, xpass = finding("expected failure", "bridge"), finding("unexpected pass", "host")
        for result, found, want, shown in (
                ("fail", [xfail, xpass], [], ("XFAIL TestA (bridge network)", "XPASS TestA (host network)")),
                ("fail", [xfail, finding("other failure", "host")], ["TestA failed"],
                 ("XFAIL TestA (bridge network)", "TestA (host network): other failure")),
                ("fail", [xfail, finding("no result", "host")], ["TestA failed"], ("TestA (host network): no result",)),
                ("pass", [finding("unexpected pass", "bridge"), finding("no result", "host")],
                 ["TestA passed without a result for the host network"], ("XPASS TestA (bridge network)",))):
            with self.subTest([item["class"] for item in found], result=result):
                events = [self.event(result, "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2), self.package(result)]
                problems, results, _, summary, _ = self.run_job(
                    events, code=int(result == "fail"), discovery=True,
                    classify=lambda name, *_, found=found: found if name == "TestA" else [])
                self.assertEqual(problems, want)
                self.assertEqual((results["TestA"]["result"], results["TestA"]["classification"]), (result, found))
                for text in shown:
                    self.assertIn(text, summary)

    def test_only_discovery_expects_failures(self):
        refuse = mock.Mock(side_effect=AssertionError("not Discovery"))
        events = [self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2), self.package("fail")]
        self.assertEqual(self.run_job(events, code=1, classify=refuse)[0], ["TestA failed"])

    @staticmethod
    def package(action, name="m/internal/integration"):
        return {"Action": action, "Package": name, "Elapsed": 2}

    PAIR = {"release": "19.2.8+20.2.6", "version": "19.2.8", "newer": "20.2.6"}

    def test_the_job_of_a_pair_prepares_and_checks_both_releases(self):
        for source in ("pruned", "upstream"):
            with self.subTest(source):
                problems, _, _, summary, _ = self.run_job(
                    [self.event("pass", name, Elapsed=1) for name in ("TestA", "TestB")], source=source, **self.PAIR)
                self.assertEqual(problems, [])
                self.assertIn("19.2.8+20.2.6", summary)
                roles = {image for release in ("19.2.8", "20.2.6") for image in tests.image_environment(release, source).values()}
                self.assertLessEqual(roles, set((self.root / "prepared").read_text().splitlines()))
        for wrong in ({"newer": "20.2.5"}, {"version": "19.2.7"}):
            with self.subTest(wrong), self.assertRaisesRegex(SystemExit, "does not hold Ceph"):
                self.run_job([], **{**self.PAIR, **wrong})
            self.assertFalse((self.root / "args").exists())

    def test_every_role_image_is_checked_with_a_program_it_has(self):
        for source, checks in (("pruned", 12), ("upstream", 2)):
            with self.subTest(source):
                self.run_job([self.event("pass", name, Elapsed=1) for name in ("TestA", "TestB")], source=source, **self.PAIR)
                checked = (self.root / "checks").read_text().splitlines()
                self.assertEqual(len(checked), checks)
                images = {image for release in ("19.2.8", "20.2.6") for image in tests.image_environment(release, source).values()}
                self.assertEqual({line.split()[1] for line in checked}, images)
        for role, program in tests.ROLES.items():
            for release in ("19.2.8", "20.2.6"):
                image = tests.REGISTRY + role + ":official-" + release
                with self.subTest(image), self.assertRaisesRegex(SystemExit, "%s does not hold Ceph %s" % (image, release)):
                    self.run_job([], wrong=image, **self.PAIR)
                self.assertFalse((self.root / "args").exists())
                self.assertEqual((self.root / "checks").read_text().splitlines()[-1], program + " " + image)

    def test_the_second_release_that_cannot_be_pulled_stops_the_job(self):
        image = tests.REGISTRY + "rgw:official-20.2.6"
        with self.assertRaisesRegex(SystemExit, "Image preparation failed.*cannot pull " + image):
            self.run_job([], fail_pull=image, **self.PAIR)
        self.assertFalse((self.root / "args").exists())

    def test_the_job_of_a_pair_accepts_only_the_skip_of_a_network_mode(self):
        passed = self.event("pass", "TestB", Elapsed=2)
        for reason, accepted in (("not applicable: CEPH_TEST_NETWORK=bridge is not a mode of this test", True),
                                 ("not applicable: Ceph 20.2.6 lacks x", False),
                                 ("not applicable: the second release has no image", False)):
            with self.subTest(reason):
                problems, _, _, summary, _ = self.run_job([*self.skip("TestA", "    x_test.go:3: %s\n" % reason), passed], **self.PAIR)
                self.assertEqual(problems, [] if accepted else ["skipped TestA: x_test.go:3: " + reason])
                self.assertEqual(summary.count(reason), 1)

    def test_a_failure_on_a_pair_says_how_to_run_it_again(self):
        summary = self.run_job([self.event("fail", "TestA", Elapsed=2), self.event("pass", "TestB", Elapsed=2)], code=1, **self.PAIR)[3]
        self.assertIn("tests.py run TestA --release 19.2.8+20.2.6 ", summary)

    def test_an_image_of_another_release_stops_the_job(self):
        with self.assertRaisesRegex(SystemExit, "does not hold Ceph 20.2.6"):
            self.run_job([], version="20.2.5")


if __name__ == "__main__":
    unittest.main()
