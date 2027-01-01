"""Test image selection, admission and execution without calling Docker."""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("goceph_run", Path(__file__).with_name("run.py"))
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)

CLIENT_ID = "sha256:" + "1" * 64
RUNNER_ID = "sha256:" + "2" * 64


SUCCESS = """=== RUN   TestGoCephLinux
=== RUN   TestGoCephLinux/bridge
=== RUN   TestGoCephLinux/host
--- PASS: TestGoCephLinux (1.00s)
    --- PASS: TestGoCephLinux/bridge (0.50s)
    --- PASS: TestGoCephLinux/host (0.50s)
PASS
"""


class ExecutionTests(unittest.TestCase):
    def test_completion_controls(self):
        for text, selection, want in (
            ("testing: warning: no tests to run\nPASS\n", "^TestGoCephLinux$", "no_execution"),
            ("ok integration.test 1.00s\n", "^TestGoCephLinux$", "no_execution"),
            ("=== RUN   TestGoCephLinux\n--- PASS: TestGoCephLinux (0.00s)\nPASS\n", "^TestGoCephLinux$/missing", "incomplete"),
            (SUCCESS.replace("PASS: TestGoCephLinux/host", "SKIP: TestGoCephLinux/host"), "^TestGoCephLinux$", "incomplete"),
            (SUCCESS.replace("    --- PASS: TestGoCephLinux/host (0.50s)\n", ""), "^TestGoCephLinux$", "incomplete"),
            (SUCCESS.replace("PASS: TestGoCephLinux/host", "FAIL: TestGoCephLinux/host"), "^TestGoCephLinux$", "native_failure"),
            (SUCCESS, "^TestGoCephLinux$", "completed"),
            ("\n".join(line for line in SUCCESS.splitlines() if "/host" not in line), "^TestGoCephLinux$/bridge", "completed"),
            ("\n".join(line for line in SUCCESS.splitlines() if "/host" not in line), "^TestGoCephLinux$", "incomplete"),
        ):
            with self.subTest(selection=selection, text=text):
                self.assertEqual(runner.execution_evidence(text, selection)["status"], want)


class SuppliedImagesTests(unittest.TestCase):
    def test_a_bad_release_fails_before_docker_or_output_creation(self):
        for release in ("", "20.2", "v20.2.6", "20.2.6-client"):
            with self.subTest(release=release), tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "output"
                with mock.patch.object(runner.subprocess, "check_output") as capture, \
                        mock.patch.object(runner.subprocess, "Popen") as process, \
                        contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as error:
                        runner.main(["--release", release, "--output-dir", str(output)])
                self.assertEqual(error.exception.code, 2)
                self.assertFalse(output.exists())
                capture.assert_not_called()
                process.assert_not_called()

    def test_the_images_follow_the_release_that_make_builds(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            default = runner.parse_arguments([])
            other = runner.parse_arguments(["--release", "19.2.8"])
        self.assertEqual(default.client_image, "ceph-testcontainers-goceph:%s-client" % runner.tests.RELEASES[0])
        self.assertEqual(other.runner_image, "ceph-testcontainers-goceph:19.2.8-runner")
        made = subprocess.check_output(["make", "-n", "goceph-images", "goceph-linux", "RELEASE=19.2.8"],
                                       cwd=Path(runner.__file__).parents[3], text=True)
        for built in (other.client_image, other.runner_image, "CEPH_RELEASE=19.2.8", "--release 19.2.8"):
            self.assertIn(built, made)

    def test_environment_images_and_cli_override(self):
        with mock.patch.dict(os.environ, {"CEPH_TEST_GOCEPH_CLIENT_IMAGE": "environment-client",
                                          "CEPH_TEST_GOCEPH_RUNNER_IMAGE": "environment-runner"}, clear=True):
            arguments = runner.parse_arguments(["--client-image", "cli-client"])
        self.assertEqual(arguments.client_image, "cli-client")
        self.assertEqual(arguments.runner_image, "environment-runner")

    def test_the_clusters_run_the_release_unless_the_caller_names_images(self):
        roles = runner.tests.image_environment("19.2.8")
        aggregate = {"CEPH_TEST_IMAGE": "mine"}
        for given, want in (({}, roles), (aggregate, aggregate),
                            # One role never drops the release of the others.
                            *(({name: "mine"}, {**roles, name: "mine"}) for name in roles),
                            ({**aggregate, "CEPH_TEST_ESSENTIAL_IMAGE": "core"},
                             {**roles, **aggregate, "CEPH_TEST_ESSENTIAL_IMAGE": "core"})):
            process = mock.Mock()
            process.stdout = io.StringIO("")
            process.wait.return_value = 1
            with self.subTest(given=given), tempfile.TemporaryDirectory() as temporary, \
                    mock.patch.dict(os.environ, given, clear=True), \
                    mock.patch.object(runner.subprocess, "check_output", side_effect=self.capture), \
                    mock.patch.object(runner.subprocess, "Popen", return_value=process) as launch, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                runner.main(["--release", "19.2.8", "--client-image", "client", "--runner-image", "runner",
                             "--output-dir", str(Path(temporary) / "output")])
                passed = dict(item.split("=", 1) for item in launch.call_args.args[0] if item.startswith("CEPH_TEST_"))
                self.assertEqual({name: image for name, image in passed.items() if "GOCEPH" not in name}, want)

    def capture(self, command, **_):
        if command[1] == "info":
            return json.dumps({"OSType": "linux", "Architecture": "aarch64"})
        if command[1:3] == ["image", "inspect"]:
            self.assertEqual(command[3], "--")
            return json.dumps([{"Id": CLIENT_ID if command[-1] == "client" else RUNNER_ID,
                                "Os": "linux", "Architecture": "arm64"}])
        if command[1] == "ps":
            return ""
        self.fail("Unexpected Docker operation: " + str(command))

    def test_run_uses_inspected_ids_and_never_builds_or_pulls(self):
        process = mock.Mock()
        process.stdout = io.StringIO(SUCCESS + "GOCEPH_CLIENT id=" + "a" * 64 + " essential=selected-essential client=control cephfs=mds\n")
        process.wait.return_value = 0
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            with mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(runner.subprocess, "check_output", side_effect=self.capture) as capture, \
                    mock.patch.object(runner.subprocess, "Popen", return_value=process) as launch, \
                    contextlib.redirect_stdout(io.StringIO()):
                result = runner.main(["--client-image", "client", "--runner-image", "runner",
                                      "--output-dir", str(output)])
            command = launch.call_args.args[0]
            self.assertEqual(command[:3], ["docker", "run", "--pull=never"])
            self.assertIn(RUNNER_ID, command)
            self.assertIn("CEPH_TEST_GOCEPH_CLIENT_IMAGE=" + CLIENT_ID, command)
            pinned = runner.pinned_go_ceph(Path(runner.__file__).with_name("probe") / "go.mod")
            self.assertIn("CEPH_TEST_GOCEPH_VERSION=" + pinned, command)
            for invocation in [*capture.call_args_list, *launch.call_args_list]:
                self.assertNotIn(invocation.args[0][1], ("build", "pull"))
            report = json.loads((output / "summary.json").read_text())
            self.assertEqual(result, 0)
            self.assertTrue(report["passed"])
            self.assertEqual(report["source_image"], "selected-essential")
            self.assertEqual(report["source_images"], {"essential": "selected-essential",
                                                        "client": "control", "cephfs": "mds"})
            self.assertIn("TESTCONTAINERS_SESSION_ID=" + report["session_id"], command)
            capture.assert_any_call(["docker", "ps", "-aq", "--no-trunc", "--filter",
                                     "label=org.testcontainers.sessionId=" + report["session_id"]], text=True)
            self.assertEqual(report["expected_go_ceph"], pinned)
            self.assertEqual(report["client_image"]["Id"], CLIENT_ID)
            self.assertEqual(report["runner_image"]["Id"], RUNNER_ID)

    def test_zero_exit_without_completed_scenario_fails(self):
        conflicting = (SUCCESS + "GOCEPH_CLIENT id=" + "a" * 64 + " essential=e client=c cephfs=m1\n"
                       + "GOCEPH_CLIENT id=" + "b" * 64 + " essential=e client=c cephfs=m2\n")
        for text in (conflicting, SUCCESS + "Container started: abcdef123456\n", "PASS\n", "=== RUN   TestGoCephLinux\n--- SKIP: TestGoCephLinux (0.00s)\nPASS\n"):
            with self.subTest(text=text), tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "output"
                process = mock.Mock()
                process.stdout = io.StringIO(text)
                process.wait.return_value = 0
                with mock.patch.dict(os.environ, {}, clear=True), \
                        mock.patch.object(runner.subprocess, "check_output", side_effect=self.capture), \
                        mock.patch.object(runner.subprocess, "Popen", return_value=process), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    result = runner.main(["--client-image", "client", "--runner-image", "runner",
                                          "--output-dir", str(output)])
                report = json.loads((output / "summary.json").read_text())
                self.assertEqual(result, 1)
                self.assertFalse(report["passed"])
                if text.startswith(SUCCESS):
                    self.assertIn("client evidence", report["error"])
                else:
                    self.assertIn(report["execution"]["status"], ("no_execution", "incomplete"))
                self.assertEqual(report["remaining_owned_container_ids"], [])

    def test_missing_local_image_does_not_start_runner(self):
        def capture(command, **kwargs):
            if command[1:3] == ["image", "inspect"]:
                raise subprocess.CalledProcessError(1, command)
            return self.capture(command, **kwargs)

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            with mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(runner.subprocess, "check_output", side_effect=capture), \
                    mock.patch.object(runner.subprocess, "Popen") as launch, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                result = runner.main(["--client-image", "client", "--runner-image", "runner",
                                      "--output-dir", str(output)])
            launch.assert_not_called()
            report = json.loads((output / "summary.json").read_text())
            self.assertEqual(result, 1)
            self.assertFalse(report["passed"])
            self.assertIn("unavailable locally", report["error"])


class PinnedGoCephTests(unittest.TestCase):
    def pinned(self, text):
        with tempfile.TemporaryDirectory() as temporary:
            go_mod = Path(temporary) / "go.mod"
            go_mod.write_text(text)
            return runner.pinned_go_ceph(go_mod)

    def test_the_probe_module_pins_one_released_version(self):
        go_mod = Path(runner.__file__).with_name("probe") / "go.mod"
        self.assertRegex(runner.pinned_go_ceph(go_mod), r"^v[0-9]+\.[0-9]+\.[0-9]+$")

    def test_single_line_and_block_requirements(self):
        module = "module probe\n\ngo 1.26.0\n\n"
        self.assertEqual(self.pinned(module + "require github.com/ceph/go-ceph v0.42.0\n"), "v0.42.0")
        self.assertEqual(self.pinned(module + "require (\n\tgithub.com/ceph/go-ceph v0.43.1\n\tgolang.org/x/sys v0.48.0 // indirect\n)\n"),
                         "v0.43.1")

    def test_replacement_matches_the_original_module_path(self):
        requirement = "module probe\nrequire github.com/ceph/go-ceph v0.42.0\n"
        for replacement in ("replace github.com/ceph/go-ceph-extra => ../other",
                            "replace example.org/other => github.com/ceph/go-ceph v0.42.0"):
            self.assertEqual(self.pinned(requirement + replacement + "\n"), "v0.42.0")
        with self.assertRaisesRegex(RuntimeError, "replaces go-ceph"):
            self.pinned(requirement + "replace (\n github.com/ceph/go-ceph => ../go-ceph\n)\n")

    def test_comments_inside_quoted_module_fields(self):
        requirement = 'require "github.com/ceph/go-ceph" "v0.42.0"// pin'
        other = 'example.org/other => "../dir//child" // "comment'
        for replacement in ("replace " + other, "replace(\n" + other + "\n)"):
            with self.subTest(replacement=replacement):
                self.assertEqual(self.pinned(requirement + "\n" + replacement + "\n"), "v0.42.0")

    def test_escaped_module_fields_refuse_the_receipt(self):
        requirement = "require github.com/ceph/go-ceph v0.42.0\n"
        for original in (r'"github.com/ceph/go\x2dceph"', r'"github.com/ceph/go\055ceph"',
                         r'"github.com/ceph/go\u002dceph"'):
            for replacement in ("replace " + original + " => ../local",
                                "replace(\n" + original + " => ../local\n)"):
                with self.subTest(replacement=replacement), self.assertRaisesRegex(RuntimeError, "unsupported"):
                    self.pinned(requirement + replacement + "\n")

    def test_missing_replaced_or_unreleased_go_ceph_is_refused(self):
        module = "module probe\n\ngo 1.26.0\n\n"
        for text in (module,
                     module + "require github.com/ceph/go-ceph v0.42.0\nreplace github.com/ceph/go-ceph => ../go-ceph\n",
                     module + "require github.com/ceph/go-ceph v0.42.1-0.20261001000000-abcdefabcdef\n",
                     module + "require github.com/ceph/go-ceph v0.42.0\nrequire github.com/ceph/go-ceph v0.41.0\n"):
            with self.subTest(text=text), self.assertRaises(RuntimeError):
                self.pinned(text)


if __name__ == "__main__":
    unittest.main()
