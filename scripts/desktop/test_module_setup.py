"""Fixed-pilot selection and engine reservation refusal; no native module substitute."""

from contextlib import contextmanager
import json
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import module_setup


class PilotTest(unittest.TestCase):
    def setUp(self):
        self.selection = {"command": ["docker", "--host", "unix://selected-test-engine"], "endpoint": "unix://selected-test-engine"}
        self.client = {"os": "darwin", "architecture": "arm64"}
        self.engine = {"backend": "desktop-macos", "desktop_version": module_setup.PILOT["desktop"],
                       "server_version": module_setup.PILOT["engine"], "kernel": module_setup.PILOT["kernel"],
                       "architecture": "aarch64"}

    def inspect(self, vmm=module_setup.PILOT["vmm"]):
        with patch.object(module_setup.desktop_setup, "inspect_engine", return_value=(self.selection, self.client, self.engine)):
            return module_setup.pilot(SimpleNamespace(environ={}), vmm)

    def test_context_selection_is_pinned_for_subsequent_commands(self):
        self.selection["command"] = ["docker"]
        docker, _ = self.inspect()
        self.assertEqual(docker, ["docker", "--host", "unix://selected-test-engine"])

    def test_exact_selection_and_operator_vmm_evidence(self):
        docker, report = self.inspect()
        self.assertEqual(docker, self.selection["command"])
        self.assertTrue(all(report["checks"].values()))
        self.assertEqual(report["vmm_evidence"], "operator-confirmed selection")

    def test_unknown_vmm_or_docker_vmm_cannot_inherit_qualification(self):
        for vmm in (None, "docker-vmm", "other"):
            _, report = self.inspect(vmm)
            self.assertFalse(report["checks"]["vmm_operator_confirmed"])

    def test_same_kernel_after_desktop_or_engine_update_is_insufficient(self):
        self.engine["desktop_version"] = "Docker Desktop another build"
        _, report = self.inspect()
        self.assertFalse(report["checks"]["desktop"])
        self.assertTrue(report["checks"]["kernel"])
        self.engine["server_version"] = "another engine"
        self.assertFalse(self.inspect()[1]["checks"]["engine"])

    def test_remote_engine_is_not_this_macs_pilot(self):
        self.engine["backend"] = "remote"
        self.assertFalse(self.inspect()[1]["checks"]["local_macos_arm64"])


class ReservationTest(unittest.TestCase):
    def test_actual_image_mismatch_diagnostic_is_not_lost(self):
        error = subprocess.CalledProcessError(2, ["docker", "run"], stderr="engine input mismatch: config\n")
        with patch.object(module_setup.subprocess, "run", side_effect=error):
            with self.assertRaisesRegex(ValueError, "engine input mismatch: config"):
                module_setup.run(["docker", "run"])

    def test_conflict_never_removes_the_other_reservation(self):
        with patch.object(module_setup, "run", side_effect=subprocess.CalledProcessError(1, "create")) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                with module_setup.reservation(["docker"], "caller/image"):
                    self.fail("reservation was not acquired")
            self.assertEqual(run.call_count, 1)

    def test_failure_releases_only_the_acquired_identity(self):
        calls = []
        def run(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, "owned-id\n")
        with patch.object(module_setup, "run", side_effect=run):
            with self.assertRaisesRegex(ValueError, "operation failed"):
                with module_setup.reservation(["docker", "--host", "unix://selected"], "caller/image"):
                    raise ValueError("operation failed")
        self.assertEqual(calls[-1], ["docker", "--host", "unix://selected", "rm", "owned-id"])

    def test_preflight_invokes_only_the_read_only_image_check(self):
        report = {"compatible_inputs": True}
        with patch.object(module_setup, "run", return_value=subprocess.CompletedProcess([], 0, json.dumps(report))) as run:
            self.assertEqual(module_setup.invoke(["docker"], "caller/image@sha256:caller", "check"), report)
        args = run.call_args.args[0]
        self.assertEqual(args[-2:], ["caller/image@sha256:caller", "check"])
        self.assertNotIn("--mount", args)
        self.assertNotIn("--confirm-engine-kernel", args)
        self.assertIn("--read-only", args)
        self.assertIn("--pull=never", args)


if __name__ == "__main__":
    unittest.main()
