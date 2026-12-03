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
        daemon = HelperDaemon("success")
        with patch.object(module_setup, "run", side_effect=daemon.run):
            with module_setup.reservation(["docker"], "caller/image@sha256:caller") as owner:
                self.assertEqual(module_setup.invoke(["docker"], "caller/image@sha256:caller", "check", owner), report)
        args = next(args for args in daemon.calls if module_setup.LABEL + "=helper" in args)
        self.assertEqual(args[-2:], ["caller/image@sha256:caller", "check"])
        self.assertNotIn("--mount", args)
        self.assertNotIn("--confirm-engine-kernel", args)
        self.assertIn("--read-only", args)
        self.assertIn("--pull=never", args)
        self.assertIn(["docker", "rm", "helper-id"], daemon.calls)


class HelperDaemon:
    """Substitute only container lifecycle replies and a lost attach response.

    No module or Docker semantics are simulated. The helper is just a process
    whose exit must be observed before its engine reservation can be released.
    """

    def __init__(self, outcome="timeout"):
        self.outcome = outcome
        self.running = False
        self.calls = []

    def run(self, args, **kwargs):
        self.calls.append(args)
        action = args[1]
        output = ""
        if action == "create":
            if module_setup.LOCK not in args and self.outcome == "create-timeout":
                raise subprocess.TimeoutExpired(args, 120)
            output = "lock-id" if module_setup.LOCK in args else "helper-id"
        elif action in ("run", "start"):
            self.running = True
            if self.outcome == "interrupt":
                raise KeyboardInterrupt()
            if self.outcome not in ("success", "failed"):
                raise subprocess.TimeoutExpired(args, 120)
            self.running = False
            output = json.dumps({"compatible_inputs": True})
        elif action == "inspect":
            if self.outcome == "unreachable":
                raise ValueError("daemon unavailable")
            output = json.dumps({"Running": self.running, "ExitCode": 2 if self.outcome == "failed" else 0,
                                 "Status": "running" if self.running else "exited"})
        elif action == "stop":
            if self.outcome == "cannot-stop":
                raise ValueError("stop failed")
            self.running = False
        elif action == "container" and self.outcome == "unreachable":
            raise ValueError("daemon unavailable")
        return subprocess.CompletedProcess(args, 0, output, "engine input mismatch: config" if self.outcome == "failed" else "")


class HelperLifecycleTest(unittest.TestCase):
    def test_export_volume_is_removed_only_after_confirmed_helper_exit(self):
        daemon = HelperDaemon("success")
        with patch.object(module_setup, "run", side_effect=daemon.run):
            with module_setup.reservation(["docker"], "caller/image") as owner:
                owner.build_volumes.add("build-volume")
                owner.create_helper(["--pull=never", "caller/image"])
        removed_helper = daemon.calls.index(["docker", "rm", "helper-id"])
        removed_volume = daemon.calls.index(["docker", "volume", "rm", "build-volume"])
        removed_lock = daemon.calls.index(["docker", "rm", "lock-id"])
        self.assertLess(removed_helper, removed_volume)
        self.assertLess(removed_volume, removed_lock)

    def test_exited_helper_preserves_its_error_diagnostic(self):
        daemon = HelperDaemon("failed")
        with patch.object(module_setup, "run", side_effect=daemon.run):
            with self.assertRaisesRegex(ValueError, "engine input mismatch: config"):
                with module_setup.reservation(["docker"], "caller/image") as owner:
                    module_setup.invoke(["docker"], "caller/image", "check", owner)
        self.assertIn(["docker", "rm", "helper-id"], daemon.calls)
        self.assertIn(["docker", "rm", "lock-id"], daemon.calls)

    def execute(self, daemon):
        report = {"checks": {"local_macos_arm64": True}}
        with patch.object(module_setup, "run", side_effect=daemon.run), \
                patch.object(module_setup, "pilot", return_value=(["docker"], report)), \
                patch.object(module_setup.sys, "argv", ["module_setup.py", "load", "--image", "caller/image", "--confirm-engine-kernel"]):
            return module_setup.main()

    def test_timeout_confirms_helper_exit_before_releasing_lock(self):
        daemon = HelperDaemon()
        self.assertEqual(self.execute(daemon), 2)
        self.assertFalse(daemon.running)
        stopped = next(i for i, args in enumerate(daemon.calls) if args[1] == "stop")
        released = next(i for i, args in enumerate(daemon.calls) if args[1:] == ["rm", "lock-id"])
        self.assertLess(stopped, released)
        self.assertTrue(any(args[1] == "inspect" for args in daemon.calls[stopped + 1:released]))

    def test_unconfirmed_exit_preserves_reservation(self):
        for outcome in ("unreachable", "cannot-stop"):
            with self.subTest(outcome=outcome):
                daemon = HelperDaemon(outcome)
                self.assertEqual(self.execute(daemon), 2)
                self.assertTrue(daemon.running)
                self.assertNotIn(["docker", "rm", "lock-id"], daemon.calls)

    def test_uncertain_creation_preserves_reservation_and_prospective_name(self):
        daemon = HelperDaemon("create-timeout")
        self.assertEqual(self.execute(daemon), 2)
        self.assertNotIn(["docker", "rm", "lock-id"], daemon.calls)
        helper = next(args for args in daemon.calls if module_setup.LABEL + "=helper" in args)
        self.assertTrue(helper[helper.index("--name") + 1].startswith("ctg-desktop-module-helper-"))
        self.assertFalse(any(args[1] == "start" for args in daemon.calls))

    def test_keyboard_interrupt_also_confirms_helper_exit(self):
        daemon = HelperDaemon("interrupt")
        with self.assertRaises(KeyboardInterrupt):
            self.execute(daemon)
        self.assertFalse(daemon.running)
        self.assertIn(["docker", "rm", "lock-id"], daemon.calls)


if __name__ == "__main__":
    unittest.main()
