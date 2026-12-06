"""Input, engine and helper lifecycle handling of module_setup.

Docker is replaced by a small daemon that answers container lifecycle
commands and returns a scripted helper result. Nothing here inserts a module
or simulates the kernel: native insertion is recorded in the setup guide.
"""

import contextlib
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import module_setup


class SelectTest(unittest.TestCase):
    def test_context_selection_is_pinned_for_subsequent_commands(self):
        selection = {"command": ["docker"], "endpoint": "tcp://remote-engine:2376", "source": "context",
                     "context": "remote"}
        client = {"os": "darwin", "architecture": "arm64"}
        engine = {"reachable": True, "backend": "remote", "selected_by": "context", "context": "remote",
                  "locality": "remote", "desktop_version": None, "server_version": "29.10.1",
                  "kernel": "7.0.14-linuxkit", "architecture": "aarch64"}
        with patch.object(module_setup.desktop_setup, "inspect_engine", return_value=(selection, client, engine)):
            docker, report = module_setup.select(SimpleNamespace())
        self.assertEqual(docker, ["docker", "--host", "tcp://remote-engine:2376"])
        self.assertEqual(report["engine"]["backend"], "remote")

    def test_unreachable_engine_is_refused(self):
        with patch.object(module_setup.desktop_setup, "inspect_engine",
                          return_value=({"command": ["docker"], "endpoint": ""}, {}, {"reachable": False})):
            with self.assertRaisesRegex(ValueError, "unreachable"):
                module_setup.select(SimpleNamespace())


class PlanTest(unittest.TestCase):
    def test_order_identity_and_provenance_come_from_the_operator(self):
        with tempfile.TemporaryDirectory() as directory:
            krb5 = Path(directory) / "krb5.ko"
            rbd = Path(directory) / "any-name.ko"
            krb5.write_bytes(b"krb5")
            rbd.write_bytes(b"rbd")
            plan, files = module_setup.module_plan(["krb5=" + str(krb5), "rbd=" + str(rbd)],
                                                   {"built_by": "operator"})
        self.assertEqual(plan, {"contract": 1, "provenance": {"built_by": "operator"}, "modules": [
            {"name": "krb5", "file": "krb5.ko", "sha256": hashlib.sha256(b"krb5").hexdigest()},
            {"name": "rbd", "file": "rbd.ko", "sha256": hashlib.sha256(b"rbd").hexdigest()}]})
        self.assertEqual(files, {"krb5.ko": krb5, "rbd.ko": rbd})

    def test_invalid_module_arguments_are_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            ko = Path(directory) / "m.ko"
            ko.write_bytes(b"m")
            other = Path(directory) / "m.txt"
            other.write_bytes(b"m")
            for specs in ([], [str(ko)], ["bad-name=" + str(ko)], ["m=" + str(ko), "m=" + str(ko)],
                          ["m=" + str(other)], ["m=" + directory + "/missing.ko"]):
                with self.subTest(specs=specs), self.assertRaises(ValueError):
                    module_setup.module_plan(specs)


class Daemon:
    """Container lifecycle replies and one scripted helper exit.

    outcome: "exit" returns `code` and `result`; "timeout" leaves the helper
    running past the attach; "unreachable" and "cannot-stop" make its exit
    unobservable; "create-timeout" loses the helper create reply;
    "interrupt" interrupts the attach.
    """

    def __init__(self, outcome="exit", code=0, result=None):
        self.outcome, self.code = outcome, code
        self.result = result if result is not None else {"result": "complete", "report": {}}
        self.running = {}
        self.calls = []
        self.volumes = set()
        self.counter = 0

    def run(self, args, **kwargs):
        self.calls.append(args)
        action = args[1]
        output = ""
        if action == "create":
            if module_setup.LOCK not in args and module_setup.LABEL + "=helper" in args \
                    and self.outcome == "create-timeout":
                raise subprocess.TimeoutExpired(args, 120)
            self.counter += 1
            output = "lock-id" if module_setup.LOCK in args else "helper-%d" % self.counter
            self.running[output] = False
        elif action == "inspect":
            identity = args[-1]
            if self.outcome == "unreachable" and self.running.get(identity):
                raise ValueError("daemon unavailable")
            output = json.dumps({"Running": self.running.get(identity, False), "ExitCode": self.code})
        elif action == "stop":
            if self.outcome == "cannot-stop":
                raise ValueError("stop failed")
            self.running[args[-1]] = False
        elif action == "container" and self.outcome == "unreachable":
            raise ValueError("daemon unavailable")
        elif action == "volume" and args[2] == "inspect" and args[3] not in self.volumes:
            raise ValueError("no such volume")
        elif action == "volume" and args[2] == "create":
            self.volumes.add(args[-1])
        elif action == "volume" and args[2] == "rm":
            self.volumes.discard(args[-1])
        elif action == "volume" and args[2] == "ls":
            output = "\n".join(sorted(self.volumes))
        elif action == "image":
            output = "sha256:" + "1" * 64
        return subprocess.CompletedProcess(args, 0, output, "")

    def attach(self, docker, identity, timeout):
        self.calls.append(docker + ["start", "--attach", identity])
        self.running[identity] = True
        if self.outcome == "interrupt":
            raise KeyboardInterrupt()
        if self.outcome != "exit":
            raise subprocess.TimeoutExpired("start", timeout)
        self.running[identity] = False
        return subprocess.CompletedProcess([], self.code, json.dumps(self.result), "")

    def helper_args(self):
        return next(args for args in self.calls if args[1] == "create" and module_setup.LABEL + "=helper" in args)


class MainTest(unittest.TestCase):
    def execute(self, daemon, *argv):
        report = {"engine": {"backend": "desktop-macos"}}
        with tempfile.TemporaryDirectory() as directory:
            module = Path(directory) / "dm_delay.ko"
            module.write_bytes(b"dm_delay")
            argv = [a.replace("MODULE", str(module)) for a in argv]
            with patch.object(module_setup, "run", side_effect=daemon.run), \
                    patch.object(module_setup, "attach", side_effect=daemon.attach), \
                    patch.object(module_setup, "select", return_value=(["docker"], report)), \
                    patch("sys.stdout"), patch("sys.stderr"):
                return module_setup.main(list(argv))

    def load(self, daemon):
        return self.execute(daemon, "load", "--image", "caller/insmoder:tag", "--module", "dm_delay=MODULE",
                            "--confirm-engine-kernel")

    def load_output(self, daemon):
        """Run load and return its exit status, standard output and standard error."""
        stdout, stderr = io.StringIO(), io.StringIO()
        report = {"engine": {"backend": "desktop-macos"}}
        with tempfile.TemporaryDirectory() as directory:
            module = Path(directory) / "krb5.ko"
            module.write_bytes(b"krb5")
            with patch.object(module_setup, "run", side_effect=daemon.run), \
                    patch.object(module_setup, "attach", side_effect=daemon.attach), \
                    patch.object(module_setup, "select", return_value=(["docker"], report)), \
                    contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                code = module_setup.main(["load", "--image", "caller/insmoder:tag", "--module",
                                          "krb5=" + str(module), "--confirm-engine-kernel"])
        return code, stdout.getvalue(), stderr.getvalue()

    def test_a_lost_input_volume_create_reply_keeps_the_volume_owned(self):
        daemon = Daemon()
        original = daemon.run

        def run(args, **kwargs):
            if args[1:3] == ["volume", "create"] and "ctg-desktop-modules-input-" in args[-1]:
                original(args)  # The engine created it; the reply is lost.
                raise subprocess.TimeoutExpired(args, 120)
            return original(args)
        daemon.run = run
        self.assertEqual(self.load(daemon), 1)
        created = next(a[-1] for a in daemon.calls if a[1:3] == ["volume", "create"])
        self.assertIn(["docker", "volume", "rm", created], daemon.calls)
        self.assertLess(daemon.calls.index(["docker", "volume", "rm", created]),
                        daemon.calls.index(["docker", "rm", "lock-id"]))

    def test_a_lost_create_reply_for_a_volume_that_never_appeared_is_released(self):
        daemon = Daemon()
        original = daemon.run

        def run(args, **kwargs):
            if args[1:3] == ["volume", "create"] and "ctg-desktop-modules-input-" in args[-1]:
                daemon.calls.append(args)
                raise subprocess.TimeoutExpired(args, 120)
            if args[1:3] == ["volume", "rm"] and args[-1] not in daemon.volumes:
                daemon.calls.append(args)
                raise ValueError("no such volume")
            return original(args)
        daemon.run = run
        self.assertEqual(self.load(daemon), 1)
        self.assertEqual(daemon.calls[-1], ["docker", "rm", "lock-id"])

    def test_cleanup_failure_after_a_partial_load_keeps_the_loading_result(self):
        # Each owned resource that release() removes after the helper reported:
        # the exited loading helper and the input volume.
        for failing, retained in (("helper", "helper exit unconfirmed"),
                                  ("volume", "input volume removal unconfirmed")):
            with self.subTest(failing=failing):
                daemon = Daemon(code=3, result={"result": "partial", "report": {
                    "added": ["krb5"], "restart_required": True, "module_unload": "n", "unresolved": []}})
                original = daemon.run
                helpers = []

                def run(args, failing=failing, daemon=daemon, original=original, helpers=helpers, **kwargs):
                    if failing == "volume" and args[1:3] == ["volume", "rm"] or \
                            failing == "helper" and args[1] == "rm" and args[-1] in helpers:
                        daemon.calls.append(args)
                        raise ValueError("removal failed")
                    reply = original(args)
                    if args[1] == "create" and module_setup.LABEL + "=helper" in args:
                        helpers.append(reply.stdout)
                    return reply
                daemon.run = run
                code, stdout, stderr = self.load_output(daemon)
                self.assertEqual(code, 3)
                report = json.loads(stdout)
                self.assertEqual(report["helper"]["report"]["added"], ["krb5"])
                self.assertIn(retained, report["cleanup"]["error"])
                self.assertIn(helpers[0] if failing == "helper" else "ctg-desktop-modules-input-",
                              report["cleanup"]["error"])
                self.assertIn("resident additions of this setup: krb5", stderr)
                self.assertIn("operator-arranged restart", stderr)
                self.assertNotIn(["docker", "rm", "lock-id"], daemon.calls)
        # A completed load whose cleanup failed is a setup error, with the result kept.
        daemon = Daemon()
        daemon_run = daemon.run
        daemon.run = lambda args, **kwargs: (_ for _ in ()).throw(ValueError("busy")) \
            if args[1:3] == ["volume", "rm"] else daemon_run(args)
        code, stdout, _ = self.load_output(daemon)
        self.assertEqual((code, json.loads(stdout)["helper"]["result"]), (1, "complete"))

    def test_files_reach_the_engine_by_copy_and_the_helper_reads_them_read_only(self):
        daemon = Daemon()
        self.assertEqual(self.load(daemon), 0)
        staging = next(args for args in daemon.calls if args[1] == "create" and module_setup.LABEL + "=staging" in args)
        volume = next(a for a in staging if a.startswith("type=volume,src=ctg-desktop-modules-input-"))
        self.assertFalse(volume.endswith(",readonly"))
        copies = [args for args in daemon.calls if args[1] == "cp"]
        self.assertEqual([c[-1].split(":", 1)[1] for c in copies], ["/input/modules.json", "/input/dm_delay.ko"])
        self.assertFalse(any(a.startswith(("--volume", "-v")) or ":/input" in a and not a.startswith("helper")
                             for a in staging))
        helper = daemon.helper_args()
        self.assertIn(volume + ",readonly", helper)
        self.assertIn("type=volume,src=" + module_setup.STATE + ",dst=/state", helper)
        self.assertEqual(helper[-3:], ["caller/insmoder:tag", "load", "--confirm-engine-kernel"])
        # Staging is removed before the helper starts; the input volume after
        # the helper has exited, and the reservation last.
        removed = [i for i, args in enumerate(daemon.calls) if args[1] == "rm"]
        started = next(i for i, args in enumerate(daemon.calls) if args[1] == "start")
        self.assertLess(removed[0], started)
        dropped = daemon.calls.index(["docker", "volume", "rm", volume.split(",")[1][4:]])
        self.assertLess(removed[1], dropped)
        self.assertEqual(daemon.calls[-1], ["docker", "rm", "lock-id"])

    def test_helper_outcomes_pass_through(self):
        for code, result in ((2, {"result": "refused", "kind": "incompatible_input"}),
                             (3, {"result": "partial", "report": {"added": ["krb5"], "restart_required": True}}),
                             (4, {"result": "uncertain", "report": {"unresolved": ["krb5enc"]}})):
            with self.subTest(code=code):
                daemon = Daemon(code=code, result=result)
                self.assertEqual(self.load(daemon), code)
                self.assertEqual(daemon.calls[-1], ["docker", "rm", "lock-id"])

    def test_load_without_confirmation_contacts_no_engine(self):
        daemon = Daemon()
        self.assertEqual(self.execute(daemon, "load", "--image", "i", "--module", "dm_delay=MODULE"), 1)
        self.assertEqual(daemon.calls, [])

    def test_observation_never_creates_a_state_volume_or_takes_input(self):
        daemon = Daemon()
        self.assertEqual(self.execute(daemon, "status", "--image", "i"), 1)
        self.assertFalse(any(args[1:3] == ["volume", "create"] for args in daemon.calls))
        self.assertFalse(any(module_setup.LABEL + "=helper" in args for args in daemon.calls))
        daemon = Daemon()
        daemon.volumes.add(module_setup.STATE)
        self.assertEqual(self.execute(daemon, "verify-restart", "--image", "i"), 0)
        helper = daemon.helper_args()
        self.assertNotIn("/input", " ".join(helper))
        self.assertEqual(helper[-2:], ["i", "verify-restart"])
        with self.assertRaises(SystemExit), patch("sys.stderr"):
            self.execute(Daemon(), "status", "--image", "i", "--module", "dm_delay=MODULE")

    def test_check_mounts_no_state(self):
        daemon = Daemon(result={"result": "checked"})
        self.assertEqual(self.execute(daemon, "check", "--image", "i", "--module", "dm_delay=MODULE"), 0)
        helper = daemon.helper_args()
        self.assertNotIn("dst=/state", " ".join(helper))
        self.assertNotIn("--confirm-engine-kernel", helper)
        self.assertFalse(any(args[1:3] == ["volume", "create"] and args[-1] == module_setup.STATE
                             for args in daemon.calls))

    def test_timeout_confirms_helper_exit_before_releasing_the_reservation(self):
        daemon = Daemon("timeout")
        self.assertEqual(self.load(daemon), module_setup.UNCERTAIN)
        self.assertFalse(any(daemon.running.values()))
        stopped = next(i for i, args in enumerate(daemon.calls) if args[1] == "stop")
        released = daemon.calls.index(["docker", "rm", "lock-id"])
        self.assertLess(stopped, released)

    def test_unconfirmed_exit_retains_the_reservation_and_input(self):
        for outcome in ("unreachable", "cannot-stop"):
            with self.subTest(outcome=outcome):
                daemon = Daemon(outcome)
                # The load's outcome stays uncertain; the cleanup failure is reported beside it.
                code, stdout, stderr = self.load_output(daemon)
                self.assertEqual(code, module_setup.UNCERTAIN)
                report = json.loads(stdout)
                self.assertEqual(report["helper"]["result"], "uncertain")
                self.assertIn("helper exit unconfirmed; retained reservation", report["cleanup"]["error"])
                self.assertIn("ctg-desktop-modules-input-", report["cleanup"]["error"])
                self.assertIn("cleanup failed", stderr)
                self.assertTrue(any(daemon.running.values()))
                self.assertNotIn(["docker", "rm", "lock-id"], daemon.calls)
                self.assertFalse(any(args[1:3] == ["volume", "rm"] for args in daemon.calls))

    def test_uncertain_creation_retains_the_reservation(self):
        daemon = Daemon("create-timeout")
        self.assertEqual(self.load(daemon), 1)
        self.assertNotIn(["docker", "rm", "lock-id"], daemon.calls)
        self.assertFalse(any(args[1] == "start" for args in daemon.calls))

    def test_keyboard_interrupt_also_confirms_helper_exit(self):
        daemon = Daemon("interrupt")
        with self.assertRaises(KeyboardInterrupt):
            self.load(daemon)
        self.assertFalse(any(daemon.running.values()))
        self.assertIn(["docker", "rm", "lock-id"], daemon.calls)

    def test_reservation_conflict_never_removes_the_other_reservation(self):
        with patch.object(module_setup, "run", side_effect=ValueError("Conflict. The container name is in use")) as run:
            with self.assertRaises(ValueError):
                with module_setup.reservation(["docker"], "caller/image"):
                    self.fail("reservation was not acquired")
            self.assertEqual(run.call_count, 1)


class ExplainTest(unittest.TestCase):
    def test_additions_are_never_reported_as_removed_by_cleanup(self):
        text = module_setup.explain(3, {"report": {"added": ["krb5"], "restart_required": True,
                                                   "module_unload": "n", "unresolved": []}})
        self.assertIn("does not remove them", text)
        self.assertTrue(text.startswith("helper exit 3: None"))
        self.assertIn("restart_not_verified", module_setup.explain(3, {"result": "restart_not_verified"}))
        self.assertIn("missing_dependency: rbd depends", module_setup.explain(
            2, {"result": "refused", "kind": "missing_dependency", "reason": "rbd depends on libceph"}))
        self.assertIn("operator-arranged restart", text)

    def test_additions_cleared_by_a_restart_are_not_reported_resident(self):
        text = module_setup.explain(0, {"result": "restart_verified", "report": {
            "added": ["krb5", "rbd"], "resident_now": {"krb5": False, "rbd": False},
            "restart_required": False, "module_unload": "n", "unresolved": []}})
        self.assertNotIn("resident additions", text)
        self.assertIn("absent in the current boot: krb5, rbd", text)
        text = module_setup.explain(3, {"result": "restart_not_verified", "report": {
            "added": ["krb5", "rbd"], "resident_now": {"krb5": True, "rbd": False},
            "restart_required": True, "module_unload": "n", "unresolved": []}})
        self.assertIn("resident additions of this setup: krb5;", text)
        self.assertIn("absent in the current boot: rbd", text)


if __name__ == "__main__":
    unittest.main()
