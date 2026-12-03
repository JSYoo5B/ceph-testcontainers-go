"""Reject incompatible kernel source and symbol versions before module loading."""

from pathlib import Path
import hashlib
import os
import shutil
import subprocess
import tempfile
import unittest

import dm_delay_verify as verify


class InputVerificationTest(unittest.TestCase):
    def test_headers_require_actual_content_and_presence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            headers, source = root / "headers", root / "source"
            for tree in (headers, source):
                (tree / "include/linux").mkdir(parents=True)
                (tree / "include/linux/device-mapper.h").write_text("contract\n")
                (tree / "include/linux/kconfig.h").write_text("config\n")
            (headers / "include/generated").mkdir()
            (headers / "include/generated/autoconf.h").write_text("generated\n")
            self.assertEqual(verify.check_headers(headers, source), 2)
            target = source / "include/linux/device-mapper.h"
            target.write_text("different prototype\n")
            with self.assertRaisesRegex(ValueError, "source header mismatch"):
                verify.check_headers(headers, source)
            target.unlink()
            with self.assertRaisesRegex(ValueError, "source header mismatch"):
                verify.check_headers(headers, source)

    def test_empty_header_archive_is_not_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "no source headers"):
                verify.check_headers(Path(directory), Path(directory))

    def test_symbol_crc_mismatch_and_absent_module_layout_are_rejected(self):
        symvers = "0x0123 module_layout vmlinux EXPORT_SYMBOL\n0x4567 dm_register_target vmlinux EXPORT_SYMBOL\n"
        imports = "0x0123 module_layout\n0x4567 dm_register_target\n0x7890 fakeowner_symbol\n"
        self.assertEqual(verify.check_versions(symvers, imports),
                         (["module_layout", "dm_register_target"], ["fakeowner_symbol"]))
        with self.assertRaisesRegex(ValueError, "symbol version mismatch: dm_register_target"):
            verify.check_versions(symvers, imports.replace("0x4567", "0x4568"))
        with self.assertRaisesRegex(ValueError, "module_layout was not cross-checked"):
            verify.check_versions(symvers, "0x4567 dm_register_target\n")


@unittest.skipUnless(shutil.which("sha256sum"), "requires sha256sum")
class LoadScriptTest(unittest.TestCase):
    """Run the shipped shell against temporary paths, replacing only insmod.

    The replacement records syscall entry and can become resident while
    returning an error. It never loads a real module; the tests check the
    script's refusal order and persistent cleanup record, not kernel ABI.
    """

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for path in ("work/result", "work/scripts", "kernel/random", "modules", "bin"):
            (self.root / path).mkdir(parents=True)
        self.work = self.root / "work"
        (self.root / "kernel/modules_disabled").write_text("0\n")
        (self.root / "kernel/random/boot_id").write_text("boot-one\n")
        payload = b"test module bytes, not executable"
        (self.work / "result/dm-delay.ko").write_bytes(payload)
        (self.work / "result/module.sha256").write_text(hashlib.sha256(payload).hexdigest() + "  dm-delay.ko\n")
        (self.work / "result/fingerprint").write_text("matching inputs\n")
        (self.work / "scripts/dm_delay_inputs.sh").write_text("printf 'matching inputs\\n'\n")
        program = self.root / "bin/insmod"
        program.write_text('''#!/bin/sh
echo entered > "$DM_TEST_ROOT/called"
if [ "$DM_TEST_OUTCOME" = denied ]; then exit 1; fi
mkdir "$DM_TEST_ROOT/modules/dm_delay"
if [ "$DM_TEST_OUTCOME" = resident-error ]; then exit 1; fi
''')
        program.chmod(0o700)
        script = Path(__file__).with_name("dm_delay_load.sh").read_text()
        self.script = script.replace("/work", str(self.work)).replace(
            "/proc/sys/kernel", str(self.root / "kernel")).replace("/sys/module", str(self.root / "modules"))

    def run_load(self, outcome="success", confirmed=True):
        return subprocess.run(["sh", "-c", self.script, "sh"] +
                              (["--confirm-engine-kernel"] if confirmed else []), capture_output=True, text=True,
                              env=dict(os.environ, PATH=str(self.root / "bin") + os.pathsep + os.environ["PATH"],
                                       DM_TEST_ROOT=str(self.root), DM_TEST_OUTCOME=outcome), timeout=10, check=False)

    def test_confirmation_and_input_mismatch_prevent_syscall(self):
        self.assertEqual(self.run_load(confirmed=False).returncode, 2)
        (self.work / "result/fingerprint").write_text("different patches\n")
        self.assertNotEqual(self.run_load().returncode, 0)
        self.assertFalse((self.root / "called").exists())
        self.assertFalse((self.work / "load-state").exists())

    def test_corrupted_module_prevents_syscall(self):
        (self.work / "result/dm-delay.ko").write_bytes(b"corrupt")
        self.assertNotEqual(self.run_load().returncode, 0)
        self.assertFalse((self.root / "called").exists())

    def test_preexisting_module_is_not_claimed(self):
        (self.root / "modules/dm_delay").mkdir()
        self.assertEqual(self.run_load().returncode, 0)
        self.assertFalse((self.root / "called").exists())
        self.assertFalse((self.work / "load-state").exists())

    def test_denied_load_records_absence(self):
        self.assertNotEqual(self.run_load("denied").returncode, 0)
        state = (self.work / "load-state").read_text()
        self.assertIn("phase=load-intent", state)
        self.assertIn("phase=absent-after-attempt", state)

    def test_resident_module_on_error_retains_restart_obligation(self):
        self.assertNotEqual(self.run_load("resident-error").returncode, 0)
        state = (self.work / "load-state").read_text()
        self.assertIn("boot=boot-one", state)
        self.assertIn("baseline=absent", state)
        self.assertIn("phase=resident", state)


if __name__ == "__main__":
    unittest.main()
