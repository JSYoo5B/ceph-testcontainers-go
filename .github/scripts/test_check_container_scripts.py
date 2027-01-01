"""Programs that check_container_scripts.py refuses. They run the real tools through pipx."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest

SCRIPT = Path(__file__).with_name("check_container_scripts.py")
PROGRAMS = {
    "argument.py": ("subprocess.run(['true'], capture_output=True)", "capture_output"),
    "assignment.py": ("if (n := 1): pass", "invalid syntax"),
    "nested_quotes.py": ("x = {'a': 1}\nprint(f'{x['a']}')", "SyntaxError"),
    "method.py": ("def f(value): return value.isascii()", "isascii requires Python 3.7"),
    "library.py": ("import time\ntime.time_ns()", "time.time_ns"),
    "incomplete.py": ("def f(:", "invalid syntax"),
    "declared_too_old.py": ("# Requires Python 3.7: an example.\nif (n := 1): pass", "in Python 3.7"),
    "declared_without_need.py": ("# Requires Python 3.9: an example.\nx = 1", "runs on an older one"),
    "declared_oldest.py": ("# Requires Python 3.6: an example.\nx = 1", "every program may use"),
    "declared_without_reason.py": ("# Requires Python 3.8\nif (n := 1): pass", "invalid syntax"),
    "unquoted.sh": ("#!/bin/sh\nrm $1", "SC2086"),
}
ACCEPTED = {
    "old.py": "import subprocess\nsubprocess.run(['true'], stdout=subprocess.PIPE, universal_newlines=True)",
    "declared.py": "# Requires Python 3.8: an example.\nif (n := 1): pass",
    "quoted.sh": "#!/bin/sh\nrm \"$1\"",
}


@unittest.skipUnless(shutil.which("pipx"), "pipx is not installed")
class ContainerScripts(unittest.TestCase):
    def check(self, programs):
        with tempfile.TemporaryDirectory() as directory:
            paths = [Path(directory).resolve() / name for name in programs]
            for path in paths:
                path.write_text(programs[path.name] + "\n", encoding="utf-8")
            return subprocess.run(["pipx", "run", str(SCRIPT), *map(str, paths)], capture_output=True, text=True)

    def test_each_newer_feature_is_refused(self):
        result = self.check({name: program for name, (program, _) in PROGRAMS.items()})
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for name, (_, reason) in PROGRAMS.items():
            with self.subTest(name):
                if name.endswith(".sh"):
                    self.assertIn(reason, result.stdout)
                else:
                    lines = [line for line in result.stdout.splitlines() if "/%s: " % name in line]
                    self.assertTrue(any(reason in line for line in lines), textwrap.shorten(str(lines) + result.stderr, 2000))

    def test_the_scan_finds_every_program_of_the_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            script = root / ".github/scripts" / SCRIPT.name
            programs = ("internal/netem/테스트.py", "internal/netem/two words.py", "ceph/internal/scripts/테스트.sh")
            for name in programs:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("#!/bin/sh\nrm $1\n" if path.suffix == ".sh" else "if (n := 1): pass\n", encoding="utf-8")
            script.parent.mkdir(parents=True)
            shutil.copy(SCRIPT, script)
            subprocess.run(["git", "init", "-q", directory], check=True)
            subprocess.run(["git", "-C", directory, "config", "core.quotePath", "true"], check=True)
            subprocess.run(["git", "-C", directory, "add", "."], check=True)
            result = subprocess.run(["pipx", "run", str(script)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for name in programs:
            with self.subTest(name):
                self.assertIn(name, result.stdout)

    def test_programs_for_the_oldest_or_the_declared_version_pass(self):
        result = self.check(ACCEPTED)
        self.assertEqual((result.returncode, result.stdout), (0, "2 Python and 1 shell programs pass\n"), result.stderr)


if __name__ == "__main__":
    unittest.main()
