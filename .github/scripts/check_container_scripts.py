#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["parso==0.8.5", "shellcheck-py==0.11.0.1", "vermin==1.9.3"]
# ///
"""Check the Python and shell programs that run inside Ceph containers.

    pipx run .github/scripts/check_container_scripts.py [FILE ...]

Without files, it reads every Python file of the repository outside HOST, and
ceph/internal/scripts/*.sh. pipx installs the three pinned packages above.

The images of Reef 18.2.0 to 18.2.2 have Python 3.6, so a Python program must
parse with the grammar of 3.6 and use no newer library feature. A program that
never runs there names the version it needs in its first line, and is checked
against that one:

    # Requires Python 3.8: runs in kernelActorImage, not in a Ceph image.

parso has the grammar of each version and vermin knows when a library feature
appeared. vermin needs to know the type of a value, so NEWER_METHODS and
NEWER_ARGUMENTS are refused by name on any value.
"""
import ast
from pathlib import Path
import re
import subprocess
import sys
import sysconfig

ROOT = Path(__file__).resolve().parents[2]
OLDEST = 6
# Programs that run on the machine of a developer or a CI runner.
HOST = (".github/", "scripts/", "internal/integration/goceph/")
REQUIRES = re.compile(r"# Requires Python 3\.(\d+): \S.*")
NEWER_METHODS = {"isascii": 7, "removeprefix": 9, "removesuffix": 9, "is_relative_to": 9, "with_stem": 9, "bit_count": 10}
NEWER_ARGUMENTS = {"capture_output": 7, "missing_ok": 8}


def tool(name, *arguments):
    """Run a program that the dependencies installed."""
    return subprocess.run([str(Path(sysconfig.get_path("scripts")) / name), *arguments], capture_output=True, text=True)


def grammar_errors(source, minor):
    import parso
    grammar = parso.load_grammar(version="3.%d" % minor)
    return ["line %d: %s in Python 3.%d" % (error.start_pos[0], error.message, minor)
            for error in grammar.iter_errors(grammar.parse(source))]


def newer_names(source, minor):
    """Uses of NEWER_METHODS and NEWER_ARGUMENTS, whatever the value is."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        names = [(keyword.arg, NEWER_ARGUMENTS) for keyword in node.keywords]
        if isinstance(node.func, ast.Attribute):
            names.append((node.func.attr, NEWER_METHODS))
        found += ["line %d: %s requires Python 3.%d" % (node.lineno, name, table[name])
                  for name, table in names if table.get(name, 0) > minor]
    return found


def newer_library(paths, minor):
    """{path: findings} of one vermin run, which takes as long for one file as for all."""
    if not paths:
        return {}
    result = tool("vermin", "--no-config-file", "--no-parse-comments", "--quiet", "--no-tips", "--violations",
                  "-t=3.%d-" % minor, *map(str, paths))
    found, current = {}, None
    for line in result.stdout.splitlines():
        if line.startswith("  ") and current is not None:
            current.append(line.strip())
        elif header := re.fullmatch(r"\S.*?\s+(/.*)", line):
            current = found.setdefault(Path(header[1]), [])
        else:
            current = None
    if result.returncode and not any(found.values()) or not found.keys() <= set(paths):
        raise SystemExit("unexpected vermin result: " + result.stdout + result.stderr)
    return found


def newer_features(programs, minor):
    """{path: findings} for {path: source} that should run on Python 3.minor."""
    found = {path: grammar_errors(source, minor) for path, source in programs.items()}
    parsed = [path for path, errors in found.items() if not errors]
    library = newer_library(parsed, minor)
    for path in parsed:
        found[path] = newer_names(programs[path], minor) + library.get(path, [])
    return found


def check_python(paths):
    """{path: findings} for Python programs, each with the version it declares."""
    found, versions = {}, {}
    for path in paths:
        source = path.read_text(encoding="utf-8")
        declared = REQUIRES.fullmatch(source.partition("\n")[0])
        minor = int(declared[1]) if declared else OLDEST
        if declared and minor <= OLDEST:
            found[path] = ["declares Python 3.%d, but every program may use Python 3.%d" % (minor, OLDEST)]
        else:
            versions.setdefault(minor, {})[path] = source
    for minor, programs in versions.items():
        found.update(newer_features(programs, minor))
        if minor > OLDEST:
            for path, errors in newer_features(programs, minor - 1).items():
                if not errors:
                    found[path] = ["declares Python 3.%d, but runs on an older one" % minor]
    return found


def container_programs():
    # With -z, git does not quote a name with other than ASCII characters.
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py",
                             "ceph/internal/scripts/*.sh"], cwd=ROOT, check=True, capture_output=True, text=True).stdout
    return [ROOT / name for name in listed.split("\0")[:-1] if not name.startswith(HOST) and (ROOT / name).is_file()]


def main(arguments):
    paths = [Path(name).resolve() for name in arguments] or container_programs()
    failed = False
    shell = [str(path) for path in paths if path.suffix == ".sh"]
    if shell:
        result = tool("shellcheck", *shell)
        sys.stdout.write(result.stdout + result.stderr)
        failed = result.returncode != 0
    python = [path for path in paths if path.suffix != ".sh"]
    for path, errors in check_python(python).items():
        name = path.relative_to(ROOT) if path.is_relative_to(ROOT) else path
        for error in errors:
            print("%s: %s" % (name, error))
            failed = True
    if not failed:
        print("%d Python and %d shell programs pass" % (len(python), len(shell)))
    return failed


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
