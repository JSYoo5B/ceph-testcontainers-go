#!/usr/bin/env python3
"""Write a go overlay that lets a module scan of govulncheck see test imports.

govulncheck -scan module reads the packages of the current directory without
their tests. The walkthroughs are all tests, so such a scan would cover none of
their dependencies and still pass. The overlay adds one file at the root of the
module, which imports what the tests import. It exists only for the go command
that gets -overlay; the checkout stays as it is.

Run it in the directory of the module, with the environment of the scan. It
prints the path of the overlay.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys


def external(imports):
    """The imports outside the standard library, whose first element has a dot."""
    return sorted({name for name in imports if "." in name.split("/")[0]})


def write(module, output, imports, required):
    """Write the file and the overlay into output and return the overlay's path."""
    missing = [name for name in required if not any(found.startswith(name + "/") for found in imports)]
    if missing:
        raise ValueError("no test imports " + ", ".join(missing))
    source = output / "test_imports.txt"  # not .go: output can be inside a module
    source.write_text("package imports\n\n" + "".join('import _ "%s"\n' % name for name in imports))
    overlay = output / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(module / "test_imports.go"): str(source)}}))
    return overlay


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="directory for the two files")
    parser.add_argument("--require", action="append", default=[], help="module that the tests must import")
    args = parser.parse_args(argv)
    listed = subprocess.run(["go", "list", "-f", '{{join .TestImports "\\n"}}{{"\\n"}}{{join .XTestImports "\\n"}}', "./..."],
                            check=True, stdout=subprocess.PIPE, text=True).stdout
    try:
        print(write(Path.cwd(), args.output.resolve(), external(listed.split()), args.require))
    except ValueError as error:
        sys.exit(str(error))


if __name__ == "__main__":
    main()
