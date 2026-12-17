"""Parse verbose Go test output, preserving order and duplicate events."""
import re

RUN_LINE = re.compile(r"=== RUN[ \t]+(Test\S+)[ \t]*")
RESULT_LINE = re.compile(r"[ \t]*--- (PASS|FAIL|SKIP): (Test\S+) \(([0-9]+(?:\.[0-9]+)?)s\)[ \t]*")
OK_LINE = re.compile(r"ok[ \t]+(\S+)[ \t]+[0-9]+(?:\.[0-9]+)?s[ \t]*")


class Log:
    def __init__(self, lines, *, recursive_packages=None):
        self.runs, self.results = [], []
        self.passes, self.failures, self.skips = [], [], []
        self.run_positions, self.pass_positions = {}, {}
        self.package_passes, self.packages = [], []
        self.last = -1
        for index, raw in enumerate(lines):
            line = raw.rstrip("\r\n")
            if line.strip():
                self.last = index
            if run := RUN_LINE.fullmatch(line):
                self.runs.append(run[1])
                self.run_positions[run[1]] = index
            elif result := RESULT_LINE.fullmatch(line):
                status, name = result[1], result[2]
                self.results.append((status, name))
                {"PASS": self.passes, "FAIL": self.failures, "SKIP": self.skips}[status].append(name)
                if status == "PASS":
                    self.pass_positions[name] = index
            elif re.match(r"^FAIL(?:\s|$)|^panic:", line):
                self.failures.append("package failure")
            elif line == "PASS":
                self.package_passes.append(index)
            elif re.match(r"^ok(?:\s|$)", line):
                # A recursive -run also reports packages without a matching test.
                # Remove only a complete foreign empty block. Keep all failures
                # and never let its PASS complete another package.
                if recursive_packages is not None and line.endswith(" [no tests to run]"):
                    empty = OK_LINE.fullmatch(line.removesuffix(" [no tests to run]"))
                    if (empty and empty[1] not in recursive_packages
                            and self.package_passes and self.package_passes[-1] == index - 1):
                        self.package_passes.pop()
                        continue
                match = OK_LINE.fullmatch(line)
                self.packages.append((index, match[1] if match else None))

    def completed(self, package, execution):
        if execution == "test-binary":
            return not self.packages and self.package_passes == [self.last]
        return self.completed_packages([package])

    def completed_packages(self, expected):
        """Each driver summary follows its own PASS, without overlaps."""
        if len(self.package_passes) != len(self.packages) or len(expected) != len(self.packages):
            return False
        previous = -1
        names = []
        for start, (end, name) in zip(self.package_passes, self.packages):
            if not name or not previous < start < end:
                return False
            previous = end
            names.append(name)
        return sorted(names) == sorted(expected)
