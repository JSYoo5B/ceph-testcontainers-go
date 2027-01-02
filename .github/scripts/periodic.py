#!/usr/bin/env python3
"""Run a few tests every day: failures again, supported releases first, and the
rest spread evenly over every published Ceph patch.

A cell is one Ceph patch from one image source, "18.2.4 pruned" or
"18.2.4 upstream", or a pair of releases that tests run together, such as
"19.2.8+20.2.6 pruned". A test of two releases runs in the cells of its pairs
only, and its results count for no single release. The ledger, periodic.json on
the scenario-history branch, counts how often each cell has run each test:

  {"18.2.4 pruned": {"TestRGWS3": {"runs": 2, "last": "2026-12-29", "counted": [5, 7],
                                   "result": "fail", "seconds": 95,
                                   "since": "2026-12-27", "before": "2026-12-27"}}}

counted holds the workflow runs that were counted, and the newest of them gave
the result. Only a failure has since, the day it was first seen. before is what
since was before that run, so a failure without it is new. Entries of older
ledgers have none of the three.

One job of the day runs manual tests and no other, so that a test that stresses
the kernel of the runner disturbs no automatic one. It takes the supported
releases with the pruned images, and what ran least: a failure gets no second
turn before the others, or one that lasts would hold the only job. The tests in
tests.NOT_PERIODIC never run here.

plan fills the other jobs in this order:

  1. REPEATS jobs at most repeat tests whose last result is a failure, the ones
     that have waited longest first. Time left over goes to the same cell.
  2. SUPPORTED jobs go to the cells of the supported releases and of the pairs.
  3. The others go to any cell.

2 and 3 always take what has run least: first the cell, then its tests, until
the job is full. What a cell has run is the average of its tests, because a cell
of two releases has few of them. New patches and new tests have run zero times,
so they come first in their group without any list to maintain. A tie goes to the test that
has run least anywhere, and then to a shuffle seeded with the date. A test with
a fixed image (tests.FIXED) belongs to one cell only.

record adds the results to the ledger and writes the same numbers as a table,
README.md, for people.
"""
import argparse
import collections
import datetime
import json
import os
from pathlib import Path
import random
import sys

import tests

JOBS = 18             # a day; periodic.yml runs them one after another. One is for manual tests
REPEATS = 2           # of them at most for failures
SUPPORTED = 11        # of them for the supported releases and the pairs
MINUTES = 20          # test time of one job
UNKNOWN_SECONDS = 120  # a test that has not run yet
SOURCES = ("pruned", "upstream")
FAILED = ("fail", "missing")
REMEMBERED = 40       # runs of an entry. GitHub runs jobs again for 30 days, and a day has one run


def cell_name(release, source):
    return release + " " + source


def belongs(name, cell):
    """Whether this cell runs the test."""
    return tests.belongs(name, *cell.split(" "))


def runs(ledger, cell, name):
    return ledger.get(cell, {}).get(name, {}).get("runs", 0)


def since(row):
    """The day a failure was first seen. Older ledgers know only the last one."""
    return row.get("since", row["last"])


def failures(ledger, names, releases):
    """[(cell, test)] whose last result is a failure, the one that waited longest first."""
    cells = [cell_name(release, source) for release in releases for source in SOURCES]
    found = [(row["last"], since(row), cell, name) for cell in cells for name, row in ledger.get(cell, {}).items()
             if row["result"] in FAILED and name in names and belongs(name, cell)]
    return [(cell, name) for _, _, cell, name in sorted(found)]


class Day:
    """The jobs of one day. What is planned already counts as run."""

    def __init__(self, ledger, names, releases, seed, minutes, sources=SOURCES):
        self.order, self.minutes, self.jobs = random.Random(seed), minutes, []
        self.names = {cell_name(release, source): [name for name in sorted(names) if belongs(name, cell_name(release, source))]
                      for release in releases for source in sources}
        self.seconds, self.planned = {}, collections.defaultdict(set)
        for cell in ledger.values():
            for name, row in cell.items():
                self.seconds[name] = max(self.seconds.get(name, 0), row["seconds"])
        self.runs = {cell: {name: runs(ledger, cell, name) for name in members} for cell, members in self.names.items()}
        self.everywhere = {name: sum(runs(ledger, cell, name) for cell in ledger) for name in names}

    def add(self, cell, first=()):
        """Fill one job of a cell: these tests first, then those that ran least."""
        others = [name for name in self.names[cell] if name not in first]
        self.order.shuffle(others)
        others.sort(key=lambda name: (self.runs[cell][name], self.everywhere[name]))
        chosen, left = [], self.minutes * 60
        for name in [*first, *others]:
            if name in self.planned[cell]:
                continue
            cost = self.seconds.get(name, UNKNOWN_SECONDS)
            if chosen and cost > left:
                continue  # a shorter one may still fit; this one keeps its turn
            chosen.append(name)
            left -= cost
        for name in chosen:
            self.planned[cell].add(name)
            self.runs[cell][name] += 1
            self.everywhere[name] += 1
        self.jobs.append((*cell.split(" "), chosen))

    def least_run(self, cells):
        """The cell whose tests ran least on average and that still has one to plan, or None."""
        cells = [cell for cell in cells if len(self.planned[cell]) < len(self.names[cell])]
        self.order.shuffle(cells)
        return min(cells, key=lambda cell: sum(self.runs[cell].values()) / len(self.runs[cell]), default=None)


def plan(ledger, names, releases, seed, jobs=JOBS, repeats=REPEATS, supported=SUPPORTED, minutes=MINUTES, manual=()):
    """[(release, source, [test])] of one day. The job of the manual tests is the last."""
    by_hand = Day(ledger, manual, tests.RELEASES, seed, minutes, sources=("pruned",))
    if manual:
        by_hand.add(by_hand.least_run(list(by_hand.names)))
        jobs -= 1
    day = Day(ledger, names, releases, seed, minutes)
    waiting = failures(ledger, names, releases)
    while waiting and len(day.jobs) < repeats:
        cell = waiting[0][0]
        day.add(cell, [name for other, name in waiting if other == cell])
        waiting = [(other, name) for other, name in waiting if name not in day.planned[other]]
    first = [cell_name(release, source) for release in releases if "+" in release or release in tests.RELEASES
             for source in SOURCES]
    for cells, end in ((first, len(day.jobs) + supported), (list(day.names), jobs)):
        while len(day.jobs) < min(end, jobs) and (cell := day.least_run(cells)):
            day.add(cell)
    return day.jobs + by_hand.jobs


def record(ledger, results, today, run):
    """Add the results of the jobs of one workflow run. A test that did not finish
    counts as run, so that it cannot hold back the rest of its cell every day.

    Running jobs again repeats this with the results of the same run. They replace
    the earlier ones and count once. If a later run has been recorded meanwhile,
    its result stays, and the older run only counts if it had not counted yet."""
    for cell, rows in ledger.items():
        for name in [name for name in rows if not belongs(name, cell)]:
            del rows[name]
    for job in sorted(results, key=lambda job: job.get("attempt", 1)):
        cell = ledger.setdefault(cell_name(job["release"], job["source"]), {})
        for name, result in job["results"].items():
            old = cell.get(name, {"runs": 0, "seconds": 0, "result": None, "last": today})
            counted = old.get("counted", [])
            again = run in counted
            if counted and run < counted[-1]:
                forgotten = len(counted) == REMEMBERED and run < counted[0]
                if not again and not forgotten:
                    cell[name] = {**old, "runs": old["runs"] + 1, "counted": sorted([*counted, run])[-REMEMBERED:]}
                continue
            before = old.get("before") if again else since(old) if old["result"] in FAILED else None
            row = {"runs": old["runs"] + (not again), "last": today, "counted": sorted({*counted, run})[-REMEMBERED:], "result": result["result"],
                   "seconds": result["seconds"] or old["seconds"]}
            if before:
                row["before"] = before
            if result["result"] in FAILED:
                row["since"] = before or (since(old) if again and old["result"] in FAILED else today)
            cell[name] = row
    return ledger


def table(ledger, names, releases, manual=()):
    """The ledger for people: what fails, new in the newest run or before, the last
    run of each manual test, and how evenly each cell is covered."""
    newest = max((row["counted"][-1] for cell in ledger.values() for row in cell.values() if "counted" in row), default=None)
    new, known = [], []
    for cell, name in failures(ledger, names, releases):
        row = ledger[cell][name]
        fresh = "counted" in row and row["counted"][-1] == newest and "before" not in row
        (new if fresh else known).append((since(row), cell, name, row))
    lines = ["# Periodic coverage", "", "Written by `.github/scripts/periodic.py`. Runs are per test."]
    for title, rows in (("New failures", new), ("Failed before", known)):
        lines += ["", "## " + title, ""]
        if rows:
            lines += ["| First failure | Last run | Ceph | Test | Result |", "| --- | --- | --- | --- | --- |"]
        lines += ["| %s | %s | %s | %s | %s |" % (first, row["last"], cell, name, row["result"])
                  for first, cell, name, row in sorted(rows, key=lambda row: row[:3])] or ["None."]
    if manual:
        lines += ["", "## Manual tests", "", "| Test | Last run | Ceph | Result |", "| --- | --- | --- | --- |"]
    for name in sorted(manual):
        found = [(row["last"], row.get("counted", [0])[-1], cell, row["result"]) for cell, rows in ledger.items()
                 for other, row in rows.items() if other == name]
        last, _, cell, result = max(found, default=("never", 0, "", ""))
        lines.append("| %s | %s | %s | %s |" % (name, last, cell, result))
    lines += ["", "## Coverage", "", "| Ceph | Tests run | Fewest runs | Most runs | Last run | Failing |",
              "| --- | --- | --- | --- | --- | --- |"]
    for release in reversed(releases):
        for source in SOURCES:
            name = cell_name(release, source)
            cell = {test: row for test, row in ledger.get(name, {}).items() if belongs(test, name)}
            counts = [runs(ledger, name, test) for test in names if belongs(test, name)]
            lines.append("| %s | %d of %d | %d | %d | %s | %d |" % (
                name, sum(1 for count in counts if count), len(counts), min(counts, default=0), max(counts, default=0),
                max((row["last"] for row in cell.values()), default="never"),
                sum(1 for other, _ in failures(ledger, names, [release]) if other == name)))
    return "\n".join(lines) + "\n"


def title(ledger, cell, chosen, manual=()):
    """Name of a job, such as "9 tests, 2 repeated" or "4 manual tests"."""
    if chosen[0] in manual:
        return "%d manual tests" % len(chosen)
    repeated = sum(1 for name in chosen if ledger.get(cell, {}).get(name, {}).get("result") in FAILED)
    return "%d tests" % len(chosen) + (", %d repeated" % repeated if repeated else "")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    child = commands.add_parser("plan", help="print the jobs of today")
    child.add_argument("--ledger", type=Path, required=True)
    child = commands.add_parser("record", help="add results to the ledger")
    child.add_argument("--ledger", type=Path, required=True)
    child.add_argument("--table", type=Path, required=True)
    child.add_argument("--run", type=int, default=os.environ.get("GITHUB_RUN_ID"), help="the workflow run of the results")
    child.add_argument("results", type=Path, nargs="*")
    args = parser.parse_args(argv)
    ledger = json.loads(args.ledger.read_text(encoding="utf-8")) if args.ledger.is_file() else {}
    found = tests.find_tests()
    names = [name for name, test in found.items() if not test.manual]
    manual = [name for name, test in found.items() if test.manual and name not in tests.NOT_PERIODIC]
    releases = tests.published_releases() + tests.pairs_of(names)
    today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    if args.command == "plan":
        planned = plan(ledger, names, releases, today, manual=manual)
        tests.write_output("jobs", json.dumps(tests.matrix(
            (tests.release_name(release, source),
             [tests.job(chosen, title(ledger, cell_name(release, source), chosen, manual), release, source=source,
                        manual=chosen[0] in manual)])
            for release, source, chosen in planned)))
        return 0
    if args.run is None:
        parser.error("record needs --run or GITHUB_RUN_ID")
    results = [json.loads(path.read_text(encoding="utf-8")) for path in args.results]
    record(ledger, results, today, args.run)
    args.ledger.write_text(json.dumps(ledger, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    args.table.write_text(table(ledger, names, releases, manual), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
