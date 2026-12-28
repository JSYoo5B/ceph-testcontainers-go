#!/usr/bin/env python3
"""Spread the tests evenly over every published Ceph patch, a little each day.

A cell is one Ceph patch from one image source: "18.2.4 pruned" or
"18.2.4 upstream". The ledger, periodic.json on the scenario-history branch,
counts how often each cell has run each test:

  {"18.2.4 pruned": {"TestRGWS3": {"runs": 2, "last": "2026-12-29",
                                   "result": "pass", "seconds": 95}}}

plan always takes what has run least: first the cell, then its tests, until the
job is full. New patches and new tests have run zero times, so they come
first without any list to maintain. A tie goes to the test that has run least
anywhere, and then to a shuffle seeded with the date.

record adds the results to the ledger and writes the same numbers as a table,
README.md, for people.
"""
import argparse
import datetime
import json
from pathlib import Path
import random
import sys

import tests

JOBS = 6              # a day; periodic.yml runs them one after another
MINUTES = 60          # test time of one job
UNKNOWN_SECONDS = 120  # a test that has not run yet
SOURCES = ("pruned", "upstream")


def cell_name(release, source):
    return release + " " + source


def runs(ledger, cell, name):
    return ledger.get(cell, {}).get(name, {}).get("runs", 0)


def plan(ledger, names, releases, seed, jobs=JOBS, minutes=MINUTES):
    """[(release, source, [test])] of one day."""
    order = random.Random(seed)
    seconds = {}
    for cell in ledger.values():
        for name, record in cell.items():
            seconds[name] = max(seconds.get(name, 0), record["seconds"])
    everywhere = {name: sum(runs(ledger, cell, name) for cell in ledger) for name in names}
    cells = [(release, source) for release in releases for source in SOURCES]
    order.shuffle(cells)
    cells.sort(key=lambda cell: sum(runs(ledger, cell_name(*cell), name) for name in names))
    planned = []
    for release, source in cells[:jobs]:
        candidates = sorted(names)
        order.shuffle(candidates)
        candidates.sort(key=lambda name: (runs(ledger, cell_name(release, source), name), everywhere[name]))
        chosen, left = [], minutes * 60
        for name in candidates:
            cost = seconds.get(name, UNKNOWN_SECONDS)
            if chosen and cost > left:
                break
            chosen.append(name)
            everywhere[name] += 1
            left -= cost
        planned.append((release, source, chosen))
    return planned


def record(ledger, results, today):
    """Add the results of finished jobs. A test that did not finish counts as
    run, so that it cannot hold back the rest of its cell every day."""
    for job in results:
        cell = ledger.setdefault(cell_name(job["release"], job["source"]), {})
        for name, result in job["results"].items():
            before = cell.get(name, {"runs": 0, "seconds": 0})
            cell[name] = {"runs": before["runs"] + 1, "last": today, "result": result["result"],
                          "seconds": result["seconds"] or before["seconds"]}
    return ledger


def table(ledger, names, releases):
    """The ledger for people: how evenly each cell is covered, and what fails."""
    lines = ["# Periodic coverage", "", "Written by `.github/scripts/periodic.py`. Runs are per test.", "",
             "| Ceph | Tests run | Fewest runs | Most runs | Last run | Failing |", "| --- | --- | --- | --- | --- | --- |"]
    for release in reversed(releases):
        for source in SOURCES:
            cell = ledger.get(cell_name(release, source), {})
            counts = [runs(ledger, cell_name(release, source), name) for name in names]
            failing = sorted(name for name in names if cell.get(name, {}).get("result") in ("fail", "missing"))
            lines.append("| %s %s | %d of %d | %d | %d | %s | %s |" % (
                release, source, sum(1 for count in counts if count), len(counts), min(counts), max(counts),
                max((row["last"] for row in cell.values()), default="never"), ", ".join(failing) or "none"))
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    child = commands.add_parser("plan", help="print the jobs of today")
    child.add_argument("--ledger", type=Path, required=True)
    child = commands.add_parser("record", help="add results to the ledger")
    child.add_argument("--ledger", type=Path, required=True)
    child.add_argument("--table", type=Path, required=True)
    child.add_argument("results", type=Path, nargs="*")
    args = parser.parse_args(argv)
    ledger = json.loads(args.ledger.read_text(encoding="utf-8")) if args.ledger.is_file() else {}
    names = [name for name, test in tests.find_tests().items() if not test.manual]
    releases = tests.published_releases()
    today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    if args.command == "plan":
        planned = plan(ledger, names, releases, today)
        tests.write_output("jobs", json.dumps(tests.matrix(
            (tests.release_name(release, source), [tests.job(chosen, "%d tests" % len(chosen), release, source=source)])
            for release, source, chosen in planned)))
        return 0
    results = [json.loads(path.read_text(encoding="utf-8")) for path in args.results]
    record(ledger, results, today)
    args.ledger.write_text(json.dumps(ledger, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    args.table.write_text(table(ledger, names, releases), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
