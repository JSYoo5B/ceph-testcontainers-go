import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import periodic


NAMES = ["Test%02d" % number for number in range(40)]
RELEASES = ["18.2.4", "19.2.8", "20.2.6"]


def simulate(days, names=NAMES, releases=RELEASES, ledger=None, result="pass"):
    ledger = {} if ledger is None else ledger
    for day in range(days):
        for release, source, chosen in periodic.plan(ledger, names, releases, str(day), jobs=2, minutes=20):
            results = {name: {"result": result, "seconds": 60 + 10 * int(name[-1])} for name in chosen}
            periodic.record(ledger, [{"release": release, "source": source, "results": results}], "day %03d" % day)
    return ledger


def counts(ledger, name):
    return sum(periodic.runs(ledger, cell, name) for cell in ledger)


class Plan(unittest.TestCase):
    def test_every_test_and_every_cell_get_an_even_share(self):
        ledger = simulate(60)
        per_test = [counts(ledger, name) for name in NAMES]
        self.assertLessEqual(max(per_test) - min(per_test), 2)
        per_cell = [sum(row["runs"] for row in cell.values()) for cell in ledger.values()]
        self.assertEqual(len(per_cell), len(RELEASES) * len(periodic.SOURCES))
        self.assertLessEqual(max(per_cell) - min(per_cell), max(per_cell) // 4)

    def test_a_share_fills_its_time_and_no_more(self):
        ledger = {"20.2.6 pruned": {name: {"runs": 1, "seconds": 300} for name in NAMES}}
        for _, _, chosen in periodic.plan(ledger, NAMES, RELEASES, "seed", jobs=6, minutes=20):
            self.assertEqual(len(chosen), 4)
            self.assertEqual(len(set(chosen)), 4)

    def test_a_test_longer_than_a_share_still_runs(self):
        ledger = {"20.2.6 pruned": {"TestLong": {"runs": 1, "seconds": 9999}}}
        self.assertEqual({tuple(chosen) for _, _, chosen in periodic.plan(ledger, ["TestLong"], RELEASES, "seed")}, {("TestLong",)})

    def test_a_new_release_and_a_new_test_come_first(self):
        ledger = simulate(30)
        planned = periodic.plan(ledger, NAMES + ["TestNew"], RELEASES + ["21.2.2"], "seed", jobs=2, minutes=20)
        self.assertEqual({release for release, _, _ in planned}, {"21.2.2"})
        self.assertIn("TestNew", planned[0][2])

    def test_the_same_day_plans_the_same(self):
        self.assertEqual(periodic.plan({}, NAMES, RELEASES, "2026-12-29"), periodic.plan({}, NAMES, RELEASES, "2026-12-29"))


class Record(unittest.TestCase):
    def test_an_unfinished_test_counts_and_keeps_its_time(self):
        ledger = {"20.2.6 pruned": {"TestA": {"runs": 1, "last": "a", "result": "pass", "seconds": 90}}}
        job = {"release": "20.2.6", "source": "pruned", "results": {"TestA": {"result": "missing", "seconds": 0}}}
        periodic.record(ledger, [job], "b")
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"], {"runs": 2, "last": "b", "result": "missing", "seconds": 90})

    def test_the_table_names_what_fails(self):
        ledger = simulate(3, names=["Test01"], releases=["20.2.6"], result="fail")
        rows = [line for line in periodic.table(ledger, ["Test01"], ["20.2.6"]).splitlines() if line.startswith("| 20")]
        self.assertEqual(rows, ["| 20.2.6 %s | 1 of 1 | 3 | 3 | day 002 | Test01 |" % source for source in periodic.SOURCES])

    def test_the_commands_read_and_write_the_ledger(self):
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(periodic.tests, "published_releases", return_value=RELEASES), \
                mock.patch.object(periodic.tests, "write_output") as write:
            ledger, table = Path(directory, "periodic.json"), Path(directory, "README.md")
            periodic.main(["plan", "--ledger", str(ledger)])
            jobs = json.loads(write.call_args[0][1])
            self.assertEqual(len(jobs), min(periodic.JOBS, len(RELEASES) * len(periodic.SOURCES)))
            job = jobs[0]
            self.assertEqual(job["title"].split(" / ")[0], periodic.tests.release_name(job["release"], job["source"]))
            result = Path(directory, "results.json")
            result.write_text(json.dumps({**job, "results": {"TestRGWS3": {"result": "pass", "seconds": 9}}}))
            periodic.main(["record", "--ledger", str(ledger), "--table", str(table), str(result)])
            cell = periodic.cell_name(job["release"], job["source"])
            self.assertEqual(json.loads(ledger.read_text())[cell]["TestRGWS3"]["runs"], 1)
            self.assertIn("| %s | 1 of " % cell, table.read_text())


if __name__ == "__main__":
    unittest.main()
