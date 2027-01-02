import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import periodic


NAMES = ["Test%02d" % number for number in range(40)]
RELEASES = ["18.2.4", "18.2.8", "19.2.3", "20.2.5"]  # none of them is supported
SUPPORTED = list(periodic.tests.RELEASES)
A_CONTROL = next(iter(periodic.tests.FIXED))
ITS_CELL = periodic.cell_name(*periodic.tests.FIXED[A_CONTROL])
# Seconds of ten tests with the mean of the first ledger, 138.
SECONDS = (30, 45, 60, 80, 100, 120, 150, 180, 245, 370)


PAIRS = periodic.tests.release_pairs()
MIXED = {"TestPair%d" % number: ("19+20", "20+21", "19+21") for number in range(8)}


def with_mixed_tests(case):
    """The names in MIXED are tests of two releases while this test case runs."""
    patched = mock.patch.object(periodic.tests, "mixed", lambda: MIXED)
    patched.start()
    case.addCleanup(patched.stop)


def finish(ledger, planned, day, run, failing=(), seconds=lambda name: 60 + 10 * int(name[-1])):
    """Record a day on which the (cell, test) pairs in failing failed."""
    periodic.record(ledger, [{"release": release, "source": source, "results": {
        name: {"result": "fail" if (periodic.cell_name(release, source), name) in failing else "pass",
               "seconds": seconds(name)} for name in chosen}} for release, source, chosen in planned], day, run)


def simulate(days, names=NAMES, releases=RELEASES, ledger=None, failing=(), jobs=2, **options):
    ledger = {} if ledger is None else ledger
    for day in range(days):
        finish(ledger, periodic.plan(ledger, names, releases, str(day), jobs=jobs, **options), "day %03d" % day, day, failing)
    return ledger


def counts(ledger, name):
    return sum(periodic.runs(ledger, cell, name) for cell in ledger)


def cells(planned):
    return [periodic.cell_name(release, source) for release, source, _ in planned]


class Plan(unittest.TestCase):
    def test_every_test_and_every_cell_get_an_even_share(self):
        ledger = simulate(80)
        per_test = [counts(ledger, name) for name in NAMES]
        self.assertLessEqual(max(per_test) - min(per_test), max(per_test) // 4)
        per_cell = [sum(row["runs"] for row in cell.values()) for cell in ledger.values()]
        self.assertEqual(len(per_cell), len(RELEASES) * len(periodic.SOURCES))
        self.assertLessEqual(max(per_cell) - min(per_cell), max(per_cell) // 4)

    def test_the_supported_cells_take_their_part_and_leave_the_rest_even(self):
        ledger = simulate(60, releases=RELEASES + SUPPORTED, jobs=6, supported=3)
        total = {cell: sum(row["runs"] for row in rows.values()) for cell, rows in ledger.items()}
        older = [total[periodic.cell_name(release, source)] for release in RELEASES for source in periodic.SOURCES]
        self.assertLessEqual(max(older) - min(older), max(older) // 4)
        self.assertGreater(min(total[periodic.cell_name(release, source)] for release in SUPPORTED
                               for source in periodic.SOURCES), max(older))

    def test_one_round_of_the_supported_cells_takes_four_weeks_at_most(self):
        # 415 tests and 36 patches, as at the end of 2026.
        names = ["Test%03d" % number for number in range(415)]
        with_mixed_tests(self)
        releases = ["17.2.%d" % patch for patch in range(33)] + SUPPORTED + PAIRS
        wanted = [(periodic.cell_name(release, source), name) for source in periodic.SOURCES
                  for group, members in ((SUPPORTED, names), (PAIRS, MIXED)) for release in group for name in members]
        ledger, days = {}, 0
        while any(not periodic.runs(ledger, cell, name) for cell, name in wanted):
            planned = periodic.plan(ledger, [*names, *MIXED], releases, str(days), jobs=periodic.JOBS - 1)  # one is for manual tests
            self.assertEqual(len(planned), periodic.JOBS - 1)
            finish(ledger, planned, "day %03d" % days, days, seconds=lambda name: SECONDS[int(name[-1])])
            days += 1
        self.assertLessEqual(days, 28)

    def test_a_supported_cell_comes_before_an_older_patch_that_ran_less(self):
        ledger = {periodic.cell_name(release, source): {name: {"runs": 5, "last": "a", "result": "pass", "seconds": 60}
                                                        for name in NAMES}
                  for release in SUPPORTED for source in periodic.SOURCES}
        planned = periodic.plan(ledger, NAMES, RELEASES + SUPPORTED, "seed", jobs=3, supported=2)
        self.assertEqual([release in SUPPORTED for release, _, _ in planned], [True, True, False])

    def test_a_day_plans_no_test_of_a_cell_twice(self):
        planned = periodic.plan({}, NAMES, ["20.2.5"], "seed")
        pairs = [(release, source, name) for release, source, chosen in planned for name in chosen]
        self.assertEqual(len(pairs), len(set(pairs)))
        self.assertEqual(len(pairs), len(NAMES) * len(periodic.SOURCES))  # and it stops when nothing is left
        self.assertTrue(all(chosen for _, _, chosen in planned))

    def test_a_job_fills_its_time_and_no_more(self):
        ledger = {"20.2.5 pruned": {name: {"runs": 1, "last": "a", "result": "pass", "seconds": 300} for name in NAMES}}
        for _, _, chosen in periodic.plan(ledger, NAMES, RELEASES, "seed", jobs=6, minutes=20):
            self.assertEqual(len(chosen), 4)
            self.assertEqual(len(set(chosen)), 4)

    def test_a_test_longer_than_a_job_still_runs(self):
        ledger = {"20.2.5 pruned": {"TestLong": {"runs": 1, "last": "a", "result": "pass", "seconds": 9999}}}
        self.assertEqual({tuple(chosen) for _, _, chosen in periodic.plan(ledger, ["TestLong"], RELEASES, "seed")}, {("TestLong",)})

    def test_a_new_release_and_a_new_test_come_first_in_their_group(self):
        ledger = simulate(40)
        planned = periodic.plan(ledger, NAMES + ["TestNew"], RELEASES + ["20.2.4"], "seed", jobs=2, minutes=20)
        self.assertEqual({release for release, _, _ in planned}, {"20.2.4"})
        self.assertIn("TestNew", planned[0][2])
        ledger = simulate(40, releases=SUPPORTED)
        for _, _, chosen in periodic.plan(ledger, NAMES + ["TestNew"], SUPPORTED, "seed", jobs=2, minutes=20):
            self.assertIn("TestNew", chosen)

    def test_the_same_day_plans_the_same(self):
        self.assertEqual(periodic.plan({}, NAMES, RELEASES, "2026-12-29"), periodic.plan({}, NAMES, RELEASES, "2026-12-29"))

    def test_a_test_with_a_fixed_image_is_planned_in_its_own_cell_only(self):
        releases = [*RELEASES, periodic.tests.FIXED[A_CONTROL][0]]
        ledger = {"18.2.4 pruned": {A_CONTROL: {"runs": 1, "last": "a", "result": "fail", "seconds": 9}}}
        planned = periodic.plan(ledger, [A_CONTROL, "Test00"], releases, "seed", jobs=99)
        self.assertEqual([cell for cell, (_, _, chosen) in zip(cells(planned), planned) if A_CONTROL in chosen], [ITS_CELL])


class Pairs(unittest.TestCase):
    def setUp(self):
        with_mixed_tests(self)

    def test_a_cell_has_either_the_tests_of_a_pair_or_the_others(self):
        for release, _, chosen in periodic.plan({}, [*NAMES, *MIXED], SUPPORTED + PAIRS, "seed", jobs=99, supported=99):
            self.assertEqual({name in MIXED for name in chosen}, {"+" in release})

    def test_a_pair_takes_its_turn_and_no_more(self):
        ledger = simulate(60, names=[*NAMES, *MIXED], releases=SUPPORTED + PAIRS, jobs=6, supported=6)

        def average(releases, members):
            return sum(periodic.runs(ledger, periodic.cell_name(release, source), name) for release in releases
                       for source in periodic.SOURCES for name in members) / len(releases) / len(periodic.SOURCES) / len(members)
        self.assertAlmostEqual(average(PAIRS, MIXED), average(SUPPORTED, NAMES), delta=1.5)

    def test_a_result_of_a_pair_counts_for_no_single_release(self):
        ledger, name = {}, next(iter(MIXED))
        finish(ledger, [(PAIRS[0], "pruned", [name])], "day 1", 7, seconds=lambda _: 300)
        self.assertEqual(list(ledger), [PAIRS[0] + " pruned"])
        text = periodic.table(ledger, [*NAMES, *MIXED], SUPPORTED + PAIRS)
        self.assertIn("| %s pruned | 1 of %d | 0 | 1 |" % (PAIRS[0], len(MIXED)), text)
        for release in SUPPORTED:
            self.assertIn("| %s pruned | 0 of %d | 0 |" % (release, len(NAMES)), text)


class Manual(unittest.TestCase):
    """The daily job of the manual tests."""

    DAYS = 21  # at most, until each has run on every supported release
    # Times on hosted runners, and for the last one its own limit, because it has
    # no record there. The others take about 100 seconds on average.
    SECONDS = {"TestKRBDFilesystemXFS": 283, "TestKRBDFilesystemBtrfs": 302, "TestCephFSKernelMountEviction": 389,
               "TestKernelClientOwnerLoss": 717, "TestZoneBoundaryRegionalCluster": 1920}

    @classmethod
    def setUpClass(cls):
        found = periodic.tests.find_tests()
        cls.manual = [name for name, test in found.items() if test.manual and name not in periodic.tests.NOT_PERIODIC]

    def seconds(self, name):
        return self.SECONDS.get(name, 100)

    def test_every_one_runs_on_each_supported_release_in_three_weeks(self):
        ledger = {}
        for day in range(self.DAYS):
            planned = periodic.plan(ledger, NAMES, RELEASES + SUPPORTED, str(day), manual=self.manual)
            self.assertEqual([name for _, _, chosen in planned[:-1] for name in chosen if name in self.manual], [])
            release, source, chosen = planned[-1]
            self.assertLessEqual(set(chosen), set(self.manual))
            self.assertEqual((release in SUPPORTED, source), (True, "pruned"))
            finish(ledger, planned[-1:], "day %03d" % day, day, seconds=self.seconds)
        self.assertEqual([(release, name) for release in SUPPORTED for name in self.manual
                          if not periodic.runs(ledger, release + " pruned", name)], [])

    def test_a_lasting_failure_holds_nothing_up(self):
        cells = {(release + " pruned", name) for release in SUPPORTED for name in self.manual}
        first = ("%s pruned" % SUPPORTED[0], self.manual[0])
        ledger = {first[0]: {first[1]: {"runs": 1, "last": "a", "result": "fail", "seconds": 60}}}
        seen = set()
        for day in range(self.DAYS + 5):
            release, source, chosen = periodic.plan(ledger, NAMES, SUPPORTED, str(day), manual=self.manual)[-1]
            seen |= {(periodic.cell_name(release, source), name) for name in chosen}
            finish(ledger, [(release, source, chosen)], "day %03d" % day, day, {first}, seconds=self.seconds)
        self.assertLessEqual(cells - {first}, seen)

    def test_the_day_has_as_many_jobs_as_before(self):
        with_mixed_tests(self)
        names, releases = [*("Test%03d" % number for number in range(415)), *MIXED], RELEASES + SUPPORTED + PAIRS
        planned = periodic.plan({}, names, releases, "seed", manual=self.manual)
        self.assertEqual(len(planned), periodic.JOBS)
        first = [release in SUPPORTED + PAIRS for release, _, _ in planned]
        self.assertEqual(first[:periodic.SUPPORTED] + first[-1:], [True] * (periodic.SUPPORTED + 1))

    def test_the_table_shows_the_last_run_of_each(self):
        ledger = {}
        finish(ledger, [("19.2.8", "pruned", ["TestKRBDA"])], "2027-01-02", 7, seconds=lambda _: 9)
        finish(ledger, [("20.2.6", "pruned", ["TestKRBDA"])], "2027-01-03", 8, {("20.2.6 pruned", "TestKRBDA")}, seconds=lambda _: 9)
        text = periodic.table(ledger, NAMES, SUPPORTED, ["TestKRBDA", "TestKRBDB"])
        self.assertIn("| TestKRBDA | 2027-01-03 | 20.2.6 pruned | fail |\n| TestKRBDB | never |  |  |\n", text)
        self.assertIn("| 20.2.6 pruned | 0 of %d |" % len(NAMES), text)  # they count for no coverage


class Repeat(unittest.TestCase):
    def test_a_failure_is_repeated_every_day_until_it_passes(self):
        ledger, pair = simulate(20), ("18.2.8 upstream", "Test07")
        finish(ledger, [("18.2.8", "upstream", ["Test07"])], "day 020", 20, {pair})
        for day in (21, 22, 23):
            planned = periodic.plan(ledger, NAMES, RELEASES, str(day), jobs=3)
            self.assertEqual((cells(planned)[0], planned[0][2][0]), pair)
            self.assertEqual(sum(pair[1] in chosen for cell, (_, _, chosen) in zip(cells(planned), planned) if cell == pair[0]), 1)
            finish(ledger, planned, "day %03d" % day, day, {pair} if day < 23 else ())
        self.assertNotIn("since", ledger[pair[0]][pair[1]])
        planned = periodic.plan(ledger, NAMES, RELEASES, "24", jobs=3)
        self.assertFalse([chosen for cell, (_, _, chosen) in zip(cells(planned), planned) if cell == pair[0] and pair[1] in chosen])

    def test_an_unfinished_test_is_repeated_too(self):
        ledger = {"18.2.4 pruned": {"Test01": {"runs": 1, "last": "a", "result": "missing", "seconds": 60}}}
        self.assertEqual(periodic.plan(ledger, NAMES, RELEASES, "x", jobs=1)[0][2][0], "Test01")

    def test_many_failures_take_no_more_than_their_jobs_and_all_get_a_turn(self):
        everything = {(periodic.cell_name(release, source), name) for release in RELEASES for source in periodic.SOURCES
                      for name in NAMES}
        ledger = {cell: {} for cell, _ in everything}
        for cell, name in everything:
            ledger[cell][name] = {"runs": 1, "last": "a", "result": "fail", "seconds": 300}
        seen = set()
        for day in range(40):  # 320 failures, four in a job and two jobs a day
            planned = periodic.plan(ledger, NAMES, RELEASES + SUPPORTED, str(day), jobs=6, supported=3)
            self.assertEqual([release in SUPPORTED for release, _, _ in planned[:5]], [False, False, True, True, True])
            repeated = planned[:periodic.REPEATS]
            seen |= {(cell, name) for cell, (_, _, chosen) in zip(cells(repeated), repeated) for name in chosen}
            finish(ledger, repeated, "day %03d" % day, day, everything, seconds=lambda name: 300)
        self.assertEqual(seen, everything)


class Record(unittest.TestCase):
    @staticmethod
    def job(result, attempt=1, name="TestA", seconds=0, release="20.2.6"):
        return {"release": release, "source": "pruned", "attempt": attempt,
                "results": {name: {"result": result, "seconds": seconds}}}

    def test_an_unfinished_test_counts_and_keeps_its_time(self):
        ledger = {"20.2.6 pruned": {"TestA": {"runs": 1, "last": "a", "result": "pass", "seconds": 90}}}
        periodic.record(ledger, [self.job("missing")], "b", 7)
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"],
                         {"runs": 2, "last": "b", "counted": [7], "result": "missing", "seconds": 90, "since": "b"})

    def test_the_same_run_counts_once_and_its_last_attempt_decides(self):
        ledger = {}
        periodic.record(ledger, [self.job("fail", seconds=5)], "a", 7)
        first = copy.deepcopy(ledger)
        periodic.record(ledger, [self.job("fail", seconds=5)], "a", 7)
        self.assertEqual(ledger, first)
        periodic.record(ledger, [self.job("pass", 2, seconds=9), self.job("fail", seconds=5)], "b", 7)
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"], {"runs": 1, "last": "b", "counted": [7], "result": "pass", "seconds": 9})
        periodic.record(ledger, [self.job("pass", seconds=9)], "c", 8)
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"]["runs"], 2)

    def test_a_retry_of_an_older_run_changes_neither_count_nor_outcome(self):
        ledger = {}
        periodic.record(ledger, [self.job("fail", seconds=5)], "day 1", 7)
        periodic.record(ledger, [self.job("pass", seconds=9)], "day 2", 8)
        newer = copy.deepcopy(ledger)
        periodic.record(ledger, [self.job("fail", 2, seconds=5)], "day 3", 7)
        self.assertEqual(ledger, newer)
        # Run 6 had not reached this test before: it counts once, and run 8 still decides.
        for _ in range(2):
            periodic.record(ledger, [self.job("fail", 2, seconds=5)], "day 3", 6)
        row = ledger["20.2.6 pruned"]["TestA"]
        self.assertEqual((row["runs"], row["result"], row["last"], row["counted"]), (3, "pass", "day 2", [6, 7, 8]))

    def test_the_memory_of_runs_is_bounded_and_forgets_no_recent_one(self):
        ledger = {}
        for run in range(periodic.REMEMBERED + 5):
            periodic.record(ledger, [self.job("pass")], "a", run)
        row = ledger["20.2.6 pruned"]["TestA"]
        self.assertEqual(len(row["counted"]), periodic.REMEMBERED)
        for run in (0, periodic.REMEMBERED):  # a forgotten run has been counted too
            periodic.record(ledger, [self.job("fail")], "b", run)
        self.assertEqual((row["runs"], ledger["20.2.6 pruned"]["TestA"]), (periodic.REMEMBERED + 5, row))

    def test_a_failure_keeps_its_first_day_through_runs_and_attempts(self):
        ledger = {}
        for run, results in enumerate((["fail"], ["missing"], ["pass", "fail"])):
            for attempt, result in enumerate(results, 1):
                periodic.record(ledger, [self.job(result, attempt)], "day %d" % run, run)
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"]["since"], "day 0")
        periodic.record(ledger, [self.job("pass")], "day 3", 3)
        periodic.record(ledger, [self.job("fail")], "day 4", 4)
        self.assertEqual(ledger["20.2.6 pruned"]["TestA"]["since"], "day 4")

    def test_a_result_of_a_fixed_image_leaves_the_other_cells(self):
        row = {"runs": 1, "last": "a", "result": "pass", "seconds": 43}
        ledger = {"17.2.6 pruned": {A_CONTROL: dict(row), "TestA": dict(row)}, ITS_CELL: {A_CONTROL: dict(row)}}
        periodic.record(ledger, [], "b", 7)
        self.assertEqual(ledger, {"17.2.6 pruned": {"TestA": row}, ITS_CELL: {A_CONTROL: row}})

    def test_the_table_tells_new_failures_from_old_ones(self):
        ledger = {"20.2.6 pruned": {"TestOld": {"runs": 1, "last": "day 1", "result": "fail", "seconds": 3}}}  # an older ledger
        periodic.record(ledger, [self.job("fail", name="TestOld"), self.job("missing", name="TestNew"),
                                 self.job("pass", name="TestGood")], "day 2", 7)
        text = periodic.table(ledger, ["TestOld", "TestNew", "TestGood"], ["20.2.6"])
        new, rest = text.split("## New failures\n", 1)[1].split("## Failed before\n")
        before, coverage = rest.split("## Coverage\n")
        self.assertEqual([line for line in new.splitlines() if "Test" in line][1:],
                         ["| day 2 | day 2 | 20.2.6 pruned | TestNew | missing |"])
        self.assertEqual([line for line in before.splitlines() if "Test" in line][1:],
                         ["| day 1 | day 2 | 20.2.6 pruned | TestOld | fail |"])
        self.assertIn("| 20.2.6 pruned | 3 of 3 | 1 | 2 | day 2 | 2 |", coverage)
        self.assertIn("| 20.2.6 upstream | 0 of 3 | 0 | 0 | never | 0 |", coverage)
        # A retry of an older run leaves the page as it is. The next run ends what is new.
        names = ["TestOld", "TestNew", "TestGood"]
        periodic.record(ledger, [self.job("pass", 2, name="TestNew")], "day 3", 6)
        self.assertIn("| day 2 | day 2 | 20.2.6 pruned | TestNew | missing |", periodic.table(ledger, names, ["20.2.6"]).split("## Failed before")[0])
        periodic.record(ledger, [self.job("pass", name="TestGood")], "day 3", 8)
        self.assertIn("## New failures\n\nNone.\n", periodic.table(ledger, names, ["20.2.6"]))

    def test_the_commands_read_and_write_the_ledger(self):
        releases = RELEASES + SUPPORTED
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(periodic.tests, "published_releases", return_value=releases), \
                mock.patch.object(periodic.tests, "write_output") as write:
            ledger, table = Path(directory, "periodic.json"), Path(directory, "README.md")
            # A ledger of the first version of this script.
            ledger.write_text(json.dumps({"18.2.4 pruned": {
                "TestRGWS3": {"last": "2026-12-29", "result": "fail", "runs": 1, "seconds": 95}}}))
            periodic.main(["plan", "--ledger", str(ledger)])
            jobs = json.loads(write.call_args[0][1])
            self.assertEqual(len(jobs), periodic.JOBS)
            self.assertEqual(len({job["artifact"] for job in jobs}), len(jobs))
            self.assertEqual([job["manual"] for job in jobs], [False] * (periodic.JOBS - 1) + [True])
            self.assertRegex(jobs[-1]["title"], r" / \d+ manual tests$")
            self.assertFalse(set(periodic.tests.NOT_PERIODIC) & {name for job in jobs for name in job["tests"].split()})
            job = jobs[0]
            self.assertEqual(job["title"].split(" / ")[0], "18.2.4")
            self.assertRegex(job["title"], r" / \d+ tests, 1 repeated$")
            self.assertIn("TestRGWS3", job["tests"].split())
            result = Path(directory, "results.json")
            result.write_text(json.dumps({**job, "results": {"TestRGWS3": {"result": "fail", "seconds": 9}}}))
            for _ in range(2):  # "Re-run failed jobs" records the same run again
                periodic.main(["record", "--ledger", str(ledger), "--table", str(table), "--run", "5", str(result)])
            row = json.loads(ledger.read_text())["18.2.4 pruned"]["TestRGWS3"]
            self.assertEqual((row["runs"], row["since"]), (2, "2026-12-29"))
            self.assertIn("| 18.2.4 pruned | 1 of ", table.read_text())
            self.assertIn("| TestKRBDFixture | never |", table.read_text())
            self.assertIn("| 2026-12-29 | %s | 18.2.4 pruned | TestRGWS3 | fail |" % row["last"], table.read_text())


if __name__ == "__main__":
    unittest.main()
