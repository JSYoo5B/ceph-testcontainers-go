"""A runner storage stall explains only the failed tests that it overlaps."""

import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

import runner_stall as stall


def record(*slow, **changes):
    """A complete record with one (offset, seconds) pair per slow sample."""
    return {"complete": True, "error": None, "samples": 100, "stall_seconds": stall.STALL_SECONDS,
            "latency_seconds": {"max": max((seconds for _, seconds in slow), default=0.01)},
            "slow": [{"at": "2026-12-25T12:54:59.000+00:00", "offset": offset, "seconds": seconds}
                     for offset, seconds in slow]} | changes


class ProbeTests(unittest.TestCase):
    def probe(self, write, **options):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return stall.WriteProbe((directory.name,), root=lambda: directory.name, write=write, interval=0.001,
                                **{"limited": lambda: False} | options)

    def test_a_slow_write_is_kept_with_its_time_and_a_fast_one_only_counts(self):
        clock, done, writes = [0.0], threading.Event(), []

        def write(descriptor):
            writes.append(descriptor)
            # The first write allocates the block and is no sample.
            clock[0] += {1: 90.0, 3: 15.5}.get(len(writes), 0.002)
            if len(writes) == 5:
                done.set()

        probe = self.probe(write)
        probe.now = lambda: clock[0]
        probe.start()
        self.assertTrue(done.wait(10))
        report = probe.stop()
        self.assertTrue(report["complete"])
        self.assertGreaterEqual(report["samples"], 4)
        self.assertEqual([(row["offset"], row["seconds"]) for row in report["slow"]], [(90.002, 15.5)])
        self.assertEqual(report["latency_seconds"]["max"], 15.5)
        json.dumps(report)

    def test_a_real_synchronous_write_is_timed(self):
        probe = self.probe(stall.synchronous_write).start()
        probe.stopping.wait(0.05)
        report = probe.stop()
        self.assertTrue(report["complete"], report)
        self.assertGreater(report["samples"], 0)

    def test_a_record_that_failed_or_did_not_finish_is_incomplete(self):
        def refuse(descriptor):
            raise OSError("Input/output error")
        probe = self.probe(refuse).start()
        probe.thread.join(10)
        self.assertEqual((probe.stop()["complete"], probe.error), (False, "Input/output error"))

        release = threading.Event()
        self.addCleanup(release.set)
        report = self.probe(lambda descriptor: release.wait(30), stop_seconds=0.01).start().stop()
        self.assertFalse(report["complete"])
        self.assertIn("did not complete", report["error"])

    def test_nothing_is_written_while_a_container_has_an_io_limit(self):
        with tempfile.TemporaryDirectory() as root:
            limit = Path(root) / "system.slice/docker-0123.scope/io.max"
            other = Path(root) / "user.slice/io.max"
            for path in (limit, other):
                path.parent.mkdir(parents=True)
                path.write_text("")
            other.write_text("8:0 rbps=max wbps=4096 riops=max wiops=max\n")
            self.assertFalse(stall.io_limited(root))
            limit.write_text(other.read_text())
            self.assertTrue(stall.io_limited(root))

        states, done, writes = iter([False, True, True, False]), threading.Event(), []

        def limited():
            if threading.current_thread() is not probe.thread:
                return False
            state = next(states, None)
            if state is None:
                done.set()
            return bool(state)
        probe = self.probe(writes.append, limited=limited)
        probe.start()
        self.assertTrue(done.wait(10))
        report = probe.stop()
        self.assertEqual(report["skipped_while_limited"], 2)
        # The allocating write is no sample.
        self.assertEqual(report["samples"], len(writes) - 1)

    def test_a_slow_write_that_meets_an_io_limit_is_no_stall(self):
        # The limit is absent before the write and starts during it. It is
        # still there when the write completes, or its end completes the write.
        for limit in ("stays", "ends", "never"):
            with self.subTest(limit=limit):
                clock, active, seen, done, writes = [0.0], threading.Event(), threading.Event(), threading.Event(), []

                def limited():
                    if active.is_set():
                        seen.set()
                    return active.is_set()

                def write(descriptor):
                    writes.append(descriptor)
                    if len(writes) == 3:
                        if limit != "never":
                            active.set()
                            self.assertTrue(seen.wait(10))
                            # A second look starts only after the first one was recorded.
                            seen.clear()
                            self.assertTrue(seen.wait(10))
                        if limit == "ends":
                            active.clear()
                        clock[0] += 8.0
                    elif len(writes) == 5:
                        done.set()
                    clock[0] += 0.002

                probe = self.probe(write, limited=limited)
                probe.now = lambda: clock[0]
                probe.start()
                if limit == "stays":
                    # The probe skips its next write once it judged this one.
                    deadline = time.monotonic() + 10
                    while not probe.skipped and time.monotonic() < deadline:
                        time.sleep(0.001)
                    active.clear()
                self.assertTrue(done.wait(10))
                report = probe.stop()
                self.assertTrue(report["complete"], report)
                self.assertEqual(report["discarded_while_limited"], int(limit != "never"))
                found = stall.verdict(report, {"TestA": (0, 100)}, ["TestA"])
                self.assertEqual(found["stalled"], limit == "never")

    def test_another_filesystem_than_dockers_is_never_measured(self):
        devices = {"/docker": 1, "/work": 2, "/tmp": 1}
        stat = lambda path: type("Stat", (), {"st_dev": devices[str(path)]})
        self.assertEqual(stall.probe_directory(("/work", "/tmp"), lambda: "/docker", stat), Path("/tmp"))
        with self.assertRaises(OSError):
            stall.probe_directory(("/work",), lambda: "/docker", stat)

        def unavailable():
            raise OSError("Docker data root is unavailable")
        report = stall.WriteProbe(("/",), root=unavailable).start().stop()
        self.assertEqual((report["complete"], report["samples"]), (False, 0))


class TestTimesTests(unittest.TestCase):
    def windows(self, *lines):
        times = stall.TestTimes()
        for now, line in lines:
            times.line(line + "\n", now)
        return times.windows

    def test_a_subtest_ends_after_its_own_time_and_not_at_its_late_result_line(self):
        self.assertEqual(self.windows(
            (0, "=== RUN   TestA"), (10, "=== RUN   TestA/first"), (20, "=== RUN   TestA/second"),
            (60, "--- FAIL: TestA (60.00s)"), (60, "    --- FAIL: TestA/first (10.00s)"),
            (60, "    --- PASS: TestA/second (40.00s)")),
            {"TestA": (0, 60), "TestA/first": (10, 20), "TestA/second": (20, 60)})

    def test_a_parallel_test_runs_from_its_continuation(self):
        self.assertEqual(self.windows(
            (0, "=== RUN   TestP"), (0, "=== PAUSE TestP"), (100, "=== CONT  TestP"),
            (105, "--- FAIL: TestP (5.00s)")), {"TestP": (100, 105)})


class VerdictTests(unittest.TestCase):
    WINDOWS = {"TestA": (0, 100), "TestA/one": (10, 40), "TestA/two": (40, 100), "TestB": (100, 160)}
    FAILED = ["TestA", "TestA/one", "package failure"]

    def test_a_stall_inside_the_failed_test_counts(self):
        # The write can begin before the test or end after it.
        for offset in (5, 20, 39):
            with self.subTest(offset=offset):
                found = stall.verdict(record((offset, 15.5)), self.WINDOWS, self.FAILED)
                self.assertTrue(found["stalled"])
                self.assertIsNone(found["reason"])
                self.assertEqual(found["tests"]["TestA/one"][0]["seconds"], 15.5)

    def test_a_stall_outside_the_failed_test_does_not_count(self):
        # Before the failed subtest, in its passing sibling and in another test.
        for offset in (0, 60, 120):
            with self.subTest(offset=offset):
                found = stall.verdict(record((offset, 6.0)), self.WINDOWS, self.FAILED)
                self.assertFalse(found["stalled"])
                self.assertIn("TestA/one", found["reason"])

    def test_every_failed_test_needs_its_own_stall(self):
        failed = [*self.FAILED, "TestB"]
        self.assertFalse(stall.verdict(record((20, 15.5)), self.WINDOWS, failed)["stalled"])
        self.assertTrue(stall.verdict(record((20, 15.5), (120, 9.0)), self.WINDOWS, failed)["stalled"])

    def test_a_slow_write_below_the_threshold_is_no_stall(self):
        slow = record((20, stall.STALL_SECONDS - 0.001))
        self.assertFalse(stall.verdict(slow, self.WINDOWS, self.FAILED)["stalled"])

    def test_no_record_or_an_incomplete_one_is_no_stall(self):
        for missing in (None, {}, record((20, 15.5), complete=False, error="write failed")):
            with self.subTest(record=missing):
                self.assertFalse(stall.verdict(missing, self.WINDOWS, self.FAILED)["stalled"])
        # Neither is a failure without a named test or without its times.
        self.assertFalse(stall.verdict(record((20, 15.5)), self.WINDOWS, ["package failure"])["stalled"])
        self.assertFalse(stall.verdict(record((20, 15.5)), {}, self.FAILED)["stalled"])

    def test_the_summary_and_the_verdict_file_name_the_stall(self):
        for offset, stalled in ((20, True), (120, False)):
            with self.subTest(stalled=stalled), tempfile.TemporaryDirectory() as directory:
                latency = record((offset, 15.5))
                report = {"write_latency": latency,
                          "runner_stall": stall.verdict(latency, self.WINDOWS, self.FAILED)}
                stall.record_verdict(directory, report)
                self.assertEqual((Path(directory) / stall.VERDICT_FILE).exists(), stalled)
                text = stall.summary(report)
                self.assertEqual("Infrastructure stall" in text, stalled)
                self.assertIn("TestA/one", text)
                self.assertIn("15.5", text)
        self.assertEqual(stall.summary({"write_latency": record()}), "")


if __name__ == "__main__":
    unittest.main()
