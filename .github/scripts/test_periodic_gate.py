"""Test the release yield decision without GitHub."""

import datetime
import io
import os
import subprocess
import re
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import periodic_gate as gate

NOW = datetime.datetime(2026, 10, 16, 12, 0, tzinfo=datetime.timezone.utc)
HEAD, OLD = "a" * 40, "b" * 40


def run(number, sha, hours_ago, status="completed", conclusion="success"):
    created = (NOW - datetime.timedelta(hours=hours_ago)).isoformat().replace("+00:00", "Z")
    return {"id": number, "head_sha": sha, "created_at": created, "status": status,
            "conclusion": None if status != "completed" else conclusion}


class YieldTests(unittest.TestCase):
    """Periodic starts nothing while a release run is in progress."""

    PREFIX = "repos/o/r/actions/workflows/release-matrix.yml/runs?"

    def api(self, runs, calls):
        """The Actions run list, applying the query's own filters as GitHub
        does. Never filter old runs by creation time."""
        def read(path):
            self.assertTrue(path.startswith(self.PREFIX), path)
            query = dict(item.split("=", 1) for item in path.removeprefix(self.PREFIX).split("&"))
            calls.append(query)
            selected = [run for run in runs if run["status"] == query.get("status", run["status"])]
            self.assertNotIn("created", query)
            # Two pages, so that a gate reading only the first one fails.
            return [{"workflow_runs": selected[:1]}, {"workflow_runs": selected[1:]}]
        return read

    def decide(self, runs):
        calls = []
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            environment = {"GITHUB_REPOSITORY": "o/r", "GITHUB_OUTPUT": str(output)}
            with mock.patch.dict(os.environ, environment, clear=True), \
                    mock.patch.object(gate, "github", side_effect=self.api(runs, calls)), \
                    mock.patch("sys.stdout", new=io.StringIO()) as printed:
                self.assertEqual(gate.main(["--yield-to", "release-matrix.yml"]), 0)
            self.assertEqual(sorted(call["status"] for call in calls), sorted(gate.UNFINISHED))
            for call in calls:
                self.assertNotIn("created", call)
            return output.read_text(), printed.getvalue()

    def test_every_unfinished_status_of_a_release_run_holds_periodic_back(self):
        for status in gate.UNFINISHED:
            with self.subTest(status=status):
                written, printed = self.decide([run(1, OLD, 30), run(7, HEAD, 2, status=status)])
                self.assertEqual(written, "clear=false\n")
                self.assertIn("::notice::", printed)
                self.assertIn("run 7 is " + status, printed)

    def test_a_rerun_of_an_old_release_run_holds_periodic_back(self):
        # A run keeps its creation date when it is re-run: ten and
        # twenty-nine days old, with an attempt that is queued or running
        # now.
        for days, status in ((10, "in_progress"), (29, "queued")):
            with self.subTest(days=days):
                rerun = dict(run(7, HEAD, 24 * days, status=status), run_attempt=2)
                written, printed = self.decide([run(8, HEAD, 1), rerun])
                self.assertEqual(written, "clear=false\n")
                self.assertIn("run 7 is " + status, printed)

    def test_the_oldest_unfinished_run_is_named_once(self):
        written, printed = self.decide([run(9, HEAD, 1, status="queued"), run(7, HEAD, 300, status="in_progress"),
                                        run(8, HEAD, 2, status="in_progress")])
        self.assertEqual(written, "clear=false\n")
        self.assertEqual(printed.count("::notice::"), 1)
        self.assertIn("run 7 is in_progress", printed)

    def test_finished_release_runs_hold_no_runner(self):
        finished = [run(number, HEAD, number, conclusion=conclusion)
                    for number, conclusion in enumerate(("success", "failure", "cancelled", "timed_out"), 1)]
        written, printed = self.decide(finished)
        self.assertEqual(written, "clear=true\n")
        self.assertNotIn("::notice::", printed)
        self.assertEqual(self.decide([])[0], "clear=true\n")

    def test_a_run_that_finished_since_the_query_holds_no_runner(self):
        def api(path):
            return [{"workflow_runs": [run(7, HEAD, 2)]}]

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            with mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r", "GITHUB_OUTPUT": str(output)}, clear=True), \
                    mock.patch.object(gate, "github", side_effect=api), mock.patch("sys.stdout", new=io.StringIO()):
                self.assertEqual(gate.main(["--yield-to", "release-matrix.yml"]), 0)
            self.assertEqual(output.read_text(), "clear=true\n")

    def test_an_unreadable_release_history_decides_nothing(self):
        def api(path):
            raise RuntimeError("gh api " + path + " failed: gh: Server Error (HTTP 502)")

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            with mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r", "GITHUB_OUTPUT": str(output)}, clear=True), \
                    mock.patch.object(gate, "github", side_effect=api), \
                    self.assertRaisesRegex(RuntimeError, "HTTP 502"):
                gate.main(["--yield-to", "release-matrix.yml"])
            self.assertFalse(output.exists())

    def test_release_workflow_is_required(self):
        with mock.patch("sys.stderr", new=io.StringIO()), self.assertRaises(SystemExit):
            gate.main([])


class ReaderTests(unittest.TestCase):
    """The gate's GitHub reads: bounded retries of transient errors only."""

    def reader(self, outcomes, budget=gate.READ_BUDGET):
        self.calls, self.sleeps, self.now = [], [], [0.0]
        outcomes = list(outcomes)

        def run(args, **kwargs):
            self.calls.append((args, kwargs["timeout"]))
            outcome = outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            code, stdout, stderr = outcome
            return subprocess.CompletedProcess(args, code, stdout, stderr)

        def sleep(seconds):
            self.sleeps.append(seconds)
            self.now[0] += seconds

        return gate.Reader(run=run, sleep=sleep, clock=lambda: self.now[0], budget=budget)

    def test_a_transient_failure_is_retried_until_the_pages_arrive(self):
        read = self.reader([(1, "", "gh: Server Error (HTTP 502)"),
                            (1, "", "stream error: stream ID 1; CANCEL; received from peer"),
                            subprocess.TimeoutExpired("gh", 60),
                            (0, '[{"jobs": [1]}, {"jobs": [2]}]', "")])
        with mock.patch("sys.stdout", new=io.StringIO()):
            self.assertEqual(read("repos/o/r/actions/runs/3/jobs"), [{"jobs": [1]}, {"jobs": [2]}])
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(self.sleeps, list(gate.RETRY_DELAYS[:3]))

    def test_exhausted_retries_fail_with_the_last_error(self):
        read = self.reader([(1, "", "gh: Server Error (HTTP 503)")] * (len(gate.RETRY_DELAYS) + 1))
        with mock.patch("sys.stdout", new=io.StringIO()), self.assertRaisesRegex(RuntimeError, "HTTP 503"):
            read("repos/o/r/actions/runs/3/jobs")
        self.assertEqual(len(self.calls), len(gate.RETRY_DELAYS) + 1)

    def test_the_time_budget_bounds_the_retries(self):
        read = self.reader([(1, "", "gh: Server Error (HTTP 502)")] * 10, budget=datetime.timedelta(seconds=10))
        with mock.patch("sys.stdout", new=io.StringIO()), self.assertRaisesRegex(RuntimeError, "HTTP 502"):
            read("repos/o/r/actions/runs/3/jobs")
        self.assertLess(self.now[0], 10)
        self.assertTrue(all(timeout <= 10 for _, timeout in self.calls))

    def test_permanent_errors_are_not_retried(self):
        for stderr in ("gh: Bad credentials (HTTP 401)", "gh: Resource not accessible by integration (HTTP 403)",
                       "gh: Not Found (HTTP 404)"):
            read = self.reader([(1, "", stderr)])
            with self.assertRaisesRegex(RuntimeError, re.escape(stderr)):
                read("repos/o/r/actions/runs/3/jobs")
            self.assertEqual((len(self.calls), self.sleeps), (1, []))

    def test_a_failed_process_is_a_failure_even_without_stderr(self):
        # Valid JSON on stdout of a failed gh cannot prove a complete history.
        for stderr in ("", "  \n"):
            read = self.reader([(1, '[{"jobs": []}]', stderr)])
            with self.assertRaisesRegex(RuntimeError, "exit status 1"):
                read("repos/o/r/actions/runs/3/jobs")
            self.assertEqual((len(self.calls), self.sleeps), (1, []))
        read = self.reader([(0, '[{"jobs": []}]', "")])
        self.assertEqual(read("repos/o/r/actions/runs/3/jobs"), [{"jobs": []}])

    def test_malformed_json_fails_instead_of_reading_as_empty(self):
        read = self.reader([(0, '[{"jobs": [', "")])
        with self.assertRaisesRegex(RuntimeError, "malformed JSON"):
            read("repos/o/r/actions/runs/3/jobs")


if __name__ == "__main__":
    unittest.main()
