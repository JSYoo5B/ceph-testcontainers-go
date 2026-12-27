"""Test the cancellation of requested CI runs of earlier heads without GitHub.

Service holds runs, jobs and heads in the shape of the REST responses that
superseded_ci.py reads. A hook after a read stands for what happens on GitHub
between two calls.
"""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import superseded_ci as superseded

A, B, C = "a" * 40, "b" * 40, "c" * 40


def job(name, status="completed"):
    return {"name": name, "status": status}


def acknowledge(number, sha, status="completed"):
    return job("Acknowledge #" + str(number) + " " + sha, status)


class Service:
    def __init__(self, heads):
        self.heads, self.runs, self.requests = dict(heads), {}, []
        self.failing, self.after_jobs = set(), lambda: None

    def start(self, run, *jobs, status="in_progress"):
        self.runs[run] = {"status": status, "jobs": list(jobs)}

    def active_runs(self):
        return [run for run, state in self.runs.items() if state["status"] != "completed"]

    def jobs(self, run):
        if ("jobs", run) in self.failing:
            raise subprocess.CalledProcessError(1, ["gh"])
        return self.runs[run]["jobs"]

    def pull(self, number):
        self.after_jobs()
        if ("pull", number) in self.failing:
            raise subprocess.CalledProcessError(1, ["gh"])
        return {"number": number, "head": {"sha": self.heads[number]}}

    def finished(self, run):
        return self.runs[run]["status"] == "completed"

    def cancel(self, run):
        self.requests.append(run)
        if ("cancel", run) in self.failing or self.finished(run):
            raise subprocess.CalledProcessError(1, ["gh"])
        self.runs[run]["status"] = "completed"


class CancelTests(unittest.TestCase):
    def setUp(self):
        self.service = Service({10: B, 11: A})

    def cancel(self, pushed=B, numbers=(10,), after_pause=lambda pauses: None):
        """after_pause stands for what happens on GitHub during a pause."""
        self.pauses = []

        def sleep(seconds):
            self.pauses.append(seconds)
            after_pause(self.pauses)

        return superseded.cancel_superseded(self.service, list(numbers), pushed, log=lambda line: None, sleep=sleep)

    def test_running_and_waiting_runs_of_an_earlier_head_are_cancelled(self):
        self.service.start(1, acknowledge(10, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.start(2, acknowledge(10, A), job("Scenarios 20.2.6", "pending"), status="pending")
        self.service.start(3, acknowledge(10, A, "queued"), status="queued")
        self.assertEqual(self.cancel(), {"cancelled": [1, 2, 3], "failed": []})

    def test_runs_of_the_head_and_of_other_pull_requests_are_kept(self):
        self.service.start(1, acknowledge(10, B), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.start(2, acknowledge(11, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.assertEqual(self.cancel(), {"cancelled": [], "failed": []})
        self.assertEqual(self.service.requests, [])
        self.assertEqual(self.pauses, [])

    def test_a_superseded_run_of_another_pull_request_is_left_to_its_own_push(self):
        self.service.heads[11] = C
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(11, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.failing.add(("pull", 11))
        self.assertEqual(self.cancel(), {"cancelled": [1], "failed": []})
        self.service.failing.clear()
        self.assertEqual(self.cancel(pushed=C, numbers=[11]), {"cancelled": [2], "failed": []})

    def test_pull_requests_of_one_head_branch_are_pushed_together(self):
        self.service.heads[11] = B
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(11, A))
        self.assertEqual(self.cancel(numbers=[10, 11]), {"cancelled": [1, 2], "failed": []})

    def test_a_run_that_has_not_reached_acknowledge_can_still_record_its_requirement(self):
        self.service.start(1, job("Command"), job("Validate", "in_progress"))
        self.service.start(2, job("Command"), job("Validate"), job("Register", "in_progress"))
        self.service.start(3)
        self.assertEqual(self.cancel(), {"cancelled": [], "failed": []})

    def test_a_run_that_is_reporting_is_not_interrupted(self):
        for status in ("in_progress", "completed"):
            self.service.start(1, acknowledge(10, A), job("Report", status), job("Gate", "pending"))
            self.assertEqual(self.cancel(), {"cancelled": [], "failed": []})
        # A Report that only waits for the runtime jobs does not protect them.
        self.service.start(1, acknowledge(10, A), job("Report", "queued"))
        self.assertEqual(self.cancel()["cancelled"], [1])

    def test_a_name_that_a_plan_can_choose_is_not_an_identity(self):
        for name in ("Scenarios 20.2.6 / Acknowledge #10 " + A, "Acknowledge #10 " + A + " x", "Acknowledge #10",
                     "Acknowledge #010 " + A, "Acknowledge #10 " + A + "\n"):
            with self.subTest(name=name):
                self.service.start(1, job(name))
                self.assertEqual(self.cancel(), {"cancelled": [], "failed": []})

    def test_a_command_for_a_head_pushed_meanwhile_is_kept(self):
        # The run of C is visible when the runs are read, so the head that is
        # read afterwards is C, not the B that started this job.
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(10, C))
        self.service.after_jobs = lambda: self.service.heads.update({10: C})
        result = self.cancel()
        self.assertEqual((result["cancelled"], self.service.requests), ([1], [1]))

    def test_a_lagging_head_is_read_again_until_it_is_the_pushed_one(self):
        self.service.heads[10] = A
        self.service.start(1, acknowledge(10, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.start(2, acknowledge(10, B), job("Scenarios 20.2.6 / short", "in_progress"))

        def catch_up(pauses):
            if len(pauses) == 2:
                # Acknowledge of another command read the old head as well.
                self.service.start(3, acknowledge(10, A))
                self.service.heads[10] = B

        self.assertEqual(self.cancel(after_pause=catch_up), {"cancelled": [1, 3], "failed": []})
        self.assertEqual(self.service.requests, [1, 3])
        self.assertEqual(self.pauses, list(superseded.RECONCILE[:2]))

    def test_a_head_that_never_catches_up_is_not_a_success(self):
        self.service.heads[10] = A
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(10, B))
        self.assertEqual(self.cancel(), {"cancelled": [], "failed": [1]})
        self.assertEqual(self.pauses, list(superseded.RECONCILE))
        # Without a run that it could concern, nothing was missed.
        del self.service.runs[1]
        self.assertEqual(self.cancel(), {"cancelled": [], "failed": []})

    def test_a_later_push_during_the_reconciliation_keeps_its_own_run(self):
        self.service.heads[10] = A
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(10, B))

        def push(pauses):
            self.service.heads[10] = C
            if 3 not in self.service.runs:
                self.service.start(3, acknowledge(10, C))

        self.assertEqual(self.cancel(after_pause=push)["cancelled"], [1])
        self.assertEqual(self.service.requests, [1])
        # The job of the later push finishes the work.
        self.assertEqual(self.cancel(pushed=C), {"cancelled": [2], "failed": []})

    def test_a_run_that_finishes_first_is_no_failure_and_a_refused_one_is(self):
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(10, A))
        self.service.start(3, acknowledge(10, A))
        self.service.after_jobs = lambda: self.service.runs[1].update(status="completed")
        self.service.failing.add(("cancel", 2))
        self.assertEqual(self.cancel(), {"cancelled": [3], "failed": [2]})

    def test_what_cannot_be_read_is_reported_and_does_not_stop_the_others(self):
        self.service.heads[12] = B
        for run, number in ((1, 10), (2, 10), (3, 12)):
            self.service.start(run, acknowledge(number, A))
        self.service.failing |= {("jobs", 1), ("pull", 12)}
        self.assertEqual(self.cancel(numbers=[10, 12]), {"cancelled": [2], "failed": [1, 3]})

    def test_a_push_at_any_moment_of_a_command_stops_it_exactly_once_or_before_it_starts(self):
        # A command that read A goes through these moments; the push and the
        # cancellation happen at one of them. Either cancel finds the run or
        # check, which reads the head later, does not start it.
        for moment in ("validate", "named", "checked", "runtime"):
            with self.subTest(moment=moment):
                service = Service({10: A})
                started = None
                for step in ("validate", "named", "checked", "runtime"):
                    if step == "validate":
                        service.start(1, job("Validate", "in_progress"))
                    elif step == "named":
                        service.start(1, acknowledge(10, A, "queued"))
                    elif step == "checked":
                        started = service.pull(10)["head"]["sha"] == A
                    elif started:
                        service.runs[1]["jobs"].append(job("Scenarios 20.2.6", "in_progress"))
                    if step == moment:
                        service.heads[10] = B
                        cancelled = superseded.cancel_superseded(service, [10], B, log=lambda line: None)["cancelled"]
                        if cancelled:
                            break
                self.assertTrue(cancelled == [1] or started is False)


class GitHubTests(unittest.TestCase):
    def test_the_calls_read_only_comment_runs_of_the_command_workflow(self):
        calls = []

        def run(args, **options):
            calls.append(args[3:])
            path = args[4]
            if "/runs?" in path:
                status = path.split("status=")[1].split("&")[0]
                rows = {"queued": [{"id": 1}], "in_progress": [{"id": 2}, {"id": 1}]}.get(status, [])
                return mock.Mock(stdout=json.dumps({"workflow_runs": rows}).encode())
            if path.endswith("/cancel"):
                return mock.Mock(stdout=b"")
            if "/jobs?" in path:
                return mock.Mock(stdout=json.dumps({"jobs": [job("Command")]}).encode())
            return mock.Mock(stdout=b'{"status": "completed"}')

        github = superseded.GitHub("o/r", run)
        self.assertEqual(github.active_runs(), [1, 2])
        self.assertEqual([call[1].split("status=")[1].split("&")[0] for call in calls], list(superseded.ACTIVE))
        for call in calls:
            self.assertTrue(call[1].startswith("repos/o/r/actions/workflows/ci-command.yml/runs?event=issue_comment&"))
        self.assertEqual(github.jobs(7), [job("Command")])
        self.assertTrue(calls[-1][1].startswith("repos/o/r/actions/runs/7/jobs?filter=latest"))
        self.assertTrue(github.finished(7))
        github.cancel(7)
        self.assertEqual(calls[-1], ["POST", "repos/o/r/actions/runs/7/cancel"])


class MainTests(unittest.TestCase):
    def run_main(self, service, *arguments):
        with mock.patch.object(superseded, "GitHub", return_value=service), mock.patch("sys.stdout"), \
                mock.patch.object(superseded.time, "sleep", side_effect=AssertionError("no pause expected")), \
                mock.patch.dict("os.environ", {"GITHUB_REPOSITORY": "o/r"}):
            return superseded.main(list(arguments))

    def test_check_says_whether_the_command_still_tests_the_head(self):
        for head, expected in ((A, "true"), (B, "false")):
            with self.subTest(head=head), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output"
                request = json.dumps({"pull": 10, "sha": A})
                self.assertEqual(self.run_main(Service({10: head}), "check", "--request", request,
                                               "--github-output", str(output)), 0)
                self.assertEqual(output.read_text(), "current=" + expected + "\n")

    def test_check_starts_nothing_when_the_head_cannot_be_read(self):
        service = Service({10: A})
        service.failing.add(("pull", 10))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            with self.assertRaises(subprocess.CalledProcessError):
                self.run_main(service, "check", "--request", json.dumps({"pull": 10, "sha": A}),
                              "--github-output", str(output))
            self.assertFalse(output.exists())

    def test_cancel_fails_the_job_only_for_a_run_it_could_not_handle(self):
        service = Service({10: B})
        service.start(1, acknowledge(10, A))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[10]", "--pushed", B), 0)
        self.assertEqual(service.requests, [1])
        service.start(2, acknowledge(10, A))
        service.failing.add(("cancel", 2))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[10]", "--pushed", B), 1)

    def test_cancel_fails_without_a_pull_request_to_match(self):
        service = Service({10: B})
        service.start(1, acknowledge(10, A))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[]", "--pushed", B), 1)
        self.assertEqual(service.requests, [])


if __name__ == "__main__":
    unittest.main()
