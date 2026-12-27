"""Test the cancellation of requested CI runs of earlier heads without GitHub.

Service holds runs, jobs and heads in the shape of the REST responses that
superseded_ci.py reads. A hook after a read stands for what happens on GitHub
between two calls.
"""

import itertools
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import superseded_ci as superseded

A, B, C = "a" * 40, "b" * 40, "c" * 40


def at(second):
    return "2026-01-01T00:00:%02dZ" % second


def job(name, status="completed"):
    return {"name": name, "status": status}


def command(read):
    """The Command job of a run that finished reading its head at read."""
    return {**job("Command"), "steps": [
        {"name": "Run actions/checkout@v7", "completed_at": at(0)},
        {"name": superseded.READ_HEAD, "completed_at": None if read is None else at(read)},
        {"name": "Authorize and parse the command", "completed_at": at(59)}]}


def acknowledge(number, sha, status="completed"):
    return job("Acknowledge #" + str(number) + " " + sha, status)


class Service:
    """Each head is what the API answers, which may be old; pushes are what
    the activity of the branch shows, newest first."""

    def __init__(self, heads, pushes=()):
        self.heads, self.runs, self.requests = dict(heads), {}, []
        self.activity, self.failing = list(pushes), set()

    def start(self, run, *jobs, read=1, status="in_progress"):
        self.runs[run] = {"status": status, "jobs": [command(read), *jobs]}

    def push(self, before, after, second):
        self.activity.insert(0, {"before": before, "after": after, "timestamp": at(second)})

    def pushes(self, branch):
        assert branch == "topic", branch
        if "pushes" in self.failing:
            raise subprocess.CalledProcessError(1, ["gh"])
        return list(self.activity)

    def active_runs(self):
        return [run for run, state in self.runs.items() if state["status"] != "completed"]

    def jobs(self, run):
        if ("jobs", run) in self.failing:
            raise subprocess.CalledProcessError(1, ["gh"])
        return self.runs[run]["jobs"]

    def pull(self, number):
        if ("pull", number) in self.failing:
            raise subprocess.CalledProcessError(1, ["gh"])
        return {"number": number, "head": {"ref": "topic", "sha": self.heads[number]}}

    def finished(self, run):
        return self.runs[run]["status"] == "completed"

    def cancel(self, run):
        self.requests.append(run)
        if ("cancel", run) in self.failing or self.finished(run):
            raise subprocess.CalledProcessError(1, ["gh"])
        self.runs[run]["status"] = "completed"


class CancelTests(unittest.TestCase):
    """B is pushed to pull request 10 at second 10, over A."""

    def setUp(self):
        self.service = Service({10: B, 11: A})
        self.service.push("0" * 40, A, 0)
        self.service.push(A, B, 10)

    def cancel(self, pushed=B, numbers=(10,), after_pause=lambda pauses: None):
        """after_pause stands for what happens on GitHub during a pause."""
        self.pauses = []

        def sleep(seconds):
            self.pauses.append(seconds)
            after_pause(self.pauses)

        return superseded.cancel_superseded(self.service, list(numbers), "topic", pushed, log=lambda line: None,
                                            sleep=sleep)

    def assertCancels(self, cancelled, failed=(), **options):
        self.assertEqual(self.cancel(**options), {"cancelled": list(cancelled), "failed": list(failed), "found": True})

    def test_running_and_waiting_runs_of_an_earlier_head_are_cancelled(self):
        self.service.start(1, acknowledge(10, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.start(2, acknowledge(10, A), job("Scenarios 20.2.6", "pending"), status="pending")
        self.service.start(3, acknowledge(10, A, "queued"), status="queued")
        self.assertCancels([1, 2, 3])
        self.assertEqual(self.pauses, [])

    def test_runs_of_the_head_and_of_other_pull_requests_are_kept(self):
        # Also a run that tested B before B was pushed again.
        self.service.start(1, acknowledge(10, B), job("Scenarios 20.2.6 / short", "in_progress"))
        self.service.start(2, acknowledge(11, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.assertCancels([])
        self.assertEqual(self.service.requests, [])

    def test_a_superseded_run_of_another_pull_request_is_left_to_its_own_push(self):
        self.service.heads[11] = C
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(11, A), job("Scenarios 20.2.6 / short", "in_progress"))
        self.assertCancels([1])
        self.service.push(A, C, 20)
        self.assertCancels([2], pushed=C, numbers=[11])

    def test_pull_requests_of_one_head_branch_are_pushed_together(self):
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(11, A))
        self.assertCancels([1, 2], numbers=[10, 11])

    def test_an_old_answer_for_the_head_changes_nothing(self):
        # The head is not read: A is cancelled and B is kept whatever it says.
        for head in (A, B, C):
            with self.subTest(head=head[:1]):
                self.setUp()
                self.service.heads[10] = head
                self.service.start(1, acknowledge(10, A))
                self.service.start(2, acknowledge(10, B), read=12)
                self.assertCancels([1])

    def test_the_run_of_a_later_push_is_kept_at_every_moment(self):
        # C is pushed while the job of B works. Its run is visible before or
        # after the head and the activity show C.
        for head, shown in ((A, False), (B, False), (B, True), (C, False), (C, True)):
            with self.subTest(head=head[:1], shown=shown):
                self.setUp()
                self.service.start(1, acknowledge(10, A))
                self.service.start(2, acknowledge(10, B), read=12)
                self.service.start(4, acknowledge(10, C), read=22)
                self.service.heads[10] = head
                if shown:
                    self.service.push(B, C, 20)
                self.assertCancels([1])
                if not shown:
                    self.service.push(B, C, 20)
                self.assertCancels([2], pushed=C)
                self.assertEqual(self.service.requests, [1, 2])

    def test_a_later_push_while_the_job_waits_for_its_own_keeps_its_run(self):
        # The reviewed interleaving: the run of C appears during the pause,
        # and what the API shows then advances only to B.
        shown = self.service.activity.pop(0)
        self.service.heads[10] = A
        self.service.start(1, acknowledge(10, A))
        self.service.start(2, acknowledge(10, B), read=12)

        def advance(pauses):
            self.service.start(4, acknowledge(10, C), read=22)
            self.service.heads[10] = B
            self.service.activity.insert(0, shown)

        self.assertCancels([1], after_pause=advance)
        self.assertEqual(self.pauses, [superseded.RETRY[0]])

    def test_a_push_back_to_an_earlier_commit_keeps_only_its_new_run(self):
        self.service.push(B, A, 20)
        self.service.start(1, acknowledge(10, A), read=1)
        self.service.start(2, acknowledge(10, B), read=12)
        self.service.start(3, acknowledge(10, A), read=22)
        self.assertCancels([1])
        self.assertCancels([2], pushed=A)

    def test_a_read_that_is_not_clearly_before_the_push_is_kept(self):
        for read, cancelled in ((9, [1]), (10, []), (11, [])):
            with self.subTest(read=read):
                self.service.start(1, acknowledge(10, A), read=read)
                self.assertCancels(cancelled)
        self.service.start(1, acknowledge(10, A), read=None)
        self.assertCancels([], [1])

    def test_a_push_that_never_shows_cancels_nothing_and_is_no_success(self):
        self.service.start(1, acknowledge(10, A))
        for failing, activity in (({"pushes"}, self.service.activity), (set(), self.service.activity[1:])):
            self.service.failing, self.service.activity = failing, activity
            self.assertEqual(self.cancel(), {"cancelled": [], "failed": [], "found": False})
            self.assertEqual(self.pauses, list(superseded.RETRY))
        self.assertEqual(self.service.requests, [])

    def test_a_run_that_has_not_reached_acknowledge_can_still_record_its_requirement(self):
        self.service.start(1, job("Validate", "in_progress"))
        self.service.start(2, job("Validate"), job("Register", "in_progress"))
        self.service.start(3)
        self.assertCancels([])

    def test_a_run_that_is_reporting_is_not_interrupted(self):
        for status in ("in_progress", "completed"):
            self.service.start(1, acknowledge(10, A), job("Report", status), job("Gate", "pending"))
            self.assertCancels([])
        # A Report that only waits for the runtime jobs does not protect them.
        self.service.start(1, acknowledge(10, A), job("Report", "queued"))
        self.assertCancels([1])

    def test_a_name_that_a_plan_can_choose_is_not_an_identity(self):
        for name in ("Scenarios 20.2.6 / Acknowledge #10 " + A, "Acknowledge #10 " + A + " x", "Acknowledge #10",
                     "Acknowledge #010 " + A, "Acknowledge #10 " + A + "\n"):
            with self.subTest(name=name):
                self.service.start(1, job(name))
                self.assertCancels([])
        # The same holds for the time at which the head was read.
        chosen = {**command(1), "name": "Scenarios 20.2.6 / Command"}
        self.service.runs[1] = {"status": "in_progress", "jobs": [chosen, acknowledge(10, A)]}
        self.assertCancels([], [1])

    def test_a_run_that_finishes_first_is_no_failure_and_a_refused_one_is(self):
        for run in (1, 2, 3):
            self.service.start(run, acknowledge(10, A))
        self.service.failing.add(("cancel", 2))
        jobs = self.service.jobs

        def finish_after_read(run):
            if run == 1:
                self.service.runs[1]["status"] = "completed"
            return jobs(run)

        self.service.jobs = finish_after_read
        self.assertCancels([3], [2])

    def test_jobs_that_cannot_be_read_are_reported_and_do_not_stop_the_others(self):
        for run in (1, 2):
            self.service.start(run, acknowledge(10, A))
        self.service.failing.add(("jobs", 1))
        self.assertCancels([2], [1])

    def test_a_push_at_any_moment_of_a_command_stops_it(self):
        # A command that read A goes through these moments; the push and the
        # cancellation happen at one of them. Either cancel finds the run or
        # check, which looks for the push later, does not start it.
        moments = ("validate", "named", "checked", "runtime")
        for moment in moments:
            with self.subTest(moment=moment):
                service = Service({10: A})
                service.push("0" * 40, A, 0)
                started, cancelled = None, []
                for step in moments:
                    if step == "validate":
                        service.start(1, job("Validate", "in_progress"))
                    elif step == "named":
                        service.start(1, acknowledge(10, A, "queued"))
                    elif step == "checked":
                        started = superseded.is_current(service, {"pull": 10, "sha": A}, log=lambda line: None)
                    elif started:
                        service.runs[1]["jobs"].append(job("Scenarios 20.2.6", "in_progress"))
                    if step == moment:
                        service.heads[10] = B
                        service.push(A, B, 10)
                        cancelled = superseded.cancel_superseded(service, [10], "topic", B,
                                                                 log=lambda line: None)["cancelled"]
                        if cancelled:
                            break
                self.assertTrue(cancelled == [1] or started is False)


class CheckTests(unittest.TestCase):
    def check(self, service, sha, after_pause=lambda pauses: None):
        self.pauses = []

        def sleep(seconds):
            self.pauses.append(seconds)
            after_pause(self.pauses)

        return superseded.is_current(service, {"pull": 10, "sha": sha}, log=lambda line: None, sleep=sleep)

    @staticmethod
    def history(*commits):
        """The pushes of the branch, oldest first."""
        return [{"before": before, "after": after, "timestamp": at(10 * index)}
                for index, (before, after) in enumerate(zip(("0" * 40,) + commits, commits))]

    def test_every_pair_of_old_answers_stops_only_a_replaced_commit(self):
        for commits in ((A,), (A, B), (A, B, C)):
            history = self.history(*commits)
            for tested, read, shown in itertools.product(range(len(commits)), range(len(commits)),
                                                         range(len(commits) + 1)):
                with self.subTest(commits=len(commits), tested=tested, read=read, shown=shown):
                    service = Service({10: commits[read]}, history[:shown][::-1])
                    current = self.check(service, commits[tested])
                    # The newest commit always starts. An earlier one is
                    # stopped exactly when the pushes show its replacement.
                    self.assertEqual(current, shown <= tested + 1)
                    self.assertEqual(self.pauses, [] if current == (read == tested) else list(superseded.RETRY))

    def test_answers_that_disagree_are_read_until_they_agree(self):
        history = self.history(A, B)
        for sha, head, shown, current in ((A, A, 2, False), (A, B, 1, False), (B, A, 2, True), (B, B, 1, True)):
            with self.subTest(sha=sha[:1], head=head[:1], shown=shown):
                service = Service({10: head}, history[:shown][::-1])

                def catch_up(pauses):
                    service.heads[10], service.activity = B, history[::-1]

                self.assertEqual(self.check(service, sha, catch_up), current)
                self.assertLessEqual(len(self.pauses), 1)

    def test_a_commit_that_was_pushed_back_starts_once_the_push_shows(self):
        history = self.history(A, B, A)
        service = Service({10: A}, history[:2][::-1])
        self.assertTrue(self.check(service, A, lambda pauses: setattr(service, "activity", history[::-1])))
        self.assertEqual(self.pauses, [superseded.RETRY[0]])
        self.assertFalse(self.check(service, B))

    def test_the_cancellation_hands_a_run_without_its_name_over_to_the_check(self):
        # cancel saw the push of B before the run of A had its name, and check
        # still reads A as the head.
        service = Service({10: A}, self.history(A, B)[::-1])
        service.start(1, job("Validate", "in_progress"))
        self.assertEqual(superseded.cancel_superseded(service, [10], "topic", B, log=lambda line: None),
                         {"cancelled": [], "failed": [], "found": True})
        self.assertFalse(self.check(service, A))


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
        for sha, expected in ((B, "true"), (A, "false")):
            with self.subTest(sha=sha[:1]), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output"
                service = Service({10: B})
                service.push(A, B, 10)
                self.assertEqual(self.run_main(service, "check", "--request", json.dumps({"pull": 10, "sha": sha}),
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
        service.push(A, B, 10)
        service.start(1, acknowledge(10, A))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[10]", "--branch", "topic", "--pushed", B), 0)
        self.assertEqual(service.requests, [1])
        service.start(2, acknowledge(10, A))
        service.failing.add(("cancel", 2))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[10]", "--branch", "topic", "--pushed", B), 1)

    def test_cancel_fails_when_the_push_does_not_show(self):
        service = Service({10: B})
        service.start(1, acknowledge(10, A))
        with mock.patch.object(superseded, "RETRY", ()):
            self.assertEqual(self.run_main(service, "cancel", "--pulls", "[10]", "--branch", "topic", "--pushed", B), 1)
        self.assertEqual(service.requests, [])

    def test_cancel_fails_without_a_pull_request_to_match(self):
        service = Service({10: B})
        service.start(1, acknowledge(10, A))
        self.assertEqual(self.run_main(service, "cancel", "--pulls", "[]", "--branch", "topic", "--pushed", B), 1)
        self.assertEqual(service.requests, [])


if __name__ == "__main__":
    unittest.main()
