#!/usr/bin/env python3
"""Stop the requested CI runs that test an earlier head of a pull request.

Only the latest head of a pull request can be merged. A push therefore makes
the runs of "/ci run", "/ci require" and "/ci retry" on the earlier heads
useless. They belong to the default branch, so no concurrency group of the
pull request's own workflows replaces them.

Two subcommands, both run only from the default branch:

- check runs in the Acknowledge job of ci-command.yml, just before the
  runtime jobs. It stops a command whose commit a push has replaced.
- cancel runs in superseded-ci.yml after a push. It cancels the active runs
  of ci-command.yml that test an earlier head of the pushed pull request.

Neither takes a commit for older because it differs from the head that the
API returns: that answer can itself be old. Both need a recorded push after
the commit, from the activity of the head branch.

The name of the Acknowledge job holds the pull request and the commit, and
GitHub shows it before check runs. So the two complement each other for a push
during a command: cancel sees the name, or it looked before the name existed,
which is after the push, and check then looks for that push.

A run without that name is left alone: it is a comment that is no command, a
drop, or a command that has not reached Acknowledge and can still record its
requirement. A run whose Report has started has no runtime job left. The jobs
that record a result and publish the status use always(), so cancelling the
run stops the runtime jobs and not them.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import ci_command
import required_ci

WORKFLOW = "ci-command.yml"
# The name of the Acknowledge job in ci-command.yml. A job of the called
# runtime workflow, whose name the pull request's plan can choose, always
# starts with the name of its caller job, so it never matches.
ACKNOWLEDGE = re.compile(r"Acknowledge #([1-9][0-9]*) ([0-9a-f]{40})")
REPORT = "Report"
# The job and its step that read the head commit of a command.
COMMAND = "Command"
READ_HEAD = "Read the pull request and its head commit"
# A run changes between these while its jobs wait for a runner or for their
# concurrency group. queued is read again last, for a run that returned to it
# after the first read.
ACTIVE = ("queued", "pending", "waiting", "requested", "in_progress", "queued")
# The pauses, in seconds, while the activity of the branch does not show the
# push yet, or does not agree with the head of the pull request.
RETRY = (5, 10, 20)


class GitHub(required_ci.GitHub):
    def active_runs(self):
        """The IDs of the unfinished command runs, each once."""
        runs = {}
        for status in ACTIVE:
            for run in self.pages("actions/workflows/" + WORKFLOW + "/runs?event=issue_comment&status=" + status,
                                  key="workflow_runs"):
                runs[run["id"]] = None
        return list(runs)

    def jobs(self, run):
        """The jobs of the run's latest attempt."""
        return self.pages("actions/runs/" + str(run) + "/jobs?filter=latest", key="jobs")

    def finished(self, run):
        return self.api("actions/runs/" + str(run))["status"] == "completed"

    def cancel(self, run):
        # The response has no content to read.
        self.run(["gh", "api", "--method", "POST", "repos/" + self.repository + "/actions/runs/" + str(run) + "/cancel"],
                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)


def head_read_at(jobs):
    """When the command had finished reading its head commit, or None. The
    times are UTC in one fixed format, so they compare as text."""
    for job in jobs:
        for step in job.get("steps") or () if job["name"] == COMMAND else ():
            if step["name"] == READ_HEAD:
                return step.get("completed_at")
    return None


def target(jobs):
    """The pull request and commit whose runtime jobs a run may still hold,
    or None."""
    if any(job["name"] == REPORT and job["status"] in ("in_progress", "completed") for job in jobs):
        return None
    for job in jobs:
        match = ACKNOWLEDGE.fullmatch(job["name"])
        if match:
            return int(match[1]), match[2]
    return None


def pushed_at(github, branch, pushed, log, sleep):
    """When the branch last got the pushed commit, or None if its activity
    does not show that within bounds."""
    for pause in (*RETRY, None):
        try:
            for push in github.pushes(branch):
                if push["after"] == pushed:
                    return push["timestamp"]
        except Exception as error:
            log("The pushes of " + branch + " could not be read: " + repr(error))
        if pause is not None:
            sleep(pause)
    return None


def cancel_superseded(github, numbers, branch, pushed, log=print, sleep=time.sleep):
    """Cancel the active runs that a push has superseded.

    numbers are the pull requests whose head branch was pushed, and pushed is
    its new commit. Runs of any other pull request are left to its own push.

    A run is superseded only if it had finished reading its head before the
    push. That is a comparison of two recorded times. The current head is
    never read for it: an answer can be old, and a commit that differs from it
    may be a later push. A run without this evidence is kept. It tests a later
    push, or its own check finds that it was overtaken.

    Returns the cancelled runs and those that could not be handled, and
    whether the push was found at all."""
    cancelled, failed = [], []
    push = pushed_at(github, branch, pushed, log, sleep)
    if push is None:
        log("The activity of " + branch + " does not show the push of " + pushed[:12] + "; nothing is cancelled.")
        return {"cancelled": cancelled, "failed": failed, "found": False}
    for run in github.active_runs():
        try:
            jobs = github.jobs(run)
        except Exception as error:
            failed.append(run)
            log("Run " + str(run) + ": its jobs could not be read: " + repr(error))
            continue
        found = target(jobs)
        if not found or found[0] not in numbers or found[1] == pushed:
            continue
        number, sha = found
        read = head_read_at(jobs)
        if read is None:
            failed.append(run)
            log("Run " + str(run) + ": kept; it does not show when it read its head")
            continue
        if read >= push:
            log("Run " + str(run) + ": kept; it read " + sha[:12] + " at " + read + ", not before the push at " + push)
            continue
        try:
            github.cancel(run)
        except Exception as error:
            # GitHub refuses to cancel a run that has just finished.
            try:
                if github.finished(run):
                    continue
            except Exception:
                pass
            failed.append(run)
            log("Run " + str(run) + ": it could not be cancelled: " + repr(error))
            continue
        cancelled.append(run)
        log("Run " + str(run) + ": cancelled; it read " + sha[:12] + " for #" + str(number) + " at " + read
            + ", before the push of " + pushed[:12] + " at " + push)
    return {"cancelled": cancelled, "failed": failed, "found": True}


def is_current(github, request, log=print, sleep=time.sleep):
    """Whether no push is known to have replaced the command's commit.

    The head of the pull request and the pushes of its branch are answered
    independently, and either can be old. While they disagree about the commit
    they are read again within bounds. The pushes decide in the end: only a
    recorded replacement stops a command, and it does so even if the commit
    is still read as the head."""
    for pause in (*RETRY, None):
        head = github.pull(request["pull"])["head"]
        replaced = required_ci.overtaken(github.pushes(head["ref"]), request["sha"])
        if replaced != (head["sha"] == request["sha"]) or pause is None:
            break
        sleep(pause)
    log("The head of #" + str(request["pull"]) + " reads as " + head["sha"] + "; the command tests " + request["sha"]
        + (", which a later push replaced" if replaced else " and starts"))
    return not replaced


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("check")
    command.add_argument("--request", required=True, help="The request output of ci_command.py authorize, as JSON")
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("cancel")
    command.add_argument("--pulls", required=True, type=json.loads,
                         help="The numbers of the pull requests that were pushed, as a JSON list")
    command.add_argument("--branch", required=True, help="The head branch that was pushed")
    command.add_argument("--pushed", required=True, help="The head commit of the push that started this job")
    args = parser.parse_args(argv)
    github = GitHub(os.environ["GITHUB_REPOSITORY"])
    if args.command == "check":
        request = json.loads(args.request)
        current = is_current(github, request)
        if args.github_output is not None:
            ci_command.write_outputs(args.github_output, {"current": str(current).lower()})
        return 0
    if not args.pulls:
        print("The event names no pull request, so no run can be matched to the push.")
        return 1
    result = cancel_superseded(github, args.pulls, args.branch, args.pushed)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if result["failed"] or not result["found"] else 0


if __name__ == "__main__":
    sys.exit(main())
