#!/usr/bin/env python3
"""Stop the requested CI runs that test an earlier head of a pull request.

Only the latest head of a pull request can be merged. A push therefore makes
the runs of "/ci run", "/ci require" and "/ci retry" on the earlier heads
useless. They belong to the default branch, so no concurrency group of the
pull request's own workflows replaces them.

Two subcommands, both run only from the default branch:

- check runs in the Acknowledge job of ci-command.yml, just before the
  runtime jobs. It says whether the commit of the command is still the head.
- cancel runs in superseded-ci.yml after a push. It cancels every active run
  of ci-command.yml whose commit is no longer the head of its pull request.

The name of the Acknowledge job holds the pull request and the commit, and
GitHub shows it before check reads the head. So a push during a command is
never missed: either cancel already sees the name, or it looked before the
name existed, which is after the push, and check then reads the new head.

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

import ci_command
import required_ci

WORKFLOW = "ci-command.yml"
# The name of the Acknowledge job in ci-command.yml. A job of the called
# runtime workflow, whose name the pull request's plan can choose, always
# starts with the name of its caller job, so it never matches.
ACKNOWLEDGE = re.compile(r"Acknowledge #([1-9][0-9]*) ([0-9a-f]{40})")
REPORT = "Report"
# A run changes between these while its jobs wait for a runner or for their
# concurrency group. queued is read again last, for a run that returned to it
# after the first read.
ACTIVE = ("queued", "pending", "waiting", "requested", "in_progress", "queued")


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


def cancel_superseded(github, pushed, log=print):
    """Cancel the active runs of superseded heads.

    pushed is the head commit of the push that started this job; its runs
    are kept even if the API still answers with an older head. The runs are
    read before the heads: a run that is visible tests a commit that already
    was a head, so a head read afterwards is that commit or a later one, and
    a command for a head pushed in the meantime is never cancelled.

    Returns the cancelled runs and those that could not be handled."""
    targets, cancelled, failed = {}, [], []
    for run in github.active_runs():
        try:
            found = target(github.jobs(run))
        except Exception as error:
            failed.append(run)
            log("Run " + str(run) + ": its jobs could not be read: " + repr(error))
            continue
        if found:
            targets[run] = found
    heads = {}
    for number in sorted({number for number, _ in targets.values()}):
        try:
            head = github.pull(number)["head"]["sha"]
            if not required_ci.SHA.match(head):
                raise ValueError("not a commit")
            heads[number] = head
        except Exception as error:
            log("#" + str(number) + ": its head could not be read: " + repr(error))
    for run, (number, sha) in targets.items():
        if number not in heads:
            failed.append(run)
            continue
        if sha in (heads[number], pushed):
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
        log("Run " + str(run) + ": cancelled; it tests " + sha[:12] + " and the head of #" + str(number) + " is "
            + heads[number][:12])
    return {"cancelled": cancelled, "failed": failed}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("check")
    command.add_argument("--request", required=True, help="The request output of ci_command.py authorize, as JSON")
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("cancel")
    command.add_argument("--pushed", required=True, help="The head commit of the push that started this job")
    args = parser.parse_args(argv)
    github = GitHub(os.environ["GITHUB_REPOSITORY"])
    if args.command == "check":
        request = json.loads(args.request)
        head = github.pull(request["pull"])["head"]["sha"]
        current = head == request["sha"]
        print("The head of #" + str(request["pull"]) + " is " + head + "; the command tests " + request["sha"])
        if args.github_output is not None:
            ci_command.write_outputs(args.github_output, {"current": str(current).lower()})
        return 0
    result = cancel_superseded(github, args.pushed)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if result["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
