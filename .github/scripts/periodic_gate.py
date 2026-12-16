#!/usr/bin/env python3
"""Yield Periodic work to unfinished release runs."""

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time

# Statuses of a run that has not finished yet.
UNFINISHED = ("in_progress", "queued", "waiting", "pending", "requested")
# The yield step has five minutes. Its history reads together get at most
# READ_BUDGET of them, each attempt at most ATTEMPT_TIMEOUT; a transient
# failure is retried after RETRY_DELAYS, and the last error is reported when
# the budget or the delays run out.
READ_BUDGET = datetime.timedelta(minutes=3)
ATTEMPT_TIMEOUT = 60
RETRY_DELAYS = (2, 5, 10, 20, 30)
# Errors of the transport or of GitHub's side, which a later attempt can pass:
# HTTP 5xx, an HTTP/2 stream reset or cancel, a dropped connection, a timeout.
TRANSIENT = re.compile(r"HTTP 5\d\d|stream error|connection reset|unexpected EOF|i/o timeout|"
                       r"TLS handshake timeout|timed out|Bad Gateway|Service Unavailable", re.I)


class Reader:
    """Reads GitHub API lists for the gate within one shared time budget."""

    def __init__(self, run=subprocess.run, sleep=time.sleep, clock=time.monotonic, budget=READ_BUDGET):
        self.run, self.sleep, self.clock = run, sleep, clock
        self.deadline = clock() + budget.total_seconds()

    def __call__(self, path):
        """Every page of a GitHub API list, as a list of page objects. A read
        that cannot complete raises RuntimeError with the last error; it is
        never turned into an empty history."""
        delays = list(RETRY_DELAYS)
        while True:
            remaining = self.deadline - self.clock()
            if remaining <= 0:
                raise RuntimeError("gh api " + path + ": the read budget of the gate is spent")
            try:
                result = self.run(["gh", "api", "--paginate", "--slurp", path], text=True, capture_output=True,
                                  timeout=min(ATTEMPT_TIMEOUT, remaining))
                # The exit status decides; stderr is only the diagnostic. A
                # failed process never yields its stdout, even if it parses.
                failed = result.returncode != 0
                error = (result.stderr.strip() or "exit status " + str(result.returncode)) if failed else ""
            except subprocess.TimeoutExpired:
                failed, error = True, "timed out after " + str(int(min(ATTEMPT_TIMEOUT, remaining))) + " s"
            if not failed:
                try:
                    return json.loads(result.stdout)
                except json.JSONDecodeError as decode:
                    raise RuntimeError("gh api " + path + " returned malformed JSON: " + str(decode)) from None
            if not TRANSIENT.search(error) or not delays or self.clock() + delays[0] >= self.deadline:
                raise RuntimeError("gh api " + path + " failed: " + error)
            print("gh api " + path + " failed, trying again: " + error)
            self.sleep(delays.pop(0))


github = Reader()


def unfinished_releases(workflow, repository):
    """The runs of the release workflow that have not finished: Periodic
    yields its runners to them. A finished run, whatever its conclusion,
    holds no runner.

    The runs are asked for by status and never by creation date: a run can
    be re-run for weeks after it was created, and its new attempt is as
    unfinished as a new run."""
    found = {}
    for status in UNFINISHED:
        pages = github("repos/{}/actions/workflows/{}/runs?status={}&per_page=100".format(repository, workflow, status))
        for run in (run for page in pages for run in page["workflow_runs"]):
            # The filter is GitHub's; a run it returns in another state has
            # finished since and holds nothing.
            if run.get("status") in UNFINISHED:
                found[run["id"]] = run
    return [found[number] for number in sorted(found)]


def yield_to(workflow, repository, output):
    """Write clear=false when a run of workflow is in progress, else
    clear=true. An unreadable run list raises and decides nothing."""
    waiting = unfinished_releases(workflow, repository)
    if waiting:
        print("::notice::Periodic starts no native work: {} run {} is {}".format(
            workflow, waiting[0]["id"], waiting[0]["status"]))
    else:
        print("No run of " + workflow + " is in progress")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write("clear=" + ("false" if waiting else "true") + "\n")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--yield-to", required=True, help="Release workflow file name")
    args = parser.parse_args(argv)
    return yield_to(args.yield_to, os.environ["GITHUB_REPOSITORY"], os.environ.get("GITHUB_OUTPUT"))

if __name__ == "__main__":
    sys.exit(main())
