#!/usr/bin/env python3
"""The /ci comments of a pull request and the merge gate they control.

  /ci run rgw                          run it; the result is only information
  /ci require TestKRBD* on 18.2.8      run it, and block the merge until it passes
  /ci retry rgw                        run it again on the newest commit
  /ci retry                            run every required one that has not passed
  /ci drop rgw                         stop requiring it

The words are those of tests.py. "on" takes releases or all; without it the
default release runs. Every word on every release is one item, such as
"rgw on 20.2.6". It reports in the commit status "ci run: rgw on 20.2.6" or, if
it is required, "ci require: rgw on 20.2.6". Only the second one counts.

There is no ledger. What a pull request requires is read from its comments,
oldest first: require adds items and drop removes them. What passed is read from
the statuses of its newest commit, so a push invalidates every result, and of
several runs of one item only the last one started counts. A command
that was refused carries a "confused" reaction of the bot and does not count.
"""
import argparse
import json
import os
import re
import subprocess
import sys
from urllib.parse import quote

import tests

GATE = "Required requested CI"
RUN, REQUIRE = "ci run: ", "ci require: "  # and the item: the commit statuses
BOT = "github-actions[bot]"
TRUSTED = ("OWNER", "MEMBER", "COLLABORATOR")
VERBS = ("run", "require", "retry", "drop")
REPO = "repos/" + os.environ.get("GITHUB_REPOSITORY", "")


def api(path, method="GET", **fields):
    command = ["gh", "api", REPO + "/" + path, "--method", method]
    if method == "GET":
        command += ["--paginate", "--slurp"]
    reply = subprocess.run(command + (["--input", "-"] if fields else []), check=True, text=True,
                           input=json.dumps(fields) if fields else None, stdout=subprocess.PIPE).stdout
    if method != "GET":
        return None
    pages = json.loads(reply)
    return [item for page in pages for item in page] if isinstance(pages[0], list) else pages[0]


# --- The commands ----------------------------------------------------------

def parse(body):
    """[(verb, [item])] of a comment. Raises ValueError with the reason."""
    commands = []
    for line in body.splitlines():
        words = line.split()
        if words[:1] != ["/ci"]:
            continue
        verb, rest = (words[1:2] or [""])[0], words[2:]
        if verb not in VERBS:
            raise ValueError("use one of: /ci " + ", /ci ".join(VERBS))
        releases = [tests.RELEASES[0]]
        if "on" in rest:
            split = rest.index("on")
            rest, named = rest[:split], rest[split + 1:]
            releases = [r for word in named for r in (tests.RELEASES if word == "all" else (word,))]
        if not releases or not rest and verb != "retry" or not rest and "on" in words:
            raise ValueError("write /ci %s <tests> [on <releases>]" % verb)
        commands.append((verb, ["%s on %s" % (word, release) for word in dict.fromkeys(rest)
                                for release in dict.fromkeys(releases)]))
    return commands


def requirements(comments, refused):
    """The items that these comments require, oldest comment first."""
    required = {}
    for comment in comments:
        if comment["author_association"] not in TRUSTED or comment["user"]["type"] == "Bot":
            continue
        try:
            commands = parse(comment["body"])
        except ValueError:
            continue
        if not commands or refused(comment):
            continue
        for verb, items in commands:
            if verb == "require":
                required.update(dict.fromkeys(items))
            elif verb == "drop":
                for item in items:
                    required.pop(item, None)
    return list(required)


def refused(comment):
    """Whether the bot refused this comment. Anyone can react, so check who did."""
    return comment["reactions"]["confused"] > 0 and any(
        reaction["user"]["login"] == BOT
        for reaction in api("issues/comments/%d/reactions?content=confused" % comment["id"]))


def verdict(required, states):
    """(state, description) of the gate, from the state of each item."""
    if not required:
        return "success", "Nothing is required"
    waiting = [item for item in required if states.get(item) != "success"]
    if not waiting:
        return "success", "All %d required selections passed" % len(required)
    failed = [item for item in waiting if states.get(item) in ("failure", "error")]
    text = "%d of %d passed; " % (len(required) - len(waiting), len(required))
    text += ("failed: " + ", ".join(failed)) if failed else ("waiting for: " + ", ".join(waiting))
    return "failure" if failed else "pending", text[:140]


# --- The pull request ------------------------------------------------------

def set_status(sha, context, state, description, url=None):
    api("statuses/" + sha, "POST", context=context, state=state, description=description,
        target_url=url or run_url())


def run_url():
    return "%s/%s/actions/runs/%s" % tuple(
        os.environ.get(name, "") for name in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"))


def last_runs(sha):
    """{commit status: (run, state)} of the last run that was started for each,
    whichever run ends last."""
    last = {}
    for status in api("commits/%s/statuses?per_page=100" % sha):  # newest first
        run = re.search(r"/actions/runs/(\d+)$", status["target_url"] or "")
        if status["creator"]["login"] == BOT and run and int(run[1]) > last.get(status["context"], (0, ""))[0]:
            last[status["context"]] = (int(run[1]), status["state"])
    return last


def item_states(sha):
    """The state of each item that was required on this commit."""
    return {status.removeprefix(REQUIRE): state for status, (_, state) in last_runs(sha).items()
            if status.startswith(REQUIRE)}


def required_items(number):
    return requirements(api("issues/%d/comments?per_page=100" % number), refused)


def required_on(sha, number):
    """What this pull request requires, and every other open one with the same
    head: a status belongs to the commit, so they share the gate."""
    same = {pull["number"] for pull in api("pulls?state=open&per_page=100") if pull["head"]["sha"] == sha}
    return list(dict.fromkeys(item for each in sorted(same | {number}) for item in required_items(each)))


def publish_gate(number):
    """Set the gate, then look again: another command may have changed it meanwhile."""
    published = None
    while True:
        sha = api("pulls/%d" % number)["head"]["sha"]
        current = (sha, *verdict(required_on(sha, number), item_states(sha)))
        if current == published:
            return
        set_status(sha, GATE, *current[1:], url=pull_url(number))
        print("%s: %s" % current[1:], flush=True)
        published = current


def pull_url(number):
    return "%s/%s/pull/%d" % (os.environ.get("GITHUB_SERVER_URL", ""), os.environ.get("GITHUB_REPOSITORY", ""), number)


# --- The jobs of ci-command.yml --------------------------------------------

def accept(event, head_directory):
    """Validate a comment and plan its runs. Refuses all of it or none."""
    comment, number = event["comment"], event["issue"]["number"]
    pull, sha = api("pulls/%d" % number), checked_out(head_directory)
    tests.ROOT = head_directory
    try:
        commands = parse(comment["body"])
        if not commands:
            return
        if comment["author_association"] not in TRUSTED:
            raise ValueError("only collaborators can start CI")
        if (pull["head"]["repo"] or {}).get("full_name") != os.environ["GITHUB_REPOSITORY"]:
            raise ValueError("this pull request comes from a fork, whose code gets no /ci run")
        required = required_items(number)
        wanted, found, published = {}, tests.find_tests(), None
        for verb, items in commands:
            if verb == "drop":
                continue
            if verb == "retry":
                states = item_states(sha)
                unknown = [item for item in items if item not in required]
                if unknown:
                    raise ValueError("not required, so there is nothing to retry: " + ", ".join(unknown))
                items = items or [item for item in required if states.get(item) != "success"]
            for item in items:
                if verb != "run" or item not in wanted:
                    wanted[item] = (RUN if verb == "run" else REQUIRE) + item
        groups = []
        for item in wanted:
            word, release = item.split(" on ")
            if release not in tests.RELEASES:
                published = published or tests.published_releases()
                if release not in published:
                    raise ValueError("no image is published for Ceph " + release)
            chosen = tests.select([word], found)
            groups.append((item, tests.split(chosen, found, release)))
        jobs = tests.matrix(groups)
    except ValueError as error:
        api("issues/comments/%d/reactions" % comment["id"], "POST", content="confused")
        api("issues/%d/comments" % number, "POST", body="`/ci` refused: %s." % error)
        publish_gate(number)
        print("refused:", error)
        return
    api("issues/comments/%d/reactions" % comment["id"], "POST", content="eyes")
    for status in wanted.values():
        set_status(sha, status, "pending", "Running")
    publish_gate(number)
    tests.write_output("sha", sha)
    tests.write_output("statuses", json.dumps(list(wanted.values())))
    tests.write_output("jobs", json.dumps(jobs))


def checked_out(directory):
    """The commit whose tests are planned, and which the run therefore tests."""
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=directory, check=True, text=True,
                          stdout=subprocess.PIPE).stdout.strip()


def finish(number, sha, statuses):
    """Publish each item's result from the jobs of this run, then the gate."""
    this, last = int(os.environ["GITHUB_RUN_ID"]), last_runs(sha)
    jobs = all_jobs(this)
    for status in statuses:
        if last.get(status, (0, ""))[0] > this:
            print("a later run decides", status)
            continue
        item = status.split(": ", 1)[1]
        results = [job["conclusion"] for job in jobs if job["name"].startswith(item + " / ")]
        passed = bool(results) and all(result == "success" for result in results)
        failed = "failure" in results
        set_status(sha, status, "success" if passed else "failure" if failed else "error",
                   "%d of %d jobs passed" % (results.count("success"), len(results)))
    publish_gate(number)


def all_jobs(run):
    reply = subprocess.run(["gh", "api", "--paginate", "--slurp",
                            "%s/actions/runs/%s/jobs?per_page=100&filter=latest" % (REPO, run)],
                           check=True, text=True, stdout=subprocess.PIPE).stdout
    return [job for page in json.loads(reply) for job in page["jobs"]]


def tested_commit(jobs):
    """The commit that a /ci run tests, or None if it has not named it yet. Such
    a run is left alone: it checks the head itself."""
    named = [match[1] for match in (re.fullmatch("Commit ([0-9a-f]{40})", job["name"]) for job in jobs) if match]
    return named[0] if named else None


def cancel_superseded(number):
    """Cancel the /ci runs of this pull request's earlier commits. Events arrive
    late and out of order, so the head is not taken from the event: it is read
    for each run, after the commit of that run."""
    for state in ("queued", "in_progress", "waiting", "pending"):
        runs = api("actions/workflows/ci-command.yml/runs?event=issue_comment&per_page=100&status=" + state)
        for run in runs["workflow_runs"]:
            if run["display_title"] != "#%d" % number:
                continue
            commit = tested_commit(all_jobs(run["id"]))
            if commit and commit != api("pulls/%d" % number)["head"]["sha"]:
                print("cancelling", run["html_url"], flush=True)
                try:
                    api("actions/runs/%d/cancel" % run["id"], "POST")
                except subprocess.CalledProcessError:
                    print("it had already ended")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    child = commands.add_parser("accept", help="validate the comment and plan its runs")
    child.add_argument("--head-directory", required=True, help="checkout of the pull request, read as data")
    child = commands.add_parser("push", help="give the pull requests of a branch their gate again")
    child.add_argument("--head", required=True, help="owner:branch")
    for name in ("current", "finish"):
        child = commands.add_parser(name)
        child.add_argument("--pull", type=int, required=True)
        child.add_argument("--sha", required=True)
        if name == "finish":
            child.add_argument("--statuses", required=True)
    args = parser.parse_args(argv)
    if args.command == "accept":
        with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as event:
            accept(json.load(event), tests.Path(args.head_directory).resolve())
    elif args.command == "current":
        current = api("pulls/%d" % args.pull)["head"]["sha"] == args.sha
        tests.write_output("current", "true" if current else "false")
    elif args.command == "finish":
        finish(args.pull, args.sha, json.loads(args.statuses))
    else:
        # The event names no pull request of a fork, so look them up by branch.
        for pull in api("pulls?state=open&per_page=100&head=" + quote(args.head, safe="")):
            publish_gate(pull["number"])
            cancel_superseded(pull["number"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
