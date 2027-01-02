#!/usr/bin/env python3
"""The /ci comments of a pull request and the merge gate they control.

  /ci run rgw                          run it; the result is only information
  /ci require TestKRBD* on 18.2.8      run it, and block the merge until it passes
  /ci retry rgw                        run it again on the newest commit
  /ci retry                            run every required one that has not passed
  /ci drop rgw                         stop requiring it
  /ci run TestCephFSStandbyFromAnotherImage on 19.2.8+20.2.6

The words are those of tests.py. "on" takes releases, pairs of releases or all;
without it the default release runs. A test of two releases runs only on a pair,
the older release first. all means every supported release and every pair of
them, and the items that have no test of the word pass at once. Every word on
every release is one item, such as "rgw on 20.2.6". It reports in the commit
status "ci run: rgw on 20.2.6" or, if it is required, "ci require: rgw on
20.2.6". Only the second one counts.

There is no ledger. What a pull request requires is read from its comments,
oldest first: require adds items and drop removes them. What passed is read from
the statuses of its newest commit, so a push invalidates every result, and of
several runs of one item only the last one started counts. A command
that was refused carries a "confused" reaction of the bot and does not count.
A drop needs the bot's "eyes" reaction and the original, unedited comment.
"""
import argparse
from contextlib import contextmanager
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

def command_lines(body):
    """Commands start at column one, outside backtick and tilde fences."""
    fence = ""
    for line in body.splitlines():
        if fence:
            end = re.fullmatch(r" {0,3}(`+|~+)[ \t]*", line)
            if end and end[1].startswith(fence):
                fence = ""
            continue
        marker = re.match(r" {0,3}(`{3,}(?=[^`]*$)|~{3,})", line)
        if marker:
            fence = marker[1]
        elif re.match(r"/ci(?:\s|$)", line):
            yield line


def parse(body):
    """[(verb, [item])] of a comment. Raises ValueError with the reason."""
    commands = []
    for line in command_lines(body):
        words = line.split()
        verb, rest = (words[1:2] or [""])[0], words[2:]
        if verb not in VERBS:
            raise ValueError("use one of: /ci " + ", /ci ".join(VERBS))
        releases = [tests.RELEASES[0]]
        if "on" in rest:
            split = rest.index("on")
            rest, named = rest[:split], rest[split + 1:]
            releases = [r for word in named for r in ((*tests.RELEASES, *tests.release_pairs()) if word == "all" else (word,))]
        if not releases or not rest and verb != "retry" or not rest and "on" in words:
            raise ValueError("write /ci %s <tests> [on <releases>]" % verb)
        commands.append((verb, ["%s on %s" % (word, release) for word in dict.fromkeys(rest)
                                for release in dict.fromkeys(releases)]))
    return commands


def answered(comment, content):
    """Anyone can react. Only the bot's own answer counts."""
    return comment["reactions"][content] > 0 and any(
        reaction["user"]["login"] == BOT
        for reaction in api("issues/comments/%d/reactions?content=%s" % (comment["id"], content)))


def edited_ids(comments):
    """Hiding a comment changes updated_at too. Check the text edits in batches."""
    edited = set()
    query = "query($ids: [ID!]!) { nodes(ids: $ids) { ... on IssueComment { lastEditedAt } } }"
    for start in range(0, len(comments), 100):
        batch = comments[start:start + 100]
        data = {"query": query, "variables": {"ids": [c["node_id"] for c in batch]}}
        reply = subprocess.run(["gh", "api", "graphql", "--input", "-"], input=json.dumps(data),
                               check=True, text=True, stdout=subprocess.PIPE)
        result = json.loads(reply.stdout)
        if result.get("errors"):
            raise RuntimeError("Could not read comment edits")
        nodes = result["data"]["nodes"]
        for comment, node in zip(batch, nodes, strict=True):
            if node["lastEditedAt"] is not None:
                edited.add(comment["id"])
    return edited


def requirements(comments):
    """Replay trusted commands in order. An edit can erase a requirement, so
    keep the gate closed even if no command remains in an accepted comment."""
    candidates = [c for c in comments if c["author_association"] in TRUSTED and c["user"]["type"] != "Bot"
                  and (any(command_lines(c["body"])) or answered(c, "eyes")) and not answered(c, "confused")]
    edited = edited_ids(candidates)
    required = {}
    for comment in candidates:
        if comment["id"] in edited:
            continue
        try:
            commands = parse(comment["body"])
        except ValueError:
            continue
        for verb, items in commands:
            if verb == "require":
                required.update(dict.fromkeys(items))
            elif verb == "drop" and answered(comment, "eyes"):
                for item in items:
                    required.pop(item, None)
    return list(required), bool(edited)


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


def required_by(number, before=None):
    comments = api("issues/%d/comments?per_page=100" % number)
    return requirements([c for c in comments if before is None or c["id"] < before])


def gate_for(sha, number):
    """A status belongs to a commit. Open pull requests with that head share it."""
    same = {pull["number"] for pull in api("pulls?state=open&per_page=100") if pull["head"]["sha"] == sha}
    required = {}
    for each in sorted(same | {number}):
        items, edited = required_by(each)
        if edited:
            return "error", "Delete the edited /ci comment and post a new command"
        required.update(dict.fromkeys(items))
    return verdict(list(required), item_states(sha))


@contextmanager
def withdraw_on_error(sha):
    """Do not leave a previous success in place when this evaluation fails."""
    try:
        yield
    except Exception:
        if sha:
            set_status(sha, GATE, "error", "Could not evaluate requested CI. Re-run the failed job")
        raise


def publish_gate(number, sha=None):
    """Set the gate, then look again: another command may have changed it meanwhile."""
    published = None
    while True:
        with withdraw_on_error(sha):
            sha = api("pulls/%d" % number)["head"]["sha"]
        with withdraw_on_error(sha):
            current = (sha, *gate_for(sha, number))
            if current == published:
                return
            set_status(sha, GATE, *current[1:], url=pull_url(number))
            print("%s: %s" % current[1:], flush=True)
            published = current


def pull_url(number):
    return "%s/%s/pull/%d" % (os.environ.get("GITHUB_SERVER_URL", ""), os.environ.get("GITHUB_REPOSITORY", ""), number)


# --- The jobs of ci-command.yml --------------------------------------------

def plan(commands, required, states):
    """Validate in comment order, before publishing any part of the request."""
    wanted, asked = {}, set()
    for verb, items in commands:
        if verb in ("drop", "retry"):
            unknown = [item for item in items if item not in required]
            if unknown:
                raise ValueError("not required, so there is nothing to %s: %s" % (verb, ", ".join(unknown)))
            if verb == "drop":
                required = [item for item in required if item not in items]
                continue
            items = items or [item for item in required if states.get(item) != "success"]
        if verb == "require":
            required = list(dict.fromkeys(required + items))
        if verb != "retry":
            asked.update(items)
        for item in items:
            if verb != "run" or item not in wanted:
                wanted[item] = (RUN if verb == "run" else REQUIRE) + item
    groups, published, fixed, nowhere = [], None, {}, {}
    found = tests.find_tests() if wanted else {}
    for item in wanted:
        word, release = item.split(" on ")
        tests.check_pair(release)
        for each in release.split("+"):
            if each not in tests.RELEASES:
                published = published or tests.published_releases()
                if each not in published:
                    raise ValueError("no image is published for Ceph " + each)
        chosen = tests.select([word], found)
        fixed[item] = {name for name in chosen if name in tests.FIXED}
        own = [name for name in chosen if name not in tests.FIXED and tests.belongs(name, release, "pruned")]
        if not own and not fixed[item]:
            nowhere[item] = (word, chosen)
        homes = {tests.FIXED[name][0] for name in fixed[item]}
        if not own and homes and homes != {release}:
            raise ValueError("%s always runs Ceph %s, so write `on %s`" % (
                ", ".join(sorted(fixed[item])), *[" ".join(sorted(homes))] * 2))
        groups.append((item, tests.split(own, found, release)))
    # "on all" names the releases and the pairs before anyone knows which of them a
    # word has tests for. Elsewhere an item without a test is a mistake.
    for item, (word, chosen) in nowhere.items():
        if item in asked and not any(other.split(" on ")[0] == word and other not in nowhere for other in wanted):
            raise ValueError("%s has no test for %s, write `on` with one of: %s" % (word, item.split(" on ")[1], tests.where(chosen)))
    # Tests with a fixed image run once for the whole comment, in a group of their
    # own. Every item that selected one waits for it.
    jobs = tests.matrix(groups + tests.plan(sorted(set().union(*fixed.values())), found, []))
    statuses = {}
    for item, status in wanted.items():
        statuses[status] = [job["title"] for job in jobs if job["title"].split(" / ", 1)[0] == item
                            or fixed[item] & set(job["tests"].split())]
    return statuses, jobs


def accept(event, head_directory):
    """Validate a comment and plan its runs. Refuses all of it or none."""
    comment, number = event["comment"], event["issue"]["number"]
    pull = api("pulls/%d" % number)
    head = pull["head"]["sha"]
    with withdraw_on_error(head):
        sha = checked_out(head_directory)
        tests.ROOT = head_directory
        if not any(command_lines(comment["body"])):
            return
        required, _ = required_by(number, before=comment["id"])
        try:
            commands = parse(comment["body"])
            if comment["author_association"] not in TRUSTED:
                raise ValueError("only collaborators can start CI")
            if (pull["head"]["repo"] or {}).get("full_name") != os.environ["GITHUB_REPOSITORY"]:
                raise ValueError("this pull request comes from a fork, whose code gets no /ci run")
            states = item_states(sha) if ("retry", []) in commands else {}
            statuses, jobs = plan(commands, required, states)
        except json.JSONDecodeError:
            raise
        except ValueError as error:
            api("issues/comments/%d/reactions" % comment["id"], "POST", content="confused")
            api("issues/%d/comments" % number, "POST", body="`/ci` refused: %s." % error)
            print("refused:", error)
        else:
            api("issues/comments/%d/reactions" % comment["id"], "POST", content="eyes")
            for status in [status for status, titles in statuses.items() if not titles]:
                set_status(sha, status, "success", "No test of this selection runs there")
                del statuses[status]
            for status in statuses:
                set_status(sha, status, "pending", "Running")
            tests.write_output("sha", sha)
            tests.write_output("statuses", json.dumps(statuses))
            tests.write_output("jobs", json.dumps(jobs))
    publish_gate(number, head)


def checked_out(directory):
    """The commit whose tests are planned, and which the run therefore tests."""
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=directory, check=True, text=True,
                          stdout=subprocess.PIPE).stdout.strip()


def finish(number, sha, statuses):
    """Publish each item's result from the jobs of this run, then the gate."""
    with withdraw_on_error(sha):
        this, last = int(os.environ["GITHUB_RUN_ID"]), last_runs(sha)
        ended = {job["name"]: job["conclusion"] for job in all_jobs(this)}
        for status, titles in statuses.items():
            if last.get(status, (0, ""))[0] > this:
                print("a later run decides", status)
                continue
            # Jobs that never started may be absent from the API altogether.
            results = [ended.get(title) for title in titles]
            passed = bool(results) and all(result == "success" for result in results)
            failed = "failure" in results
            set_status(sha, status, "success" if passed else "failure" if failed else "error",
                       "%d of %d jobs passed" % (results.count("success"), len(results)))
    publish_gate(number, sha)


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
    child = commands.add_parser("edit", help="recompute the gate after a comment edit or deletion")
    child.add_argument("--pull", type=int, required=True)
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
    elif args.command == "edit":
        publish_gate(args.pull)
    elif args.command == "current":
        current = api("pulls/%d" % args.pull)["head"]["sha"] == args.sha
        tests.write_output("current", "true" if current else "false")
    elif args.command == "finish":
        with withdraw_on_error(args.sha):
            statuses = json.loads(args.statuses)
        finish(args.pull, args.sha, statuses)
    else:
        # The event names no pull request of a fork, so look them up by branch.
        for pull in api("pulls?state=open&per_page=100&head=" + quote(args.head, safe="")):
            publish_gate(pull["number"], pull["head"]["sha"])
            cancel_superseded(pull["number"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
