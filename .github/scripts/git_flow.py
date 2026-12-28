#!/usr/bin/env python3
"""Keep the branch rules, and check what a release commit was tested with.

  plan                       show how the rules on GitHub differ from this file
  apply                      make them equal (repository administrators)
  verify                     fail if they differ
  plan  --line support/1.2   also open a maintenance line at its latest release
  apply --line support/1.2
  evidence --branch main --sha <merge commit>
                             prove that the pull request tested this very tree

docs/contributing/git-flow.md explains the branches.
"""
import argparse
import json
import re
import subprocess
import sys
from urllib.parse import quote

REPO = "JSYoo5B/ceph-testcontainers-go"
ACTIONS = 15368  # the GitHub Actions app, the only accepted source of a check
PREFIX = "Git Flow / "

CODE = ("Unit tests", "Race detector", "Lint", "CI scripts",
        "Vulnerabilities (oldest Go)", "Vulnerabilities (latest Go)")
INTEGRATION = "Integration tests"
REQUESTED = "Required requested CI"
# What a release commit needs: the jobs of each workflow, and the job that
# notes the tree it tested.
RELEASE_CHECKS = {"code.yml": (CODE, "Changed files"), "tests.yml": ((INTEGRATION,), "Plan")}

SUPPORT = "refs/heads/support/**/*"
LINE = r"support/(0|[1-9]\d*)\.(0|[1-9]\d*)"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def api(path, method="GET", body=None, pages=None):
    """Call the API. pages is the key of the list in each page, or "" if the page is the list."""
    command = ["gh", "api", "--method", method, ("repos/%s/%s" % (REPO, path)).rstrip("/")]
    command += ["--paginate", "--slurp"] if pages is not None else []
    command += ["--input", "-"] if body is not None else []
    reply = subprocess.run(command, input=json.dumps(body) if body is not None else None, check=True, text=True,
                           stdout=subprocess.PIPE).stdout
    data = json.loads(reply) if reply.strip() else None
    return data if pages is None else [item for page in data for item in (page[pages] if pages else page)]


# --- The rules -------------------------------------------------------------

def ruleset(name, refs, rules, target="branch", exclude=()):
    return {"name": PREFIX + name, "target": target, "enforcement": "active", "bypass_actors": [],
            "conditions": {"ref_name": {"include": refs, "exclude": sorted(exclude)}}, "rules": rules}


def checks(names, strict=False):
    return {"type": "required_status_checks", "parameters": {
        "required_status_checks": [{"context": name, "integration_id": ACTIONS} for name in names],
        "strict_required_status_checks_policy": strict, "do_not_enforce_on_create": True}}


def desired(lines):
    """Every ruleset. lines are the opened maintenance branches."""
    pull_request = {"type": "pull_request", "parameters": {
        "required_approving_review_count": 0, "dismiss_stale_reviews_on_push": True,
        "require_last_push_approval": False, "require_code_owner_review": False,
        "required_review_thread_resolution": True, "allowed_merge_methods": ["merge"]}}
    return [
        ruleset("reviewed changes", ["refs/heads/main", "refs/heads/develop", SUPPORT],
                [{"type": "deletion"}, {"type": "non_fast_forward"}, pull_request,
                 checks([*CODE, INTEGRATION, REQUESTED])]),
        # A patch is tested on the tip it lands on.
        ruleset("support is up to date", [SUPPORT], [checks([INTEGRATION], strict=True)]),
        ruleset("immutable version tags", ["refs/tags/v*"], [{"type": "update"}, {"type": "deletion"}], target="tag"),
        ruleset("reserve line names", ["refs/heads/release/**/*", SUPPORT], [{"type": "creation"}],
                exclude=["refs/heads/" + line for line in lines]),
        ruleset("archived release refs", ["refs/heads/release/**/*"],
                [{"type": "update"}, {"type": "deletion"}, {"type": "non_fast_forward"}]),
    ]


def covers(actual, wanted):
    """Whether actual holds wanted, ignoring order and what GitHub adds."""
    if isinstance(wanted, dict):
        return isinstance(actual, dict) and all(key in actual and covers(actual[key], wanted[key]) for key in wanted)
    if isinstance(wanted, list):
        return isinstance(actual, list) and len(actual) == len(wanted) and all(
            any(covers(item, each) for item in actual) for each in wanted)
    return actual == wanted


def installed():
    return {row["name"]: api("rulesets/%d" % row["id"]) for row in api("rulesets?per_page=100", pages="")
            if row["name"].startswith(PREFIX)}


def opened_lines(rules):
    guard = rules.get(PREFIX + "reserve line names")
    return [ref.removeprefix("refs/heads/") for ref in guard["conditions"]["ref_name"]["exclude"]] if guard else []


def differences(rules, wanted):
    """[(method, path, body)] that makes the rules equal. Removals come last,
    so that a branch is never less protected on the way."""
    steps = []
    for rule in wanted:
        current = rules.get(rule["name"])
        if current is None:
            steps.append(("POST", "rulesets", rule))
        elif not covers(current, rule):
            steps.append(("PUT", "rulesets/%d" % current["id"], rule))
    names = {rule["name"] for rule in wanted}
    return steps + [("DELETE", "rulesets/%d" % rule["id"], {"name": name})
                    for name, rule in rules.items() if name not in names]


def latest_release(line):
    """(tag, commit) of the newest stable release of a line."""
    prefix = "v" + line.removeprefix("support/") + "."
    tags = [release["tag_name"] for release in api("releases?per_page=100", pages="")
            if not release["draft"] and not release["prerelease"]
            and re.fullmatch(re.escape(prefix) + r"\d+", release["tag_name"])]
    require(tags, "no stable release on " + line)
    tag = max(tags, key=lambda name: int(name.removeprefix(prefix)))
    return tag, api("commits/" + tag)["sha"]


def rules_command(mode, line):
    rules = installed()
    lines = opened_lines(rules)
    steps = differences(rules, desired(lines))
    if mode == "verify":
        require(not steps, "the rules differ: " + ", ".join("%s %s" % (step[0], step[2]["name"]) for step in steps))
        return
    if line:
        require(re.fullmatch(LINE, line), "a line is support/X.Y")
        tag, commit = latest_release(line)
        steps = differences(rules, desired({*lines, line}))
        if line not in lines:
            steps.append(("POST", "git/refs", {"ref": "refs/heads/" + line, "sha": commit, "name": line + " at " + tag}))
    for method, path, body in steps:
        print({"POST": "create", "PUT": "replace", "DELETE": "remove"}[method], body["name"])
        if mode == "plan":
            print(json.dumps(body, indent=1))
            continue
        if path == "git/refs":
            body = {"ref": body["ref"], "sha": body["sha"]}
        api(path, method, None if method == "DELETE" else body)
    print("%d change(s) %s" % (len(steps), "planned" if mode == "plan" else "applied"))
    if mode == "apply":
        rules_command("verify", None)


# --- The evidence ----------------------------------------------------------

def evidence(branch, sha):
    """The merge commit has the tree that its pull request tested.

    Nothing runs after a merge. The pull request ran every required job on the
    merge that GitHub prepared, and noted the tree. If main had moved in between,
    the merged tree would differ and this check would refuse it.
    """
    require(branch == "main" or re.fullmatch(LINE, branch), "releases come from main or support/X.Y")
    require(api("branches/" + quote(branch, safe=""))["commit"]["sha"] == sha, sha + " is not the tip of " + branch)
    commit = api("git/commits/" + sha)
    pulls = [pull for pull in api("commits/%s/pulls" % sha)
             if pull["merged_at"] and pull["merge_commit_sha"] == sha and pull["base"]["ref"] == branch]
    require(len(pulls) == 1, sha + " is not the merge of one pull request to " + branch)
    head = pulls[0]["head"]["sha"]
    require([parent["sha"] for parent in commit["parents"]][1:] == [head],
            "the merge does not bring in the head of #%d" % pulls[0]["number"])
    print("%s@%s merges #%d at %s" % (branch, sha, pulls[0]["number"], head))
    for workflow, (names, noting) in RELEASE_CHECKS.items():
        runs = [run for run in api("actions/workflows/%s/runs?event=pull_request&head_sha=%s&per_page=100"
                                   % (workflow, head), pages="workflow_runs") if run["head_sha"] == head]
        require(runs, "%s did not run on %s" % (workflow, head))
        run = max(runs, key=lambda item: item["run_number"])
        jobs = {job["name"]: job for job in api("actions/runs/%d/jobs?filter=latest&per_page=100" % run["id"], pages="jobs")}
        for name in names:
            result = jobs[name]["conclusion"] if name in jobs else "missing"
            require(result == "success", "%s: %s in %s" % (name, result, run["html_url"]))
        notes = api("check-runs/%d/annotations" % jobs[noting]["id"]) if noting in jobs else []
        tested = [note["message"] for note in notes if note["title"] == "Tested tree"]
        require(tested == [commit["tree"]["sha"]],
                "%s tested tree %s, the merge has %s" % (workflow, tested, commit["tree"]["sha"]))
        print("  %s passed on this tree: %s" % (workflow, run["html_url"]))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=("plan", "apply", "verify", "evidence"))
    parser.add_argument("--line", help="maintenance line to open, support/X.Y")
    parser.add_argument("--branch", help="branch of the release commit")
    parser.add_argument("--sha", help="full SHA of the release commit")
    args = parser.parse_args(argv)
    if args.mode == "evidence":
        require(args.branch and re.fullmatch("[0-9a-f]{40}", args.sha or ""), "evidence takes --branch and a full --sha")
        evidence(args.branch, args.sha)
    else:
        rules_command(args.mode, args.line)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
