#!/usr/bin/env python3
"""Parse, authorize and validate a pull request comment command.

A comment line

    /ci run <batch|profile>... [on <release>...]

runs the named runtime batches on the pull request's head commit through
tagged-runtime.yml. A historical patch, named by its exact version, runs
through the targeted mode of Periodic's scripts instead. The verbs require,
retry and drop take the same selection and also change the merge requirements
of the pull request, which required_ci.py keeps and evaluates: require adds
the selection and runs it, retry runs a required selection again and drop
removes it.

ci-command.yml calls three subcommands, each in its own job:

- authorize reads the issue_comment event and the pull request, and decides
  whether the comment is a command at all, and whether it is accepted: from
  an OWNER, MEMBER or COLLABORATOR, on an open pull request whose head is a
  branch of this repository, with a well-formed command. It runs on the
  default branch and executes no code of the pull request.
- select resolves every name against the planner vocabulary of the head
  commit (tag_scenarios.py vocabulary). One unknown name refuses the whole
  command, so a typo never runs a partial selection.
- report writes the reply and the commit status of the finished run. For a
  required selection the reply starts with the ledger line of its result.

Each command has its own commit status context, named after the comment that
started it, so a repeated command never shows an earlier command's result.
Repeated commands still share one concurrency key, so they queue instead of
cancelling each other.

Every subcommand writes single-line JSON values to GITHUB_OUTPUT, so a reply
never reaches a workflow expression as text.
"""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

AUTHORIZED = ("OWNER", "MEMBER", "COLLABORATOR")
# A command is a line that starts with "/ci" followed by a blank or the end
# of the line. Text before it on the same line, a quote ("> /ci") or a fenced
# code block makes the line an ordinary comment.
COMMAND_LINE = re.compile(r"/ci(?:[ \t]+(.*))?\Z")
FENCE = re.compile(r"[ ]{0,3}(```|~~~)")
# Batch names, profile names and IDs, releases and codenames; anything else
# is refused before it reaches a workflow.
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,127}\Z")
ALL_RELEASES = "all"
# The image sources of a historical patch (periodic_selection.SOURCES), and
# the jobs that GitHub allows in one matrix.
SOURCES = ("pruned", "upstream")
MAX_MATRIX = 256
# run only adds a run. The other verbs also change what required_ci.py
# requires of the pull request.
VERBS = ("run", "require", "retry", "drop")
REQUIREMENT_VERBS = VERBS[1:]
USAGE = "`/ci <" + "|".join(VERBS) + "> <batch|profile>... [on <release|codename|patch|all>...]`"
# A ledger line is the first line of a comment that the workflow's own token
# wrote. required_ci.py reads the requirements of a pull request from them.
LEDGER_LINE = re.compile(r"<!-- required-requested-ci (\{.*\}) -->")
LOGIN = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}(?:\[bot\])?\Z")
CONTEXT_PREFIX = "CI command"
MAX_CONTEXT = 100
STATES = {"success": "success", "failure": "failure", "cancelled": "error", "skipped": "error"}
# What a ledger result line may say of a run. Only success satisfies a
# requirement; a result that is none of the first four is recorded as unknown.
OUTCOMES = ("success", "failure", "cancelled", "skipped", "unknown")


class Refusal(Exception):
    """The comment is a command that is not run; the message is the reply."""


def selection_id(names, selectors):
    """The identity of a selection as it was typed: its names and release
    selectors, whatever their order. A later head may resolve the same
    names to other profiles, so the identity never holds resolved ones."""
    return hashlib.sha256(json.dumps([sorted(set(names)), sorted(set(selectors))]).encode()).hexdigest()[:12]


def selection_text(names, selectors):
    return " ".join(names) + (" on " + " ".join(selectors) if selectors else "")


def ledger_line(record):
    """The comment line that records one change of the requirements."""
    return "<!-- required-requested-ci " + json.dumps(record, sort_keys=True, separators=(",", ":")) + " -->"


def command_lines(body):
    """The argument text of every command line of a comment body."""
    commands, fence = [], None
    for line in (body or "").splitlines():
        line = line.rstrip()
        marker = FENCE.match(line)
        if marker:
            fence = None if fence == marker[1] else fence or marker[1]
            continue
        if fence:
            continue
        match = COMMAND_LINE.match(line)
        if match:
            commands.append(match[1] or "")
    return commands


def parse(arguments):
    """Names and release selectors of one command's argument text.

    Names and selectors are separated by blanks or commas. A name or
    selector given twice is kept once and reported."""
    tokens = [token for token in re.split(r"[\s,]+", arguments.strip()) if token]
    if not tokens or tokens[0] not in VERBS:
        raise Refusal("Unknown command. Usage: " + USAGE + ".")
    verb, tokens = tokens[0], tokens[1:]
    if tokens.count("on") > 1:
        raise Refusal("`on` may appear only once. Usage: " + USAGE + ".")
    names, selectors = (tokens[:tokens.index("on")], tokens[tokens.index("on") + 1:]) if "on" in tokens else (tokens, [])
    if not names:
        raise Refusal("The command names no batch or profile. Usage: " + USAGE + ".")
    if "on" in tokens and not selectors:
        raise Refusal("`on` needs a release, a codename or `all`. Usage: " + USAGE + ".")
    invalid = [token for token in names + selectors if not NAME.fullmatch(token)]
    if invalid:
        # Quoted without backticks, so a token cannot leave the code span.
        raise Refusal("Invalid name(s): " + ", ".join("`" + token[:40].replace("`", "'") + "`" for token in invalid)
                      + ". Names use letters, digits, `_`, `.`, `/` and `-`.")
    unique = lambda values: list(dict.fromkeys(values))
    duplicates = sorted({token for token in names + selectors if (names + selectors).count(token) > 1})
    return {"verb": verb, "names": unique(names), "selectors": unique(selectors), "duplicates": duplicates,
            "id": selection_id(names, selectors)}


def authorize(event, pull):
    """Decide what to do with an issue_comment event.

    Returns command (whether the comment is a command at all), accepted, and
    either the request or the refusal reply. Every verb has the same
    authorization. Comments that are not commands,
    edits, comments on issues and comments by bots are ignored silently."""
    ignored = {"command": False, "accepted": False}
    issue, comment = event.get("issue") or {}, event.get("comment") or {}
    if event.get("action") != "created" or not issue.get("pull_request"):
        return ignored
    if (comment.get("user") or {}).get("type") == "Bot":
        return ignored
    commands = command_lines(comment.get("body"))
    if not commands:
        return ignored
    decision = {"command": True, "accepted": False, "pull": issue.get("number"),
                "comment": comment.get("html_url", "")}
    try:
        association = comment.get("author_association", "")
        if association not in AUTHORIZED:
            raise Refusal("Only an owner, member or collaborator of this repository can run CI commands "
                          "(this comment's author association is " + (association or "unknown") + ").")
        if len(commands) > 1:
            raise Refusal("A comment may hold only one command; this one holds " + str(len(commands)) + ".")
        request = parse(commands[0])
        if not pull or pull.get("number") != issue.get("number"):
            raise Refusal("The pull request could not be read.")
        head_repo = ((pull.get("head") or {}).get("repo") or {}).get("full_name")
        base_repo = ((pull.get("base") or {}).get("repo") or {}).get("full_name")
        if not head_repo or head_repo != base_repo:
            raise Refusal("CI commands do not run pull requests from forks: the head repository is "
                          + (head_repo or "deleted") + ", not " + str(base_repo) + ".")
        if pull.get("state") != "open":
            raise Refusal("CI commands run only on open pull requests.")
        comment_id = comment.get("id")
        if type(comment_id) is not int or comment_id <= 0:
            raise Refusal("The comment could not be read.")
        sha = (pull.get("head") or {}).get("sha", "")
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            raise Refusal("The pull request's head commit could not be read.")
        login = (comment.get("user") or {}).get("login", "")
        if not isinstance(login, str) or not LOGIN.fullmatch(login):
            raise Refusal("The comment's author could not be read.")
    except Refusal as refusal:
        decision["reply"] = refusal.args[0]
        return decision
    decision.update(accepted=True, sha=sha, verb=request["verb"],
                    request={**request, "sha": sha, "pull": issue["number"], "comment_id": comment_id, "by": login})
    return decision


def select(request, vocabulary):
    """Resolve the request's names and selectors against the planner
    vocabulary of the head commit.

    A name is a batch, category/batch, a profile name or a profile ID. Code
    batches run in Code checks, not here. Any unresolved name refuses the
    whole command.

    A selector is a supported release, its codename, all (the supported
    releases) or the exact version of a historical patch that the head's
    planner catalogues. A patch without an image, or one that a selected
    profile cannot run on completely, refuses the whole command too."""
    profiles = vocabulary["profiles"]
    unknown, selected = [], {}
    for name in request["names"]:
        matches = [profile for profile in profiles
                   if name in (profile["id"], profile["profile"], profile["batch"],
                               profile["category"] + "/" + profile["batch"])]
        runnable = [profile for profile in matches if profile["category"] != "code"]
        if not runnable:
            unknown.append("`" + name + "`" + (" (a code batch; it runs in Code checks)" if matches else ""))
        for profile in runnable:
            selected[profile["id"]] = profile
    releases, codenames = [], {entry["codename"]: entry["release"] for entry in vocabulary["releases"]}
    supported = [entry["release"] for entry in vocabulary["releases"]]
    # A head that predates historical patches lists none.
    catalogued = {entry["release"]: entry for entry in vocabulary.get("historical", ())}
    patches, unusable = [], []
    for selector in request["selectors"]:
        if selector == ALL_RELEASES:
            releases += supported
        elif selector in supported:
            releases.append(selector)
        elif selector in codenames:
            releases.append(codenames[selector])
        elif selector in catalogued:
            patches.append(selector)
            if catalogued[selector]["source"] not in SOURCES:
                unusable.append("`" + selector + "` has no available image")
            unusable += ["`" + profile["profile"] + "` on " + selector + ": " + catalogued[selector]["refused"][identifier]
                         for identifier, profile in sorted(selected.items())
                         if identifier in catalogued[selector]["refused"]]
        else:
            unknown.append("`" + selector + "` (supported: " + ", ".join(
                release + " " + codename for codename, release in codenames.items()) + ", all; historical patches: "
                + (", ".join(catalogued) or "none at this commit") + ")")
    if unknown:
        return {"accepted": False, "reply": "Nothing runs. Unknown name(s) at " + request["sha"][:12] + ": "
                + ", ".join(unknown) + ". Names are batches, `category/batch`, profile names or profile IDs "
                "of `tag_scenarios.py vocabulary`."}
    if unusable:
        return {"accepted": False, "reply": "Nothing runs. Unavailable at " + request["sha"][:12] + ": "
                + "; ".join(unusable) + "."}
    if not request["selectors"]:
        releases = [vocabulary["default_release"]]
    releases = sorted(set(releases), key=supported.index)
    patches = [release for release in catalogued if release in patches]
    ids = sorted(selected)
    if len(patches) * len(ids) > MAX_MATRIX:
        return {"accepted": False, "reply": "Nothing runs. " + str(len(patches)) + " historical patches of "
                + str(len(ids)) + " profiles are more than the " + str(MAX_MATRIX) + " jobs of one command."}
    digest = hashlib.sha256(json.dumps([ids, releases + patches]).encode()).hexdigest()[:12]
    context = status_context(request["comment_id"], request["names"], releases + patches, digest)
    return {"accepted": True, "profiles": ",".join(ids), "releases": releases,
            "historical": [{"release": release, "source": catalogued[release]["source"], "profile": identifier}
                           for release in patches for identifier in ids],
            "batches": sorted(profile["category"] + "/" + profile["batch"] for profile in selected.values()),
            "key": str(request["pull"]) + "-" + request["sha"] + "-" + digest, "context": context}


def status_context(comment, names, releases, digest):
    """The commit status context of one command.

    The comment ID comes first, so every command has its own context and
    truncation never removes it. A selection too long for GitHub's context
    limit is cut and ends with the selection digest instead."""
    context = CONTEXT_PREFIX + " " + str(comment) + ": " + " ".join(names) + " on " + " ".join(releases)
    if len(context) > MAX_CONTEXT:
        context = context[:MAX_CONTEXT - len(digest) - 4].rstrip() + "... " + digest
    return context


def combined_result(validate, runtime_result, historical_result):
    """The result of the runtime jobs that a validated command needs. Those of
    the supported releases and those of the historical patches are separate
    jobs, and one without a selection is skipped. Every job that has one must
    succeed; otherwise the worst of their results stands."""
    results = [result for key, result in (("releases", runtime_result), ("historical", historical_result))
               if json.loads(validate.get(key) or "[]")]
    if results and all(result == "success" for result in results):
        return "success"
    return next((result for result in ("failure", "cancelled", "skipped") if result in results),
                next((result for result in results if result != "success"), ""))


def report(command, validate, validate_result, runtime_result, run_url, register=None, register_result="",
           current="", historical_result=""):
    """The reply and the commit status of a finished command run.

    command, validate and register are the outputs of those jobs; a status is
    set only for a request that passed validation and ran. An empty reply
    posts nothing: Register has already answered.

    The reply to a run of a required selection starts with the ledger line of
    its result, which names the command and the commit that the run tested.
    current is "false" when Acknowledge found a newer head and started nothing."""
    run = " ([run](" + run_url + "))"
    if command.get("accepted") != "true":
        return {"reply": json.loads(command.get("reply") or '""') + run, "state": ""}
    request, sha = json.loads(command["request"]), command["sha"]
    verb = request.get("verb", "run")
    required = verb in REQUIREMENT_VERBS
    if verb != "drop":
        if validate_result != "success":
            return {"reply": "Nothing runs: the names could not be validated (" + (validate_result or "not run")
                    + ")." + (" The requirements of this pull request are unchanged." if required else "") + run,
                    "state": ""}
        if validate.get("accepted") != "true":
            return {"reply": json.loads(validate.get("reply") or '""') + run, "state": ""}
    if required and (register or {}).get("run") != "true":
        # Register answers what it decides. Without its answer the command
        # is not acknowledged, whatever it may have recorded.
        if register_result == "success":
            return {"reply": "", "state": ""}
        return {"reply": "`/ci " + verb + "` is not confirmed: the Register job ended as "
                + (register_result or "not run") + ". Nothing ran. Read the `Required requested CI` summary of "
                "this pull request before repeating the command." + run, "state": ""}
    batches, releases = json.loads(validate["batches"]), json.loads(validate["releases"])
    historical = json.loads(validate.get("historical") or "[]")
    runtime_result = combined_result(validate, runtime_result, historical_result)
    state = STATES.get(runtime_result, "error")
    outcome = {"success": "passed", "failure": "failed", "cancelled": "was cancelled"}.get(
        runtime_result, "ended as " + (runtime_result or "unknown"))
    superseded = current == "false"
    if superseded:
        outcome = "did not start"
    lines = ["CI command " + outcome + " on " + sha + run + ".", ""]
    if releases:
        lines.append("- Releases: " + ", ".join(releases))
    if historical:
        lines.append("- Historical patches: " + ", ".join(dict.fromkeys(
            cell["release"] + " (" + cell["source"] + " aggregate image)" for cell in historical)))
        lines.append("- Profiles: " + ", ".join("`" + name + "`" for name in validate["profiles"].split(",")))
    lines.append("- Batches (" + str(len(batches)) + "): " + ", ".join("`" + batch + "`" for batch in batches))
    if request.get("duplicates"):
        lines.append("- Given more than once, run once: " + ", ".join("`" + name + "`" for name in request["duplicates"]))
    if runtime_result == "cancelled":
        lines.append("- A cancelled run is not re-run automatically. A push cancels the runs of the earlier heads.")
    if superseded:
        lines.append("- The pull request already had a newer head. Comment again to test that one"
                     + (", with `/ci retry`." if required else "."))
    if required:
        lines.append("- Required selection `" + selection_text(request["names"], request["selectors"])
                     + "`: this result counts only for " + sha[:12] + " and only while this command is the "
                     "selection's latest accepted `require` or `retry`.")
        lines.insert(0, ledger_line({"v": 1, "op": "result", "pull": request["pull"], "id": request["id"],
                                     "comment": request["comment_id"], "sha": sha, "run": run_url,
                                     "outcome": runtime_result if runtime_result in OUTCOMES else "unknown"}))
    return {"reply": "\n".join(lines), "state": state,
            "description": ("CI command " + outcome + ": " + str(len(batches)) + " batch(es)")[:140]}


def write_outputs(path, values):
    with open(path, "a", encoding="utf-8") as output:
        for key, value in values.items():
            output.write(key + "=" + (value if isinstance(value, str) else json.dumps(value, separators=(",", ":")))
                         + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("authorize")
    command.add_argument("--event", required=True, type=Path)
    command.add_argument("--pull", required=True, type=Path)
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("select")
    command.add_argument("--request", required=True, help="The request output of authorize, as JSON")
    command.add_argument("--vocabulary", required=True, type=Path)
    command.add_argument("--github-output", type=Path)
    command = commands.add_parser("report")
    command.add_argument("--command-outputs", required=True, help="toJSON(needs.command.outputs)")
    command.add_argument("--validate-outputs", default="{}", help="toJSON(needs.validate.outputs)")
    command.add_argument("--validate-result", default="")
    command.add_argument("--register-outputs", default="{}", help="toJSON(needs.register.outputs)")
    command.add_argument("--register-result", default="")
    command.add_argument("--runtime-result", default="")
    command.add_argument("--historical-result", default="")
    command.add_argument("--current", default="", help="needs.acknowledge.outputs.current")
    command.add_argument("--run-url", required=True)
    command.add_argument("--body", required=True, type=Path)
    command.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)
    if args.command == "authorize":
        event = json.loads(args.event.read_text())
        pull = json.loads(args.pull.read_text()) if args.pull.exists() and args.pull.stat().st_size else None
        decision = authorize(event, pull)
        outputs = {"command": str(decision["command"]).lower(), "accepted": str(decision["accepted"]).lower(),
                   "reply": json.dumps(decision.get("reply", "")), "sha": decision.get("sha", ""),
                   "verb": decision.get("verb", ""),
                   "request": decision.get("request", {})}
    elif args.command == "select":
        if args.vocabulary.exists():
            decision = select(json.loads(args.request), json.loads(args.vocabulary.read_text()))
        else:
            decision = {"accepted": False, "reply": "Nothing runs: the planner of the head commit could not list "
                        "its batches. Update the pull request from its target branch if it predates CI commands."}
        outputs = {"accepted": str(decision["accepted"]).lower(), "reply": json.dumps(decision.get("reply", "")),
                   **{key: decision.get(key, "" if key in ("profiles", "key", "context") else [])
                      for key in ("profiles", "releases", "historical", "batches", "key", "context")}}
    else:
        decision = report(json.loads(args.command_outputs), json.loads(args.validate_outputs),
                          args.validate_result, args.runtime_result, args.run_url,
                          json.loads(args.register_outputs or "{}"), args.register_result, args.current,
                          args.historical_result)
        args.body.write_text(decision["reply"] + "\n")
        outputs = {"state": decision["state"], "description": decision.get("description", ""),
                   "post": str(bool(decision["reply"])).lower()}
    print(json.dumps(decision, indent=2, sort_keys=True))
    if args.github_output is not None:
        write_outputs(args.github_output, outputs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
