#!/usr/bin/env python3
"""Qualify a publication-branch push with the Release matrix of its promotion PR.

A promotion PR runs the full Release matrix on GitHub's test merge. When the
protected merge that follows has the same tree and the same parents, a second
matrix on the push would test the same content again. record writes the
candidate receipt of a validated promotion run; verify decides, for a push,
whether that receipt qualifies the pushed commit and writes the reuse receipt
either way. Anything missing, expired, cancelled or inconsistent selects the
full matrix: verify never fails a reuse open.

What makes the receipt trustworthy: the run's head commit, as the Actions API
reports it, must be the merged PR's head, which is the second parent of the
pushed merge. The workflow that wrote the receipt therefore came from that
reviewed head merged into the protected branch. The receipt names the
test-merge commit that the workflow checked out, and verify reads that
commit from the repository itself and compares its tree and parents with the
pushed merge. A run's reported head alone proves nothing about what it tested.

The receipt does not stand for the run's native work by itself. The jobs'
own artifacts expire weeks before the receipt does, so record keeps, beside
the receipt and for as long as it, the history row of every runtime job
(what it checked out, built and pulled, each phase's result, its cleanup
check and the hashes of its logs and reports) and the report of each retry.
verify reuses a run only when that evidence accounts for every runtime job
of the run: a missing, foreign, altered, failed or uncleaned entry selects
the full matrix, whether or not the receipt itself is still there.

A re-run attempt carries the jobs that it does not re-run over from the
attempt before, under new job IDs, while their history rows keep the IDs of
the jobs that executed. Both commands therefore account for the jobs that
the latest attempt stands for, following each carried-over job back to its
execution, and set aside the rows of earlier executions that a later
attempt replaced with a job of the same name. A job that the latest attempt
re-ran needs its own row, so a re-run that failed still refuses the run,
and the row of a job that a later attempt lost stays and refuses it too.
"""

import argparse
import concurrent.futures
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile

SCHEMA = "promotion-reuse/v1"
WORKFLOW = ".github/workflows/release-matrix.yml"
# The branch on which the promotion path is rehearsed end to end. It is no
# publication branch: nothing is tagged or published from it.
REHEARSAL = "rehearsal/promotion"
# Branches whose push may reuse a promotion run: the publication branch and
# its rehearsal. publication_branch also recognizes protected support lines.
BRANCHES = ("main", REHEARSAL)
CANDIDATE = "release-candidate-receipt"
# The coverage report that the Releases job uploads for the receipts.
COVERAGE = "release-coverage"
COVERAGE_FILE = COVERAGE + ".json"
REUSE = "promotion-reuse-receipt"
# The files of the two artifacts: a receipt and the evidence it accounts for.
RECEIPT_FILE = {CANDIDATE: CANDIDATE + ".json", REUSE: REUSE + ".json"}
EVIDENCE_FILE = "release-candidate-evidence.jsonl"
# A runtime job's artifact, and in it the history row and the retry report.
ROW_ARTIFACT = "tag-scenario-"
ROW_FILE = "history-row.json"
RETRY_FILE = "native-retry/report.json"
ROW_SCHEMA = "ceph-scenario-history/v1"
RETRY_SCHEMA = "ceph-tag-scenarios/v1/retry"
PLAN_JOB = "Plan"
REUSE_JOB = "Promotion reuse"
RETRY_STEP = "Retry the failed tests once"
SHA = re.compile(r"[a-f0-9]{40}\Z")
DIGEST = re.compile(r"[a-f0-9]{64}\Z")


def publication_branch(branch):
    return branch in BRANCHES or re.fullmatch(r"support/(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", branch) is not None


def attempt_jobs(api, run_id, attempt):
    """Read a large attempt without reusing partial pages after a server error.

    The jobs endpoint can return a repeatable 5xx for a particular page
    size. Restart pagination with smaller pages, at most three requests to
    gh. Authentication and other client errors are not size failures.
    """
    for size in (50, 30, 10):
        try:
            return api(f"actions/runs/{run_id}/attempts/{attempt}/jobs?per_page={size}", pages="jobs")
        except subprocess.CalledProcessError as error:
            if size == 10 or not re.search(r"HTTP 5[0-9]{2}\b", error.stderr or ""):
                raise
            print(f"::notice::Jobs API returned a server error at page size {size}; restarting with smaller pages")


def gate(branch):
    return "Release candidate validated (" + branch + ")"


def artifact_name(kind, attempt):
    """One receipt or coverage report per run attempt: a re-run writes its
    own."""
    return kind + "-" + str(attempt)


def run_coverage(api, download, run_id, attempt, head_sha, producer, digest):
    """The coverage report that this run's Releases job uploaded, as
    (report, problems); the report is None unless problems is empty.

    A re-run of failed jobs keeps a successful Releases job of an earlier
    attempt with its outputs, the matrix that the run executes among them,
    and its artifact, which is named after the attempt that ran it, not
    after the re-run. producer and digest are that job's outputs: the
    attempt that ran it and the digest of the coverage it computed. The
    report must be the only live artifact of that name among this run's
    artifacts, belong to this run and its head, prove its coverage and
    have that digest."""
    if not (isinstance(producer, int) and isinstance(attempt, int) and 1 <= producer <= attempt):
        return None, ["the Releases job names no attempt of this run as its own"]
    if not (isinstance(digest, str) and DIGEST.match(digest)):
        return None, ["the Releases job reported no coverage digest"]
    name = artifact_name(COVERAGE, producer)
    found = [artifact for artifact in api("actions/runs/{}/artifacts?name={}&per_page=100".format(run_id, name),
                                          pages="artifacts")
             if artifact.get("name") == name and not artifact.get("expired")]
    if len(found) != 1:
        return None, ["run {} has {} live {} artifacts, not one".format(run_id, len(found), name)]
    origin = found[0].get("workflow_run") or {}
    if origin.get("id") != run_id:
        return None, [name + " is an artifact of another run"]
    if origin.get("head_sha") != head_sha:
        return None, [name + " is an artifact of another head"]
    files = download(found[0])
    if set(files) != {COVERAGE_FILE}:
        return None, [name + " does not hold exactly " + COVERAGE_FILE]
    report = json.loads(files[COVERAGE_FILE])
    if not isinstance(report, dict) or report.get("passed") is not True:
        return None, [name + " does not prove the required coverage"]
    if (report.get("coverage") or {}).get("digest") != digest:
        return None, [name + " does not hold the coverage that the Releases job computed"]
    return report, []


def retried(jobs):
    """The jobs whose first native run failed and whose retry ran, with the
    retry's conclusion: the first failures that the candidate keeps."""
    found = []
    for job in jobs:
        for step in job.get("steps") or ():
            if step.get("name") == RETRY_STEP and step.get("conclusion") in ("success", "failure"):
                found.append({"id": job["id"], "name": job["name"], "retry": step["conclusion"]})
    return sorted(found, key=lambda entry: entry["id"])


def row_digest(row):
    """A history row's own hash, as scenario_history.row_hash computes it."""
    content = {key: value for key, value in row.items() if key != "row_sha256"}
    return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def collect_evidence(directory):
    """The evidence entries of the downloaded job artifacts under directory:
    each job's history-row.json with the report of its retry, if it had one.
    Entries are ordered by job, so the same artifacts give the same bytes."""
    entries = []
    for path in sorted(Path(directory).rglob("history-row.json")):
        retry = path.parent / "native-retry" / "report.json"
        entries.append({"row": json.loads(path.read_text(encoding="utf-8")),
                        "retry": json.loads(retry.read_text(encoding="utf-8")) if retry.exists() else None})
    return ordered(entries)


def ordered(entries):
    return sorted(entries, key=lambda entry: str((entry["row"].get("execution_key") or {}).get("job_id")))


def archive_entry(content):
    """The evidence entry in one job artifact's archive, or None when the
    artifact holds no history row."""
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        names = set(archive.namelist())
        rows = sorted(name for name in names if name.rsplit("/", 1)[-1] == ROW_FILE)
        if len(rows) != 1:
            return None
        retry = rows[0][:-len(ROW_FILE)] + RETRY_FILE
        return {"row": json.loads(archive.read(rows[0])),
                "retry": json.loads(archive.read(retry)) if retry in names else None}


def fetch_evidence(api, fetch, run_id):
    """The evidence entries of a run, from every live job artifact of it.

    The artifacts are listed and fetched through the API, page by page: a
    Release matrix writes more artifacts than actions/download-artifact
    lists, and a record that misses jobs qualifies nothing. Each fetch is
    one request of the workflow token's hourly allowance."""
    artifacts = [artifact for artifact in api("actions/runs/{}/artifacts?per_page=100".format(run_id),
                                              pages="artifacts")
                 if artifact["name"].startswith(ROW_ARTIFACT) and not artifact.get("expired")]
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        entries = list(pool.map(lambda artifact: archive_entry(fetch(artifact)), artifacts))
    return ordered([entry for entry in entries if entry is not None])


def encode_evidence(entries):
    return "".join(json.dumps(entry, sort_keys=True, separators=(",", ":")) + "\n" for entry in entries).encode()


def evidence_summary(content):
    """What a receipt records of its evidence file: its size in entries and
    its hash."""
    return {"file": EVIDENCE_FILE, "entries": len(content.splitlines()), "sha256": hashlib.sha256(content).hexdigest()}


def runtime_jobs(jobs):
    """The jobs of a run that executed a batch: jobs of a called runtime
    workflow other than its Plan job."""
    return [job for job in jobs if " / " in job["name"] and job["name"].rpartition(" / ")[2] != PLAN_JOB]


def execution(job):
    """What a re-run attempt copies from the job of an earlier attempt that it
    carries over: everything that the runner reported about the execution.
    A carried-over job gets an ID of its own and the new attempt's number;
    the history row that the job wrote keeps the ID of the job that ran."""
    return (job.get("name"), job.get("conclusion"), job.get("started_at"), job.get("completed_at"),
            job.get("runner_id"), job.get("runner_name"),
            tuple((step.get("name"), step.get("conclusion"), step.get("started_at"), step.get("completed_at"))
                  for step in job.get("steps") or ()))


def carried(earlier, later):
    """The jobs of attempt later that it carried over from attempt earlier,
    as {later job ID: earlier job}. A job is carried over only when it
    started and exactly one unclaimed job of earlier has the same
    execution; anything else is a job that later executed itself."""
    index, claimed, found = {}, set(), {}
    for job in earlier:
        index.setdefault(execution(job), []).append(job)
    for job in later:
        sources = [source for source in index.get(execution(job), ()) if source["id"] not in claimed]
        if job.get("started_at") and len(sources) == 1:
            claimed.add(sources[0]["id"])
            found[job["id"]] = sources[0]
    return found


def executions(attempts):
    """The jobs that a run's latest attempt stands for, as (jobs, superseded).

    attempts holds the jobs of every attempt of the run, the first attempt
    first. jobs is the latest attempt with each carried-over job replaced by
    the earlier job that executed it, followed back through every attempt.
    superseded holds the IDs of the jobs that executed runtime jobs which a
    later attempt executed again: their rows record a replaced execution.
    An execution is replaced only by a job of the same name that the next
    attempt started and did not carry over, one replacement for each, so a
    job that an attempt neither carries over nor re-runs replaces nothing
    and its row stays to refuse the run."""
    origin = {job["id"]: job for job in attempts[0]} if attempts else {}
    superseded = set()
    for earlier, later in zip(attempts, attempts[1:]):
        link = carried(earlier, later)
        for job in later:
            origin[job["id"]] = origin[link[job["id"]]["id"]] if job["id"] in link else job
        claimed = {source["id"] for source in link.values()}
        replacements = {}
        for job in runtime_jobs(later):
            if job.get("started_at") and job["id"] not in link:
                replacements[job["name"]] = replacements.get(job["name"], 0) + 1
        for job in runtime_jobs(earlier):
            if job.get("started_at") and job["id"] not in claimed and replacements.get(job["name"]):
                replacements[job["name"]] -= 1
                superseded.add(origin[job["id"]]["id"])
    jobs = [origin[job["id"]] for job in attempts[-1]] if attempts else []
    return jobs, superseded - {job["id"] for job in jobs}


def evidence_problems(repository, run, jobs, receipt, tested, content, superseded=()):
    """Why the preserved evidence does not account for the promotion run's
    native work, as a list of reasons.

    jobs are the jobs that the run's latest attempt stands for, as
    executions returns them, and superseded the IDs of earlier jobs that the
    run executed again; an entry of this run for one of those is no evidence
    and is set aside. content is the evidence file's bytes, or None when the
    artifact has none. Every runtime job needs exactly one entry of its own
    whose row is unaltered, came from this run and the tested commit,
    recorded its images when it needed Ceph, passed its cleanup check and
    either passed, or failed only its native phase and passed its one retry."""
    recorded = receipt.get("evidence") or {}
    if content is None:
        return ["the promotion run preserved no evidence of its native jobs"]
    if evidence_summary(content) != recorded:
        return ["the preserved evidence is not the file that the candidate receipt records"]
    try:
        entries = [json.loads(line) for line in content.decode("utf-8").splitlines()]
    except (ValueError, UnicodeDecodeError):
        return ["the preserved evidence is not readable"]
    passed_retries = {entry["id"] for entry in receipt.get("retried") or () if entry.get("retry") == "success"}
    superseded_ids = {str(job) for job in superseded}
    by_job, problems = {}, []
    for entry in entries:
        row = entry.get("row") if isinstance(entry, dict) else None
        key = row.get("execution_key") if isinstance(row, dict) else None
        if not isinstance(key, dict) or row.get("schema") != ROW_SCHEMA or row.get("row_sha256") != row_digest(row):
            problems.append("an evidence entry is not an unaltered history row")
            continue
        if str(key.get("run_id")) == str(run.get("id")) and str(key.get("job_id")) in superseded_ids:
            continue
        by_job.setdefault(str(key.get("job_id")), []).append(entry)
    expected = {str(job["id"]): job["name"] for job in runtime_jobs(jobs)}
    if not expected:
        problems.append("the promotion run has no runtime job")
    for job, name in sorted(expected.items(), key=lambda item: item[1]):
        found = by_job.pop(job, [])
        if len(found) != 1:
            problems.append(name + (": no preserved evidence" if not found else ": more than one evidence entry"))
            continue
        problem = entry_problem(repository, run, tested, found[0], int(job) in passed_retries)
        if problem:
            problems.append(name + ": " + problem)
    if by_job:
        problems.append(str(sum(len(found) for found in by_job.values())) + " evidence entries belong to no runtime job of the run")
    return problems[:5] + (["and " + str(len(problems) - 5) + " more evidence problems"] if len(problems) > 5 else [])


def entry_problem(repository, run, tested, entry, retry_passed):
    """Why one job's evidence entry does not show a qualifying execution, or
    None."""
    row, retry = entry["row"], entry.get("retry")
    key, source, outcome = row["execution_key"], row.get("source") or {}, row.get("outcome") or {}
    if key.get("repository") != repository or str(key.get("run_id")) != str(run.get("id")):
        return "its evidence is of another run"
    if source.get("checkout_commit") != tested.get("sha") or source.get("checkout_tree") != tested.get("tree", {}).get("sha"):
        return "it did not check out the tested commit"
    if (row.get("evidence") or {}).get("problems") or (row.get("comparability") or {}).get("status") != "complete":
        return "its records are incomplete"
    phases = {phase.get("phase"): phase.get("status") for phase in row.get("phases") or ()}
    if phases.get("cleanup") != "passed":
        return "its cleanup check did not pass"
    if (row.get("profile") or {}).get("requires_ceph"):
        runtime = row.get("runtime") or {}
        roles = runtime.get("roles") or {}
        if runtime.get("status") != "recorded" or not roles or not all(
                isinstance(role, dict) and role.get("image_id") and role.get("reference") for role in roles.values()):
            return "it did not record the images it ran"
    if outcome.get("status") == "passed" and retry is None and not retry_passed:
        return None
    retried_once = (isinstance(retry, dict) and retry.get("schema") == RETRY_SCHEMA and retry.get("passed") is True
                    and retry.get("attempt_classification") == "passed" and not retry.get("refused"))
    if (outcome.get("status") == "failed" and outcome.get("failed_phases") == ["native"]
            and not (outcome.get("cancelled_phases") or outcome.get("missing_phases") or outcome.get("skipped_phases"))
            and retried_once and retry_passed):
        return None
    return "it neither passed nor passed its one retry after a native failure"


def observed(content):
    """What the jobs of the evidence ran: each image reference with the
    image IDs and digests it resolved to, and each Go toolchain."""
    references, toolchains = {}, set()
    for line in content.decode("utf-8").splitlines():
        row = json.loads(line)["row"]
        version = ((row.get("build") or {}).get("build_key") or {}).get("go_version")
        if version:
            toolchains.add(version)
        for role in ((row.get("runtime") or {}).get("roles") or {}).values():
            seen = references.setdefault(role["reference"], {"image_ids": set(), "repo_digests": set()})
            seen["image_ids"].add(role["image_id"])
            seen["repo_digests"].update(role.get("repo_digests") or ())
    return {"images": {reference: {field: sorted(values) for field, values in seen.items()}
                       for reference, seen in sorted(references.items())},
            "go_versions": sorted(toolchains)}


def candidate_receipt(repository, pull_request, base, head_sha, run_id, run_attempt, tested, coverage, images, jobs,
                      evidence):
    """The receipt of a promotion run whose complete matrix passed.

    tested is the commit that the workflow checked out: its sha, tree and
    parents as git reports them in that checkout. evidence is the summary of
    the evidence file kept beside the receipt."""
    return {"schema": SCHEMA, "kind": "candidate", "repository": repository, "workflow": WORKFLOW,
            "pull_request": pull_request, "base": base, "head_sha": head_sha,
            "run_id": run_id, "run_attempt": run_attempt, "tested": tested,
            "coverage": coverage, "images": images, "retried": retried(jobs), "evidence": evidence,
            "disposition": "validated"}


def unsuccessful(jobs):
    """Jobs of a promotion run that did not succeed. The reuse job is skipped
    on a pull request and is no part of the matrix."""
    return [job["name"] for job in jobs
            if job.get("conclusion") != "success"
            and not (job["name"] == REUSE_JOB and job.get("conclusion") == "skipped")]


def qualify(repository, branch, sha, merged, pull, run, jobs, receipt, tested, coverage=None, evidence=None,
            earlier=()):
    """Why the promotion run does not qualify the push of sha to branch, as a
    list of reasons; an empty list means that it does.

    merged and tested are the commit objects of the pushed merge and of the
    receipt's test merge as the repository returns them, pull the merged PR,
    run and jobs the promotion run's latest attempt, receipt its candidate
    receipt, coverage the coverage digest of the pushed tree (None when the
    caller cannot compute it and compares receipts instead), evidence
    the bytes of the evidence file kept beside the receipt, or None, and
    earlier the jobs of the run's earlier attempts, the first first, from
    which a re-run attempt carried jobs over."""
    reasons = []

    def check(condition, reason):
        if not condition:
            reasons.append(reason)
        return condition

    check(publication_branch(branch), branch + " does not reuse a promotion run")
    parents = [parent["sha"] for parent in merged.get("parents", ())]
    check(merged.get("sha") == sha, "the pushed commit was not read")
    check(len(parents) == 2, "the pushed commit is not a merge of two parents")
    check(pull.get("merged_at") and pull.get("merge_commit_sha") == sha, "no merged PR has this merge commit")
    check(pull.get("base", {}).get("ref") == branch
          and pull.get("base", {}).get("repo", {}).get("full_name") == repository,
          "the merged PR targeted another branch or repository")
    head = pull.get("head", {})
    check(head.get("repo") and head["repo"].get("full_name") == repository,
          "the merged PR's head is not a branch of this repository")
    check(len(parents) == 2 and parents[1] == head.get("sha"),
          "the pushed merge's second parent is not the merged PR's head")
    check(run.get("event") == "pull_request" and run.get("path") == WORKFLOW,
          "the run is not a pull request run of the Release matrix")
    check(run.get("head_sha") == head.get("sha") and run.get("head_branch") == head.get("ref")
          and run.get("head_repository", {}).get("full_name") == repository,
          "the run did not belong to the merged PR's head")
    check(run.get("status") == "completed" and run.get("conclusion") == "success",
          "the promotion run's latest attempt has not passed")
    gates = [job for job in jobs if job["name"] == gate(branch)]
    check(len(gates) == 1 and gates[0].get("conclusion") == "success"
          and gates[0].get("run_attempt") == run.get("run_attempt"),
          gate(branch) + " is missing or unsuccessful in the promotion run")
    failed = unsuccessful(jobs)
    check(not failed, "jobs of the promotion run did not succeed: " + ", ".join(sorted(failed)[:5]))
    if not check(isinstance(receipt, dict) and receipt.get("schema") == SCHEMA and receipt.get("kind") == "candidate",
                 "the promotion run has no usable candidate receipt"):
        return reasons
    check(receipt.get("disposition") == "validated", "the candidate receipt does not record a validated matrix")
    check(receipt.get("repository") == repository and receipt.get("workflow") == WORKFLOW,
          "the candidate receipt is of another repository or workflow")
    check(receipt.get("run_id") == run.get("id") and receipt.get("run_attempt") == run.get("run_attempt"),
          "the candidate receipt is of another run or attempt")
    check(receipt.get("pull_request") == pull.get("number") and receipt.get("base") == branch
          and receipt.get("head_sha") == head.get("sha"),
          "the candidate receipt is of another PR, target or head")
    recorded = receipt.get("tested") or {}
    check(isinstance(recorded.get("sha"), str) and SHA.match(recorded.get("sha", "")),
          "the candidate receipt names no tested commit")
    check(tested.get("sha") == recorded.get("sha"), "the tested commit was not read from the repository")
    tested_parents = [parent["sha"] for parent in tested.get("parents", ())]
    check(tested.get("tree", {}).get("sha") == recorded.get("tree") and tested_parents == recorded.get("parents"),
          "the candidate receipt disagrees with its tested commit")
    check(tested.get("tree", {}).get("sha") and tested.get("tree", {}).get("sha") == merged.get("tree", {}).get("sha"),
          "the tested merge and the pushed merge have different trees")
    check(tested_parents == parents, "the tested merge and the pushed merge have different parents")
    digest = receipt.get("coverage", {}).get("digest")
    check(digest and (coverage is None or digest == coverage),
          "the promotion run covered another matrix or image configuration")
    executed, superseded = executions([*earlier, jobs])
    reasons.extend(evidence_problems(repository, run, executed, receipt, tested, evidence, superseded))
    return reasons


def reuse_receipt(repository, branch, sha, merged, pull, run, receipt, reasons, evidence=None):
    """The record of a push's decision: the reuse of a promotion run, or the
    reasons that the full matrix runs."""
    result = {"schema": SCHEMA, "kind": "reuse", "repository": repository,
              "publication": {"branch": branch, "sha": sha, "tree": merged.get("tree", {}).get("sha")},
              "disposition": "full-matrix" if reasons else "reused", "reasons": reasons}
    if not reasons:
        result |= {"pull_request": pull["number"], "tested": receipt["tested"],
                   "source": {"run_id": run["id"], "run_attempt": run["run_attempt"], "url": run.get("html_url")},
                   "coverage": receipt["coverage"], "images": receipt["images"], "retried": receipt["retried"],
                   "evidence": receipt["evidence"], "observed": observed(evidence)}
    return result


def promotion_run(api, runs, head, branch):
    """The newest pull request run of the Release matrix for the PR head
    whose latest attempt passed and ran the target's gate, with the jobs of
    that attempt; or the newest run, when none did, to explain the refusal.

    A successful run alone does not prove qualification. Older workflows
    could skip every job on a title or body edit, including the gate."""
    candidates = sorted((run for run in runs if run.get("event") == "pull_request" and run.get("head_sha") == head),
                        key=lambda run: run["run_number"], reverse=True)
    for run in candidates:
        if run.get("status") == "completed" and run.get("conclusion") == "success":
            jobs = attempt_jobs(api, run["id"], run["run_attempt"])
            if any(job["name"] == gate(branch) and job.get("conclusion") == "success" for job in jobs):
                return run, jobs
    if not candidates:
        return {}, []
    return candidates[0], attempt_jobs(api, candidates[0]["id"], candidates[0]["run_attempt"])


def earlier_attempts(api, run_id, attempt):
    """The jobs of every attempt of a run before attempt, the first first:
    the jobs that a re-run attempt may have carried over."""
    return [attempt_jobs(api, run_id, earlier) for earlier in range(1, attempt)]


def decide(api, download, repository, branch, sha, coverage=None, report=None):
    """Gather the facts of a push and qualify it. api(path, pages=...) reads
    this repository's REST API and download(artifact) returns an artifact's
    files as {name: bytes}. Returns (reuse receipt, reasons, evidence
    bytes or None). A fact that cannot be read is a reason, never an
    eligibility."""
    merged, pull, run, jobs, earlier, receipt, tested, evidence = {}, {}, {}, [], [], None, {}, None
    try:
        merged = api("git/commits/" + sha)
        pulls = [candidate for candidate in api("commits/" + sha + "/pulls?per_page=100", pages=True)
                 if candidate.get("merge_commit_sha") == sha]
        if len(pulls) == 1:
            pull = pulls[0]
            head = pull.get("head", {}).get("sha", "")
            runs = api("actions/workflows/release-matrix.yml/runs?event=pull_request&head_sha=" + head
                       + "&per_page=100", pages="workflow_runs")
            run, jobs = promotion_run(api, runs, head, branch)
        if run:
            earlier = earlier_attempts(api, run["id"], run["run_attempt"])
            name = artifact_name(CANDIDATE, run["run_attempt"])
            artifacts = [artifact for artifact in api("actions/runs/{}/artifacts?per_page=100".format(run["id"]),
                                                      pages="artifacts")
                         if artifact["name"] == name and not artifact.get("expired")]
            if len(artifacts) == 1:
                files = download(artifacts[0])
                receipt = json.loads(files[RECEIPT_FILE[CANDIDATE]]) if RECEIPT_FILE[CANDIDATE] in files else None
                evidence = files.get(EVIDENCE_FILE)
                recorded = (receipt.get("tested") or {}).get("sha", "") if isinstance(receipt, dict) else ""
                if isinstance(recorded, str) and SHA.match(recorded):
                    tested = api("git/commits/" + recorded)
        reasons = qualify(repository, branch, sha, merged, pull, run, jobs, receipt, tested, coverage, evidence,
                          earlier)
        if not reasons and report is not None and any(
                receipt.get(key) != report[key] for key in ("coverage", "images")):
            reasons.append("the candidate receipt disagrees with the push coverage or image selection")
        result = reuse_receipt(repository, branch, sha, merged, pull, run, receipt, reasons, evidence)
    except (subprocess.SubprocessError, OSError, ValueError, KeyError, TypeError, AttributeError,
            zipfile.BadZipFile) as error:
        reasons = ["the promotion evidence could not be read: " + str(error).strip()[:300]]
        result = reuse_receipt(repository, branch, sha, merged, pull, run, receipt, reasons)
    return result, reasons, None if reasons else evidence


def fetch_archive(artifact):
    """An artifact's archive, through the authenticated CLI."""
    return subprocess.run(["gh", "api", artifact["archive_download_url"]], check=True, capture_output=True).stdout


def download_files(artifact):
    """The files of an artifact as {name: bytes}, through the authenticated
    CLI. A receipt artifact holds a receipt and at most its evidence file, a
    coverage artifact its report."""
    result = subprocess.run(["gh", "api", artifact["archive_download_url"]], check=True, capture_output=True)
    with zipfile.ZipFile(io.BytesIO(result.stdout)) as archive:
        names = archive.namelist()
        if not names or len(names) > 2:
            raise ValueError("artifact " + artifact["name"] + " holds no file or more than two")
        return {name: archive.read(name) for name in names}


def checked_out():
    """The commit of the working tree: its sha, tree and parents."""
    def git(*args):
        return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.split()

    sha, tree = git("rev-parse", "HEAD", "HEAD^{tree}")
    # The commit object, not the history: actions/checkout makes a shallow
    # clone, in which rev-list reports a commit at the boundary without
    # parents.
    commit = subprocess.run(["git", "cat-file", "commit", "HEAD"], check=True, capture_output=True,
                            text=True).stdout.split("\n\n", 1)[0]
    return {"sha": sha, "tree": tree,
            "parents": [line.split()[1] for line in commit.splitlines() if line.startswith("parent ")]}


def write_output(values):
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write("".join(key + "=" + value + "\n" for key, value in values.items()))


def main(argv=None):
    import git_flow

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("record", "verify"):
        command = commands.add_parser(name)
        command.add_argument("--coverage-attempt", required=True, type=int,
                             help="The run attempt whose Releases job ran: needs.releases.outputs.coverage_attempt")
        command.add_argument("--coverage-digest", required=True,
                             help="The coverage digest of that job: needs.releases.outputs.coverage_digest")
        command.add_argument("--output", required=True, type=Path,
                             help="Directory for the receipt and its evidence file")
    commands.choices["record"].add_argument("--rows", type=Path,
                                            help="Directory of the run's tag-scenario artifacts, already "
                                                 "downloaded; without it they are fetched from the run")
    args = parser.parse_args(argv)
    repository, run_id = os.environ["GITHUB_REPOSITORY"], int(os.environ["GITHUB_RUN_ID"])
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    args.output.mkdir(parents=True, exist_ok=True)

    def coverage(head_sha):
        try:
            return run_coverage(git_flow.api, download_files, run_id, attempt, head_sha, args.coverage_attempt,
                                args.coverage_digest)
        except (subprocess.SubprocessError, OSError, ValueError, KeyError, TypeError, AttributeError,
                zipfile.BadZipFile) as error:
            return None, ["the coverage could not be read: " + str(error).strip()[:300]]

    if args.command == "record":
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
        report, problems = coverage(event["head"]["sha"])
        for problem in problems:
            print("::error::No candidate record without the run's coverage: " + problem)
        if problems:
            return 1
        # A re-run attempt carries jobs over under new IDs; the receipt names
        # the jobs that executed, whose IDs the history rows carry.
        jobs, superseded = executions([*earlier_attempts(git_flow.api, run_id, attempt),
                                       attempt_jobs(git_flow.api, run_id, attempt)])
        content = encode_evidence(collect_evidence(args.rows) if args.rows
                                  else fetch_evidence(git_flow.api, fetch_archive, run_id))
        receipt = candidate_receipt(repository, event["number"], event["base"]["ref"], event["head"]["sha"],
                                    run_id, attempt, checked_out(), report["coverage"], report["images"], jobs,
                                    evidence_summary(content))
        (args.output / EVIDENCE_FILE).write_bytes(content)
        (args.output / RECEIPT_FILE[CANDIDATE]).write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
        print(json.dumps(receipt, indent=2, sort_keys=True))
        # The record is only usable if it accounts for the run; say so now
        # instead of at the publication push.
        tested = {"sha": receipt["tested"]["sha"], "tree": {"sha": receipt["tested"]["tree"]}}
        problems = evidence_problems(repository, {"id": run_id}, jobs, receipt, tested, content, superseded)
        if len(receipt["tested"]["parents"]) != 2:
            problems.insert(0, "the checked-out commit is not a merge of two parents")
        for problem in problems:
            print("::error::The candidate record will not qualify a reuse: " + problem)
        return 1 if problems else 0
    branch, sha = os.environ["GITHUB_REF_NAME"], os.environ["GITHUB_SHA"]
    report, problems = coverage(sha)
    if problems:
        # Without this push's own coverage there is nothing to compare.
        reasons, evidence = ["the coverage of this push is unusable: " + problem for problem in problems], None
        receipt = reuse_receipt(repository, branch, sha, {}, {}, {}, None, reasons)
    else:
        receipt, reasons, evidence = decide(git_flow.api, download_files, repository, branch, sha,
                                            report["coverage"]["digest"], report=report)
    (args.output / RECEIPT_FILE[REUSE]).write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    if evidence is not None:
        # The publication keeps its own copy of what qualified it.
        (args.output / EVIDENCE_FILE).write_bytes(evidence)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    for reason in reasons:
        print("::notice::Full Release matrix: " + reason)
    write_output({"reused": "false" if reasons else "true"})
    return 0


if __name__ == "__main__":
    sys.exit(main())
