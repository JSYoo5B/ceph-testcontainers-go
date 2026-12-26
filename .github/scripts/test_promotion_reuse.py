"""Exercise the promotion reuse decision against in-memory GitHub facts."""
from contextlib import redirect_stdout
from copy import deepcopy
import io
from io import StringIO
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import git_flow as flow
import promotion_reuse as reuse
import scenario_history

REPO = flow.REPO
BASE, HEAD, TEST, MERGE, TREE = "a" * 40, "b" * 40, "c" * 40, "d" * 40, "e" * 40
DIGEST = "f" * 64


class Facts:
    """A merged promotion PR whose test merge and protected merge agree."""

    def __init__(self):
        self.commits = {MERGE: self.commit(MERGE, TREE, [BASE, HEAD]), TEST: self.commit(TEST, TREE, [BASE, HEAD])}
        self.pulls = [{"number": 7, "merged_at": "2026-11-20T12:35:52Z", "merge_commit_sha": MERGE,
                       "base": {"ref": "main", "repo": {"full_name": REPO}},
                       "head": {"ref": "develop", "sha": HEAD, "repo": {"full_name": REPO}}}]
        self.runs = [self.run(40, 9, 2)]
        self.jobs = {40: [self.job(1, "Releases"), self.job(2, "Promotion reuse", "skipped"),
                          self.job(3, "Tentacle short / Plan"),
                          self.job(4, "Tentacle short / rbd_fixtures_locks", retry="success"),
                          self.job(5, "Environment / docker"), self.job(6, reuse.gate("main"))]}
        # The runtime jobs: 4 passed its retry after a native failure.
        self.entries = [self.entry(4, retried=True), self.entry(5, ceph=False)]
        self.evidence = {40: reuse.encode_evidence(self.entries)}
        self.receipts = {40: reuse.candidate_receipt(
            REPO, 7, "main", HEAD, 40, 2, {"sha": TEST, "tree": TREE, "parents": [BASE, HEAD]},
            {"cells": 3, "callers": 2, "digest": DIGEST}, {"20.2.4": {"official": "image"}}, self.jobs[40],
            reuse.evidence_summary(self.evidence[40]))}
        # The jobs of a run's attempts before its latest one, by (run, attempt).
        self.earlier = {}
        self.artifacts = {40: [{"id": 400, "name": reuse.artifact_name(reuse.CANDIDATE, 2), "expired": False},
                               # The jobs' own artifacts are gone long before the receipt.
                               {"id": 401, "name": "tag-scenario-short-rbd_fixtures_locks-1-20.2.4", "expired": True},
                               {"id": 402, "name": "scenario-images-short-rbd_fixtures_locks-1-20.2.4", "expired": True}]}

    @staticmethod
    def entry(job, retried=False, ceph=True, **changes):
        """One job's evidence: its history row and, if it was retried, the
        retry's report. changes replace top-level fields of the row."""
        phases = ["modules", "compile", "storage", "docker", "images", "test_images", "storage_ready", "native",
                  "cleanup"]
        row = {"schema": reuse.ROW_SCHEMA,
               "execution_key": {"repository": REPO, "run_id": "40", "run_attempt": "2", "job_id": str(job),
                                 "profile_id": "short-rbd_fixtures_locks-1", "network": "host"},
               "source": {"checkout_commit": TEST, "checkout_tree": TREE},
               "profile": {"requires_ceph": ceph},
               "build": {"build_key": {"go_version": "go1.26.11"}},
               "evidence": {"files": {"scenario/native/native.log": "1" * 64}, "problems": {}},
               "comparability": {"status": "complete", "reasons": []},
               "phases": [{"phase": phase, "status": "failed" if retried and phase == "native" else "passed"}
                          for phase in phases],
               "outcome": {"status": "failed" if retried else "passed", "failed_phases": ["native"] if retried else [],
                           "cancelled_phases": [], "missing_phases": [], "skipped_phases": []},
               "runtime": ({"status": "recorded", "roles": {"essential": {
                   "reference": "registry/images:official-20.2.4-essential", "image_id": "sha256:" + "2" * 64,
                   "repo_digests": ["registry/images@sha256:" + "3" * 64]}}} if ceph else {"status": "not_applicable"})}
        row.update(changes)
        row["row_sha256"] = reuse.row_digest(row)
        retry = {"schema": reuse.RETRY_SCHEMA, "passed": True, "attempt_classification": "passed", "refused": None,
                 "retried_tests": ["TestRBDLocks"]} if retried else None
        return {"row": row, "retry": retry}

    def keep(self, entries):
        """Replace the preserved evidence and let the receipt record it."""
        self.entries = entries
        self.evidence[40] = reuse.encode_evidence(entries)
        self.receipts[40]["evidence"] = reuse.evidence_summary(self.evidence[40])

    @staticmethod
    def commit(sha, tree, parents):
        return {"sha": sha, "tree": {"sha": tree}, "parents": [{"sha": parent} for parent in parents]}

    @staticmethod
    def run(number, run_number, attempt, **fields):
        return dict({"id": number, "run_number": run_number, "run_attempt": attempt, "event": "pull_request",
                     "path": reuse.WORKFLOW, "head_sha": HEAD, "head_branch": "develop",
                     "head_repository": {"full_name": REPO}, "status": "completed", "conclusion": "success",
                     "html_url": "https://example.org/runs/" + str(number)}, **fields)

    @staticmethod
    def job(number, name, conclusion="success", retry=None):
        steps = [{"name": "Run the native tests", "conclusion": "success"},
                 {"name": reuse.RETRY_STEP, "conclusion": retry or "skipped"}]
        return {"id": number, "name": name, "status": "completed", "conclusion": conclusion, "run_attempt": 2,
                "steps": steps}

    def api(self, path, *, pages=False):
        path = path.split("?")[0]
        if path.startswith("git/commits/"):
            sha = path.rsplit("/", 1)[1]
            if sha not in self.commits:
                raise subprocess.CalledProcessError(1, "gh", stderr="gh: Not Found (HTTP 404)")
            return self.commits[sha]
        if path == "commits/" + MERGE + "/pulls":
            return self.pulls
        if path == "actions/workflows/release-matrix.yml/runs":
            return self.runs
        parts = path.split("/")
        if parts[:2] == ["actions", "runs"] and parts[-1] == "jobs":
            run, attempt = int(parts[2]), int(parts[4])
            latest = [candidate["run_attempt"] for candidate in self.runs if candidate["id"] == run]
            if attempt in latest or not latest:
                return self.jobs[run]
            return self.earlier.get((run, attempt), [])
        if parts[:2] == ["actions", "runs"] and parts[-1] == "artifacts":
            return self.artifacts.get(int(parts[2]), [])
        raise AssertionError("unexpected request " + path)

    def rerun(self, again=(), conclusion="success", row=None):
        """Make run 40 a run whose first attempt executed every job and passed,
        and whose second attempt re-ran the gate and the receipt, the jobs
        named in again (with conclusion) and nothing else. The other jobs
        are carried over: copies with new IDs and the attempt's number, and
        the same execution. The first attempt's rows stay; row(job) gives
        the evidence entry of a re-run job, or None for none."""
        first = deepcopy(self.jobs[40])
        for job in first:
            job.update(run_attempt=1, started_at="2026-12-18T16:%02d:00Z" % job["id"],
                       completed_at="2026-12-18T17:%02d:00Z" % job["id"], runner_id=900 + job["id"],
                       runner_name="GitHub Actions %d" % (900 + job["id"]))
        second = []
        for job in first:
            copy = dict(deepcopy(job), id=job["id"] + 10, run_attempt=2)
            if job["name"] in again or job["name"] == reuse.gate("main"):
                copy.update(started_at="2026-12-18T23:%02d:00Z" % job["id"],
                            completed_at="2026-12-18T23:%02d:30Z" % job["id"], runner_id=950 + job["id"],
                            runner_name="GitHub Actions %d" % (950 + job["id"]))
                if job["name"] in again:
                    # A re-run job reports its own steps: no retry ran.
                    copy.update(conclusion=conclusion, steps=[
                        {"name": "Run the native tests", "conclusion": conclusion},
                        {"name": reuse.RETRY_STEP, "conclusion": "skipped"}])
            second.append(copy)
        self.earlier[(40, 1)], self.jobs[40] = first, second
        entries = []
        for entry in self.entries:
            entry = deepcopy(entry)
            entry["row"]["execution_key"]["run_attempt"] = "1"
            entry["row"]["row_sha256"] = reuse.row_digest(entry["row"])
            entries.append(entry)
        for job in second:
            if job["name"] in again and row is not None and row(job) is not None:
                entries.append(row(job))
        executed, _ = reuse.executions([first, second])
        self.receipts[40] = reuse.candidate_receipt(
            REPO, 7, "main", HEAD, 40, 2, {"sha": TEST, "tree": TREE, "parents": [BASE, HEAD]},
            {"cells": 3, "callers": 2, "digest": DIGEST}, {"20.2.4": {"official": "image"}}, executed,
            reuse.evidence_summary(b""))
        self.keep(entries)
        return self

    def download(self, artifact):
        if artifact["id"] % 10:
            raise AssertionError("an expired job artifact was downloaded")
        run = artifact["id"] // 10
        files = {reuse.RECEIPT_FILE[reuse.CANDIDATE]: json.dumps(self.receipts[run]).encode()}
        if self.evidence.get(run) is not None:
            files[reuse.EVIDENCE_FILE] = self.evidence[run]
        return files

    def decide(self, coverage=DIGEST, branch="main"):
        return reuse.decide(self.api, self.download, REPO, branch, MERGE, coverage)[:2]


class QualifyTests(unittest.TestCase):
    def assert_refused(self, facts, pattern, **arguments):
        receipt, reasons = facts.decide(**arguments)
        self.assertTrue(any(pattern in reason for reason in reasons), reasons)
        self.assertEqual(receipt["disposition"], "full-matrix")
        self.assertEqual(receipt["reasons"], reasons)
        self.assertNotIn("source", receipt)

    @staticmethod
    def rehearsal():
        """The same promotion, made to the rehearsal branch."""
        facts = Facts()
        facts.pulls[0]["base"]["ref"] = reuse.REHEARSAL
        facts.jobs[40][-1] = facts.job(6, reuse.gate(reuse.REHEARSAL))
        facts.receipts[40] = reuse.candidate_receipt(
            REPO, 7, reuse.REHEARSAL, HEAD, 40, 2, {"sha": TEST, "tree": TREE, "parents": [BASE, HEAD]},
            {"cells": 3, "callers": 2, "digest": DIGEST}, {"20.2.4": {"official": "image"}}, facts.jobs[40],
            reuse.evidence_summary(facts.evidence[40]))
        return facts

    def test_the_rehearsal_branch_reuses_by_the_same_rules(self):
        self.assertEqual(reuse.BRANCHES, ("main", reuse.REHEARSAL))
        receipt, reasons = self.rehearsal().decide(branch=reuse.REHEARSAL)
        self.assertEqual(reasons, [])
        self.assertEqual(receipt["disposition"], "reused")
        self.assertEqual(receipt["publication"]["branch"], reuse.REHEARSAL)
        # A rehearsal never qualifies a publication, nor the reverse.
        self.assert_refused(self.rehearsal(), "another branch or repository")
        self.assert_refused(Facts(), "another branch or repository", branch=reuse.REHEARSAL)
        facts = self.rehearsal()
        facts.pulls[0]["base"]["ref"] = "main"
        self.assert_refused(facts, "another PR, target or head")
        facts = self.rehearsal()
        facts.jobs[40][-1] = facts.job(6, reuse.gate("main"))
        self.assert_refused(facts, "is missing or unsuccessful", branch=reuse.REHEARSAL)

    def test_support_reuse_is_bound_to_its_own_line_and_run(self):
        for branch in ("support/1.0", "support/1.2"):
            with self.subTest(branch=branch):
                facts = Facts()
                facts.pulls[0]["base"]["ref"] = branch
                facts.pulls[0]["head"]["ref"] = "fix/patch"
                facts.runs[0]["head_branch"] = "fix/patch"
                facts.jobs[40][-1]["name"] = reuse.gate(branch)
                facts.receipts[40]["base"] = branch
                receipt, reasons = facts.decide(branch=branch)
                self.assertEqual(reasons, [])
                self.assertEqual(receipt["publication"]["branch"], branch)
                self.assertEqual(receipt["source"], {"run_id": 40, "run_attempt": 2,
                                                    "url": "https://example.org/runs/40"})
                self.assertEqual(len(receipt["retried"]), 1)
                for other in ("main", "support/9.9"):
                    self.assert_refused(facts, "another branch or repository", branch=other)
                facts.jobs[40][-1]["conclusion"] = "cancelled"
                self.assert_refused(facts, "is missing or unsuccessful", branch=branch)

    def test_the_workflow_asks_for_a_reuse_on_exactly_the_reusing_branches(self):
        workflow = (Path(__file__).resolve().parents[2] / reuse.WORKFLOW).read_text()
        refs = ("github.ref == 'refs/heads/main' || startsWith(github.ref, 'refs/heads/support/') || "
                "github.ref == 'refs/heads/rehearsal/promotion'")
        bases = ("github.base_ref == 'main' || startsWith(github.base_ref, 'support/') || "
                 "github.base_ref == 'rehearsal/promotion'")
        self.assertIn("    if: github.event_name == 'push' && (" + refs + ")\n", workflow)
        self.assertIn("    if: ${{ !cancelled() && github.event_name == 'pull_request' && (" + bases + ") && ", workflow)
        for trigger in ("  push:\n    branches: [", "  pull_request:\n    branches: ["):
            listed = workflow.split(trigger, 1)[1].split("]", 1)[0].split(", ")
            for branch in reuse.BRANCHES:
                self.assertIn(branch, listed)

    def test_no_job_is_skipped_with_the_reuse_job(self):
        """Promotion reuse is skipped on every event but a reusing push. A
        job that depends on it, however far, and has no status function in
        its condition is skipped with it."""
        workflow = (Path(__file__).resolve().parents[2] / reuse.WORKFLOW).read_text()
        jobs = {}
        for block in re.split(r"(?m)^  (?=[a-z_-]+:\n)", workflow.split("\njobs:\n", 1)[1]):
            if not re.match(r"[a-z_-]+:\n", block):
                continue
            name, body = block.split(":\n", 1)
            header = body.split("    steps:", 1)[0].split("    strategy:", 1)[0].split("    with:", 1)[0]
            needs = re.search(r"(?m)^    needs:\s*(.*)$", header)
            condition = re.search(r"(?m)^    if:\s*(.*)$", header)
            jobs[name] = (re.findall(r"[a-z_-]+", needs[1]) if needs else [], condition[1] if condition else "")

        def depends(name, seen=()):
            return any(need == "reuse" or (need not in seen and depends(need, seen + (name,)))
                       for need in jobs[name][0])

        dependants = sorted(name for name in jobs if depends(name))
        self.assertEqual(dependants, ["environment", "receipt", "runtime", "validated"])
        for name in dependants:
            self.assertRegex(jobs[name][1], r"always\(\)|!cancelled\(\)", name)

    def test_push_refuses_a_different_selection_even_with_a_copied_digest(self):
        facts = Facts()
        report = deepcopy(facts.receipts[40])
        for field, value in (("images", {}), ("coverage", dict(report["coverage"], cells=1))):
            changed = dict(report, **{field: value})
            receipt, reasons, evidence = reuse.decide(facts.api, facts.download, REPO, "main", MERGE,
                                                      DIGEST, report=changed)
            self.assertIn("the candidate receipt disagrees with the push coverage or image selection", reasons)
            self.assertIsNone(evidence)

    def test_identical_tree_and_parents_reuse_the_promotion_run(self):
        receipt, reasons = Facts().decide()
        self.assertEqual(reasons, [])
        self.assertEqual(receipt["disposition"], "reused")
        self.assertEqual(receipt["publication"], {"branch": "main", "sha": MERGE, "tree": TREE})
        self.assertEqual(receipt["tested"], {"sha": TEST, "tree": TREE, "parents": [BASE, HEAD]})
        self.assertEqual(receipt["pull_request"], 7)
        self.assertEqual(receipt["source"], {"run_id": 40, "run_attempt": 2, "url": "https://example.org/runs/40"})
        self.assertEqual(receipt["coverage"]["digest"], DIGEST)
        # The first failure that its retry passed stays on record.
        self.assertEqual(receipt["retried"], [{"id": 4, "name": "Tentacle short / rbd_fixtures_locks",
                                               "retry": "success"}])
        facts = Facts()
        self.assertEqual(receipt["evidence"], {"file": reuse.EVIDENCE_FILE, "entries": 2,
                                               "sha256": reuse.evidence_summary(facts.evidence[40])["sha256"]})
        self.assertEqual(receipt["observed"], {"go_versions": ["go1.26.11"], "images": {
            "registry/images:official-20.2.4-essential": {"image_ids": ["sha256:" + "2" * 64],
                                                          "repo_digests": ["registry/images@sha256:" + "3" * 64]}}})
        # The publication gets the evidence that qualified it.
        self.assertEqual(reuse.decide(facts.api, facts.download, REPO, "main", MERGE, DIGEST)[2], facts.evidence[40])

    def test_expired_job_artifacts_do_not_matter_while_their_records_are_preserved(self):
        """The receipt artifact carries the job records, so the run's
        shorter-lived artifacts are neither needed nor read."""
        facts = Facts()
        self.assertTrue(all(artifact["expired"] for artifact in facts.artifacts[40][1:]))
        self.assertEqual(facts.decide()[1], [])

    def test_a_live_receipt_without_usable_job_records_runs_the_full_matrix(self):
        """The receipt alone never qualifies a run: its evidence must
        account for every runtime job."""
        facts = Facts()
        facts.evidence[40] = None
        self.assert_refused(facts, "preserved no evidence")
        facts = Facts()
        facts.keep([])
        self.assert_refused(facts, "no preserved evidence")
        facts = Facts()
        facts.keep(facts.entries[:1])
        self.assert_refused(facts, "Environment / docker: no preserved evidence")
        facts = Facts()
        facts.keep([*facts.entries, facts.entry(9)])
        self.assert_refused(facts, "belong to no runtime job")
        facts = Facts()
        facts.keep([*facts.entries, facts.entries[1]])
        self.assert_refused(facts, "more than one evidence entry")
        # The file is not the one that the receipt records.
        facts = Facts()
        facts.evidence[40] = reuse.encode_evidence(facts.entries[:1])
        self.assert_refused(facts, "not the file that the candidate receipt records")
        facts = Facts()
        del facts.receipts[40]["evidence"]
        self.assert_refused(facts, "not the file that the candidate receipt records")
        facts = Facts()
        facts.evidence[40] = b"not json\n"
        facts.receipts[40]["evidence"] = reuse.evidence_summary(facts.evidence[40])
        self.assert_refused(facts, "not readable")
        # A run without any batch has nothing to reuse.
        facts = Facts()
        facts.jobs[40] = [job for job in facts.jobs[40] if " / " not in job["name"] or job["name"].endswith("Plan")]
        facts.keep([])
        self.assert_refused(facts, "no runtime job")

    def test_job_records_that_do_not_show_a_qualifying_execution_are_refused(self):
        def changed(job, pattern, retried=False, ceph=True, retry=..., **changes):
            facts = Facts()
            entry = facts.entry(job, retried=retried, ceph=ceph, **changes)
            if retry is not ...:
                entry["retry"] = retry
            facts.keep([entry if existing["row"]["execution_key"]["job_id"] == str(job) else existing
                        for existing in facts.entries])
            with self.subTest(pattern=pattern, changes=sorted(changes)):
                self.assert_refused(facts, pattern)

        key = Facts.entry(5)["row"]["execution_key"]
        changed(5, "of another run", ceph=False, execution_key=dict(key, run_id="39"))
        changed(5, "of another run", ceph=False, execution_key=dict(key, repository="o/r"))
        changed(5, "did not check out the tested commit", ceph=False,
                source={"checkout_commit": HEAD, "checkout_tree": TREE})
        changed(5, "did not check out the tested commit", ceph=False,
                source={"checkout_commit": TEST, "checkout_tree": "1" * 40})
        changed(5, "records are incomplete", ceph=False, evidence={"files": {}, "problems": {"native.log": "missing"}})
        changed(5, "records are incomplete", ceph=False, comparability={"status": "incomplete", "reasons": ["x"]})
        passed = Facts.entry(5)["row"]["phases"]
        for status in ("failed", "missing", "skipped", "not_required"):
            changed(5, "cleanup check did not pass", ceph=False,
                    phases=[dict(phase, status=status) if phase["phase"] == "cleanup" else phase for phase in passed])
        changed(5, "cleanup check did not pass", ceph=False, phases=passed[:-1])
        # A Ceph batch must say what it ran.
        changed(4, "did not record the images", retried=True, runtime={"status": "missing"})
        changed(4, "did not record the images", retried=True, runtime={"status": "recorded", "roles": {}})
        changed(4, "did not record the images", retried=True,
                runtime={"status": "recorded", "roles": {"essential": {"reference": "r", "image_id": ""}}})
        # Outcomes.
        failed = {"status": "failed", "failed_phases": ["native"], "cancelled_phases": [], "missing_phases": [],
                  "skipped_phases": []}
        changed(5, "neither passed nor passed its one retry", ceph=False, outcome=failed)
        changed(5, "neither passed nor passed its one retry", ceph=False,
                outcome=dict(failed, status="cancelled", failed_phases=[], cancelled_phases=["native"]))
        changed(5, "neither passed nor passed its one retry", ceph=False, outcome=dict(failed, status="skipped"))
        # A failure outside the native phase is never retried.
        changed(4, "neither passed nor passed its one retry", retried=True,
                outcome=dict(failed, failed_phases=["images"]))
        changed(4, "neither passed nor passed its one retry", retried=True,
                outcome=dict(failed, failed_phases=["native", "cleanup"]))
        # The retry's own report decides, and it must be there.
        report = Facts.entry(4, retried=True)["retry"]
        changed(4, "neither passed nor passed its one retry", retried=True, retry=None)
        for field, value in (("passed", False), ("attempt_classification", "native-test-failure"),
                             ("refused", "panic"), ("schema", "other")):
            changed(4, "neither passed nor passed its one retry", retried=True, retry=dict(report, **{field: value}))
        # A retry report beside a row that passed, or without the job's retry
        # step in the run, is not a consistent record.
        changed(5, "neither passed nor passed its one retry", ceph=False, retry=report)
        changed(5, "neither passed nor passed its one retry", retried=True, ceph=False)

    def test_an_altered_job_record_is_refused(self):
        facts = Facts()
        entry = deepcopy(facts.entries[1])
        entry["row"]["outcome"]["status"] = "passed"
        entry["row"]["phases"][-1]["status"] = "failed"
        facts.keep([facts.entries[0], entry])
        self.assert_refused(facts, "not an unaltered history row")
        for change in ({"schema": "other/v1"}, {"execution_key": None}):
            with self.subTest(change=change):
                facts = Facts()
                facts.keep([facts.entries[0], {"row": dict(facts.entries[1]["row"], **change), "retry": None}])
                self.assert_refused(facts, "not an unaltered history row")
        facts = Facts()
        facts.keep([facts.entries[0], "not an entry"])
        self.assert_refused(facts, "not an unaltered history row")

    def test_many_evidence_problems_are_summarized(self):
        facts = Facts()
        facts.jobs[40] += [facts.job(10 + number, "Squid short / batch" + str(number)) for number in range(8)]
        problems = facts.decide()[1]
        self.assertEqual(len(problems), 6)
        self.assertEqual(problems[-1], "and 3 more evidence problems")

    def test_the_row_digest_is_the_history_tools(self):
        """An evidence row is checked with the hash that the history tool
        gave it."""
        row = Facts.entry(4, retried=True)["row"]
        self.assertEqual(reuse.row_digest(row), scenario_history.row_hash(row))
        self.assertEqual(scenario_history.SCHEMA, reuse.ROW_SCHEMA)

    def test_collect_evidence_pairs_each_row_with_its_retry_report(self):
        facts = Facts()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, entry in (("tag-scenario-b", facts.entries[1]), ("tag-scenario-a", facts.entries[0])):
                (root / name / "native-retry").mkdir(parents=True)
                (root / name / "history-row.json").write_text(json.dumps(entry["row"]))
                if entry["retry"]:
                    (root / name / "native-retry" / "report.json").write_text(json.dumps(entry["retry"]))
                (root / name / "native-retry" / "attempt").mkdir()
            (root / "tag-scenario-c").mkdir()
            collected = reuse.collect_evidence(root)
        self.assertEqual(collected, facts.entries)
        self.assertEqual(reuse.encode_evidence(collected), facts.evidence[40])
        self.assertEqual(reuse.runtime_jobs(facts.jobs[40]), [facts.jobs[40][3], facts.jobs[40][4]])

    @staticmethod
    def archive(entry, prefix=""):
        content = io.BytesIO()
        with zipfile.ZipFile(content, "w") as archive:
            archive.writestr(prefix + "scenario/native/native.log", "log")
            if entry is not None:
                archive.writestr(prefix + reuse.ROW_FILE, json.dumps(entry["row"]))
                if entry["retry"]:
                    archive.writestr(prefix + reuse.RETRY_FILE, json.dumps(entry["retry"]))
        return content.getvalue()

    def test_fetched_evidence_covers_every_job_artifact_of_the_run(self):
        """A release run has more artifacts than one listing page, and more
        than actions/download-artifact lists at all."""
        facts = Facts()
        entries = [facts.entry(job) for job in range(100, 1700)]
        listed = [{"id": 1, "name": "release-coverage-1"}, {"id": 2, "name": "scenario-images-x"},
                  {"id": 3, "name": reuse.ROW_ARTIFACT + "expired", "expired": True},
                  {"id": 4, "name": reuse.ROW_ARTIFACT + "without-a-row"}]
        listed += [{"id": 10 + index, "name": reuse.ROW_ARTIFACT + str(index)} for index in range(len(entries))]
        requests = []

        def api(path, *, pages=False):
            requests.append((path, pages))
            return listed

        def fetch(artifact):
            self.assertTrue(artifact["name"].startswith(reuse.ROW_ARTIFACT) and not artifact.get("expired"))
            return self.archive(None if artifact["id"] == 4 else entries[artifact["id"] - 10])

        fetched = reuse.fetch_evidence(api, fetch, 40)
        self.assertEqual(requests, [("actions/runs/40/artifacts?per_page=100", "artifacts")])
        self.assertEqual(len(fetched), 1600)
        self.assertEqual(fetched, reuse.ordered(entries))

    def test_an_archive_entry_reads_the_row_and_its_retry_report(self):
        facts = Facts()
        for prefix in ("", "artifacts/"):
            with self.subTest(prefix=prefix):
                self.assertEqual(reuse.archive_entry(self.archive(facts.entries[0], prefix)), facts.entries[0])
                self.assertEqual(reuse.archive_entry(self.archive(facts.entries[1], prefix)), facts.entries[1])
        self.assertIsNone(reuse.archive_entry(self.archive(None)))

    def test_the_checked_out_commit_keeps_its_parents_in_a_shallow_clone(self):
        """actions/checkout fetches one commit; its parents are in the commit
        object, not in the history."""
        def git(directory, *args):
            return subprocess.run(["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@example.org",
                                   "-c", "commit.gpgsign=false", *args], check=True, capture_output=True,
                                  text=True).stdout.strip()

        with tempfile.TemporaryDirectory() as temporary:
            origin, clone = Path(temporary) / "origin", Path(temporary) / "clone"
            origin.mkdir()
            git(origin, "init", "-q", "-b", "target")
            git(origin, "commit", "-q", "--allow-empty", "-m", "base")
            git(origin, "checkout", "-q", "-b", "candidate")
            git(origin, "commit", "-q", "--allow-empty", "-m", "candidate")
            git(origin, "checkout", "-q", "target")
            git(origin, "merge", "-q", "--no-ff", "-m", "merge", "candidate")
            parents = git(origin, "rev-list", "--parents", "-n", "1", "HEAD").split()[1:]
            self.assertEqual(len(parents), 2)
            subprocess.run(["git", "clone", "-q", "--depth", "1", origin.as_uri(), str(clone)], check=True,
                           capture_output=True)
            self.assertEqual(git(clone, "rev-list", "--parents", "-n", "1", "HEAD").split()[1:], [])
            previous = os.getcwd()
            os.chdir(clone)
            try:
                tested = reuse.checked_out()
            finally:
                os.chdir(previous)
        self.assertEqual(tested["parents"], parents)

    def test_a_changed_tree_or_merge_input_runs_the_full_matrix(self):
        facts = Facts()
        facts.commits[MERGE] = facts.commit(MERGE, "1" * 40, [BASE, HEAD])
        self.assert_refused(facts, "different trees")
        facts = Facts()
        facts.commits[MERGE] = facts.commit(MERGE, TREE, ["2" * 40, HEAD])
        self.assert_refused(facts, "different parents")
        # The branch moved before the merge: the test merge had another base.
        facts = Facts()
        facts.commits[TEST] = facts.commit(TEST, TREE, ["2" * 40, HEAD])
        facts.receipts[40]["tested"]["parents"] = ["2" * 40, HEAD]
        self.assert_refused(facts, "different parents")
        facts = Facts()
        facts.commits[MERGE] = facts.commit(MERGE, TREE, [BASE])
        self.assert_refused(facts, "not a merge of two parents")

    def test_a_stale_or_unrelated_pull_request_or_run_is_refused(self):
        facts = Facts()
        facts.pulls = []
        self.assert_refused(facts, "no merged PR")
        facts = Facts()
        facts.pulls[0]["merge_commit_sha"] = "1" * 40
        self.assert_refused(facts, "no merged PR")
        facts = Facts()
        facts.pulls.append(deepcopy(facts.pulls[0]))
        self.assert_refused(facts, "no merged PR")
        facts = Facts()
        facts.pulls[0]["head"]["repo"] = {"full_name": "fork/" + REPO.split("/")[1]}
        self.assert_refused(facts, "not a branch of this repository")
        facts = Facts()
        facts.pulls[0]["head"]["repo"] = None
        self.assert_refused(facts, "not a branch of this repository")
        # A run of an older head of the same PR.
        facts = Facts()
        facts.runs = [facts.run(40, 9, 2, head_sha="1" * 40)]
        self.assert_refused(facts, "not a pull request run")
        for fields, pattern in (({"event": "push"}, "not a pull request run"),
                                ({"path": ".github/workflows/other.yml"}, "not a pull request run"),
                                ({"head_branch": "feature"}, "did not belong"),
                                ({"head_repository": {"full_name": "fork/x"}}, "did not belong")):
            with self.subTest(fields=fields):
                facts = Facts()
                facts.runs = [facts.run(40, 9, 2, **fields)]
                self.assert_refused(facts, pattern)

    def test_an_incorrect_target_is_refused(self):
        facts = Facts()
        facts.pulls[0]["base"]["ref"] = "develop"
        self.assert_refused(facts, "another branch or repository")
        self.assert_refused(Facts(), "does not reuse a promotion run", branch="release/1.0")
        facts = Facts()
        facts.receipts[40]["base"] = "develop"
        self.assert_refused(facts, "another PR, target or head")

    def test_a_recorded_head_without_checkout_proof_is_refused(self):
        # The run reports the merged head, but nothing proves what it tested.
        facts = Facts()
        facts.artifacts[40] = facts.artifacts[40][1:]
        self.assert_refused(facts, "no usable candidate receipt")
        # A receipt that names the PR head itself instead of a test merge.
        facts = Facts()
        facts.commits[HEAD] = facts.commit(HEAD, "1" * 40, ["3" * 40])
        facts.receipts[40]["tested"] = {"sha": HEAD}
        self.assert_refused(facts, "disagrees with its tested commit")
        # A receipt that names a commit the repository does not have.
        facts = Facts()
        del facts.commits[TEST]
        self.assert_refused(facts, "could not be read")
        # A receipt whose claimed tree is not the tested commit's.
        facts = Facts()
        facts.commits[TEST] = facts.commit(TEST, "1" * 40, [BASE, HEAD])
        self.assert_refused(facts, "disagrees with its tested commit")
        facts = Facts()
        facts.receipts[40]["tested"]["sha"] = "not a sha"
        self.assert_refused(facts, "names no tested commit")

    def test_incomplete_cancelled_or_failed_runs_are_refused(self):
        for conclusion in ("failure", "cancelled", "timed_out", None):
            with self.subTest(conclusion=conclusion):
                facts = Facts()
                facts.runs = [facts.run(40, 9, 2, conclusion=conclusion,
                                        status="completed" if conclusion else "in_progress")]
                self.assert_refused(facts, "has not passed")
        for conclusion in ("failure", "cancelled", "skipped"):
            with self.subTest(job=conclusion):
                facts = Facts()
                facts.jobs[40][3]["conclusion"] = conclusion
                self.assert_refused(facts, "did not succeed")
        facts = Facts()
        facts.jobs[40] = facts.jobs[40][:-1]
        self.assert_refused(facts, "missing or unsuccessful")
        facts = Facts()
        facts.jobs[40][-1]["run_attempt"] = 1
        self.assert_refused(facts, "missing or unsuccessful")
        # A retry that failed fails its job; the receipt alone cannot hide it.
        facts = Facts()
        facts.jobs[40][3] = facts.job(4, "Tentacle short / rbd_fixtures_locks", "failure", retry="failure")
        self.assert_refused(facts, "did not succeed")

    def test_expired_inconsistent_or_foreign_records_are_refused(self):
        facts = Facts()
        facts.artifacts[40][0]["expired"] = True
        self.assert_refused(facts, "no usable candidate receipt")
        # The receipt of an earlier attempt of the same run.
        facts = Facts()
        facts.artifacts[40][0]["name"] = reuse.artifact_name(reuse.CANDIDATE, 1)
        self.assert_refused(facts, "no usable candidate receipt")
        for field, value, pattern in (("run_id", 41, "another run or attempt"),
                                      ("run_attempt", 1, "another run or attempt"),
                                      ("pull_request", 8, "another PR, target or head"),
                                      ("head_sha", "1" * 40, "another PR, target or head"),
                                      ("repository", "o/r", "another repository or workflow"),
                                      ("workflow", "x.yml", "another repository or workflow"),
                                      ("disposition", "failed", "does not record a validated matrix"),
                                      ("schema", "other/v1", "no usable candidate receipt"),
                                      ("kind", "reuse", "no usable candidate receipt")):
            with self.subTest(field=field):
                facts = Facts()
                facts.receipts[40][field] = value
                self.assert_refused(facts, pattern)
        self.assert_refused(Facts(), "another matrix or image configuration", coverage="0" * 64)
        facts = Facts()
        facts.receipts[40]["coverage"] = {}
        self.assert_refused(facts, "another matrix or image configuration", coverage=None)

    def test_the_newest_successful_run_is_the_evidence(self):
        facts = Facts()
        facts.runs = [facts.run(41, 10, 1, conclusion="cancelled"), facts.run(40, 9, 2), facts.run(39, 8, 1)]
        receipt, reasons = facts.decide()
        self.assertEqual(reasons, [])
        self.assertEqual(receipt["source"]["run_id"], 40)
        # Without a successful run the newest one explains the refusal.
        facts.runs = [facts.run(41, 10, 1, conclusion="cancelled"), facts.run(40, 9, 2, conclusion="failure")]
        facts.jobs[41], facts.artifacts[41] = [], []
        self.assert_refused(facts, "has not passed")

    def test_an_unreadable_fact_is_a_reason_not_an_eligibility(self):
        facts = Facts()

        def broken(path, *, pages=False):
            if path.startswith("actions/workflows/"):
                raise subprocess.CalledProcessError(1, "gh", stderr="gh: Server Error (HTTP 502)")
            return facts.api(path, pages=pages)

        receipt, reasons, evidence = reuse.decide(broken, facts.download, REPO, "main", MERGE, DIGEST)
        self.assertIsNone(evidence)
        self.assertEqual(receipt["disposition"], "full-matrix")
        self.assertEqual(len(reasons), 1)
        self.assertIn("could not be read", reasons[0])

    def test_retried_keeps_only_retries_that_ran(self):
        jobs = [Facts.job(1, "a"), Facts.job(3, "c", retry="failure"), Facts.job(2, "b", retry="success"),
                {"id": 4, "name": "d"}]
        self.assertEqual(reuse.retried(jobs), [{"id": 2, "name": "b", "retry": "success"},
                                               {"id": 3, "name": "c", "retry": "failure"}])


class RerunTests(unittest.TestCase):
    """A re-run attempt of a promotion run carries the jobs that it does not
    re-run over from the attempt before, under new job IDs."""

    NAME = "Tentacle short / rbd_fixtures_locks"
    FAILED = {"status": "failed", "failed_phases": ["native"], "cancelled_phases": [], "missing_phases": [],
              "skipped_phases": []}

    def assert_refused(self, facts, *patterns):
        receipt, reasons = facts.decide()
        self.assertEqual(receipt["disposition"], "full-matrix")
        for pattern in patterns:
            self.assertTrue(any(pattern in reason for reason in reasons), (pattern, reasons))

    def test_a_gate_rerun_keeps_the_qualification_of_the_carried_over_jobs(self):
        facts = Facts().rerun()
        # Every runtime job of the second attempt is a copy with an ID that
        # no history row carries.
        rows = {entry["row"]["execution_key"]["job_id"] for entry in facts.entries}
        self.assertFalse(rows & {str(job["id"]) for job in reuse.runtime_jobs(facts.jobs[40])})
        tested = {"sha": TEST, "tree": {"sha": TREE}}
        self.assertIn("Environment / docker: no preserved evidence", reuse.evidence_problems(
            REPO, facts.runs[0], facts.jobs[40], facts.receipts[40], tested, facts.evidence[40]))
        receipt, reasons = facts.decide()
        self.assertEqual(reasons, [])
        self.assertEqual(receipt["disposition"], "reused")
        self.assertEqual(receipt["source"]["run_attempt"], 2)
        self.assertEqual(receipt["retried"], [{"id": 4, "name": self.NAME, "retry": "success"}])

    def test_a_rerun_job_qualifies_by_its_own_passing_record_only(self):
        facts = Facts().rerun(again=[self.NAME], row=lambda job: Facts.entry(job["id"]))
        # The first attempt's row of the job is set aside, not counted.
        self.assertEqual(len(facts.entries), 3)
        self.assertEqual(facts.decide()[1], [])
        # Without a record of the re-run, the first attempt's row of the same
        # job does not stand in.
        self.assert_refused(Facts().rerun(again=[self.NAME]), self.NAME + ": no preserved evidence")

    def test_an_attempt_whose_rerun_job_failed_is_refused(self):
        facts = Facts().rerun(again=[self.NAME], conclusion="failure",
                              row=lambda job: Facts.entry(job["id"], outcome=self.FAILED))
        facts.runs[0]["conclusion"] = "failure"
        self.assert_refused(facts, "has not passed", "did not succeed: " + self.NAME,
                            self.NAME + ": it neither passed nor passed its one retry")
        # The record decides even where the run's conclusion would not.
        facts = Facts().rerun(again=[self.NAME], row=lambda job: Facts.entry(job["id"], outcome=self.FAILED))
        self.assert_refused(facts, self.NAME + ": it neither passed nor passed its one retry")

    def test_a_job_is_carried_over_only_from_one_matching_execution(self):
        def job(number, name, attempt, started="2026-12-18T16:00:00Z", runner=1):
            return {"id": number, "name": name, "run_attempt": attempt, "conclusion": "success",
                    "started_at": started, "completed_at": "2026-12-18T17:00:00Z", "runner_id": runner,
                    "runner_name": "GitHub Actions %d" % runner, "steps": [{"name": "Run", "conclusion": "success"}]}

        first = [job(1, "A / x", 1), job(2, "A / y", 1, runner=2), job(3, "A / z", 1, runner=3),
                 job(4, "A / x", 1, runner=4), job(5, "A / w", 1, runner=5), job(6, "A / w", 1, runner=5),
                 job(7, "A / never", 1, started=None)]
        # 2 is re-run in the second attempt; 5 and 6 are indistinguishable, so
        # 15 counts as its own execution, which no row can show, and 16 is a
        # re-run: together they replace both.
        second = [job(11, "A / x", 2), job(12, "A / y", 2, started="2026-12-18T20:00:00Z", runner=8),
                  job(13, "A / z", 2, runner=3), job(14, "A / x", 2, runner=4), job(15, "A / w", 2, runner=5),
                  job(16, "A / w", 2, started="2026-12-18T20:00:00Z", runner=9), job(17, "A / never", 2, started=None)]
        # The third attempt re-runs nothing but its own gate.
        third = [dict(entry, id=entry["id"] + 10, run_attempt=3) for entry in second]
        jobs, superseded = reuse.executions([first, second, third])
        self.assertEqual([entry["id"] for entry in jobs], [1, 12, 3, 4, 15, 16, 27])
        # A job that never started wrote no row and replaced nothing.
        self.assertEqual(superseded, {2, 5, 6})
        # A re-run of a carried-over job replaces the job that executed it.
        again = [dict(entry, started_at="2026-12-18T22:00:00Z") if entry["id"] == 23 else entry for entry in third]
        jobs, superseded = reuse.executions([first, second, again])
        self.assertEqual([entry["id"] for entry in jobs], [1, 12, 23, 4, 15, 16, 27])
        self.assertEqual(superseded, {2, 3, 5, 6})
        self.assertEqual(reuse.executions([second]), (second, set()))
        self.assertEqual(reuse.executions([]), ([], set()))

    def test_a_job_that_an_attempt_lost_replaces_nothing(self):
        """An execution is set aside only for a job of the same name that the
        next attempt ran instead, one for each: a job missing from the next
        attempt keeps its row, which then belongs to no job."""
        def job(number, name, started="2026-12-18T16:00:00Z", runner=1):
            return {"id": number, "name": name, "conclusion": "success", "started_at": started,
                    "completed_at": "2026-12-18T17:00:00Z", "runner_id": runner,
                    "runner_name": "GitHub Actions %d" % runner, "steps": []}

        first = [job(1, "A / x"), job(2, "A / w", runner=2), job(3, "A / w", runner=3)]
        later = "2026-12-18T20:00:00Z"
        # 1 disappears and nothing named A / x runs instead.
        self.assertEqual(reuse.executions([first, [job(12, "A / w", runner=2), job(13, "A / w", runner=3)]]),
                         ([first[1], first[2]], set()))
        # Both A / w are re-run, but only one comes back.
        jobs, superseded = reuse.executions([first, [job(11, "A / x"), job(12, "A / w", later, runner=8)]])
        self.assertEqual(([entry["id"] for entry in jobs], len(superseded)), ([1, 12], 1))
        self.assertLess(superseded, {2, 3})
        # A job of another name replaces nothing either.
        self.assertEqual(reuse.executions([first, [job(11, "A / x"), job(12, "A / w", runner=2),
                                                   job(14, "A / v", later, runner=8)]])[1], set())

    def test_a_job_that_the_latest_attempt_lost_refuses_the_run(self):
        """A latest attempt that lacks a job, as an incomplete job list would,
        leaves the row of the job's execution unexplained."""
        for again, row in (((), None), ([self.NAME], lambda job: Facts.entry(job["id"]))):
            with self.subTest(again=again):
                facts = Facts().rerun(again=again, row=row)
                facts.jobs[40] = [job for job in facts.jobs[40] if job["name"] != "Environment / docker"]
                self.assert_refused(facts, "1 evidence entries belong to no runtime job of the run")

    def test_a_run_of_an_edit_does_not_stand_for_the_promotion_run(self):
        """Older workflows skipped all jobs on a title or body edit. Whatever
        its conclusion, the run that validated the head stays the evidence."""
        for conclusion in ("success", "skipped"):
            with self.subTest(conclusion=conclusion):
                facts = Facts()
                facts.runs = [facts.run(41, 10, 1, conclusion=conclusion), facts.run(40, 9, 2)]
                facts.jobs[41] = [facts.job(name=name, number=410 + number, conclusion="skipped") for number, name in
                                  enumerate(("Releases", "Promotion reuse",
                                             "Release matrix not run for a title or body edit", "Candidate receipt"))]
                receipt, reasons = facts.decide()
                self.assertEqual(reasons, [])
                self.assertEqual(receipt["source"]["run_id"], 40)
        # A passed run without the target's gate is never the evidence.
        facts = Facts()
        facts.runs = [facts.run(41, 10, 1)]
        facts.jobs[41], facts.artifacts[41] = [facts.job(410, "Releases", "skipped")], []
        receipt, reasons = facts.decide()
        self.assertEqual(receipt["disposition"], "full-matrix")
        self.assertTrue(any("is missing or unsuccessful" in reason for reason in reasons), reasons)


class CoverageTests(unittest.TestCase):
    """A receipt job reads the coverage that this run's Releases job
    uploaded, also when a re-run of failed jobs kept that job from an
    earlier attempt."""

    RUN, PUSHED = 60, "9" * 40

    def facts(self, *artifacts, report=None):
        """This run's artifacts named in the listing, each holding report
        (by default a passed report of DIGEST)."""
        report = {"passed": True, "coverage": {"cells": 3, "callers": 2, "digest": DIGEST},
                  "images": {"20.2.4": {"official": "image"}}} if report is None else report
        requests = []

        def api(path, *, pages=False):
            requests.append(path)
            self.assertEqual(pages, "artifacts")
            name = re.search(r"[?&]name=([^&]+)", path)[1]
            self.assertTrue(path.startswith("actions/runs/{}/artifacts?".format(self.RUN)), path)
            return [artifact for artifact in artifacts if artifact["name"] == name]

        def download(artifact):
            if artifact.get("gone"):
                raise subprocess.CalledProcessError(1, "gh", stderr="gh: Not Found (HTTP 404)")
            return artifact.get("files", {reuse.COVERAGE_FILE: json.dumps(report).encode()})

        return api, download, requests

    def artifact(self, attempt, run=None, head=None, **fields):
        return dict({"id": 600 + attempt, "name": reuse.artifact_name(reuse.COVERAGE, attempt), "expired": False,
                     "workflow_run": {"id": self.RUN if run is None else run, "head_sha": head or HEAD}}, **fields)

    def coverage(self, api, download, attempt=3, producer=1, digest=DIGEST, head=HEAD):
        return reuse.run_coverage(api, download, self.RUN, attempt, head, producer, digest)

    def assert_rejected(self, pattern, *artifacts, report=None, **arguments):
        api, download, _ = self.facts(*artifacts, report=report)
        report, problems = self.coverage(api, download, **arguments)
        self.assertIsNone(report)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(pattern, problems[0])

    def test_a_retried_receipt_reads_the_coverage_of_the_attempt_that_ran_releases(self):
        api, download, requests = self.facts(self.artifact(1))
        report, problems = self.coverage(api, download, attempt=3, producer=1)
        self.assertEqual(problems, [])
        self.assertEqual(report["coverage"]["digest"], DIGEST)
        self.assertEqual(requests, ["actions/runs/60/artifacts?name=release-coverage-1&per_page=100"])
        # The first attempt reads its own.
        self.assertEqual(self.coverage(api, download, attempt=1, producer=1)[1], [])
        # The receipt's own attempt uploaded no coverage: naming it, as
        # before, finds nothing.
        self.assert_rejected("has 0 live release-coverage-3 artifacts", self.artifact(1), producer=3)

    def test_a_producer_attempt_or_digest_that_this_run_cannot_have_is_refused(self):
        for producer in (0, 4, None, "1"):
            with self.subTest(producer=producer):
                self.assert_rejected("names no attempt of this run", self.artifact(1), producer=producer)
        for digest in ("", None, "F" * 64, DIGEST[:-1]):
            with self.subTest(digest=digest):
                self.assert_rejected("reported no coverage digest", self.artifact(1), digest=digest)

    def test_missing_expired_and_ambiguous_coverage_is_refused(self):
        self.assert_rejected("has 0 live release-coverage-1 artifacts")
        self.assert_rejected("has 0 live release-coverage-1 artifacts", self.artifact(1, expired=True))
        self.assert_rejected("has 2 live release-coverage-1 artifacts", self.artifact(1), self.artifact(1, id=611))
        # Another attempt's coverage does not stand in for the producer's.
        self.assert_rejected("has 0 live release-coverage-1 artifacts", self.artifact(2), self.artifact(3))

    def test_coverage_of_another_run_or_head_is_refused(self):
        self.assert_rejected("of another run", self.artifact(1, run=59))
        self.assert_rejected("of another run", self.artifact(1, workflow_run=None))
        self.assert_rejected("of another head", self.artifact(1, head=TEST))
        self.assert_rejected("of another head", self.artifact(1), head=MERGE)

    def test_coverage_that_does_not_match_its_producer_is_refused(self):
        self.assert_rejected("not hold the coverage that the Releases job computed", self.artifact(1),
                             digest="0" * 64)
        self.assert_rejected("does not prove the required coverage", self.artifact(1),
                             report={"passed": False, "coverage": {"digest": DIGEST}})
        self.assert_rejected("does not prove the required coverage", self.artifact(1), report=[])
        self.assert_rejected("does not hold exactly release-coverage.json",
                             self.artifact(1, files={"other.json": b"{}"}))
        self.assert_rejected("does not hold exactly release-coverage.json",
                             self.artifact(1, files={reuse.COVERAGE_FILE: b"{}", "other.json": b"{}"}))

    def main(self, command, artifacts, facts=None, attempt=3, producer=1, digest=DIGEST, rows=None):
        """Run promotion_reuse.py command as attempt of run 60 of a push of
        MERGE or of the promotion PR, against facts and this run's
        artifacts. Returns (exit code, output directory contents, stdout)."""
        facts = facts or Facts()
        api, download, _ = self.facts(*artifacts)

        def any_api(path, *, pages=False):
            if path.startswith("actions/runs/{}/artifacts?name=".format(self.RUN)):
                return api(path, pages=pages)
            return facts.api(path, pages=pages)

        def any_download(artifact):
            if artifact["name"].startswith(reuse.COVERAGE + "-"):
                return download(artifact)
            return facts.download(artifact)

        with tempfile.TemporaryDirectory() as temporary:
            event = Path(temporary) / "event.json"
            event.write_text(json.dumps({"pull_request": {"number": 7, "base": {"ref": "main"},
                                                          "head": {"sha": HEAD}}}))
            environment = {"GITHUB_REPOSITORY": REPO, "GITHUB_RUN_ID": str(self.RUN),
                           "GITHUB_RUN_ATTEMPT": str(attempt), "GITHUB_EVENT_PATH": str(event),
                           "GITHUB_REF_NAME": "main", "GITHUB_SHA": MERGE,
                           "GITHUB_OUTPUT": str(Path(temporary) / "output")}
            output, printed = Path(temporary) / "out", StringIO()
            with patch.dict(os.environ, environment), patch.object(flow, "api", side_effect=any_api), \
                    patch.object(reuse, "download_files", side_effect=any_download), redirect_stdout(printed):
                code = reuse.main([command, "--coverage-attempt", str(producer), "--coverage-digest", digest,
                                   "--output", str(output), *(["--rows", rows] if rows else [])])
            written = {path.name: path.read_text() for path in output.iterdir()} if output.exists() else {}
            if (Path(temporary) / "output").exists():
                written["GITHUB_OUTPUT"] = (Path(temporary) / "output").read_text()
            return code, written, printed.getvalue()

    def test_a_retried_reuse_job_verifies_with_the_retained_coverage(self):
        code, written, _ = self.main("verify", [self.artifact(1, head=MERGE)])
        self.assertEqual(code, 0)
        self.assertEqual(written["GITHUB_OUTPUT"], "reused=true\n")
        self.assertEqual(json.loads(written[reuse.RECEIPT_FILE[reuse.REUSE]])["disposition"], "reused")

    def test_a_reuse_job_without_usable_coverage_runs_the_full_matrix(self):
        for artifacts, producer, pattern in (([], 1, "has 0 live"), ([self.artifact(1)], 1, "of another head"),
                                             ([self.artifact(1, head=MERGE)], 3, "has 0 live")):
            with self.subTest(pattern=pattern, producer=producer):
                code, written, printed = self.main("verify", artifacts, producer=producer)
                self.assertEqual(code, 0)
                self.assertEqual(written["GITHUB_OUTPUT"], "reused=false\n")
                receipt = json.loads(written[reuse.RECEIPT_FILE[reuse.REUSE]])
                self.assertEqual(receipt["disposition"], "full-matrix")
                self.assertIn("the coverage of this push is unusable", receipt["reasons"][0])
                self.assertIn(pattern, receipt["reasons"][0])
                self.assertNotIn(reuse.EVIDENCE_FILE, written)
                self.assertIn("::notice::Full Release matrix", printed)

    def test_a_candidate_record_without_usable_coverage_fails_before_reading_the_run(self):
        for artifacts, digest in (([], DIGEST), ([self.artifact(1)], "0" * 64)):
            with self.subTest(artifacts=len(artifacts), digest=digest):
                code, written, printed = self.main("record", artifacts, digest=digest)
                self.assertEqual(code, 1)
                self.assertEqual(written, {})
                self.assertIn("::error::No candidate record without the run's coverage", printed)

    def test_an_unreadable_coverage_artifact_is_a_problem_not_a_coverage(self):
        code, written, printed = self.main("record", [self.artifact(1, gone=True)])
        self.assertEqual((code, written), (1, {}))
        self.assertIn("the coverage could not be read: Command 'gh' returned non-zero exit status 1", printed)
        code, written, _ = self.main("verify", [self.artifact(1, head=MERGE, gone=True)])
        self.assertEqual(written["GITHUB_OUTPUT"], "reused=false\n")
        self.assertIn("the coverage could not be read",
                      json.loads(written[reuse.RECEIPT_FILE[reuse.REUSE]])["reasons"][0])


    def record_rerun(self, facts):
        """Record run 60 as attempt 2, with the attempts and evidence that
        facts gives run 40, from downloaded job artifacts."""
        facts.runs.append(facts.run(self.RUN, 11, 2))
        facts.jobs[self.RUN], facts.earlier[(self.RUN, 1)] = facts.jobs[40], facts.earlier[(40, 1)]
        with tempfile.TemporaryDirectory() as rows:
            for number, entry in enumerate(facts.entries):
                row = deepcopy(entry["row"])
                row["execution_key"]["run_id"] = str(self.RUN)
                row["row_sha256"] = reuse.row_digest(row)
                directory = Path(rows) / str(number)
                (directory / "native-retry").mkdir(parents=True)
                (directory / reuse.ROW_FILE).write_text(json.dumps(row))
                if entry["retry"] is not None:
                    (directory / reuse.RETRY_FILE).write_text(json.dumps(entry["retry"]))
            with patch.object(reuse, "checked_out", return_value={"sha": TEST, "tree": TREE, "parents": [BASE, HEAD]}):
                return self.main("record", [self.artifact(1)], facts=facts, attempt=2, rows=rows)

    def test_a_record_in_a_rerun_attempt_accounts_for_the_carried_over_jobs(self):
        """A re-run of the gate carries every runtime job over under a new
        ID; the receipt of the re-run still accounts for them."""
        code, written, printed = self.record_rerun(Facts().rerun())
        self.assertEqual(code, 0, printed)
        receipt = json.loads(written[reuse.RECEIPT_FILE[reuse.CANDIDATE]])
        self.assertEqual((receipt["run_id"], receipt["run_attempt"]), (self.RUN, 2))
        self.assertEqual(receipt["evidence"]["entries"], 2)
        # The first failure that its retry passed keeps the ID of its row.
        self.assertEqual(receipt["retried"], [{"id": 4, "name": "Tentacle short / rbd_fixtures_locks",
                                               "retry": "success"}])
        self.assertNotIn("::error::", printed)

    def test_a_record_in_a_rerun_attempt_refuses_a_rerun_job_without_a_passing_record(self):
        name = "Tentacle short / rbd_fixtures_locks"
        code, _, printed = self.record_rerun(Facts().rerun(again=[name]))
        self.assertEqual(code, 1)
        self.assertIn("::error::The candidate record will not qualify a reuse: " + name + ": no preserved evidence",
                      printed)
        failed = {"status": "failed", "failed_phases": ["native"], "cancelled_phases": [], "missing_phases": [],
                  "skipped_phases": []}
        code, _, printed = self.record_rerun(Facts().rerun(
            again=[name], conclusion="failure", row=lambda job: Facts.entry(job["id"], outcome=failed)))
        self.assertEqual(code, 1)
        self.assertIn(name + ": it neither passed nor passed its one retry", printed)

    def test_a_record_in_a_rerun_attempt_refuses_a_job_that_the_attempt_lost(self):
        facts = Facts().rerun()
        facts.jobs[40] = [job for job in facts.jobs[40] if job["name"] != "Environment / docker"]
        code, _, printed = self.record_rerun(facts)
        self.assertEqual(code, 1)
        self.assertIn("1 evidence entries belong to no runtime job of the run", printed)


class EvidenceTests(unittest.TestCase):
    """git_flow evidence audits how the push run of main was qualified."""

    def audit(self, facts, jobs, recorded, kept=...):
        """Audit push run 50, whose reuse artifact holds the receipt recorded
        and the evidence kept (by default the evidence that qualified it)."""
        run = {"id": 50, "run_attempt": 1}
        artifacts = [] if recorded is None else [{"id": 500, "name": reuse.artifact_name(reuse.REUSE, 1)}]
        kept = facts.evidence[40] if kept is ... else kept

        def api(path, *, pages=False):
            if path.startswith("actions/runs/50/artifacts"):
                return artifacts
            return facts.api(path, pages=pages)

        def download(artifact):
            if artifact["id"] != 500:
                return facts.download(artifact)
            files = {reuse.RECEIPT_FILE[reuse.REUSE]: json.dumps(recorded).encode()}
            if kept is not None and recorded.get("disposition") == "reused":
                files[reuse.EVIDENCE_FILE] = kept
            return files

        output = StringIO()
        with patch.object(flow, "api", side_effect=api), \
                patch.object(reuse, "download_files", side_effect=download), redirect_stdout(output):
            flow.promotion_evidence("main", MERGE, run, jobs)
        return output.getvalue()

    def job(self, name, conclusion="success"):
        return {"name": name, "conclusion": conclusion}

    def test_a_verified_reuse_names_its_source_run(self):
        facts = Facts()
        recorded, _ = facts.decide()
        printed = self.audit(facts, [self.job(reuse.REUSE_JOB), self.job(reuse.gate("main"))], recorded)
        self.assertIn("reuses PR #7 run https://example.org/runs/40/attempts/2", printed)
        self.assertIn("tested " + TEST, printed)
        self.assertIn("2 preserved job records, 1 first failures passed their retry", printed)

    def test_a_recorded_reuse_that_no_longer_verifies_is_refused(self):
        facts = Facts()
        recorded, _ = facts.decide()
        jobs = [self.job(reuse.REUSE_JOB), self.job(reuse.gate("main"))]
        stale = Facts()
        stale.commits[MERGE] = stale.commit(MERGE, "1" * 40, [BASE, HEAD])
        with self.assertRaisesRegex(ValueError, "does not verify.*different trees"):
            self.audit(stale, jobs, recorded)
        forged = deepcopy(recorded)
        forged["source"]["run_id"] = 39
        with self.assertRaisesRegex(ValueError, "source differs"):
            self.audit(facts, jobs, forged)
        forged = deepcopy(recorded)
        forged["observed"]["go_versions"] = ["go1.0"]
        with self.assertRaisesRegex(ValueError, "observed differs"):
            self.audit(facts, jobs, forged)
        with self.assertRaisesRegex(ValueError, "executed matrix jobs"):
            self.audit(facts, [*jobs, self.job("Tentacle short / pools")], recorded)

    def test_a_reuse_whose_job_records_are_gone_or_changed_is_refused(self):
        facts = Facts()
        recorded, _ = facts.decide()
        jobs = [self.job(reuse.REUSE_JOB), self.job(reuse.gate("main"))]
        # The promotion run's receipt is still there, its evidence is not.
        gone = Facts()
        gone.evidence[40] = None
        with self.assertRaisesRegex(ValueError, "does not verify.*preserved no evidence"):
            self.audit(gone, jobs, recorded)
        # The publication run kept no copy, or another file.
        with self.assertRaisesRegex(ValueError, "did not keep the evidence"):
            self.audit(facts, jobs, recorded, kept=None)
        with self.assertRaisesRegex(ValueError, "did not keep the evidence"):
            self.audit(facts, jobs, recorded, kept=reuse.encode_evidence(facts.entries[:1]))

    def test_a_full_matrix_is_reported_with_the_reason_reuse_was_refused(self):
        facts = Facts()
        facts.evidence[40] = None
        refused, reasons = facts.decide()
        jobs = [self.job(reuse.REUSE_JOB), self.job("Tentacle short / pools"), self.job(reuse.gate("main"))]
        printed = self.audit(facts, jobs, refused)
        self.assertIn("validated by its own full matrix: " + reasons[0], printed)
        # No reuse job at all: an ordinary push matrix.
        self.assertIn("validated by its own full matrix", self.audit(facts, jobs[1:], None))

    def test_a_run_that_did_neither_is_refused(self):
        facts = Facts()
        with self.assertRaisesRegex(ValueError, "neither executed the matrix nor recorded"):
            self.audit(facts, [self.job(reuse.gate("main"))], None)
        # A reuse job that passed without leaving its receipt.
        with self.assertRaisesRegex(ValueError, "neither executed the matrix nor recorded"):
            self.audit(facts, [self.job(reuse.REUSE_JOB), self.job(reuse.gate("main"))], None)
        # Skipped matrix jobs are not an execution.
        refused, _ = Facts().decide(coverage="0" * 64)
        with self.assertRaisesRegex(ValueError, "neither executed the matrix nor recorded"):
            self.audit(facts, [self.job(reuse.REUSE_JOB), self.job("Tentacle short / pools", "skipped")], refused)


if __name__ == "__main__":
    unittest.main()
