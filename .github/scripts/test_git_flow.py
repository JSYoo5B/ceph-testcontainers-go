import copy
import unittest
from unittest import mock

import git_flow

SHA, HEAD, TREE = "a" * 40, "b" * 40, "c" * 40


class Rules(unittest.TestCase):
    def setUp(self):
        self.live = {}
        for number, rule in enumerate(git_flow.desired([]), 1):
            self.live[rule["name"]] = {**copy.deepcopy(rule), "id": number, "source": "added by GitHub"}
        self.writes = []
        for patch in (mock.patch.object(git_flow, "installed", lambda: self.live), mock.patch.object(git_flow, "api", self.api),
                      mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)

    def api(self, path, method="GET", body=None, pages=None):
        if path.startswith("releases"):
            return [{"tag_name": tag, "draft": False, "prerelease": False} for tag in ("v1.2.9", "v1.2.10", "v1.3.0")]
        if path == "commits/v1.2.10":
            return {"sha": SHA}
        self.writes.append((method, path, body))
        if method == "DELETE":
            self.live = {name: rule for name, rule in self.live.items() if path != "rulesets/%d" % rule["id"]}
        elif path != "git/refs":
            self.live[body["name"]] = {**body, "id": self.live.get(body["name"], {"id": 99})["id"]}

    def test_equal_rules_verify(self):
        git_flow.main(["verify"])
        self.assertEqual(self.writes, [])

    def test_a_changed_missing_or_extra_rule_is_found_and_repaired(self):
        first, second = list(self.live)[:2]
        self.live[first]["rules"].pop()
        del self.live[second]
        self.live[git_flow.PREFIX + "old"] = {"id": 50}
        with self.assertRaisesRegex(ValueError, "POST .*PUT .*DELETE Git Flow / old"):
            git_flow.main(["verify"])
        git_flow.main(["plan"])
        self.assertEqual(self.writes, [])
        git_flow.main(["apply"])
        self.assertEqual([method for method, _, _ in self.writes], ["POST", "PUT", "DELETE"])
        git_flow.main(["verify"])

    def test_a_line_opens_at_its_latest_release(self):
        git_flow.main(["apply", "--line", "support/1.2"])
        self.assertEqual(self.writes[-1], ("POST", "git/refs", {"ref": "refs/heads/support/1.2", "sha": SHA}))
        self.assertEqual(git_flow.opened_lines(self.live), ["support/1.2"])
        self.writes.clear()
        git_flow.main(["apply", "--line", "support/1.2"])
        self.assertEqual(self.writes, [], "a second apply changes nothing")

    def test_a_line_has_a_plain_name(self):
        with self.assertRaisesRegex(ValueError, "support/X.Y"):
            git_flow.main(["plan", "--line", "release/1.2"])


class Evidence(unittest.TestCase):
    def setUp(self):
        self.tree, self.tip, self.parents, self.here = TREE, SHA, ["d" * 40, HEAD], TREE
        self.pull = {"number": 5, "merged_at": "now", "merge_commit_sha": SHA, "base": {"ref": "main"},
                     "head": {"sha": HEAD, "ref": "develop", "repo": {"full_name": git_flow.REPO}}}
        self.runs = []
        self.code = self.add("code.yml", git_flow.CODE)
        self.tests = self.add("tests.yml", ["Plan", git_flow.RELEASE, *git_flow.release_jobs()])
        for patch in (mock.patch.object(git_flow, "api", self.api), mock.patch("builtins.print"),
                      mock.patch.object(git_flow, "checked_out_tree", lambda: self.here)):
            patch.start()
            self.addCleanup(patch.stop)

    def add(self, workflow, jobs, pull="#5 into main", conclusion="success"):
        number = len(self.runs) + 1
        self.runs.append({"id": number, "run_number": number, "head_sha": HEAD, "html_url": workflow, "workflow": workflow,
                          "jobs": dict.fromkeys(jobs, conclusion), "note": TREE + " for " + pull})
        return self.runs[-1]

    def api(self, path, pages=None):
        parts = path.split("?")[0].split("/")
        if parts[0] == "branches":
            return {"commit": {"sha": self.tip}}
        if path.startswith("git/commits/"):
            return {"tree": {"sha": self.tree}, "parents": [{"sha": parent} for parent in self.parents]}
        if parts[0] == "commits":
            return [self.pull]
        if path.startswith("actions/workflows/"):
            return [run for run in self.runs if run["workflow"] == parts[2]]
        run = self.runs[int(parts[2] if parts[0] == "actions" else parts[1]) - 1]
        if parts[0] == "actions":
            return [{"id": run["id"], "name": name, "conclusion": conclusion} for name, conclusion in run["jobs"].items()]
        return [{"title": "Tested tree", "message": run["note"]}] if run["note"] else []

    def check(self, branch="main"):
        git_flow.main(["evidence", "--branch", branch, "--sha", SHA])

    def test_the_tested_tree_is_the_evidence(self):
        self.check()

    def test_a_patch_of_a_maintenance_line_has_evidence_too(self):
        self.pull["base"]["ref"] = "support/1.2"
        self.pull["head"]["ref"] = "fix/patch"
        for run in self.runs:
            run["note"] = TREE + " for #5 into support/1.2"
        self.check("support/1.2")

    def refused(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            self.check()

    def test_a_merge_after_the_base_moved_is_refused(self):
        self.tree = self.here = "e" * 40
        self.refused("tested tree")

    def test_another_checkout_is_refused(self):
        self.here = "e" * 40
        self.refused("check out " + SHA)

    def test_a_run_of_another_pull_request_with_the_same_head_is_no_evidence(self):
        smoke = ["Plan", git_flow.INTEGRATION, "20.2.6 / rgw s3"]
        self.add("tests.yml", smoke, "#9 into develop")
        self.check()  # the newer run of #9 does not hide the one of #5
        self.runs.remove(self.tests)
        self.runs.insert(1, {**self.add("tests.yml", smoke, "#9 into develop"), "id": 2})
        self.refused("tests.yml did not run on .* for #5 into main")

    def test_a_pull_request_that_was_tested_for_another_target_is_refused(self):
        self.add("tests.yml", self.tests["jobs"], "#5 into develop")
        self.refused("tests.yml did not run on .* for #5 into main")

    def test_only_develop_of_this_repository_can_be_promoted(self):
        for branch, repo in (("topic", git_flow.REPO), ("develop", "fork/r"), ("develop", None)):
            with self.subTest(branch=branch, repo=repo):
                self.pull["head"].update(ref=branch, repo={"full_name": repo} if repo else None)
                self.refused("develop")

    def test_a_newer_unidentified_run_cannot_be_passed_over(self):
        for jobs, note in (([], ""), (["Plan"], ""), (["Plan"], "unknown")):
            with self.subTest(jobs=jobs, note=note):
                self.add("tests.yml", jobs, conclusion="cancelled")["note"] = note
                self.refused("tests.yml")

    def test_a_run_without_a_note_is_refused(self):
        self.code["note"] = ""
        self.refused("code.yml did not run")

    def test_the_newest_run_of_the_pull_request_decides(self):
        self.add("tests.yml", self.tests["jobs"], conclusion="cancelled")
        self.refused("Release tests: cancelled")

    def test_a_release_or_topic_that_did_not_run_is_refused(self):
        for title in (git_flow.tests.RELEASES[-1] + " / rgw sync", git_flow.tests.RELEASES[0] + " / osd storage"):
            with self.subTest(title):
                conclusion = self.tests["jobs"].pop(title)
                self.refused(title + ": missing")
                self.tests["jobs"][title] = conclusion

    def test_a_failed_missing_or_skipped_check_is_refused(self):
        for conclusion in ("failure", "cancelled", "skipped", None):
            self.code["jobs"]["Race detector"] = conclusion
            with self.subTest(conclusion):
                self.refused("Race detector")

    def test_a_workflow_that_did_not_run_is_refused(self):
        self.runs.remove(self.tests)
        self.refused("tests.yml did not run")

    def test_a_direct_push_is_refused(self):
        self.pull["merge_commit_sha"] = "e" * 40
        self.refused("not the merge of one pull request")

    def test_a_merge_of_another_head_is_refused(self):
        self.parents[1] = "e" * 40
        self.refused("does not bring in the head")

    def test_an_older_commit_of_the_branch_is_refused(self):
        self.tip = "e" * 40
        self.refused("not the tip")


if __name__ == "__main__":
    unittest.main()
