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
        with self.assertRaisesRegex(ValueError, "PUT .*POST .*DELETE Git Flow / old"):
            git_flow.main(["verify"])
        git_flow.main(["plan"])
        self.assertEqual(self.writes, [])
        git_flow.main(["apply"])
        self.assertEqual([method for method, _, _ in self.writes], ["PUT", "POST", "DELETE"])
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
        self.tree, self.tip, self.parents = TREE, SHA, ["d" * 40, HEAD]
        self.pull = {"number": 5, "merged_at": "now", "merge_commit_sha": SHA, "base": {"ref": "main"}, "head": {"sha": HEAD}}
        self.workflows = {}
        for run, (workflow, (names, noting)) in enumerate(git_flow.RELEASE_CHECKS.items(), 1):
            self.workflows[workflow] = {"id": run, "run_number": run, "head_sha": HEAD, "html_url": workflow,
                                        "jobs": {name: "success" for name in (*names, noting)}, "tree": TREE}
        for patch in (mock.patch.object(git_flow, "api", self.api), mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)

    def api(self, path, pages=None):
        if path.startswith("branches/"):
            return {"commit": {"sha": self.tip}}
        if path.startswith("git/commits/"):
            return {"tree": {"sha": self.tree}, "parents": [{"sha": parent} for parent in self.parents]}
        if path.startswith("commits/"):
            return [self.pull]
        if path.startswith("actions/workflows/"):
            run = self.workflows.get(path.split("/")[2])
            return [run] if run else []
        number = int(path.split("/")[2]) if path.startswith("actions/runs/") else int(path.split("/")[1])
        run = next(run for run in self.workflows.values() if run["id"] == number)
        if path.startswith("actions/runs/"):
            return [{"id": number, "name": name, "conclusion": conclusion} for name, conclusion in run["jobs"].items()]
        return [{"title": "Tested tree", "message": run["tree"]}]

    def check(self):
        git_flow.main(["evidence", "--branch", "main", "--sha", SHA])

    def test_the_tested_tree_is_the_evidence(self):
        self.check()

    def refused(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            self.check()

    def test_a_merge_after_the_base_moved_is_refused(self):
        self.tree = "e" * 40
        self.refused("tested tree")

    def test_a_failed_missing_or_skipped_check_is_refused(self):
        for conclusion in ("failure", "cancelled", "skipped", None):
            self.workflows["code.yml"]["jobs"]["Race detector"] = conclusion
            with self.subTest(conclusion):
                self.refused("Race detector")

    def test_a_workflow_that_did_not_run_is_refused(self):
        del self.workflows["tests.yml"]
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
