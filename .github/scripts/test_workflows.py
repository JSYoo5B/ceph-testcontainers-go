"""Rules that keep the workflows cheap and safe. actionlint checks their syntax."""
import json
import os
from pathlib import Path
import re
import subprocess
import textwrap
import unittest

import git_flow
import tests

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = {path.name: path.read_text(encoding="utf-8") for path in sorted((ROOT / ".github/workflows").glob("*.yml"))}


def triggers(text):
    block = re.search(r"^on:(.*\n(?:(?:[ #].*)?\n)*)", text, re.MULTILINE)[1]
    inline = re.findall(r"\w+", block.split("\n", 1)[0])
    return set(inline or re.findall(r"^  (\w+):", block, re.MULTILINE))


def jobs(text):
    """{job id: its lines}"""
    parts = re.split(r"^  ([\w-]+):\n", text.split("\njobs:\n", 1)[1], flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


def permissions(job):
    found = re.search(r"^    permissions:\n((?:      .*\n)+)", job, re.MULTILINE)
    return dict(re.findall(r"([\w-]+): (\w+)", found[1])) if found else None


class Rules(unittest.TestCase):
    def test_discovery_dispatches_share_ten_runners(self):
        text = WORKFLOWS["tests.yml"]
        self.assertRegex(text, r"(?m)^      discovery:\n        description: .*\n        type: boolean\n        default: false$")
        self.assertIn("          DISCOVERY: ${{ inputs.discovery }}\n", jobs(text)["plan"])
        self.assertIn("  group: tests-${{ inputs.discovery && 'discovery' || github.event.pull_request.number || github.run_id }}\n"
                      "  cancel-in-progress: ${{ !inputs.discovery }}\n", text)
        self.assertIn("      max-parallel: ${{ inputs.discovery && 10 || 32 }}\n", jobs(text)["run"])

    def test_only_a_local_develop_can_plan_a_promotion(self):
        plan = jobs(WORKFLOWS["tests.yml"])["plan"]
        script = textwrap.dedent(plan.split("id: plan\n", 1)[1].split("run: |\n", 1)[1])
        check = textwrap.dedent(jobs(WORKFLOWS["tests.yml"])["result"].split("run: |\n", 1)[1])
        for base, head, repo, allowed in (("main", "topic", "o/r", False), ("main", "develop", "fork/r", False),
                                          ("main", "develop", "o/r", True), ("support/1.2", "topic", "o/r", True)):
            with self.subTest(base=base, head=head, repo=repo):
                env = dict(os.environ, EVENT="pull_request", BASE=base, GITHUB_HEAD_REF=head, HEAD_REPO=repo,
                           GITHUB_REPOSITORY="o/r", DISCOVERY="", GITHUB_OUTPUT="")
                result = subprocess.run(["bash", "-e", "-c", script], cwd=ROOT, env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode == 0, allowed, result.stderr)
                if allowed:
                    self.assertTrue(json.loads(result.stdout))
                env.update(PLAN="success" if allowed else "failure", RUN="success" if allowed else "skipped",
                           JOBS=result.stdout if allowed else "")
                final = subprocess.run(["bash", "-e", "-c", check], env=env, text=True, capture_output=True)
                self.assertEqual(final.returncode == 0, allowed, final.stderr)
        self.assertIn("HEAD_REPO: ${{ github.event.pull_request.head.repo.full_name }}", plan)

    def test_discovery_plans_one_whole_patch(self):
        plan = jobs(WORKFLOWS["tests.yml"])["plan"]
        script = textwrap.dedent(plan.split("id: plan\n", 1)[1].split("run: |\n", 1)[1])

        def dispatch(discovery, release):
            env = dict(os.environ, EVENT="workflow_dispatch", BASE="", DISCOVERY=discovery, TESTS="smoke",
                       RELEASE=release, NETWORK="bridge", SOURCE="upstream", RUNNER_LABEL="ubuntu-24.04-arm",
                       GITHUB_OUTPUT="")
            return subprocess.run(["bash", "-e", "-c", script], cwd=ROOT, env=env, text=True, capture_output=True)

        found = tests.find_tests()
        for flag, selection, network in [("true", "all", ""), ("false", "smoke", "bridge")]:
            with self.subTest(discovery=flag):
                result = dispatch(flag, "18.2.8")
                self.assertEqual(result.returncode, 0, result.stderr)
                matrix = json.loads(result.stdout)
                self.assertEqual({name for job in matrix for name in job["tests"].split()}, set(tests.select([selection], found)))
                self.assertEqual({(j["release"], j["source"], j["runner"], j["network"]) for j in matrix},
                                 {("18.2.8", "upstream", "ubuntu-24.04-arm", network)})
        self.assertNotEqual(dispatch("true", "all").returncode, 0)

    def test_nothing_starts_when_a_pull_request_is_merged(self):
        # The pull request has tested the commit that it merges.
        for name, text in WORKFLOWS.items():
            with self.subTest(name):
                self.assertFalse(triggers(text) & {"push", "merge_group"})
                self.assertNotIn("types: [closed", text)

    def test_required_checks_exist_and_run_for_every_maintained_branch(self):
        for workflow, (names, noting) in git_flow.RELEASE_CHECKS.items():
            text = WORKFLOWS[workflow]
            self.assertIn("    branches: [develop, main, 'support/**']\n", text)
            for name in names:
                variant = re.fullmatch(r"(.*) \((.*)\)", name)  # one job of a matrix
                if variant:
                    self.assertIn("- {name: %s, " % variant[2], text)
                    name = variant[1] + " (${{ matrix.name }})"
                self.assertRegex(text, "\n    name: .*" + re.escape(name))
            note = next(body for body in jobs(text).values() if "    name: %s\n" % noting in body)
            self.assertIn("title=Tested tree::$(git rev-parse 'HEAD^{tree}') for #$PULL into $BASE", note)

    def test_no_command_is_cut_off_by_a_comment(self):
        # In a value on the line of its key, YAML reads " #" as a comment.
        for path in [*(ROOT / ".github").glob("workflows/*.yml"), *(ROOT / ".github").glob("actions/*/action.yml")]:
            with self.subTest(path.name):
                self.assertNotRegex(path.read_text(encoding="utf-8"), r"run: [^|>\n].* #")

    def test_a_release_check_has_its_own_name(self):
        # The same commit can be the head of a pull request to develop, whose
        # smaller run must not satisfy the rules of main and support/X.Y.
        required = {}
        for rule in git_flow.desired([]):
            names = [check["context"] for part in rule["rules"] if part["type"] == "required_status_checks"
                     for check in part["parameters"]["required_status_checks"]]
            for ref in rule["conditions"]["ref_name"]["include"]:
                required.setdefault(ref, set()).update(names)
        common = {*git_flow.CODE, git_flow.REQUESTED}
        self.assertEqual(required["refs/heads/develop"], common | {git_flow.INTEGRATION})
        self.assertEqual(required["refs/heads/main"], common | {git_flow.RELEASE})
        self.assertEqual(required[git_flow.SUPPORT], common | {git_flow.RELEASE})
        self.assertIn("    name: ${{ (github.base_ref == 'main' || startsWith(github.base_ref, 'support/'))"
                      " && '%s' || '%s' }}\n" % (git_flow.RELEASE, git_flow.INTEGRATION), WORKFLOWS["tests.yml"])
        self.assertIn("pull_request:*)       plan all --release all ;;", WORKFLOWS["tests.yml"])

    def test_names_are_plain(self):
        # GitHub shows "workflow / job". Every job has a name, and it does not
        # repeat the workflow. The one exception is the check that branch rules
        # require, which has to make sense without its workflow.
        for workflow, text in WORKFLOWS.items():
            title = re.search("^name: (.*)", text, re.MULTILINE)[1]
            for job, body in jobs(text).items():
                with self.subTest(workflow + " " + job):
                    name = re.search("^    name: (.*)", body, re.MULTILINE)[1]
                    self.assertLessEqual(len(re.sub(r"\$\{\{.*?\}\}", "", name)), 25)
                    if git_flow.INTEGRATION not in name:
                        self.assertFalse(set(title.lower().split()) & set(name.lower().split()))

    def test_only_the_daily_run_saves_go_caches(self):
        for name, text in WORKFLOWS.items():
            with self.subTest(name):
                self.assertEqual("actions/cache/save" in text, name == "periodic.yml")
                self.assertNotRegex(text, r"actions/cache@|cache: true")
                self.assertLessEqual(set(re.findall(r"cache-mode: (.*)", text)), {"read"})

    def test_edits_and_deletions_republish_without_running_the_comment(self):
        workflow = WORKFLOWS["ci-command.yml"]
        self.assertIn("issue_comment:\n    types: [created, edited, deleted]", workflow)
        handlers = jobs(workflow)
        self.assertIn("github.event.action == 'created'", handlers["accept"])
        self.assertIn("    if: github.event_name == 'issue_comment' && github.event.issue.pull_request && "
                      "github.event.action != 'created'\n", handlers["edit"])
        self.assertIn('ci_command.py edit --pull "$PULL"', handlers["edit"])

    def test_every_commit_of_a_pull_request_gets_the_gate(self):
        # GitHub starts nothing on pull_request_target in a public repository,
        # so the gate follows a workflow that every pull request starts.
        for name, text in WORKFLOWS.items():
            self.assertNotIn("pull_request_target", triggers(text), name)
        text = WORKFLOWS["ci-command.yml"]
        self.assertIn("  workflow_run:\n    workflows: [Code checks]\n    types: [requested]\n", text)
        self.assertTrue(WORKFLOWS["code.yml"].startswith("name: Code checks\n"))
        self.assertIn("ci_command.py push --head", jobs(text)["push"])

    def test_privileged_workflows_never_run_the_pull_request(self):
        for name, text in WORKFLOWS.items():
            if not triggers(text) & {"issue_comment", "workflow_run"}:
                continue
            for job, body in jobs(text).items():
                with self.subTest(name + " " + job):
                    if "actions/run-tests" in body:
                        self.assertEqual(permissions(body), {"contents": "read"})
                        self.assertIn("\n    cache-mode: read\n", body)
                        continue
                    self.assertNotIn("setup-go", body)
                    self.assertNotIn("working-directory", body)
                    if "/head" in body:  # read as data, beside the trusted checkout
                        self.assertIn("path: head\n", body)
                        self.assertNotRegex(body, r"run: .*(\./head|head/)")

    def test_workflows_that_can_save_caches_test_only_their_own_commit(self):
        # A run of a schedule or by hand on the default branch writes the caches
        # that every pull request reads, so it must not run the code of one.
        for name, text in WORKFLOWS.items():
            if triggers(text) & {"schedule", "workflow_dispatch", "workflow_call"}:
                with self.subTest(name):
                    self.assertLessEqual(set(re.findall(r"^ +ref: (.*)", text, re.MULTILINE)), {"scenario-history", "${{ github.sha }}"})

    def test_ci_command_finds_the_names_it_looks_for(self):
        text = WORKFLOWS["ci-command.yml"]
        self.assertIn("run-name: ${{ github.event.issue.number && format('#{0}', github.event.issue.number) ||", text)
        self.assertIn("name: Commit ${{ needs.accept.outputs.sha }}\n", text)
        self.assertIn("    name: ${{ matrix.job.title }}\n", jobs(text)["run"])


if __name__ == "__main__":
    unittest.main()
