"""Rules that keep the workflows cheap and safe. actionlint checks their syntax."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

import git_flow
import tests

ROOT = Path(__file__).resolve().parents[2]
ACTIONS = {path.parent.name: path.read_text(encoding="utf-8") for path in sorted((ROOT / ".github/actions").glob("*/action.yml"))}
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


def run_plan(**inputs):
    plan = jobs(WORKFLOWS["tests.yml"])["plan"]
    script = textwrap.dedent(plan.split("id: plan\n", 1)[1].split("run: |\n", 1)[1])
    with tempfile.NamedTemporaryFile(mode="r", encoding="utf-8") as output:
        env = dict(os.environ, GITHUB_OUTPUT=output.name, **inputs)
        if env.get("DISCOVERY_LIMIT") is None:
            env.pop("DISCOVERY_LIMIT", None)
        result = subprocess.run(["bash", "-e", "-c", script], cwd=ROOT, env=env, text=True, capture_output=True)
        return result, dict(line.rstrip("\n").split("=", 1) for line in output)


def steps(text):
    """The steps of a workflow or action, each with its lines."""
    return re.split(r"^ +- (?=\w+:)", text, flags=re.MULTILINE)[1:]


def cache_keys(kind, text):
    """The keys that the steps of a file restore or save. An output of a local
    action is replaced by its value, so that both sides read the same."""
    used = {found[1]: name[1] for step in steps(text)
            if (found := re.search(r"\bid: (\S+)", step)) and (name := re.search(r"uses: \./\.github/actions/(\S+)", step))}

    def resolve(reference):
        action = ACTIONS.get(used.get(reference[1]), "")
        value = re.search(r"^  %s:\n(?:    (?!value).*\n)*    value: (.*)" % re.escape(reference[2]), action, re.MULTILINE)
        return value[1] if value else reference[0]

    return {re.sub(r"\$\{\{ steps\.([\w-]+)\.outputs\.([\w-]+) \}\}", resolve, re.search(r"^ +key: (.*)", step, re.MULTILINE)[1])
            for step in steps(text) if "uses: actions/cache/%s@" % kind in step}


class Rules(unittest.TestCase):
    def test_discovery_dispatches_share_one_group_across_limits(self):
        text = WORKFLOWS["tests.yml"]
        self.assertRegex(text, r"(?m)^      discovery:\n        description: .*\n        type: boolean\n        default: false$")
        self.assertRegex(text, r"(?m)^      discovery_limit:\n        description: .*\n        type: choice\n"
                               r"        default: '10'\n        options: \['1', '2', '3', '4', '5', '6', '7', '8', '9', '10'\]$")
        self.assertIn("          DISCOVERY: ${{ inputs.discovery }}\n", jobs(text)["plan"])
        self.assertIn("          DISCOVERY_LIMIT: ${{ inputs.discovery_limit }}\n", jobs(text)["plan"])
        self.assertIn("      max_parallel: ${{ steps.plan.outputs.max_parallel }}\n", jobs(text)["plan"])
        self.assertIn("  group: tests-${{ inputs.discovery && 'discovery' || github.event.pull_request.number || github.run_id }}\n"
                      "  cancel-in-progress: ${{ !inputs.discovery }}\n", text)
        self.assertIn("      max-parallel: ${{ fromJSON(needs.plan.outputs.max_parallel) }}\n", jobs(text)["run"])

    def test_only_a_local_develop_can_plan_a_promotion(self):
        plan = jobs(WORKFLOWS["tests.yml"])["plan"]
        check = textwrap.dedent(jobs(WORKFLOWS["tests.yml"])["result"].split("run: |\n", 1)[1])
        for base, head, repo, allowed in (("main", "topic", "o/r", False), ("main", "develop", "fork/r", False),
                                          ("main", "develop", "o/r", True), ("support/1.2", "topic", "o/r", True)):
            with self.subTest(base=base, head=head, repo=repo):
                result, outputs = run_plan(EVENT="pull_request", BASE=base, GITHUB_HEAD_REF=head, HEAD_REPO=repo,
                                           GITHUB_REPOSITORY="o/r", DISCOVERY="")
                self.assertEqual(result.returncode == 0, allowed, result.stderr)
                if allowed:
                    self.assertTrue(json.loads(outputs["jobs"]))
                    self.assertEqual(outputs["max_parallel"], "32")
                env = dict(os.environ, PLAN="success" if allowed else "failure", RUN="success" if allowed else "skipped",
                           JOBS=outputs.get("jobs", ""))
                final = subprocess.run(["bash", "-e", "-c", check], env=env, text=True, capture_output=True)
                self.assertEqual(final.returncode == 0, allowed, final.stderr)
        self.assertIn("HEAD_REPO: ${{ github.event.pull_request.head.repo.full_name }}", plan)

    def test_discovery_plans_one_whole_patch(self):
        def dispatch(limit, discovery="true", release="18.2.8"):
            return run_plan(EVENT="workflow_dispatch", BASE="", DISCOVERY=discovery, DISCOVERY_LIMIT=limit,
                            TESTS="smoke", RELEASE=release, NETWORK="bridge", SOURCE="upstream", RUNNER_LABEL="ubuntu-24.04-arm")

        found = tests.find_tests()
        for flag, limit, expected, selection, network in [
            ("true", None, "10", "all", ""), ("true", "1", "1", "all", ""),
            ("true", "4", "4", "all", ""), ("true", "10", "10", "all", ""),
            ("false", "4", "32", "smoke", "bridge"),
        ]:
            with self.subTest(discovery=flag, limit=limit):
                result, outputs = dispatch(limit, flag)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(outputs["max_parallel"], expected)
                matrix = json.loads(outputs["jobs"])
                self.assertEqual({name for job in matrix for name in job["tests"].split()}, 
                                 {name for name in tests.select([selection], found) if not found[name].pairs})
                self.assertEqual({(j["release"], j["source"], j["runner"], j["network"]) for j in matrix
                                  if not set(j["tests"].split()) <= set(tests.FIXED)},
                                 {("18.2.8", "upstream", "ubuntu-24.04-arm", network)})
                self.assertEqual({j.get("discovery", False) for j in matrix}, {flag == "true"})
        for limit in ("", "0", "11", "1.5", "four", "04", "4\n5"):
            with self.subTest(limit=limit):
                result, outputs = dispatch(limit)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Discovery runner limit", result.stdout)
                self.assertNotIn("jobs", outputs)
        result, _ = dispatch("4", release="all")
        self.assertNotEqual(result.returncode, 0)

    def test_a_manual_run_without_a_release_uses_the_default(self):
        for release, planned in (("", tests.RELEASES[:1]), ("all", tests.RELEASES)):
            result, output = run_plan(EVENT="workflow_dispatch", BASE="", HEAD_REPO="", DISCOVERY="false", DISCOVERY_LIMIT="10",
                                      TESTS="TestRGWS3", RELEASE=release, NETWORK="", SOURCE="pruned", RUNNER_LABEL="ubuntu-24.04")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual({job["release"] for job in json.loads(output["jobs"])}, set(planned))

    def test_a_manual_run_can_name_a_pair_of_releases(self):
        name, pair = "TestRGWRateLimitGatewayRelease", tests.release_pairs()[0]
        for release, planned in (("", tests.pairs_of([name])), (pair, [pair])):
            result, output = run_plan(EVENT="workflow_dispatch", BASE="", HEAD_REPO="", DISCOVERY="false", DISCOVERY_LIMIT="10",
                                      TESTS=name, RELEASE=release, NETWORK="", SOURCE="pruned", RUNNER_LABEL="ubuntu-24.04")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual([job["release"] for job in json.loads(output["jobs"])], planned)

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

    def test_the_weekly_run_uses_the_build_that_only_arm64_needs(self):
        result, outputs = run_plan(EVENT="schedule", BASE="", DISCOVERY="")
        self.assertEqual(result.returncode, 0, result.stderr)
        matrix = json.loads(outputs["jobs"])
        self.assertEqual({job["runner"] for job in matrix}, {"ubuntu-24.04-arm"})
        self.assertFalse([job for job in matrix if job.get("discovery")])
        release = {job["release"] for job in matrix if "TestMultiClusterRBDSnapshotMirror" in job["tests"].split()} - {tests.RELEASES[0]}
        self.assertEqual(len(release), 1)
        self.assertEqual(tests.bug_tags(release.pop(), "aarch64"), "ceph_bug_76967")

    def test_the_newest_go_is_one_version(self):
        code = WORKFLOWS["code.yml"]
        newest = re.findall(r"^ +go-version: ([\d.x]+)$", jobs(code)["newest"], re.MULTILINE)
        scanned = re.findall(r"\{name: (.*?), go: (.*?)\}", jobs(code)["vulncheck"])
        self.assertEqual(newest, [dict(scanned)["latest Go"]])
        oldest = re.search(r"go-version:\n    default: '(.*)'", ACTIONS["setup-go"])[1]
        self.assertEqual(dict(scanned), {"latest patch of oldest Go": oldest, "latest Go": newest[0]})
        self.assertTrue((ROOT / "go.mod").read_text().split("\ngo ", 1)[1].startswith(oldest.removesuffix("x")))

    def test_a_change_that_can_break_the_go_ceph_programs_compiles_them(self):
        code = jobs(WORKFLOWS["code.yml"])
        script = textwrap.dedent(code["changes"].split("id: classify\n", 1)[1].split("run: |\n", 1)[1])
        for paths, compiled in ((["walkthrough/rbd/provision_test.go"], True), (["walkthrough/go.sum"], True),
                                (["internal/integration/goceph/probe/main_linux.go"], True), (["go.mod"], True),
                                (["ceph/run.go", "README.md"], True), (["internal/netem/netem.go"], True),
                                ([".github/scripts/tests.py"], True), ([], True),
                                (["ceph/run_test.go", "internal/tools/apinaming/main.go", "internal/integration/harness/images.go", "docs/README.md"], False),
                                (["scripts/desktop/setup.py", ".github/workflows/tests.yml"], False)):
            with self.subTest(paths=paths), tempfile.TemporaryDirectory() as directory:
                fake = Path(directory) / "git"  # prints the changed files
                fake.write_text("#!/bin/sh\nprintf '%s'\n" % "".join(path + "\\n" for path in paths))
                fake.chmod(0o755)
                output = Path(directory) / "output"
                output.touch()
                env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"], GITHUB_OUTPUT=str(output))
                subprocess.run(["bash", "-e", "-c", script], cwd=directory, env=env, check=True, capture_output=True)
                self.assertEqual("goceph=false" not in output.read_text(), compiled)
        # The weekly run has no list of changes, so nothing is left out.
        self.assertNotIn("github.event_name", code["goceph"])
        self.assertIn("      - run: make goceph-vet\n", code["goceph"])

    def test_the_newest_go_runs_weekly_and_not_for_pull_requests(self):
        job = jobs(WORKFLOWS["code.yml"])["newest"]
        self.assertIn("    if: github.event_name != 'pull_request'\n", job)
        self.assertIn("      - run: make vet\n", job)
        self.assertIn("go test -mod=readonly -short ./...\n", job)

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
        for name, text in ACTIONS.items():
            with self.subTest(name):
                self.assertNotRegex(text, r"actions/cache/save|actions/cache@|cache: true")

    def test_every_restored_cache_is_saved_by_a_workflow(self):
        saved = set().union(*(cache_keys("save", text) for text in WORKFLOWS.values()))
        restored = {(name, key) for name, text in {**WORKFLOWS, **ACTIONS}.items() for key in cache_keys("restore", text)}
        self.assertEqual(len(restored), 2)
        self.assertEqual({(name, key) for name, key in restored if key not in saved}, set())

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
