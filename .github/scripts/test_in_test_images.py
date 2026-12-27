"""Ryuk and test image preparation; never invokes Docker or Go."""

import argparse
import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import in_test_images as prepare
import run_image_matrix as matrix
import tag_scenarios


OLD = "quay.io/ceph/ceph:v20.2.3"
REAPER = "testcontainers/ryuk:0.14.0"
VAULT = "hashicorp/vault:1.21.4"
NETEM = matrix.REGISTRY + "netem:v1"
FALLBACK = "harness/services_integration.go:36"
TIMEOUT = 'Error response from daemon: Get "https://registry-1.docker.io/v2/": net/http: TLS handshake timeout\n'


class Engine:
    """The go and docker commands of one preparation, answered from fields."""

    def __init__(self, root):
        self.root = Path(root)
        module = self.root / "testcontainers-go@v0.44.0/internal/config"
        module.mkdir(parents=True)
        (module / "config.go").write_text('package config\n\nconst ReaperDefaultImage = "' + REAPER + '"\n')
        self.module = module.parents[1]
        self.analysis = []
        self.architecture = "x86_64"
        self.missing = set()
        self.pulls = {}
        self.commands = []

    def __call__(self, command, timeout):
        self.commands.append(command)
        if command[:3] == ["go", "run", "-mod=readonly"]:
            arguments = dict(zip(command[4::2], command[5::2]))
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "schema": prepare.ANALYSIS_SCHEMA, "package": arguments["-package"], "tags": arguments["-images"],
                "tests": arguments["-tests"].split(","), "images": self.analysis}), "")
        if command[:3] == ["go", "list", "-m"]:
            return subprocess.CompletedProcess(command, 0, str(self.module) + "\n", "")
        if command[:2] == ["docker", "info"]:
            return subprocess.CompletedProcess(command, 0, json.dumps({"OSType": "linux", "Architecture": self.architecture}), "")
        if command[:3] == ["docker", "image", "inspect"]:
            reference = command[-1]
            if reference in self.missing:
                return subprocess.CompletedProcess(command, 1, "[]", "Error: No such image: " + reference)
            return subprocess.CompletedProcess(command, 0, json.dumps([{
                "Id": "sha256:" + format(abs(hash(reference)), "x").rjust(64, "0")[:64], "Os": "linux",
                "Architecture": {"x86_64": "amd64", "aarch64": "arm64"}[self.architecture], "RepoDigests": []}]), "")
        if command[:2] == ["docker", "pull"]:
            reference = command[-1]
            results = self.pulls.get(reference) or [(0, "pulled\n")]
            code, output = results.pop(0) if len(results) > 1 else results[0]
            if code == 0:
                self.missing.discard(reference)
            return subprocess.CompletedProcess(command, code, output, "")
        raise AssertionError("unexpected command: %r" % command)


class PreparationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.engine = Engine(self.root)
        self.compile = self.root / "compile"
        self.compile_report("./internal/integration", ["TestAuthCiphers", "TestOther"])
        self.output = self.root / "test-images"

    def compile_report(self, package, tests, passed=True, goarch="amd64"):
        self.compile.mkdir(exist_ok=True)
        report = {"passed": passed, "profile": {"package": package, "tags": "integration,ci",
                                               "image_roles": "essential", "checker": "none"}}
        if passed:
            report["binary"] = {"tests": tests, "build_key": {"goos": "linux", "goarch": goarch}}
        (self.compile / "compile-report.json").write_text(json.dumps(report))

    def use(self, kind, reference="", tests=("TestAuthCiphers",), position="harness/x.go:1", role_fallback=None):
        use = {"kind": kind, "reference": reference, "declaration": "func X",
               "position": position, "tests": list(tests)}
        if role_fallback is not None:
            use["role_fallback"] = role_fallback
        self.engine.analysis.append(use)

    def run_preparation(self, tests="", release="20.2.6", layout="roles", discovery=False, diagnostic=False):
        arguments = argparse.Namespace(compile=self.compile, tests=tests, release=release, directory=self.output,
                                       discovery=discovery)
        sleeps = []
        environment = {"SCENARIO_IMAGE_LAYOUT": layout} if layout else {}
        if diagnostic:
            environment.update(CEPH_TEST_DIAGNOSTIC_RELEASE=release,
                               CEPH_TEST_ESSENTIAL_IMAGE="quay.io/ceph/ceph:v" + release)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = prepare.prepare(arguments, environ=environment,
                                   runner=self.engine, sleep=sleeps.append)
        self.sleeps = sleeps
        return code, json.loads((self.output / "summary.json").read_text())

    def references(self, summary):
        return [image["reference"] for image in summary["images"]]

    def test_aggregate_diagnostic_filters_before_analysis_and_keeps_release_prefix(self):
        eligible = ["TestMessengerClientProfileAddressFamilies", "TestMessengerClientProfileCRC"]
        self.compile_report("./internal/integration", eligible + ["TestMessengerClientProfileWithoutKeyTypes"])
        self.use("prefix", "quay.io/ceph/ceph:v", tests=eligible)
        for patch in range(9):
            release = f"17.2.{patch}"
            self.output = self.root / release
            self.engine.commands.clear()
            code, summary = self.run_preparation(release=release, diagnostic=True)
            self.assertEqual(code, 0, summary)
            self.assertEqual(summary["tests"], eligible)
            command = self.engine.commands[0]
            self.assertEqual(command[command.index("-tests") + 1], ",".join(eligible))
            self.assertIn("quay.io/ceph/ceph:v" + release, self.references(summary))

    def test_pinned_diagnostic_selection_never_launches_analysis(self):
        for name in ("TestCephFSAuthorizationIsolation", "TestRGWSinglePartMultipartNumberedRead",
                     "TestMessengerClientProfileWithoutKeyTypes", "TestAuthCiphersWithoutKeyTypeOption"):
            with self.subTest(name=name):
                self.output = self.root / name
                self.compile_report("./internal/integration", [name, "TestOther"])
                code, summary = self.run_preparation(name, release="18.2.8", diagnostic=True)
                self.assertNotEqual(code, 0)
                self.assertEqual(summary["classification"], "contract_inapplicable")
                self.assertIn(name, summary["error"])
                self.assertEqual(self.engine.commands, [])

    def test_diagnostic_still_refuses_an_unexpected_pin(self):
        self.use("image", OLD)
        code, summary = self.run_preparation(release="18.2.8", diagnostic=True)
        self.assertNotEqual(code, 0)
        self.assertIn("foreign diagnostic Ceph image", summary["error"])

    def test_reaper_and_named_images_are_prepared_and_the_role_fallback_is_skipped(self):
        self.use("image", OLD)
        self.use("image", matrix.DEFAULT_IMAGE, position="harness/services_integration.go:35", role_fallback=True)
        self.engine.missing |= {REAPER, OLD}
        code, summary = self.run_preparation()
        self.assertEqual(code, 0, summary)
        self.assertTrue(summary["passed"])
        self.assertEqual(summary["reaper"]["reference"], REAPER)
        self.assertEqual(self.references(summary), [OLD])
        self.assertEqual(summary["images"][0]["tests"], ["TestAuthCiphers"])
        self.assertRegex(summary["images"][0]["image_id"], r"^sha256:[0-9a-f]{64}$")
        self.assertEqual([item["reference"] for item in summary["skipped"]], [matrix.DEFAULT_IMAGE])
        self.assertEqual(sorted(summary["pulls"]), ["image-1", "reaper"])
        analysis = next(command for command in self.engine.commands if command[:2] == ["go", "run"])
        self.assertEqual(analysis[analysis.index("-tests") + 1], "TestAuthCiphers,TestOther")
        self.assertEqual(analysis[analysis.index("-with") + 1], ",".join(tag_scenarios.INTEGRATION_HARNESS))
        self.assertTrue((self.output / "pull-reaper.log").exists())

    def test_explicit_published_image_is_prepared_even_with_roles(self):
        for name, fallback in (("missing", None), ("explicit", False)):
            with self.subTest(flag=name):
                self.engine.analysis = []
                self.use("image", matrix.DEFAULT_IMAGE, role_fallback=fallback)
                self.output = self.root / ("published-" + name)
                code, summary = self.run_preparation()
                self.assertEqual(code, 0, summary)
                self.assertEqual(self.references(summary), [matrix.DEFAULT_IMAGE])
                self.assertEqual(summary["skipped"], [])

    def test_role_fallback_provenance_flag_requires_a_boolean(self):
        for index, value in enumerate(("true", 1, None)):
            with self.subTest(value=value):
                self.engine.analysis = []
                self.use("image", matrix.DEFAULT_IMAGE)
                self.engine.analysis[0]["role_fallback"] = value
                self.output = self.root / ("invalid-fallback-" + str(index))
                code, summary = self.run_preparation()
                self.assertEqual(code, 1)
                self.assertIn("invalid entry", summary["error"])
                self.assertNotIn("reaper", summary)

    def test_docker_only_job_prepares_ryuk_and_the_role_fallback(self):
        self.compile_report("./internal/dockerbridge", ["TestNetwork"])
        self.use("image", "busybox:1.37.0", tests=("TestNetwork",))
        self.use("image", matrix.DEFAULT_IMAGE, tests=("TestNetwork",), role_fallback=True)
        self.engine.missing.add(REAPER)
        code, summary = self.run_preparation(layout=None)
        self.assertEqual(code, 0, summary)
        self.assertEqual(self.references(summary), ["busybox:1.37.0", matrix.DEFAULT_IMAGE])
        self.assertEqual(summary["skipped"], [])
        analysis = next(command for command in self.engine.commands if command[:2] == ["go", "run"])
        self.assertNotIn("-with", analysis)

    def test_analysis_follows_the_binary_platform_and_refuses_another_engine(self):
        self.compile_report("./internal/integration", ["TestA"], goarch="arm64")
        self.engine.architecture = "aarch64"
        code, summary = self.run_preparation()
        self.assertEqual(code, 0, summary)
        self.assertEqual((summary["build_platform"], summary["platform"]), ("linux/arm64", "linux/arm64"))
        analysis = next(command for command in self.engine.commands if command[:2] == ["go", "run"])
        self.assertEqual((analysis[analysis.index("-goos") + 1], analysis[analysis.index("-goarch") + 1]),
                         ("linux", "arm64"))
        # An arm64 binary on an amd64 engine would run emulated.
        self.engine.architecture = "x86_64"
        self.output = self.root / "emulated"
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertIn("emulation is not native evidence", summary["error"])
        self.assertNotIn("reaper", summary)
        for key in ({"goos": "linux"}, {"goos": "darwin", "goarch": "arm64"}, {"goos": "linux", "goarch": "386"}):
            with self.subTest(build_key=key):
                report = json.loads((self.compile / "compile-report.json").read_text())
                report["binary"]["build_key"] = key
                (self.compile / "compile-report.json").write_text(json.dumps(report))
                self.output = self.root / ("platform-" + str(len(key)) + key.get("goarch", "none") + key["goos"])
                code, summary = self.run_preparation()
                self.assertEqual(code, 1)
                self.assertIn("no supported GOOS and GOARCH", summary["error"])

    def test_matrix_selection_narrows_the_analysed_tests(self):
        self.compile_report("./internal/integration", ["TestA", "TestB"])
        code, summary = self.run_preparation(tests="TestB")
        self.assertEqual(code, 0, summary)
        self.assertEqual(summary["tests"], ["TestB"])
        self.output = self.root / "other"
        code, summary = self.run_preparation(tests="TestC")
        self.assertEqual(code, 1)
        self.assertIn("not compiled", summary["error"])
        self.assertNotIn("reaper", summary)

    def test_run_time_prefix_is_the_official_image_of_the_release_by_tag(self):
        self.use("prefix", "quay.io/ceph/ceph:v")
        code, summary = self.run_preparation(release="19.2.8")
        self.assertEqual(code, 0, summary)
        tagged, _, digest = matrix.RELEASES["19.2.8"].partition("@")
        self.assertEqual(self.references(summary), [tagged])
        self.assertIn(digest, summary["images"][0]["note"])
        self.engine.analysis = []
        self.use("prefix", "ghcr.io/other/image:")
        self.output = self.root / "unknown"
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertIn("cannot name", summary["error"])

    def test_role_tags_that_a_test_names_are_prepared_by_tag(self):
        # A test that names role images itself, such as both releases of the
        # rolling upgrade, gets them by tag even when the job's own roles are
        # prepared: only the harness fallback is replaced.
        named = [matrix.role_tag("official", release, role)
                 for release in ("19.2.5", "20.2.4") for role in ("essential", "client")]
        for reference in named:
            self.use("image", reference)
        self.use("image", matrix.DEFAULT_IMAGE, position="harness/services_integration.go:35", role_fallback=True)
        self.engine.missing |= set(named)
        code, summary = self.run_preparation()
        self.assertEqual(code, 0, summary)
        self.assertEqual(sorted(self.references(summary)), sorted(named))
        self.assertEqual([item["reference"] for item in summary["skipped"]], [matrix.DEFAULT_IMAGE])
        pulled = [command[-1] for command in self.engine.commands if command[:2] == ["docker", "pull"]]
        self.assertEqual(sorted(reference for reference in pulled if reference in named), sorted(named))

    def test_a_retired_analysis_kind_is_refused(self):
        self.use("role-pins")
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertIn("invalid entry", summary["error"])

    def test_only_a_published_tag_is_replaced_as_the_role_fallback(self):
        # A fallback that is no published role tag, such as a digest of one
        # build or an image of another registry, is prepared as named.
        for index, reference in enumerate((matrix.role_repository("all") + "@sha256:" + "b" * 64,
                                           matrix.REGISTRY + "unknown:official-20.2.6",
                                           "ghcr.io/other/all:official-20.2.6")):
            with self.subTest(reference=reference):
                self.engine.analysis = []
                self.use("image", reference, role_fallback=True)
                self.output = self.root / ("fallback-" + str(index))
                code, summary = self.run_preparation()
                self.assertEqual(code, 0, summary)
                self.assertEqual(self.references(summary), [reference])
                self.assertEqual(summary["skipped"], [])

    def test_transport_failures_are_retried_and_classified(self):
        self.use("image", OLD)
        self.engine.missing |= {REAPER, OLD}
        self.engine.pulls[REAPER] = [(1, TIMEOUT), (0, "pulled\n")]
        self.engine.pulls[OLD] = [(1, TIMEOUT)]
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertEqual([record["exit_code"] for record in summary["pulls"]["reaper"]], [1, 0])
        self.assertEqual(len(summary["pulls"]["image-1"]), 3)
        self.assertEqual(self.sleeps, [10, 10, 30])
        self.assertEqual(summary["classification"], "registry-transport")
        self.assertEqual(summary["registry_failure"]["image"], "image-1")
        self.assertEqual(summary["registry_failure"]["reference"], OLD)
        self.assertEqual(summary["registry_failure"]["phase"], "registry")
        self.assertFalse(summary["passed"])

    def test_registry_refusal_is_not_retried(self):
        self.engine.missing.add(REAPER)
        self.engine.pulls[REAPER] = [(1, "Error response from daemon: manifest unknown\n")]
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertEqual(len(summary["pulls"]["reaper"]), 1)
        self.assertNotIn("classification", summary)
        self.assertEqual(self.sleeps, [])

    def test_sample_reuses_only_exact_prepared_ceph_references(self):
        current = "quay.io/ceph/ceph:v19.2.3"
        self.use("prefix", "quay.io/ceph/ceph:v")
        self.use("image", current)
        self.use("image", "hashicorp/vault:1.21.4")
        planned, skipped = prepare.plan_images(self.engine.analysis, "19.2.3", True, True, (current,))
        self.assertEqual([x["reference"] for x in planned], ["hashicorp/vault:1.21.4"])
        self.assertEqual([x["reference"] for x in skipped], [current, current])
        with self.assertRaisesRegex(ValueError, "differs from prepared"):
            prepare.plan_images(self.engine.analysis, "19.2.3", True, True, ("quay.io/ceph/ceph:v19.2.2",))
        with self.assertRaisesRegex(ValueError, "discovery contract"):
            prepare.plan_images(self.engine.analysis, "19.2.3", True, True)

    def test_discovery_prepares_helper_images_beside_the_aggregate(self):
        # The recorded rgw_fixtures and cephfs_mirror_path_fault analyses on
        # supported and historical aggregate cells: Vault and the netem
        # extension hold no Ceph, and the harness fallback stays replaced.
        for release in ("19.2.8", "20.2.6", "20.2.3", "19.2.4", "19.2.5", "20.2.4"):
            with self.subTest(release=release):
                self.engine.analysis = []
                self.use("image", matrix.DEFAULT_IMAGE, position=FALLBACK, role_fallback=True)
                self.use("image", VAULT, position="rgw/rgw_protocol_backends_integration_helpers_test.go:420")
                self.use("image", NETEM, position="harness/network_delay_integration_helpers.go:16")
                self.engine.missing |= {VAULT, NETEM}
                self.output = self.root / ("discovery-" + release)
                code, summary = self.run_preparation(release=release, discovery=True)
                self.assertEqual(code, 0, summary)
                self.assertEqual(self.references(summary), [VAULT, NETEM])
                self.assertEqual([item["reference"] for item in summary["skipped"]], [matrix.DEFAULT_IMAGE])
                self.assertNotIn("classification", summary)

    def test_discovery_refuses_a_ceph_image_of_another_release_or_source(self):
        refused = {"upstream tag": "quay.io/ceph/ceph:v19.2.2",
                   "role tag": matrix.role_tag("official", "19.2.5", "essential"),
                   "aggregate tag": matrix.DEFAULT_IMAGE,
                   "registry digest": matrix.role_repository("all") + "@sha256:" + "c" * 64}
        for name, reference in refused.items():
            for fallback in (None, False):
                with self.subTest(use=name, role_fallback=fallback):
                    self.engine.analysis = []
                    self.use("image", VAULT)
                    self.use("image", reference, position="pkg/upgrade.go:9", role_fallback=fallback)
                    self.output = self.root / ("refused-" + name.replace(" ", "-") + "-" + str(fallback))
                    code, summary = self.run_preparation(release="19.2.8", discovery=True)
                    self.assertEqual(code, 1)
                    self.assertEqual(summary["classification"], "contract_inapplicable")
                    self.assertIn(reference + " (pkg/upgrade.go:9)", summary["error"])
                    self.assertNotIn("reaper", summary)
                    self.assertFalse(any(c[:2] == ["docker", "pull"] for c in self.engine.commands))
        # A run-time prefix would name the release's image from another source.
        self.engine.analysis = []
        self.use("prefix", "quay.io/ceph/ceph:v")
        self.output = self.root / "refused-prefix"
        code, summary = self.run_preparation(release="19.2.5", discovery=True)
        self.assertEqual(code, 1)
        self.assertEqual(summary["classification"], "contract_inapplicable")

    def test_an_unavailable_helper_is_a_preparation_failure_not_a_refusal(self):
        self.use("image", matrix.DEFAULT_IMAGE, position=FALLBACK, role_fallback=True)
        self.use("image", VAULT)
        self.engine.missing |= {VAULT}
        self.engine.pulls[VAULT] = [(1, "Error response from daemon: manifest unknown\n")]
        code, summary = self.run_preparation(release="20.2.3", discovery=True)
        self.assertEqual(code, 1)
        # The receipt keeps the refused helper pull and its exit code.
        self.assertNotIn("classification", summary)
        self.assertEqual(summary["commands"][-1]["argv"][-1], VAULT)
        self.assertEqual(summary["commands"][-1]["exit_code"], 1)
        self.assertEqual(summary["error"], "image-1 image pull failed (exit 1)")
        self.engine.pulls[VAULT] = [(1, TIMEOUT)]
        self.output = self.root / "helper-transport"
        code, summary = self.run_preparation(release="20.2.3", discovery=True)
        self.assertEqual(code, 1)
        self.assertEqual(summary["classification"], "registry-transport")
        self.assertEqual(summary["registry_failure"]["reference"], VAULT)

    def test_discovery_refuses_an_uncatalogued_patch(self):
        code, summary = self.run_preparation(release="19.2.99", discovery=True)
        self.assertEqual(code, 1)
        self.assertIn("unknown discovery patch", summary["error"])

    def test_ceph_dependency_names_the_ceph_repositories_only(self):
        for reference in ("quay.io/ceph/ceph:v20.2.4", "quay.io/ceph/ceph@sha256:" + "d" * 64,
                          matrix.role_tag("debian", "21.2.0", "rgw"), matrix.role_repository("mgr-modules"),
                          matrix.role_repository("all") + "@sha256:" + "d" * 64):
            self.assertTrue(prepare.ceph_dependency(reference), reference)
        for reference in (VAULT, NETEM, matrix.REGISTRY + "clock:v1", "busybox:1.37.0",
                          "localhost:5000/ceph", "ghcr.io/other/all:official-20.2.4"):
            self.assertFalse(prepare.ceph_dependency(reference), reference)

    def test_receipts_and_analysis_are_validated(self):
        self.compile_report("./internal/integration", [], passed=False)
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertIn("no built binary", summary["error"])
        self.compile_report("./internal/integration", ["TestA"])
        self.engine.analysis = [{"kind": "other", "tests": []}]
        self.output = self.root / "invalid"
        code, summary = self.run_preparation()
        self.assertEqual(code, 1)
        self.assertIn("invalid entry", summary["error"])

    def test_reaper_reference_needs_a_single_constant(self):
        self.assertEqual(prepare.reaper_reference(str(self.engine.module) + "\n"), REAPER)
        for source in ("", 'const ReaperDefaultImage = "testcontainers/ryuk"\n',
                       'const ReaperDefaultImage = "a:1"\nconst ReaperDefaultImage = "b:2"\n'):
            with self.subTest(source=source):
                (self.engine.module / prepare.REAPER_SOURCE).write_text("package config\n" + source)
                with self.assertRaisesRegex(ValueError, "ReaperDefaultImage"):
                    prepare.reaper_reference(str(self.engine.module))
        with self.assertRaisesRegex(ValueError, "no module directory"):
            prepare.reaper_reference("relative\n")


class WorkflowTests(unittest.TestCase):
    def test_every_runtime_job_prepares_test_images_before_the_native_step(self):
        text = (prepare.ROOT / ".github/workflows/tagged-runtime.yml").read_text()
        step = text.index("      - name: Prepare Ryuk and the test images\n")
        native = text.index("      - name: Native assertions and completion proof\n")
        roles = text.index("      - name: Resolve native published Ceph roles\n")
        self.assertLess(roles, step)
        self.assertLess(step, native)
        block = text[step:text.index("      - name:", step + 1)]
        self.assertNotIn("if:", block)
        self.assertIn("python3 .github/scripts/in_test_images.py --compile artifacts/scenario/compile", block)
        self.assertIn("SCENARIO_TEST_IMAGES_OUTCOME: ${{ steps.test_images.outcome }}", text)


if __name__ == "__main__":
    unittest.main()
