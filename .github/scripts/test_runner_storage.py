import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest


SPEC = importlib.util.spec_from_file_location("runner_storage", Path(__file__).with_name("runner_storage.py"))
storage = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(storage)

GIB = 1 << 30


def statvfs(total, avail, files=1000, ffree=900):
    """An os.statvfs_result-shaped value with 4 KiB fragments."""
    return os.statvfs_result((4096, 4096, total // 4096, avail // 4096, avail // 4096, files, ffree, ffree, 0, 255))


class Docker:
    def __init__(self, root="/var/lib/docker"):
        self.root, self.calls = root, []
        self.df = [{"Type": "Images", "TotalCount": "3", "Active": "0", "Size": "2.1GB", "Reclaimable": "2.1GB"},
                   {"Type": "Containers", "TotalCount": "0", "Active": "0", "Size": "0B", "Reclaimable": "0B"}]

    def __call__(self, command, timeout=None):
        self.calls.append(command)
        if command[:2] == ["docker", "info"]:
            return self.root + "\n"
        if command[:3] == ["docker", "system", "df"]:
            return "".join(json.dumps(row) + "\n" for row in self.df)
        if command[:2] == ["sudo", "rm"]:
            return ""
        raise AssertionError("unexpected command: %r" % command)


class FilesystemTests(unittest.TestCase):
    def test_the_share_is_floored_like_the_mons(self):
        fs = storage.filesystem("/x", lambda path: statvfs(72 * GIB, int(72 * GIB * 0.139)))
        self.assertEqual(fs["available_percent"], 13)
        self.assertTrue(fs["below_mon_warn"])
        self.assertFalse(fs["below_mon_crit"])
        fs = storage.filesystem("/x", lambda path: statvfs(100 * GIB, 30 * GIB))
        self.assertEqual(fs["available_percent"], 30)
        self.assertFalse(fs["below_mon_warn"])

    def test_an_empty_filesystem_is_refused(self):
        with self.assertRaises(ValueError):
            storage.filesystem("/x", lambda path: statvfs(0, 0))


class RecordTests(unittest.TestCase):
    def test_a_receipt_per_phase(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Docker()
            report = storage.record(directory, "images", docker, lambda path: statvfs(72 * GIB, 20 * GIB))
            saved = json.loads((Path(directory) / "storage-images.json").read_text())
            self.assertEqual(saved["filesystem"]["path"], "/var/lib/docker")
            self.assertEqual(saved["docker"]["Images"]["Size"], "2.1GB")
            self.assertEqual(report["filesystem"]["available_percent"], 27)
            # A second receipt of one phase never replaces the first.
            with self.assertRaises(FileExistsError):
                storage.record(directory, "images", docker, lambda path: statvfs(72 * GIB, 10 * GIB))
            self.assertEqual(json.loads((Path(directory) / "storage-images.json").read_text())["filesystem"]["available_percent"], 27)

    def test_phase_names_and_engine_answers_are_checked(self):
        with tempfile.TemporaryDirectory() as directory:
            for phase in ("free", "Upper", "../x", ""):
                with self.assertRaises(ValueError, msg=phase):
                    storage.record(directory, phase, Docker(), lambda path: statvfs(GIB, GIB))
            with self.assertRaises(ValueError):
                storage.record(directory, "after", Docker(root="relative"), lambda path: statvfs(GIB, GIB))
            docker = Docker()
            docker.df.append(dict(docker.df[0]))
            with self.assertRaises(ValueError):
                storage.record(directory, "after", docker, lambda path: statvfs(GIB, GIB))


class FreeTests(unittest.TestCase):
    def test_only_a_github_hosted_runner_is_freed(self):
        with tempfile.TemporaryDirectory() as directory:
            for environ in ({}, {"RUNNER_ENVIRONMENT": "self-hosted"}):
                docker = Docker()
                with self.assertRaises(RuntimeError):
                    storage.free(directory, environ, docker, lambda path: statvfs(GIB, GIB), lambda path: True)
                self.assertFalse([c for c in docker.calls if c[0] == "sudo"])
                with self.assertRaises(RuntimeError):
                    storage.free(directory, environ, docker, lambda path: statvfs(GIB, GIB),
                                 lambda path: True, supplemental=True)
                self.assertFalse([c for c in docker.calls if c[0] == "sudo"])

    def test_removes_only_the_listed_directories_that_exist(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Docker()
            sizes = iter([statvfs(72 * GIB, 9 * GIB), statvfs(72 * GIB, 40 * GIB)])
            present = {"/usr/local/lib/android", "/opt/ghc"}
            report = storage.free(directory, {"RUNNER_ENVIRONMENT": "github-hosted"}, docker,
                                  lambda path: next(sizes), present.__contains__, iter([0, 42]).__next__)
            removals = [c for c in docker.calls if c[0] == "sudo"]
            self.assertEqual(removals, [["sudo", "rm", "-rf", "--one-file-system", "/usr/local/lib/android", "/opt/ghc"]])
            self.assertEqual(report["removed"], ["/usr/local/lib/android", "/opt/ghc"])
            self.assertEqual((report["before"]["available_percent"], report["filesystem"]["available_percent"]), (12, 55))
            self.assertTrue((Path(directory) / "storage-free.json").exists())

    def test_unused_sdks_are_reclaimed_without_removing_required_tools(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Docker()
            unused = {"/usr/share/swift", "/usr/local/share/powershell",
                      "/opt/microsoft/powershell", "/usr/local/share/vcpkg"}
            # Both used and unused tools exist. Only the fixed unused SDK roots
            # may reach rm; no wildcard or tool-cache parent may be removed.
            used = {"/opt/hostedtoolcache/Go", "/usr/bin/python3", "/usr/local/bin",
                    "/var/lib/docker", "/var/lib/containerd", "/opt/runner"}
            report = storage.free(directory, {"RUNNER_ENVIRONMENT": "github-hosted"}, docker,
                                  lambda path: statvfs(72 * GIB, 40 * GIB),
                                  (unused | used).__contains__, supplemental=True)
            self.assertEqual(set(report["removed"]), unused)
            self.assertTrue((Path(directory) / "storage-free-supplemental.json").exists())
            self.assertFalse((Path(directory) / "storage-free.json").exists())
            self.assertEqual([c for c in docker.calls if c[0] == "sudo"],
                             [["sudo", "rm", "-rf", "--one-file-system",
                               *[p for p in storage.SUPPLEMENTAL if p in unused]]])

    def test_nothing_present_removes_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Docker()
            storage.free(directory, {"RUNNER_ENVIRONMENT": "github-hosted"}, docker,
                         lambda path: statvfs(GIB, GIB), lambda path: False)
            self.assertFalse([c for c in docker.calls if c[0] == "sudo"])

    def test_every_listed_directory_is_absolute_and_outside_docker(self):
        for path in storage.PREINSTALLED + storage.SUPPLEMENTAL:
            self.assertTrue(path.startswith("/") and ".." not in path, path)
            self.assertFalse(path.startswith("/var/lib/docker"), path)



# A decision fixture supplies explicit filesystem observations; it never
# invokes Docker, removes runner directories or allocates pressure space.
def snapshot(available, total=100 * GIB, verified=True, other=None):
    def fs(device, avail, metadata=True):
        return {"device": device, "paths": ["/docker" if metadata else "/images"], "docker_root": metadata,
                "available_bytes": avail, "total_bytes": total, "free_inodes": 1000000}
    rows = [fs(1, available)]
    if other is not None:
        rows.append(fs(2, other, False))
    return {"layout": {"verified": verified, "reasons": []}, "filesystems": rows,
            "engine": {"platform": "linux/amd64", "architecture": "x86_64"}}


BUDGET = {"runtime_bytes": 4 * GIB, "image_prepare_bytes": 8 * GIB, "minimum_free_inodes": 100000,
          "platform": "linux/amd64"}


class PreparationTests(unittest.TestCase):
    def test_sufficient_space_skips_without_calling_reclamation(self):
        with tempfile.TemporaryDirectory() as directory:
            report = storage.prepare(directory, BUDGET, snapshot=lambda: snapshot(60 * GIB),
                                     reclaim=lambda: self.fail("must not reclaim"),
                                     reclaim_supplemental=lambda: self.fail("must not reclaim extra SDKs"))
            self.assertTrue(report["passed"])
            self.assertEqual((report["decision"], report["reclamation_seconds"]), ("skip", 0))
            self.assertEqual(report["headroom"]["requirements"][0]["required_bytes"], 42 * GIB)
            self.assertFalse((Path(directory) / "storage-free.json").exists())

    def test_unmeasured_allowances_apply_before_and_after_pulls(self):
        with tempfile.TemporaryDirectory() as directory:
            report = storage.prepare(directory, None, snapshot=lambda: snapshot(46 * GIB),
                                     reclaim=lambda: self.fail("enough space"))
            self.assertEqual((report["decision"], report["reason"], report["qualified"]),
                             ("skip", "conservative-headroom", False))
            self.assertTrue(report["passed"])
            ready = storage.ready(directory, None, snapshot=lambda: snapshot(38 * GIB - 1))
            self.assertFalse(ready["passed"])

    def test_low_space_unknown_work_and_unknown_layout_keep_cleanup(self):
        for budget, before, reason in ((BUDGET, snapshot(40 * GIB), "insufficient-headroom"),
                                       (None, snapshot(80 * GIB, other=45 * GIB), "insufficient-headroom"),
                                       (None, snapshot(80 * GIB, verified=False), "unknown-storage-layout"),
                                       (BUDGET, snapshot(80 * GIB, verified=False), "unknown-storage-layout")):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as directory:
                calls, states = [], iter([before, snapshot(65 * GIB)])
                def reclaim():
                    calls.append(True)
                    return {"seconds": 73, "removed": ["/usr/share/dotnet"]}
                report = storage.prepare(directory, budget, snapshot=lambda: next(states), reclaim=reclaim,
                                         reclaim_supplemental=lambda: self.fail("standard cleanup already suffices"))
                self.assertTrue(report["passed"])
                self.assertEqual((report["decision"], report["reason"]), ("reclaim", reason))
                self.assertEqual((calls, report["reclamation_seconds"]), ([True], 73))

    def test_another_engine_platform_cannot_use_an_amd64_cohort_budget(self):
        # The same free space that lets the amd64 cohort skip cleanup: on an
        # arm64 engine the budget is refused and the conservative path runs.
        arm = lambda available: dict(snapshot(available), engine={"platform": "linux/arm64", "architecture": "aarch64"})
        with tempfile.TemporaryDirectory() as directory:
            calls, states = [], iter([arm(60 * GIB), arm(60 * GIB)])
            report = storage.prepare(directory, BUDGET, snapshot=lambda: next(states),
                                     reclaim=lambda: calls.append(True) or {"seconds": 5, "removed": []},
                                     reclaim_supplemental=lambda: self.fail("standard cleanup already suffices"))
            self.assertTrue(report["passed"])
            self.assertEqual((report["qualified"], report["budget_refused"]), (False, "engine-platform-differs"))
            self.assertEqual((report["decision"], report["reason"], calls), ("reclaim", "unqualified-platform", [True]))
            self.assertEqual(report["headroom"]["qualification"], "conservative-minimum-only")
            ready = storage.ready(Path(directory) / "ready", BUDGET, snapshot=lambda: arm(60 * GIB))
            self.assertEqual((ready["budget_refused"], ready["headroom"]["qualification"]),
                             ("engine-platform-differs", "conservative-minimum-only"))
        with tempfile.TemporaryDirectory() as directory:
            ready = storage.ready(directory, BUDGET, snapshot=lambda: snapshot(60 * GIB))
            self.assertNotIn("budget_refused", ready)
            self.assertEqual(ready["headroom"]["qualification"], "measured-cohort")

    def test_headroom_lost_after_a_skip_fails_without_supplemental_deletion(self):
        with tempfile.TemporaryDirectory() as directory:
            states = iter([snapshot(60 * GIB), snapshot(40 * GIB)])
            report = storage.prepare(directory, BUDGET, snapshot=lambda: next(states),
                                     reclaim=lambda: self.fail("qualified initial space skips standard cleanup"),
                                     reclaim_supplemental=lambda: self.fail("no standard cleanup was attempted"))
            self.assertFalse(report["passed"])
            self.assertEqual(report["decision"], "skip")

    def test_unmeasured_small_runner_needs_both_cleanups(self):
        states = iter(snapshot(n, total=76887154688) for n in (12944617472, 36299243520, 40246015591))
        with tempfile.TemporaryDirectory() as directory:
            report = storage.prepare(directory, None, snapshot=lambda: next(states),
                                     reclaim=lambda: {"seconds": 80, "removed": ["standard"]},
                                     reclaim_supplemental=lambda: {"seconds": 10, "removed": ["extra"]})
            self.assertTrue(report["passed"])
            self.assertEqual(report["removed"], ["standard", "extra"])

    def test_smaller_hosted_filesystem_retains_the_qualified_budget(self):
        # Observed smaller hosted root filesystem and post-original-cleanup
        # boundary. Additional free space is a synthetic observation, not an
        # assertion about the installed size of any particular SDK.
        total, original_free = 76887154688, 36299243520
        budget = dict(BUDGET, runtime_bytes=8 * GIB)
        original = snapshot(original_free, total=total)
        required = storage.headroom(original, budget, True)["requirements"][0]["required_bytes"]
        self.assertEqual(required, 40246015591)
        self.assertFalse(storage.headroom(original, budget, True)["passed"])
        for available, passed in ((required - 1, False), (required, True),
                                  (original_free + 6 * GIB, True)):
            with self.subTest(available=available), tempfile.TemporaryDirectory() as directory:
                states = iter([snapshot(12944617472, total=total), original, snapshot(available, total=total)])
                report = storage.prepare(directory, budget, snapshot=lambda: next(states),
                                         reclaim=lambda: {"seconds": 80, "removed": ["/usr/share/dotnet"]},
                                         reclaim_supplemental=lambda: {"seconds": 10, "removed": ["/usr/share/swift"]})
                self.assertEqual(report["passed"], passed)
                self.assertEqual(report["decision"], "reclaim")
                self.assertEqual(report["supplemental_removed"], ["/usr/share/swift"])
                self.assertEqual(report["reclamation_seconds"], 90)
                self.assertEqual(report["after_standard"]["filesystems"][0]["available_bytes"], original_free)
                self.assertEqual(report["headroom"]["requirements"][0]["required_bytes"], required)
        # Sufficient bytes do not excuse inode pressure or a second filesystem.
        enough = snapshot(required, total=total)
        enough["filesystems"][0]["free_inodes"] = 99999
        self.assertFalse(storage.headroom(enough, budget, True)["passed"])
        separate = snapshot(required, total=total, other=original_free)
        self.assertFalse(storage.headroom(separate, budget, True)["passed"])
        with tempfile.TemporaryDirectory() as directory:
            self.assertFalse(storage.ready(directory, budget,
                                           snapshot=lambda: snapshot(required - 8 * GIB - 1, total=total))["passed"])
            # After actual image preparation only the image allowance drops.
            with tempfile.TemporaryDirectory() as ready_directory:
                self.assertTrue(storage.ready(ready_directory, budget,
                                              snapshot=lambda: snapshot(required - 8 * GIB, total=total))["passed"])

    def test_failed_post_cleanup_guard_preserves_failure_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            report = storage.prepare(directory, BUDGET, snapshot=lambda: snapshot(41 * GIB),
                                     reclaim=lambda: {"seconds": 1, "removed": []},
                                     reclaim_supplemental=lambda: {"seconds": 1, "removed": []})
            self.assertFalse(report["passed"])
            self.assertIn("insufficient", report["error"])
            self.assertFalse(json.loads((Path(directory) / "storage-prepare.json").read_text())["passed"])

    def test_separate_filesystem_and_inode_pressure_cannot_borrow_mon_space(self):
        observed = snapshot(90 * GIB, other=11 * GIB)
        result = storage.headroom(observed, BUDGET, True)
        self.assertFalse(result["passed"])
        self.assertFalse(result["requirements"][1]["passed"])
        observed["filesystems"][1]["available_bytes"] = 90 * GIB
        observed["filesystems"][1]["free_inodes"] = 99999
        self.assertFalse(storage.headroom(observed, BUDGET, True)["passed"])

    def test_always_is_a_control_and_post_image_check_uses_runtime_reserve(self):
        with tempfile.TemporaryDirectory() as directory:
            calls = []
            report = storage.prepare(directory, BUDGET, "always", snapshot=lambda: snapshot(90 * GIB),
                                     reclaim=lambda: calls.append(1) or {"seconds": 3, "removed": []})
            self.assertTrue(report["passed"])
            self.assertEqual(calls, [1])
            ready = storage.ready(directory, BUDGET, snapshot=lambda: snapshot(34 * GIB))
            self.assertTrue(ready["passed"])
            self.assertEqual(ready["headroom"]["image_prepare_bytes"], 0)
            with tempfile.TemporaryDirectory() as failed:
                self.assertFalse(storage.ready(failed, BUDGET, snapshot=lambda: snapshot(33 * GIB))["passed"])

    def test_supplemental_pressure_is_bounded_and_reserved_above_the_mon_floor(self):
        budget = dict(BUDGET, runtime_bytes=8 * GIB)
        observed = snapshot(100 * GIB, total=144 * GIB)
        amount = storage.pressure_size(observed, budget, supplemental=True)
        requirement = storage.headroom(observed, budget, True)["requirements"][0]["required_bytes"]
        self.assertEqual(observed["filesystems"][0]["available_bytes"] - amount, requirement - 4 * GIB)
        self.assertLessEqual(amount, 64 * GIB)
        for available in (45 * GIB, 140 * GIB):
            with self.assertRaises(RuntimeError):
                storage.pressure_size(snapshot(available, total=144 * GIB), budget, supplemental=True)
        # An invalid/unqualified host must fail before invoking even the setup
        # cleanup, independently of any synthetic filesystem observation.
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"RUNNER_ENVIRONMENT": "self-hosted"}):
            report = storage.prepare(directory, budget, "pressure-supplemental", snapshot=lambda: observed,
                                     reclaim=lambda: self.fail("must not preclean a shared host"))
            self.assertFalse(report["passed"])

    def test_pressure_is_bounded_above_ceph_floor_and_cleanup_requires_ownership(self):
        self.assertEqual(storage.pressure_size(snapshot(60 * GIB), BUDGET), 19 * GIB)
        for available in (41 * GIB, 90 * GIB):
            with self.assertRaises(RuntimeError):
                storage.pressure_size(snapshot(available), BUDGET)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "qualification-pressure.bin"
            path.write_bytes(b"owned test allocation")
            with self.assertRaises(RuntimeError):
                storage.release_pressure(directory)
            self.assertTrue(path.exists())
            identity = path.stat()
            marker = Path(directory) / "storage-pressure.json"
            marker.write_text(json.dumps({"device": identity.st_dev, "inode": identity.st_ino + 1}))
            with self.assertRaises(RuntimeError):
                storage.release_pressure(directory)
            marker.write_text(json.dumps({"device": identity.st_dev, "inode": identity.st_ino}))
            storage.release_pressure(directory)
            self.assertFalse(path.exists())
            storage.release_pressure(directory)


class SnapshotTests(unittest.TestCase):
    def test_socket_linked_containerd_split_device_requires_mon_floor_in_both_phases(self):
        from types import SimpleNamespace
        from test_runner_storage_layout import DOCKER, MOUNTS, ReadOnlyHost

        # Literal discovery/stat answers reproduce separate metadata and
        # writable-snapshot devices without allocating space or running Docker.
        host = ReadOnlyHost(processes="containerd --root /snapshots --address /run/containerd.sock",
                            paths=["/snapshots"], files={"/proc/self/mountinfo": MOUNTS +
                                "2 1 8:2 / /snapshots rw - ext4 /dev/snapshot rw\n"})
        info = {"DockerRootDir": DOCKER, "OSType": "linux", "Architecture": "x86_64",
                "Driver": "overlayfs", "DriverStatus": [["driver-type", "io.containerd.snapshotter.v1"]],
                "Containerd": {"Address": "/run/containerd.sock"}}
        def run(command):
            if command[:2] == ["docker", "info"]:
                return json.dumps(info)
            if command == ["docker", "context", "inspect"]:
                return json.dumps([{"Endpoints": {"docker": {"Host": "unix:///var/run/docker.sock"}}}])
            return host.run(command)
        def observe():
            return storage.storage_snapshot(
                run, lambda path: statvfs(100 * GIB, (available if path == "/snapshots" else 80) * GIB,
                                         files=1000000, ffree=900000),
                lambda path: SimpleNamespace(st_dev=2 if path == "/snapshots" else 1), {},
                lambda data, runner: host.discover(**data))

        for available in (20, 33, 34, 41, 42):
            with self.subTest(snapshot_available_gib=available), tempfile.TemporaryDirectory() as directory:
                observed = observe()
                self.assertTrue(observed["layout"]["verified"], observed["layout"])
                self.assertEqual(len(observed["filesystems"]), 2)
                calls = []
                prepared = storage.prepare(Path(directory) / "prepare", BUDGET, snapshot=observe,
                                           reclaim=lambda: calls.append("fixed cleanup") or {"seconds": 1, "removed": []})
                self.assertEqual(prepared["decision"], "skip" if available >= 42 else "reclaim")
                self.assertEqual(prepared["passed"], available >= 42)
                self.assertEqual(calls, [] if available >= 42 else ["fixed cleanup"])
                self.assertEqual([r["required_bytes"] for r in prepared["headroom"]["requirements"]], [42 * GIB] * 2)
                ready = storage.ready(Path(directory) / "ready", BUDGET, snapshot=observe)
                self.assertEqual(ready["passed"], available >= 34)
                self.assertEqual([r["required_bytes"] for r in ready["headroom"]["requirements"]], [34 * GIB] * 2)

    def test_only_a_measured_engine_platform_verifies_the_layout(self):
        from types import SimpleNamespace
        def observe(architecture):
            def run(command):
                if command[:2] == ["docker", "info"]:
                    return json.dumps({"DockerRootDir": "/docker", "OSType": "linux", "Architecture": architecture})
                return json.dumps([{"Endpoints": {"docker": {"Host": "unix:///var/run/docker.sock"}}}])
            return storage.storage_snapshot(run, lambda path: statvfs(100 * GIB, 80 * GIB),
                                            lambda path: SimpleNamespace(st_dev=1), {},
                                            lambda info, runner: {"roots": ["/docker"], "verified": True, "reasons": []})
        for architecture, platform, verified in (("x86_64", "linux/amd64", True), ("aarch64", "linux/arm64", False),
                                                 ("arm64", "linux/arm64", False), ("riscv64", "linux/riscv64", False)):
            with self.subTest(architecture=architecture):
                observed = observe(architecture)
                self.assertEqual(observed["engine"]["platform"], platform)
                self.assertEqual(observed["engine"]["architecture"], architecture)
                self.assertEqual(observed["layout"]["verified"], verified)
                self.assertEqual("docker-platform-not-qualified" in observed["layout"]["reasons"], not verified)

    def test_devices_are_deduplicated_and_remote_context_cannot_authorize_skip(self):
        from types import SimpleNamespace
        def run(command):
            if command[:2] == ["docker", "info"]:
                return json.dumps({"DockerRootDir": "/docker", "OSType": "linux", "Architecture": "x86_64"})
            return json.dumps([{"Endpoints": {"docker": {"Host": endpoint}}}])
        def layout(info, runner):
            return {"roots": ["/docker", "/volumes", "/images"], "verified": True, "reasons": []}
        def stat(path):
            return SimpleNamespace(st_dev=2 if path == "/images" else 1)
        for endpoint, verified in (("unix:///var/run/docker.sock", True), ("ssh://remote", False)):
            observed = storage.storage_snapshot(run, lambda path: statvfs(100 * GIB, 80 * GIB), stat, {}, layout)
            self.assertEqual(observed["layout"]["verified"], verified)
            self.assertEqual(len(observed["filesystems"]), 2)
            self.assertEqual(observed["filesystems"][0]["paths"], ["/docker", "/volumes"])
            self.assertTrue(observed["filesystems"][0]["docker_root"])
            self.assertFalse(observed["filesystems"][1]["docker_root"])


class QualificationTests(unittest.TestCase):
    def test_compiled_workload_matches_and_changes_expire_it(self):
        import hashlib
        import copy
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".github").mkdir()
            (root / "compile").mkdir()
            sources = {"fixture.go": "synthetic-source-hash", "go.mod": "modules", "go.sum": "sums"}
            build = {"passed": True, "profile": {"id": "short-watch", "package": "./internal/integration", "image_roles": "essential,client", "sources": ["fixture.go"]},
                     "binary": {"tests": ["TestWatcher"], "sources": sources,
                                "build_key": {"goos": "linux", "goarch": "amd64", "tags": "ci,watch"}}}
            budget = dict(BUDGET, profile="short-watch", package="./internal/integration", tests=["TestWatcher"],
                          roles="essential,client", releases=["20.2.4"], platform="linux/amd64", tags="ci,watch",
                          sources_sha256=hashlib.sha256(json.dumps(sources, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
            catalog_file = root / ".github/runner-storage.json"
            catalog = {"schema": 2, "profiles": [budget]}
            catalog_file.write_text(json.dumps(catalog))
            compile_file = root / "compile/compile-report.json"
            def check(value, release="20.2.4", roles="essential,client", **kwargs):
                compile_file.write_text(json.dumps(value))
                return storage.qualification(root / "compile", release, roles, root=root, **kwargs)
            self.assertIsNotNone(check(build))
            unrelated = copy.deepcopy(build)
            unrelated["binary"]["sources"]["unrelated-library.go"] = "changed"
            self.assertIsNotNone(check(unrelated))
            # The role images are the release's published tags: no image
            # digest is part of the cohort, but its release and roles are.
            self.assertIsNone(check(build, release="21.2.0"))
            self.assertIsNone(check(build, roles="essential,client,rgw"))
            self.assertIsNone(check(build, roles="essential"))
            # What a republished tag may cost is bounded instead: the
            # allowance before the pull, and after it the headroom that the
            # images actually pulled left for the workload.
            allowed = check(build)
            floor = 30 * GIB + allowed["runtime_bytes"]
            self.assertTrue(storage.headroom(snapshot(floor + allowed["image_prepare_bytes"]), allowed, True)["passed"])
            self.assertFalse(storage.headroom(snapshot(floor + allowed["image_prepare_bytes"] - 1), allowed, True)["passed"])
            self.assertTrue(storage.ready(root / "ready-enough", allowed, snapshot=lambda: snapshot(floor))["passed"])
            self.assertFalse(storage.ready(root / "ready-short", allowed, snapshot=lambda: snapshot(floor - 1))["passed"])
            self.assertIsNone(check(build, tests="TestOther"))
            for field, value in (("sources", {"fixture.go": "changed"}), ("tests", ["TestWatcher", "TestNew"])):
                changed = copy.deepcopy(build)
                changed["binary"][field] = value
                self.assertIsNone(check(changed))
            for key, value in (("goarch", "arm64"), ("tags", "different")):
                changed = copy.deepcopy(build)
                changed["binary"]["build_key"][key] = value
                self.assertIsNone(check(changed))
            # A second profile gets its own allowance; it cannot inherit
            # the first workload's budget or qualify an ambiguous catalog.
            other = copy.deepcopy(budget)
            other.update(profile="short-other", runtime_bytes=8 * GIB)
            catalog["profiles"].append(other)
            catalog_file.write_text(json.dumps(catalog))
            changed = copy.deepcopy(build)
            changed["profile"]["id"] = "short-other"
            qualified = check(changed)
            self.assertEqual(qualified["runtime_bytes"], 8 * GIB)
            self.assertFalse(storage.headroom(snapshot(37 * GIB), qualified, False)["passed"])
            self.assertTrue(storage.headroom(snapshot(38 * GIB), qualified, False)["passed"])
            self.assertFalse(storage.headroom(snapshot(45 * GIB), qualified, True)["passed"])
            self.assertTrue(storage.headroom(snapshot(46 * GIB), qualified, True)["passed"])
            changed["profile"]["id"] = "unknown-profile"
            self.assertIsNone(check(changed))
            catalog["profiles"].append(copy.deepcopy(budget))
            catalog_file.write_text(json.dumps(catalog))
            self.assertIsNone(check(build))
            catalog["profiles"].pop()
            # A helper edit expires only the workload that pins it.
            other["helper_sources"] = ["workload-helper.go"]
            changed = copy.deepcopy(build)
            changed["profile"]["id"] = "short-other"
            changed["binary"]["sources"]["workload-helper.go"] = "helper-v1"
            projected = {**sources, "workload-helper.go": "helper-v1"}
            other["sources_sha256"] = hashlib.sha256(json.dumps(projected, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            catalog_file.write_text(json.dumps(catalog))
            self.assertIsNotNone(check(changed))
            changed["binary"]["sources"]["workload-helper.go"] = "helper-v2"
            self.assertIsNone(check(changed))
            changed["binary"]["sources"]["workload-helper.go"] = "helper-v1"
            other["max_parallel_fixtures"] = 2
            catalog_file.write_text(json.dumps(catalog))
            for parallel in ("", "1", "2", "+2"):
                self.assertIsNotNone(check(changed, environ={"CEPH_TEST_PARALLEL": parallel}))
            for parallel in ("0", "3", "-1", "invalid", " 2", "٢"):
                self.assertIsNone(check(changed, environ={"CEPH_TEST_PARALLEL": parallel}))
            self.assertIsNotNone(check(build, environ={"CEPH_TEST_PARALLEL": "3"}))

    def test_missing_receipts_or_budget_are_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertIsNone(storage.qualification(Path(directory), "20.2.4", "essential,client", root=Path(directory)))

if __name__ == "__main__":
    unittest.main()
