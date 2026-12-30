import json
from pathlib import Path
import tempfile
import unittest

from archive_audit import audit
from failed_archive_proof import TEST, verify


def write(path, value):
    path.write_text(json.dumps(value))
    return {"name": path.name, "bytes": path.stat().st_size}


def ordinary(root, mode):
    root.mkdir(parents=True)
    files, collectors, checks = [], [], []
    for name in ("diagnostics", "crash-metadata"):
        data = {"schema_version": 1, "complete": True}
        if name == "diagnostics":
            osd = {"id": "osd", "state": {"started_at": "start"}}
            status = {"fsid": "test", "osdmap": {"num_osds": 1}}
            data["artifacts"] = [{"kind": "container-inspect", "role": "osd", "name": "0", "data": json.dumps(osd)},
                                 {"kind": "ceph", "name": "status", "data": json.dumps(status)}]
        else:
            data["containers"] = [{"role": "osd", "name": "0", "container_id": "osd", "started_at": "start"}]
        entry = write(root / (name + ".json"), data)
        files.append(entry)
        collectors.append({"name": name, "file": entry["name"], "reported": True, "complete": True})
    if mode == "verification":
        checks.append({"name": "verification absent-crash-control", "error": "missing crash"})
        result = {"name": "required-but-absent", "required": True, "matched": 0, "satisfied": False}
        files.append(write(root / "verification-1-absent-crash-control.json", {
            "outcome": "unexpected", "crashes": {"outcome": "unexpected", "expectations": [result]}}))
    target = {"name": "debug_osd", "daemon": "osd.0", "generation": "osd@start", "prior": "0/0"}
    window = {"sequence": 1, "archive": {"phase": "before-cleanup", "present": True,
              "receipt": dict(target, state="applied-verified", applied="1/1")},
              "final": {"phase": "after-cleanup", "present": True,
              "receipt": dict(target, state="restored-verified", restored="0/0")}}
    return {"schema_version": 1, "test": TEST + "/" + mode, "scenario": "failure-archive-proof/" + mode,
            "phase": "before-cleanup", "final": True, "execution": {"id": mode},
            "trigger": {"test_failed": mode == "assertion", "check_failed": mode == "verification"},
            "cleanups": [{"name": "restore controlled debug window"}], "checks": checks,
            "termination": {"name": "terminate"}, "files": files, "collectors": collectors,
            "archive": {"retained": True, "complete": True, "cluster_closed": False}, "debug_windows": [window]}


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.job = Path(directory.name)
        write(self.job / "results.json", {"tests": TEST, "results": {TEST: {"result": "fail"}}})
        self.root = self.job / "_artifacts" / "assertion"
        self.m = ordinary(self.root, "assertion")
        other = self.root.parent / "verification"
        write(other / "manifest.json", ordinary(other, "verification"))

    def inspect(self):
        write(self.root / "manifest.json", self.m)
        return audit(self.root)

    def test_full_and_late_failures(self):
        self.assertTrue(self.inspect()["evidence_complete"])
        self.assertTrue(verify(self.job))
        self.m["termination"]["error"] = "private error"
        result = self.inspect()
        self.assertTrue(result["evidence_complete"])
        self.assertTrue(result["termination_failed"])
        self.assertFalse(result["cleanup_failed"])
        self.assertNotIn("private", json.dumps(result))
        self.assertFalse(verify(self.job))
        self.m["cleanups"][0]["error"] = "private error"
        self.assertTrue(self.inspect()["cleanup_failed"])

    def test_substitution(self):
        self.m.update(phase="after-termination", files=[], collectors=[], trigger={"termination_failed": True})
        self.m["termination"]["error"] = "failed"
        self.m["archive"]["complete"] = False
        self.assertFalse(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))
        self.m["archive"]["complete"] = True
        self.assertFalse(self.inspect()["evidence_complete"])
        self.m.update(phase="before-cleanup", trigger={"test_failed": True, "check_failed": False},
                      termination={"name": "terminate"})
        self.assertFalse(self.inspect()["evidence_complete"])
        self.m["files"].append(write(self.root / "capture-1-only.json", {}))
        self.assertFalse(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))

    def test_incomplete_collector(self):
        self.m["collectors"][0]["reported"] = False
        self.assertFalse(self.inspect()["evidence_complete"])
        self.m["collectors"][0]["reported"] = True
        self.m["files"][0] = write(self.root / "diagnostics.json", {"schema_version": 1, "complete": False})
        self.assertFalse(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))

    def test_placeholder_reports_and_other_generation(self):
        for phase in ("archive", "final"):
            self.m["debug_windows"][0][phase]["receipt"]["generation"] = "other@start"
        self.assertTrue(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))
        self.m["files"][0] = write(self.root / "diagnostics.json", {"schema_version": 1, "complete": True})
        self.assertFalse(self.inspect()["evidence_complete"])

    def test_partial_write_and_download_loss(self):
        self.assertFalse(audit(self.root / "absent")["evidence_complete"])
        self.m["files"][0].update(error="private path", bytes=0)
        result = self.inspect()
        self.assertFalse(result["evidence_complete"])
        self.assertEqual(result["files"]["diagnostics.json"], "producer-partial")
        self.assertNotIn("private", json.dumps(result))
        (self.root / "crash-metadata.json").unlink()
        self.assertEqual(self.inspect()["files"]["crash-metadata.json"], "missing")

    def test_proof_needs_failed_run_and_original_cause(self):
        self.m["trigger"]["check_failed"] = True
        self.assertTrue(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))
        self.m["trigger"]["check_failed"] = False
        write(self.job / "results.json", {"tests": TEST, "results": {TEST: {"result": "pass"}}})
        self.assertTrue(self.inspect()["evidence_complete"])
        self.assertFalse(verify(self.job))
