"""Check the two controlled archives of a failed TestFailureArchiveProof job.

Only checks retained results and reports. Neither native cleanup nor a CI
upload can be established by inspecting these files alone.
"""
import argparse
import json
from pathlib import Path

from archive_audit import audit, read_object

TEST = "TestFailureArchiveProof"


def controlled_case(root, mode):
    report = audit(root)
    if not report["evidence_complete"] or report["termination_failed"] or report["cleanup_failed"]:
        return False
    m = read_object(root / "manifest.json")
    trigger = m["trigger"]
    if (m["test"] != TEST + "/" + mode or m["scenario"] != "failure-archive-proof/" + mode
            or m["phase"] != "before-cleanup" or m["archive"]["retained"] is not True
            or m["archive"]["cluster_closed"] is not False
            or trigger["test_failed"] is not (mode == "assertion")
            or trigger["check_failed"] is not (mode == "verification")
            or any(trigger.get(k) for k in ("termination_failed", "cleanup_failed", "cleanup_reported_failure",
                                            "check_reported_failure", "capture_failed"))
            or [c["name"] for c in m["cleanups"]] != ["restore controlled debug window"]):
        return False
    window, = m["debug_windows"]
    start, end = window["archive"], window["final"]
    a, b = start["receipt"], end["receipt"]
    if (m.get("debug_windows_omitted") or window["sequence"] != 1
            or start["present"] is not True or end["present"] is not True
            or start["phase"] != "before-cleanup" or end["phase"] != "after-cleanup"
            or a["state"] != "applied-verified" or b["state"] != "restored-verified"
            or not a["generation"] or a["generation"] != b["generation"]
            or not a["prior"] == b["prior"] == b["restored"] or a["applied"] != "1/1"
            or not a["daemon"] == b["daemon"] == "osd.0" or not a["name"] == b["name"] == "debug_osd"):
        return False
    # The controlled test runs exactly one OSD. Bind the restoration
    # receipt to the generation recorded independently in both reports.
    artifacts = read_object(root / "diagnostics.json")["artifacts"]
    osd, = (json.loads(item["data"]) for item in artifacts
            if item["kind"] == "container-inspect" and item["role"] == "osd" and item["name"] == "0")
    status, = (json.loads(item["data"]) for item in artifacts
               if item["kind"] == "ceph" and item["name"] == "status")
    crashes = read_object(root / "crash-metadata.json")["containers"]
    target, = (item for item in crashes if item["role"] == "osd" and item["name"] == "0")
    if (not status["fsid"] or status["osdmap"]["num_osds"] != 1
            or not osd["id"] or osd["id"] != target["container_id"]
            or not osd["state"]["started_at"] or osd["state"]["started_at"] != target["started_at"]
            or a["generation"] != osd["id"] + "@" + target["started_at"]):
        return False
    if mode == "assertion":
        return m["checks"] == []
    name = "verification-1-absent-crash-control.json"
    check, = m["checks"]
    if name not in report["files"] or check["name"] != "verification absent-crash-control" or not check.get("error"):
        return False
    v = read_object(root / name)
    return (v["outcome"] == "unexpected" and v["crashes"]["outcome"] == "unexpected"
            and any(e["name"] == "required-but-absent" and e["satisfied"] is False
                    and e["required"] is True and e["matched"] == 0 for e in v["crashes"]["expectations"]))


def verify(job):
    try:
        results = read_object(job / "results.json")
        if (results.get("preparation_error") or results["tests"] != TEST
                or set(results["results"]) != {TEST} or results["results"][TEST]["result"] != "fail"):
            return False
        archives = list((job / "_artifacts").rglob("manifest.json"))
        if len(archives) != 2:
            return False
        modes, executions = set(), set()
        for path in archives:
            m = read_object(path)
            mode = m["test"].removeprefix(TEST + "/")
            if mode not in ("assertion", "verification") or not controlled_case(path.parent, mode):
                return False
            modes.add(mode)
            executions.add(m["execution"]["id"])
        return len(modes) == len(executions) == 2 and all(executions)
    except (OSError, KeyError, ValueError, TypeError, AttributeError):
        return False


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    verified = verify(parser.parse_args().job)
    print(json.dumps({"controlled_archives_verified": verified}))
    raise SystemExit(0 if verified else 1)
