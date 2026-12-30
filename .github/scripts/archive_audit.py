"""Inspect a retained finalization directory without printing producer errors."""
import argparse
import hashlib
import json
from pathlib import Path


def read_object(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing report")
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError("expected an object")
    return value


def file_state(root, entry, captures):
    name = entry["name"]
    if not isinstance(name, str) or not name or name in (".", "..", "manifest.json") or "/" in name or "\\" in name:
        return "invalid"
    path = root / name
    if path.is_symlink():
        return "invalid"
    if entry.get("error"):
        return "producer-partial" if path.is_file() else "producer-failed"
    if not path.is_file():
        return "missing"
    data = path.read_bytes()
    if type(entry["bytes"]) is not int or len(data) != entry["bytes"]:
        return "size-mismatch"
    if name.endswith(".pcap"):
        copy = captures[name]
        if (copy["copied"] is not True or copy.get("error")
                or not len(data) == copy["bytes"] == copy["expected_bytes"]
                or not hashlib.sha256(data).hexdigest() == copy["sha256"] == copy["expected_sha256"]):
            return "invalid-copy"
    elif name.endswith(".jsonl"):
        if not all(isinstance(json.loads(line), dict) for line in data.splitlines()):
            return "invalid"
    elif not name.endswith(".json") or not isinstance(json.loads(data), dict):
        return "invalid"
    return "intact"


def complete_collectors(root, collectors, files):
    payloads = {"diagnostics": "artifacts", "crash-metadata": "containers", "kernel-clients": "targets"}
    seen = set()
    for collector in collectors:
        name = collector["name"]
        filename = name + ".json"
        if (name in seen or name not in payloads
                or collector["file"] != filename or collector.get("error")
                or collector["reported"] is not True or collector["complete"] is not True
                or files.get(filename) != "intact"):
            return False
        report = read_object(root / filename)
        if report.get("complete") is not True or report.get("schema_version") != 1:
            return False
        items = report.get(payloads[name])
        if not isinstance(items, list) or not items or not all(isinstance(item, dict) and item for item in items):
            return False
        seen.add(name)
    return {"diagnostics", "crash-metadata"} <= seen


def audit(root):
    result = {"evidence_complete": False, "termination_failed": None, "cleanup_failed": None, "files": {}}
    try:
        if root.is_symlink():
            return result
        m = read_object(root / "manifest.json")
        termination = m.get("termination")
        if isinstance(termination, dict):
            result["termination_failed"] = bool(termination.get("error") or termination.get("failed_test"))
        result["cleanup_failed"] = any(c.get("error") or c.get("failed_test") for c in m["cleanups"])
        captures = {c["name"]: c for c in m.get("capture_files", [])}
        files = result["files"]
        for entry in m["files"]:
            name = entry["name"]
            if name in files:
                return result
            files[name] = file_state(root, entry, captures)
        result["evidence_complete"] = (
            m["schema_version"] == 1 and m["phase"] in ("before-cleanup", "after-cleanup")
            and m["final"] is True and isinstance(termination, dict) and termination.get("name") == "terminate"
            and m["archive"]["complete"] is True and not m["archive"].get("error")
            and len(captures) == len(m.get("capture_files", []))
            and captures.keys() == {name for name in files if name.endswith(".pcap")}
            and all(state == "intact" for state in files.values())
            and complete_collectors(root, m["collectors"], files))
    except (OSError, KeyError, ValueError, TypeError, AttributeError):
        # Unavailable, malformed or partial evidence cannot certify a snapshot.
        pass
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(json.dumps(audit(parser.parse_args().directory), indent=2))
