"""Cross-check the inputs shared by local tools and CI."""
import hashlib
import json
from pathlib import Path
import re
import unittest

import run_image_matrix as images
import tag_scenarios as scenarios

ROOT = Path(__file__).resolve().parents[2]


def lint_tags(path):
    block = (ROOT / path).read_text().split("  build-tags:\n", 1)[1].split("\n\n", 1)[0]
    return re.findall(r"^    - (\w+)$", block, re.M)


def check_budget(budget, profiles):
    releases = set(budget["releases"])
    if images.RELEASE not in releases or not releases <= images.RELEASES.keys():
        raise ValueError("qualification must cover the default and only supported releases")
    profile = profiles[budget["profile"]]
    paths = set(profile["sources"] + budget.get("helper_sources", []) + ["go.mod", "go.sum"])
    sources = {path: scenarios.file_sha256(ROOT / path) for path in paths}
    digest = hashlib.sha256(json.dumps(sources, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if budget["sources_sha256"] != digest:
        raise ValueError("workload sources changed; remeasure or remove this qualification")


class InputTests(unittest.TestCase):
    def test_lint_calibration_uses_the_ci_tags(self):
        tags = lint_tags(".golangci.yml")
        self.assertIn("all", tags)
        self.assertEqual(tags, lint_tags("internal/tools/lintcalibration/golangci.yml"))

    def test_storage_catalog(self):
        catalog = json.loads((ROOT / ".github/runner-storage.json").read_text())
        self.assertEqual(catalog["schema"], 2)
        profiles = {p["id"]: p for p in scenarios.discover(scenarios.load_catalog())["include"]}
        for budget in catalog["profiles"]:
            with self.subTest(profile=budget["profile"]):
                check_budget(budget, profiles)

    def test_expired_budget_is_rejected(self):
        budget = {"profile": "example", "releases": ["unsupported"], "sources_sha256": "stale"}
        with self.assertRaisesRegex(ValueError, "supported releases"):
            check_budget(budget, {})
        budget["releases"] = [images.RELEASE]
        with self.assertRaisesRegex(ValueError, "sources changed"):
            check_budget(budget, {"example": {"sources": []}})
