"""Exercise the same package completion through all five verdicts."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import check_scenario_quiescence as quiescence
import check_scenario_receivers as receivers
import check_scenario_recovery as recovery
import run_image_matrix as images
import tag_scenarios as scenarios
import test_scenario_quiescence
import test_scenario_receivers
import test_scenario_recovery


class CompletionTests(unittest.TestCase):
    def test_same_completion_for_all_consumers(self):
        package = quiescence.PACKAGE
        module, suffix = package.rsplit("/", 1)
        for validator, log, case in (
                (receivers, test_scenario_receivers.successful_log("bridge"), "bridge"),
                (recovery, test_scenario_recovery.native_leaf_log("process-recovery-bridge-peer"),
                 "process-recovery-bridge-peer"),
                (quiescence, test_scenario_quiescence.native_leaf_log("process-quiescence-bridge-peer"),
                 "process-quiescence-bridge-peer")):
            for ending, expected in (("1.23s", True), ("(cached)", False), ("1..2s", False)):
                with self.subTest(checker=validator.PARENT, ending=ending), tempfile.TemporaryDirectory() as tmp:
                    text = log.split("\nok", 1)[0] + "\nok\t" + package + "\t" + ending + "\n"
                    path = Path(tmp) / "output"
                    path.write_text(text)
                    with patch.object(receivers, "PACKAGE", package), \
                            patch.object(images, "EXPECTED_PACKAGES", (suffix,)), \
                            patch.object(images, "EXPECTED_TESTS", (validator.PARENT,)):
                        self.assertEqual(validator.validate(text, case)["passed"], expected)
                        self.assertEqual(scenarios.completion(text, [validator.PARENT], package)["passed"], expected)
                        self.assertEqual(images.completed_tests(path, module)["passed"], expected)
