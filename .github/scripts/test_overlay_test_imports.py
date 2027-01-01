"""The overlay names every external test import, or the scan does not start."""
import json
from pathlib import Path
import tempfile
import unittest

import overlay_test_imports as overlay


class Overlay(unittest.TestCase):
    def test_external_imports(self):
        found = overlay.external(["testing", "net/http", "github.com/ceph/go-ceph/rbd", "github.com/ceph/go-ceph/rbd", "go.yaml.in/yaml/v3"])
        self.assertEqual(found, ["github.com/ceph/go-ceph/rbd", "go.yaml.in/yaml/v3"])

    def test_the_overlay_adds_one_file_to_the_module(self):
        with tempfile.TemporaryDirectory() as directory:
            path = overlay.write(Path("/module"), Path(directory), ["github.com/ceph/go-ceph/rbd"], ["github.com/ceph/go-ceph"])
            (place, source), = json.loads(path.read_text())["Replace"].items()
            self.assertEqual(Path(place).parent, Path("/module"))
            self.assertEqual(list(Path(directory).glob("*.go")), [])  # a package of the module around it
            self.assertIn('import _ "github.com/ceph/go-ceph/rbd"\n', Path(source).read_text())

    def test_a_missing_module_is_an_error(self):
        # Without cgo, go list leaves the go-ceph walkthroughs out.
        with tempfile.TemporaryDirectory() as directory, self.assertRaisesRegex(ValueError, "go-ceph"):
            overlay.write(Path("/module"), Path(directory), ["github.com/aws/smithy-go"], ["github.com/ceph/go-ceph"])


if __name__ == "__main__":
    unittest.main()
