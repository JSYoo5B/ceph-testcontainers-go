"""Reject source/documentation drift using small independent repository fixtures."""

from pathlib import Path
import tempfile
import unittest

import check_image_requirements as check


ROOT = Path(__file__).resolve().parents[2]
SOURCE = '''package preflight
type ImageContract string
type CheckKey string
const (
    ImageContractTools ImageContract = "tools"
    ImageContractNative ImageContract = "native"
    CheckTools CheckKey = "image.tools"
    CheckNative CheckKey = "image.native"
)
var imageContracts = map[ImageContract]imageContract{
    ImageContractTools: {checks: []CheckKey{CheckTools}, options: idle, probe: probeTools},
    ImageContractNative: {checks: []CheckKey{CheckNative}, observe: observeNative},
}
'''
ROWS = '''| Contract | Check key | Requirement | Documentation |
| --- | --- | --- | --- |
| `tools` | `image.tools` | Operation tools | [tools](EXTENSIONS.md#image-contract) |
| `native` | `image.native` | Native metadata | [native](EXTENSIONS.md#native-metadata) |
'''


class ImageRequirementComparisonTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "checkout"
        (self.root / "ceph/preflight").mkdir(parents=True)
        (self.root / "docs").mkdir()
        self.source = self.root / "ceph/preflight/images.go"
        self.source.write_text(SOURCE)
        self.document = self.root / "docs/IMAGE_REQUIREMENTS.md"
        self.write_rows(ROWS)
        (self.root / "docs/EXTENSIONS.md").write_text(
            "# Extension Images\n\n## Image contract\n\nTools.\n\n## Native metadata\n\nNative.\n"
        )

    def write_rows(self, rows):
        self.document.write_text(
            "# Image Requirements\n\n" + check.BEGIN + "\n" + rows + check.END + "\n"
        )

    def compare(self):
        return check.compare(self.root, self.root)

    def test_exact_documented_registry_passes(self):
        self.assertEqual(self.compare(), 2)

    def test_removed_requirement_fails(self):
        self.write_rows("\n".join(ROWS.splitlines()[:-1]) + "\n")
        with self.assertRaisesRegex(check.ContractError, "undocumented: native/image.native"):
            self.compare()

    def test_new_source_requirement_fails_until_documented(self):
        self.source.write_text(SOURCE.replace(
            'CheckNative CheckKey = "image.native"',
            'CheckNative CheckKey = "image.native"\n    CheckExtra CheckKey = "image.extra"',
        ).replace("ImageContractNative: {checks: []CheckKey{CheckNative}, observe: observeNative}", "ImageContractNative: {checks: []CheckKey{CheckNative, CheckExtra}, observe: observeNative}"))
        with self.assertRaisesRegex(check.ContractError, "undocumented: native/image.extra"):
            self.compare()

    def test_unknown_documented_check_fails(self):
        self.write_rows(ROWS.replace("`image.native`", "`image.unimplemented`"))
        with self.assertRaisesRegex(check.ContractError, "not implemented: native/image.unimplemented"):
            self.compare()

    def test_wrong_contract_assignment_fails(self):
        self.write_rows(ROWS.replace("`native` | `image.native`", "`tools` | `image.native`"))
        with self.assertRaisesRegex(check.ContractError, "undocumented: native/image.native"):
            self.compare()

    def test_shared_check_key_needs_a_row_for_each_contract(self):
        self.source.write_text(SOURCE.replace("ImageContractNative: {checks: []CheckKey{CheckNative}, observe: observeNative}",
                                              "ImageContractNative: {checks: []CheckKey{CheckTools}, observe: observeNative}"))
        self.write_rows(ROWS.replace("`image.native`", "`image.tools`"))
        self.assertEqual(self.compare(), 2)
        self.write_rows("\n".join(ROWS.splitlines()[:-1]) + "\n")
        with self.assertRaisesRegex(check.ContractError, "undocumented: native/image.tools"):
            self.compare()

    def test_duplicate_documented_requirement_fails(self):
        self.write_rows(ROWS + ROWS.splitlines()[-1] + "\n")
        with self.assertRaisesRegex(check.ContractError, "duplicate documented"):
            self.compare()

    def test_missing_document_or_heading_fails(self):
        for target in ("ABSENT.md#native-metadata", "EXTENSIONS.md#absent-heading"):
            with self.subTest(target=target):
                self.write_rows(ROWS.replace("EXTENSIONS.md#native-metadata", target))
                with self.assertRaisesRegex(check.ContractError, "missing"):
                    self.compare()

    def test_document_link_cannot_escape_images_repository(self):
        escaped = self.root.parent / "outside-image-requirements.md"
        escaped.write_text("# Native metadata\n")
        self.addCleanup(escaped.unlink)
        self.write_rows(ROWS.replace("EXTENSIONS.md#native-metadata", "../../outside-image-requirements.md#native-metadata"))
        with self.assertRaisesRegex(check.ContractError, "missing local requirement document"):
            self.compare()

    def test_deleted_or_duplicated_table_fails(self):
        for text in ("# No table\n", check.BEGIN + self.document.read_text()):
            with self.subTest(text=text):
                self.document.write_text(text)
                with self.assertRaisesRegex(check.ContractError, "one library-preflight table"):
                    self.compare()

    def test_unsupported_computed_registry_fails(self):
        entry = "ImageContractNative: {checks: []CheckKey{CheckNative}, observe: observeNative}"
        for replacement in ("ImageContractNative: nativeContract()",
                            "ImageContractNative: {checks: nativeKeys(), observe: observeNative}",
                            "ImageContractNative: {checks: []CheckKey{CheckNative}[:0], observe: observeNative}",
                            "ImageContractNative: {checks: []CheckKey{CheckNative}[:0]}",
                            "ImageContractNative: {observe: observeNative}"):
            with self.subTest(replacement=replacement):
                self.source.write_text(SOURCE.replace(entry, replacement))
                with self.assertRaisesRegex(check.ContractError, "unsupported registry expression"):
                    self.compare()

    def test_missing_and_duplicate_source_entries_fail(self):
        for replacement in ("", "ImageContractTools: {checks: []CheckKey{CheckTools}, options: idle, probe: probeTools},"):
            with self.subTest(replacement=replacement):
                self.source.write_text(SOURCE.replace("ImageContractNative: {checks: []CheckKey{CheckNative}, observe: observeNative},", replacement))
                with self.assertRaisesRegex(check.ContractError, "unregistered|duplicate"):
                    self.compare()

    def test_unknown_registry_key_fails(self):
        self.source.write_text(SOURCE.replace("{CheckNative}", "{CheckUnknown}"))
        with self.assertRaisesRegex(check.ContractError, "unknown requirement"):
            self.compare()

    def test_go_registry_is_read_without_a_copied_key_inventory(self):
        requirements = check.library_contracts(ROOT)
        self.assertIn(("blockio", "blockio.image-tools"), requirements)
        self.assertTrue(all(contract and key for contract, key in requirements))

    def test_repeated_markdown_headings_use_distinct_anchors(self):
        self.assertEqual(check._anchors("## Image contract\n## Image contract\n"),
                         {"image-contract", "image-contract-1"})


if __name__ == "__main__":
    unittest.main()
