import contextlib
import io
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

import check_links


class Links(unittest.TestCase):
    def check(self, files):
        """The problems of a repository with these tracked files."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name, text in files.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(textwrap.dedent(text), encoding="utf-8")
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        subprocess.run(["git", "add", "."], cwd=root, check=True)
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            status = check_links.main(root)
        lines = printed.getvalue().splitlines()
        self.assertEqual(status, 1 if lines else 0)
        return lines[:-1]

    def test_a_missing_file_is_named_with_its_line(self):
        self.assertEqual(self.check({"docs/a.md": "# A\n\nSee [b](b.md) and\n[c](../c.md#x).\n", "docs/b.md": ""}),
                         ["docs/a.md:4: ../c.md#x: no such file"])

    def test_a_missing_heading_is_named_with_its_line(self):
        self.assertEqual(self.check({"a.md": "# One\n\n[ok](#one)\n[bad](#two)\n[far](d/b.md#one)\n", "d/b.md": "## Two\n"}),
                         ["a.md:4: #two: no such heading", "a.md:5: d/b.md#one: no such heading"])

    def test_a_repeated_heading_has_a_number(self):
        page = "# Use\n## Use\n### Use\n## Use-1\n"
        self.assertEqual(self.check({"a.md": page + "[1](#use) [2](#use-1) [3](#use-2) [4](#use-1-1)\n"}), [])
        self.assertEqual(self.check({"a.md": page + "[5](#use-3)\n"}), ["a.md:5: #use-3: no such heading"])

    def test_code_and_comments_are_not_read(self):
        self.assertEqual(self.check({"a.md": """\
            ```md
            [x](missing.md)
            # Not a heading
            ```
            - item

              ~~~~
              [x](missing.md)
              ~~~
              [x](missing.md)
              ~~~~
            `[x](missing.md)` and ``a ` [x](missing.md)``
            <!-- [x](missing.md)
            [y](missing.md) -->
            [z](#not-a-heading)
            """}), ["a.md:15: #not-a-heading: no such heading"])

    def test_an_indented_code_block_is_not_read_and_ends(self):
        self.assertEqual(self.check({"a.md": """\
            Text

                [sample](missing.md)
                ```

                [sample](missing.md)

            [broken](gone.md)
            """}), ["a.md:8: gone.md: no such file"])
        self.assertEqual(self.check({"a.md": "# Title\n    [sample](missing.md)\n[broken](gone.md)\n"}), ["a.md:3: gone.md: no such file"])
        self.assertEqual(self.check({"a.md": "> Text\n>\n>     [sample](missing.md)\n>\n> [broken](gone.md)\n"}), ["a.md:5: gone.md: no such file"])
        self.assertEqual(self.check({"a.md": "Text\n\n\t[sample](missing.md)\n"}), [])

    def test_indentation_that_is_no_code_block_is_read(self):
        self.assertEqual(self.check({"a.md": """\
            A paragraph
                that continues with [one](gone1.md)

            - item

              [two](gone2.md)

              - nested

                [three](gone3.md)

                    [sample](missing.md)

            10. item

                [four](gone4.md)

                    [sample](missing.md)

            [five](gone5.md)

                [sample](missing.md)
            """}), ["a.md:2: gone1.md: no such file", "a.md:6: gone2.md: no such file", "a.md:10: gone3.md: no such file",
                    "a.md:16: gone4.md: no such file", "a.md:20: gone5.md: no such file"])

    def test_a_fence_ends_with_the_list_item_or_quote_that_holds_it(self):
        self.assertEqual(self.check({"a.md": "- item\n\n  ```\n  [x](missing.md)\n\n[one](gone1.md)\n\n> ```\n> [x](missing.md)\n\n[two](gone2.md)\n"}),
                         ["a.md:6: gone1.md: no such file", "a.md:11: gone2.md: no such file"])

    def test_an_open_fence_keeps_quote_marks_as_text(self):
        for mark in ("```", "~~~"):
            for text, line in ((mark + "md\n> [x](missing.md)\n" + mark + "\n\n[broken](gone.md)\n", 5),
                               (mark + "sh\n> output.txt\n" + mark + "\n\n[broken](gone.md)\n", 5),
                               ("> " + mark + "\n> > [x](missing.md)\n> " + mark + "\n> [broken](gone.md)\n", 4),
                               ("- " + mark + "\n  > [x](missing.md)\n  - [x](missing.md)\n  " + mark + "\n  [broken](gone.md)\n", 5)):
                with self.subTest(text):
                    self.assertEqual(self.check({"a.md": text}), ["a.md:%d: gone.md: no such file" % line])

    def test_what_hides_links_ends_with_its_block(self):
        for text in ("<!-- a\n\n[x](missing.md)\n\n-->\n[broken](gone.md)\n",
                     "<div>\n[x](missing.md)\n[x](missing.md)\n\n[broken](gone.md)\n",
                     "a ` b\n\n` [broken](gone.md)\n",
                     "1.\n\n    [x](missing.md)\n\n\n[broken](gone.md)\n",
                     "> text\ngoes on [broken](gone.md)\n> ```\n> [x](missing.md)\n"):
            with self.subTest(text):
                found = self.check({"a.md": text})
                self.assertEqual([problem.split(": ", 1)[1] for problem in found], ["gone.md: no such file"])

    def test_a_row_of_a_table_ends_its_code_spans(self):
        self.assertEqual(self.check({"a.md": "| a | b |\n| - | - |\n| ` | [x](gone1.md) |\n| ` | [y](gone2.md) |\n"}),
                         ["a.md:3: gone1.md: no such file", "a.md:4: gone2.md: no such file"])

    def test_an_html_id_keeps_its_case(self):
        for written, wrong in (("Six", "six"), ("six", "Six")):
            self.assertEqual(self.check({"a.md": "<a id=\"%s\"></a>\n\n[a](#%s)\n[b](#%s)\n" % (written, written, wrong)}),
                             ["a.md:4: #%s: no such heading" % wrong])
        self.assertEqual(self.check({"a.md": "# Seven\n\n[a](#Seven)\n"}), [])
        page = "<a id=\"Six\"></a>\n\n# Seven\n\n"
        self.assertEqual(self.check({"a.md": page + "[a](#Six) [b](#seven)\n", "b.md": "[c](a.md#Six)\n"}), [])
        self.assertEqual(self.check({"a.md": page + "[a](#six)\n"}), ["a.md:5: #six: no such heading"])

    def test_other_sites_are_not_checked(self):
        self.assertEqual(self.check({"a.md": "[x](https://example.com/a.md#b) <https://example.com> [m](mailto:a@example.com) ![i](//example.com/i.png)\n"}), [])

    def test_every_form_of_a_link_is_checked(self):
        self.assertEqual(self.check({"a.md": """\
            [a](gone1.md "title") ![b](<gone 2.png>)
            [![c](gone3.svg)](gone4.md)
            [text][ref]
            <a href="gone5.md">x</a> <img alt="" src='gone6.png'>

            [ref]: gone7.md
            [^1]: note.md is no link
            """}), ["a.md:1: gone1.md: no such file", "a.md:1: gone 2.png: no such file", "a.md:2: gone3.svg: no such file",
                    "a.md:2: gone4.md: no such file", "a.md:4: gone5.md: no such file", "a.md:4: gone6.png: no such file",
                    "a.md:6: gone7.md: no such file"])

    def test_targets_that_exist(self):
        self.assertEqual(self.check({
            "docs/a.md": "[d](../src) [e](../src/) [r](/src/x.go#L3) [s](b%20c.md) [q](../src/README.md?plain=1#top) [t](../src#top) [u](x_(y).md)\n",
            "docs/b c.md": "", "docs/x_(y).md": "", "src/x.go": "", "src/README.md": "# Top\n"}), [])

    def test_a_file_that_is_not_tracked_does_not_count(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        (root / "a.md").write_text("[x](local.md)\n")
        subprocess.run(["git", "add", "."], cwd=root, check=True)
        (root / "local.md").write_text("")
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(check_links.main(root), 1)


class Headings(unittest.TestCase):
    def test_slugs_follow_github(self):
        for heading, want in {
            "What \"done\" means for a feature": "what-done-means-for-a-feature",
            "`ceph_bug_76967`": "ceph_bug_76967",
            "The `a.b` option, and more": "the-ab-option-and-more",
            "CI / CD & co.": "ci--cd--co",
            "*Bold* and __strong__ with snake_case": "bold-and-strong-with-snake_case",
            "[Text](https://x.y/z) here": "text-here",
            "한글 제목 1": "한글-제목-1",
            "A &amp; B": "a--b",
            "`<name>` tag": "name-tag",
        }.items():
            with self.subTest(heading):
                self.assertEqual(check_links.slug(heading), want)

    def test_every_kind_of_heading(self):
        headings, ids = check_links.anchors("# One #\nTwo\n===\n\n   ### Three\n\n- ## Four\n\n  ## Inside\n\n#Five\n\n---\n<a id=\"Six\"></a>\n")
        self.assertEqual(headings, {"one", "two", "three", "four", "inside"})
        self.assertEqual(ids, {"Six"})
        self.assertEqual(check_links.anchors("Two\nlines\n---\n\n> # Quoted\n\n```\n# Code\n```\n")[0], {"two-lines", "quoted"})


if __name__ == "__main__":
    unittest.main()
