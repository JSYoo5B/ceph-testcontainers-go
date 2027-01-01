#!/usr/bin/env python3
"""Check the links between the files of this repository in its Markdown files.

  check_links.py             check every tracked Markdown file

The target of a relative link must be a tracked file or directory. An anchor must
match a heading of the target, by the rules GitHub uses, or an id in its HTML.
Code blocks, code spans and comments are not read. Links to other sites are not
checked: they fail for reasons that have nothing to do with a change.
"""
import functools
import html
from pathlib import Path
import posixpath
import re
import subprocess
import sys
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[2]

FENCE = re.compile(r"(`{3,}(?=[^`]*$)|~{3,})")
QUOTE = re.compile(r"(?: {0,3}> ?)*")
MARKER = re.compile(r"([-*+]|\d{1,9}[.)])( +)(?=\S)")
SPAN = re.compile(r"(?<!`)(`+)(?!`)(.+?)(?<!`)\1(?!`)", re.DOTALL)
TARGET = r"(<[^<>\n]*>|[^\s()<>]*(?:\([^\s()]*\)[^\s()<>]*)*)"
INLINE = re.compile(r"\]\(\s*" + TARGET + r"(?:\s+(?:\"[^\"]*\"|'[^']*'|\([^()]*\)))?\s*\)")
DEFINITION = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:[ \t]*\n?[ \t]*(<[^<>\n]*>|\S+)", re.MULTILINE)
ATTRIBUTE = re.compile(r"<(?:a|img|source)\b[^>]*?\b(?:href|src|srcset)\s*=\s*[\"']([^\"']+)[\"']", re.IGNORECASE)
IDENTITY = re.compile(r"<\w+\b[^>]*?\b(?:id|name)\s*=\s*[\"']([^\"']+)[\"']", re.IGNORECASE)
HEADING = re.compile(r"^[ \t>]*(?:(?:[-*+]|\d+[.)])[ \t]+)*#{1,6}(?:[ \t]+(.*?))?(?:[ \t]+#+)?[ \t]*$")
SETEXT = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
EXTERNAL = re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*:|//")


def blank(text):
    """Spaces in place of text, so that every line keeps its number."""
    return re.sub(r"[^\n]", " ", text)


def without_blocks(text):
    """The text without code blocks and comments.

    Code is indented by four columns more than the list item that holds it, and it
    cannot follow a line of a paragraph directly. A fence ends at the latest with
    the list item or the quote that holds it."""
    lines, items, quotes = [], [], 0  # items: where the text of each open list item starts
    fence, paragraph = "", False
    for line in text.split("\n"):
        quote = QUOTE.match(line)[0]
        rest = line[len(quote):].expandtabs(4)
        if quote.count(">") != quotes and (rest.strip() or quote):
            if not paragraph or quote:  # a paragraph may go on without its mark
                items, fence, paragraph = [], "", False
            quotes = quote.count(">")
        if not rest.strip():
            paragraph = False
            lines.append("" if fence else line)
            continue
        indent = len(rest) - len(rest.lstrip())
        if not paragraph and items and indent < items[-1]:
            while items and indent < items[-1]:
                items.pop()
                fence = ""
        margin = items[-1] if items else 0
        if fence:
            end = re.fullmatch(r"(`+|~+)[ \t]*", rest.strip())
            if end and end[1].startswith(fence) and indent < margin + 4:
                fence = ""
            lines.append("")
            paragraph = False
            continue
        while indent < margin + 4 and (marker := MARKER.match(rest, indent)):
            while items and indent < items[-1]:
                items.pop()
            space = len(marker[2])
            indent = marker.end() if space <= 4 else marker.end() - space + 1
            items.append(indent)
            margin, paragraph = indent, False
            indent = len(rest) - len(rest[marker.end():].lstrip())
        text_of = rest[indent:]
        if indent >= margin + 4 and not paragraph:
            lines.append("")
            continue
        if indent < margin + 4 and (found := FENCE.match(text_of)):
            fence, paragraph = found[1], False
            lines.append("")
            continue
        paragraph = not re.match(r"#{1,6}([ \t]|$)|([-*_])[ \t]*(\2[ \t]*){2,}$", text_of)
        lines.append(line)
    return re.sub(r"<!--.*?-->", lambda found: blank(found[0]), "\n".join(lines), flags=re.DOTALL)


def without_spans(text):
    """The text without code spans. A span ends with its paragraph."""
    return "\n\n".join(SPAN.sub(lambda found: blank(found[0]), part) for part in text.split("\n\n"))


def links(text):
    """[(line, target)] of every link, image, definition and HTML reference."""
    text = without_spans(without_blocks(text))
    found = [(match.start(1), match[1]) for pattern in (INLINE, DEFINITION, ATTRIBUTE) for match in pattern.finditer(text)]
    return [(text.count("\n", 0, position) + 1, html.unescape(target.strip("<>"))) for position, target in sorted(found)]


def slug(heading):
    """The anchor that GitHub gives a heading."""
    spans = []  # code keeps its characters, text loses its markup

    def keep(found):
        spans.append(found[2].strip())
        return "\0%d\0" % (len(spans) - 1)

    text = SPAN.sub(keep, heading)
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", text)
    text = re.sub(r"\[([^\]]*)\](?:\([^)]*\)|\[[^\]]*\])", r"\1", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"(\*{1,3}|~~)(?=\S)(.+?)(?<=\S)\1", r"\2", text)
    text = re.sub(r"(?<!\w)(_{1,3})(?=\S)(.+?)(?<=\S)\1(?!\w)", r"\2", text)
    text = re.sub(r"\0(\d+)\0", lambda found: spans[int(found[1])], html.unescape(text))
    return re.sub(r"[^\w\- ]", "", text.strip().lower()).replace(" ", "-")


def anchors(text):
    """Every anchor of a page. GitHub numbers a repeated heading."""
    text = without_blocks(text)
    headings, before = [], ""
    for line in text.split("\n"):
        if found := HEADING.match(line):
            headings.append(found[1] or "")
        elif SETEXT.match(line) and before.strip() and not re.match(r"[ \t]*([-*+>|]|\d+[.)])", before):
            headings.append(before.strip())
        before = "" if found else line
    named, counts = set(IDENTITY.findall(without_spans(text))), {}
    for heading in headings:
        base = name = slug(heading)
        while name in counts:
            counts[base] += 1
            name = "%s-%d" % (base, counts[base])
        counts[name] = 0
    return named | set(counts)


class Repository:
    def __init__(self, root, files):
        self.root, self.files = root, set(files)
        self.directories = {"."} | {str(parent) for file in files for parent in Path(file).parents}
        self.anchors = functools.cache(lambda path: anchors((root / path).read_text(encoding="utf-8")))

    def problem(self, source, target):
        """Why this link of source is broken, or None."""
        if EXTERNAL.match(target):
            return None
        path, _, anchor = target.partition("#")
        path, anchor = unquote(path.partition("?")[0]), unquote(anchor)
        if path:
            base = "" if path.startswith("/") else posixpath.dirname(source)
            path = posixpath.normpath(posixpath.join(base, path.lstrip("/")))
        else:
            path = source
        if path in self.directories and anchor:
            path = posixpath.normpath(posixpath.join(path, "README.md"))
        if path not in self.files and path not in self.directories:
            return "no such file"
        # A heading is found in any case, an id of HTML only as it is written.
        if anchor and path.endswith(".md") and not {anchor, anchor.lower()} & self.anchors(path):
            return "no such heading"
        return None

    def problems(self):
        return ["%s:%d: %s: %s" % (source, line, target, problem)
                for source in sorted(self.files) if source.endswith(".md")
                for line, target in links((self.root / source).read_text(encoding="utf-8"))
                if (problem := self.problem(source, target))]


def tracked(root):
    listed = subprocess.run(["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True, text=True).stdout
    return [path for path in listed.split("\0") if path and (root / path).exists()]


def main(root=ROOT):
    problems = Repository(root, tracked(root)).problems()
    for problem in problems:
        print(problem)
    if problems:
        print("%d broken links" % len(problems))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
