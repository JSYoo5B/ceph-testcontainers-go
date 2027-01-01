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

SPAN = re.compile(r"(?<!`)(`+)(?!`)(.+?)(?<!`)\1(?!`)", re.DOTALL)
TARGET = r"(<[^<>\n]*>|[^\s()<>]*(?:\([^\s()]*\)[^\s()<>]*)*)"
INLINE = re.compile(r"\]\(\s*" + TARGET + r"(?:\s+(?:\"[^\"]*\"|'[^']*'|\([^()]*\)))?\s*\)")
DEFINITION = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:[ \t]*\n?[ \t]*(<[^<>\n]*>|\S+)", re.MULTILINE)
ATTRIBUTE = re.compile(r"<(?:a|img|source)\b[^>]*?\b(?:href|src|srcset)\s*=\s*[\"']([^\"']+)[\"']", re.IGNORECASE)
IDENTITY = re.compile(r"<\w+\b[^>]*?\b(?:id|name)\s*=\s*[\"']([^\"']+)[\"']", re.IGNORECASE)
COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
EXTERNAL = re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*:|//")


# The starts of blocks, after the indentation.
FENCE = re.compile(r"(`{3,})[^`]*$|(~{3,})")
MARKER = re.compile(r"([-*+]|\d{1,9}[.)])( +|$)")
RULE = re.compile(r"([-*_])[ ]*(\1[ ]*){2,}$")
HEADING = re.compile(r"#{1,6}(?:[ ]+(.*?))??(?:[ ]+#+)?[ ]*$")
UNDERLINE = re.compile(r"(=+|-+)[ ]*$")
TABLE = re.compile(r"\|?[ ]*:?-+:?[ ]*(\|[ ]*:?-+:?[ ]*)*\|?[ ]*$")
# Each kind of HTML block: how it starts, and what ends it. None is a blank line.
HTML = [(re.compile(start, re.IGNORECASE), end and re.compile(end, re.IGNORECASE)) for start, end in (
    (r"<(?:pre|script|style|textarea)(?:[ >]|$)", r"</(?:pre|script|style|textarea)>"),
    (r"<!--", r"-->"),
    (r"</?(?:address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|details|dialog|dir|div|dl|dt"
     r"|fieldset|figcaption|figure|footer|form|frame|frameset|h[1-6]|head|header|hr|html|iframe|legend|li|link|main|menu"
     r"|menuitem|nav|noframes|ol|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr"
     r"|track|ul)(?:[ >]|/>|$)", None),
    (r"(?:<[a-z][a-z0-9-]*(?:\s+[a-z_:][\w.:-]*(?:\s*=\s*(?:\"[^\"]*\"|'[^']*'|[^\s\"'=<>`]+))?)*\s*/?>|</[a-z][a-z0-9-]*\s*>)\s*$", None))]


class Block:
    """A paragraph, a heading, a table row or a piece of HTML: its first line and its text."""

    def __init__(self, kind, line, text):
        self.kind, self.line, self.lines = kind, line, [text]

    @property
    def text(self):
        return "\n".join(self.lines)


def blocks(text):
    """The blocks of a page that can hold links, by the rules of CommonMark. Code is left out.

    Every line is matched against the open quotes and list items first. What
    remains continues the open block or, unless that is a fence or HTML, starts a
    new one."""
    found, containers = [], []  # a container is None for a quote or the width of a list item
    fence, html, paragraph = "", None, None
    empty = 0  # the number of containers if the last one is an item without text yet

    def start(kind, number, text):
        found.append(Block(kind, number, text))
        return found[-1]

    for number, line in enumerate(text.split("\n"), 1):
        rest, matched = line.expandtabs(4), 0
        for container in containers:
            indent = len(rest) - len(rest.lstrip())
            if container is None and indent < 4 and rest.lstrip().startswith(">"):
                rest = re.sub(r"^ *> ?", "", rest)
            elif container is not None and (indent >= container or not rest.strip() and matched + 1 != empty):
                rest = rest[container:]
            else:
                break
            matched += 1
        inside, empty = matched == len(containers), 0
        if inside and fence:
            end = re.fullmatch(r" {0,3}(`+|~+) *", rest)
            fence = "" if end and end[1].startswith(fence) else fence
            continue
        if inside and html:
            block, end = html
            if end or rest.strip():
                block.lines.append(rest)
            if end.search(rest) if end else not rest.strip():
                html = None
            continue
        if not inside and not (paragraph and rest.strip()):
            del containers[matched:]
            fence, html, paragraph, inside = "", None, None, True
        opening = False  # whether the last thing that started on this line is a list item
        # New blocks. A paragraph that none of them interrupts goes on, even without its marks.
        while True:
            stripped = rest.lstrip()
            indent = len(rest) - len(stripped)
            if indent >= 4 or not stripped:
                break
            marker = None if RULE.match(stripped) else MARKER.match(stripped)
            if marker and paragraph and inside and (not stripped[marker.end():].strip() or marker[1][:-1] not in ("", "1")):
                marker = None  # only an item with text, and number 1, interrupts a paragraph
            if not marker and not stripped.startswith(">"):
                break
            del containers[matched:]
            fence, html, paragraph, inside = "", None, None, True
            opening = bool(marker)
            if marker:
                space = len(marker[2])
                width = indent + len(marker[1]) + (space if 1 <= space <= 4 and stripped[marker.end():] else 1)
                rest = rest[width:]
                containers.append(width)
            else:
                rest = re.sub(r"^ *> ?", "", rest)
                containers.append(None)
            matched += 1
        if not stripped:
            paragraph = None
            empty = len(containers) if opening else 0
            continue
        if indent >= 4:
            if paragraph:
                paragraph.lines.append(rest)
            continue
        opened = FENCE.match(stripped)
        markup = next(((start_of, end) for start_of, end in HTML if start_of.match(stripped)), None)
        if markup and paragraph and markup[0] is HTML[-1][0]:
            markup = None  # a single tag cannot interrupt a paragraph
        heading = HEADING.match(stripped)
        underline = inside and paragraph and UNDERLINE.match(stripped)
        if underline:
            paragraph.kind, paragraph = "heading", None
        elif opened or markup or heading or RULE.match(stripped):
            del containers[matched:]
            paragraph = None
            if opened:
                fence = opened[1] or opened[2]
            elif markup:
                block = start("html", number, rest)
                html = None if markup[1] and markup[1].search(stripped) else (block, markup[1])
            elif heading:
                start("heading", number, heading[1] or "")
        elif paragraph:
            paragraph.lines.append(rest)
        else:
            paragraph = start("text", number, rest)
    return [row for block in found for row in rows(block)]


def rows(block):
    """The rows of a table as blocks of their own, or the block."""
    for at, line in enumerate(block.lines[1:], 1):
        if block.kind == "text" and "|" in block.lines[at - 1] and TABLE.match(line.strip()):
            before = Block("text", block.line, "\n".join(block.lines[:at - 1]))
            return [before] + [Block("text", block.line + row, block.lines[row]) for row in range(at - 1, len(block.lines))]
    return [block]


def blank(text):
    """Spaces in place of text, so that every line keeps its number."""
    return re.sub(r"[^\n]", " ", text)


def without_code(block):
    """The text of a block without code spans and comments, whichever starts first."""
    if block.kind == "html":
        return COMMENT.sub(lambda found: blank(found[0]), block.text)
    return re.sub("%s|%s" % (SPAN.pattern, COMMENT.pattern), lambda found: blank(found[0]), block.text, flags=re.DOTALL)


def links(text):
    """[(line, target)] of every link, image, definition and HTML reference."""
    found = []
    for block in blocks(text):
        text = without_code(block)
        for pattern in (ATTRIBUTE,) if block.kind == "html" else (INLINE, DEFINITION, ATTRIBUTE):
            found += [(block.line + text.count("\n", 0, match.start(1)), match.start(1), match[1]) for match in pattern.finditer(text)]
    return [(line, html.unescape(target.strip("<>"))) for line, _, target in sorted(found)]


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
    """The anchors of the headings of a page, and the ids in its HTML. GitHub
    numbers a repeated heading."""
    page = blocks(text)
    ids, counts = {name for block in page for name in IDENTITY.findall(without_code(block))}, {}
    for block in page:
        if block.kind != "heading":
            continue
        base = name = slug(" ".join(line.strip() for line in block.lines))
        while name in counts:
            counts[base] += 1
            name = "%s-%d" % (base, counts[base])
        counts[name] = 0
    return set(counts), ids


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
        if anchor and path.endswith(".md"):
            headings, ids = self.anchors(path)
            if anchor.lower() not in headings and anchor not in ids:  # an id keeps its case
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
