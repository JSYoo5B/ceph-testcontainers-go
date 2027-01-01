"""Compare the library's image-check registry with the images documentation.

This reads source and a Markdown interface table; it never imports the images
repository or executes its checker. The operation probes remain authoritative.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys


BEGIN = "<!-- BEGIN library-preflight -->"
END = "<!-- END library-preflight -->"
HEADER = "| Contract | Check key | Requirement | Documentation |"


class ContractError(ValueError):
    """A missing, ambiguous or inconsistent contract declaration."""


def _constant_values(source: str, kind: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for name, literal in re.findall(
        rf'^\s*(\w+)\s+{kind}\s*=\s*("[^"\n]*")\s*$', source, re.MULTILINE
    ):
        if name in values:
            raise ContractError(f"duplicate {kind} declaration: {name}")
        values[name] = json.loads(literal)
    return values


def library_contracts(root: Path) -> set[tuple[str, str]]:
    """Read the exact registry shape, refusing syntax this reader cannot prove.

    The parser deliberately supports only the literal registry used by the
    package. An expression or computed entry fails rather than disappearing
    from the comparison. It does not maintain a second requirement list.
    """
    directory = root / "ceph/preflight"
    sources = "\n".join(
        path.read_text() for path in sorted(directory.glob("*.go"))
        if not path.name.endswith("_test.go")
    )
    contracts = _constant_values(sources, "ImageContract")
    keys = _constant_values(sources, "CheckKey")
    matches = re.findall(
        r'var\s+imageContracts\s*=\s*map\[ImageContract\]imageContract\s*\{'
        r'((?:[^{}]|\{(?:[^{}]|\{[^{}]*\})*\})*)\}', sources, re.DOTALL
    )
    if len(matches) != 1 or not contracts:
        raise ContractError("expected one literal imageContracts registry")
    body = matches[0]
    entries = list(re.finditer(
        r'(\w+)\s*:\s*\{\s*checks:\s*\[\]CheckKey\{([^{}]*)\}\s*(?:,[^{}]*)?\}\s*,?', body
    ))
    remainder = body
    for entry in reversed(entries):
        remainder = remainder[:entry.start()] + remainder[entry.end():]
    if remainder.strip():
        raise ContractError("imageContracts has an unsupported registry expression")
    registered: set[str] = set()
    result: set[tuple[str, str]] = set()
    for entry in entries:
        name, raw_keys = entry.groups()
        if name not in contracts or name in registered:
            raise ContractError(f"unknown or duplicate image contract: {name}")
        registered.add(name)
        names = [part.strip() for part in raw_keys.split(",") if part.strip()]
        if not names or len(names) != len(set(names)):
            raise ContractError(f"empty or duplicate requirements: {name}")
        for key in names:
            if key not in keys:
                raise ContractError(f"unknown requirement: {key}")
            pair = contracts[name], keys[key]
            if pair in result:
                raise ContractError(f"duplicate contract/check value: {pair}")
            result.add(pair)
    if registered != contracts.keys():
        missing = ", ".join(sorted(contracts.keys() - registered))
        raise ContractError(f"unregistered image contracts: {missing}")
    return result


def _anchors(text: str) -> set[str]:
    counts: dict[str, int] = {}
    result: set[str] = set()
    for heading in re.findall(r'^#{1,6}\s+(.+?)\s*#*$', text, re.MULTILINE):
        slug = re.sub(r'[^\w\s-]', "", heading.lower()).replace(" ", "-")
        count = counts.get(slug, 0)
        counts[slug] = count + 1
        result.add(slug if count == 0 else f"{slug}-{count}")
    return result


def documented_contracts(root: Path) -> set[tuple[str, str]]:
    """Read explicit rows and verify that every linked requirement exists."""
    document = root / "docs/IMAGE_REQUIREMENTS.md"
    text = document.read_text()
    if text.count(BEGIN) != 1 or text.count(END) != 1:
        raise ContractError("images documentation needs one library-preflight table")
    block = text.split(BEGIN, 1)[1].split(END, 1)[0]
    lines = [line.strip() for line in block.splitlines() if line.strip()]
    if len(lines) < 3 or lines[0] != HEADER or not re.fullmatch(
        r'\|(?:\s*:?-+:?\s*\|){4}', lines[1]
    ):
        raise ContractError("invalid library-preflight table header")
    result: set[tuple[str, str]] = set()
    for line in lines[2:]:
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if not line.startswith("|") or not line.endswith("|") or len(cells) != 4:
            raise ContractError("invalid library-preflight table row")
        values = [re.fullmatch(r'`([a-z0-9.-]+)`', cell) for cell in cells[:2]]
        if not all(values) or not cells[2]:
            raise ContractError("each row needs a contract, check key and requirement")
        pair = values[0].group(1), values[1].group(1)
        if pair in result:
            raise ContractError(f"duplicate documented image requirement: {pair}")
        result.add(pair)
        link = re.fullmatch(r'\[[^\]]+\]\(([^)#]+)#([^)]+)\)', cells[3])
        if not link:
            raise ContractError(f"requirement needs a local documentation anchor: {pair}")
        target = (document.parent / link.group(1)).resolve()
        if not target.is_relative_to(root.resolve()) or not target.is_file():
            raise ContractError(f"missing local requirement document: {pair}")
        if link.group(2) not in _anchors(target.read_text()):
            raise ContractError(f"missing requirement documentation anchor: {pair}")
    return result


def compare(library_root: Path, images_root: Path) -> int:
    expected = library_contracts(library_root)
    actual = documented_contracts(images_root)
    missing = expected - actual
    extra = actual - expected
    if missing or extra:
        details = []
        if missing:
            details.append("undocumented: " + ", ".join(f"{c}/{k}" for c, k in sorted(missing)))
        if extra:
            details.append("not implemented: " + ", ".join(f"{c}/{k}" for c, k in sorted(extra)))
        raise ContractError("; ".join(details))
    return len(expected)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--images-root", type=Path, required=True)
    parser.add_argument("--library-root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args(argv)
    try:
        count = compare(args.library_root, args.images_root)
    except (ContractError, OSError) as error:
        print(f"image requirements comparison failed: {error}", file=sys.stderr)
        return 1
    print(f"image requirements comparison passed: {count} documented checks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
