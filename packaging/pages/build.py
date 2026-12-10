#!/usr/bin/env python3
"""Builds the GitHub Pages site from CHANGELOG.md.

Usage: packaging/pages/build.py <output dir> [<tag>]

Writes versions.json, the list the app checks for updates, and index.html,
which leads to the releases. With a tag (v1.2.3) it fails unless that is the
newest version in the changelog.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RELEASES = "https://github.com/mnem0c0der/kafka-explorer/releases"

VERSION = re.compile(r"## \[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})$")
SECTION = re.compile(r"### (.+)$")
ITEM = re.compile(r"( *)- (.+)$")
CONTINUED = re.compile(r" +(\S.*)$")


def plain(text):
    """Markdown as the app shows it: no code or bold marks, links as their text."""
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    return text.replace("`", "").replace("**", "")


def parse(changelog):
    versions = []
    sections = items = None
    for line in changelog.splitlines():
        if line.startswith("## "):
            sections = items = None
            if m := VERSION.match(line):
                sections = []
                versions.append({"version": m[1], "date": m[2], "sections": sections})
        elif sections is None:
            continue
        elif m := SECTION.match(line):
            items = []
            sections.append({"title": m[1], "items": items})
        elif items is None:
            continue
        elif m := ITEM.match(line):
            if m[1] and items:  # an item of an item
                items[-1] += f"\n– {m[2]}"
            else:
                items.append(m[2])
        elif items and (m := CONTINUED.match(line)):
            items[-1] += f" {m[1]}"
    for version in versions:
        for section in version["sections"]:
            section["items"] = [plain(i) for i in section["items"]]
    return versions


def main():
    out = Path(sys.argv[1])
    tag = sys.argv[2] if len(sys.argv) > 2 else ""
    versions = parse((ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))
    if not versions:
        sys.exit("no versions in CHANGELOG.md")
    newest = "v" + versions[0]["version"]
    if tag and tag != newest:
        sys.exit(f"the newest version in CHANGELOG.md is {newest}, not {tag}")
    out.mkdir(parents=True, exist_ok=True)
    (out / "versions.json").write_text(
        json.dumps({"versions": versions}, ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
    )
    (out / "index.html").write_text(
        '<!doctype html><meta charset="utf-8"><title>Kafka Explorer</title>\n'
        f'<meta http-equiv="refresh" content="0; url={RELEASES}">\n'
        f'<a href="{RELEASES}">Kafka Explorer releases</a>\n',
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
