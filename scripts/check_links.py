#!/usr/bin/env python3
"""Fail if a relative Markdown link points at a file that doesn't exist."""
import pathlib
import re
import sys

root = pathlib.Path(__file__).resolve().parent.parent
link = re.compile(r"\]\(([^)\s]+)\)")
broken = []
for md in root.rglob("*.md"):
    if ".git" in md.parts:
        continue
    for target in link.findall(md.read_text(encoding="utf-8")):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        path = target.split("#", 1)[0]
        if path and not (md.parent / path).exists():
            broken.append(f"{md.relative_to(root)}: {target}")
if broken:
    print("broken links:\n  " + "\n  ".join(broken))
    sys.exit(1)
print("all relative links resolve")
