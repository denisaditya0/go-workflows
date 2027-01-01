"""Generate docsite/docs/releases/index.md from the copied release-notes files.

Runs via the mkdocs-gen-files plugin at build time, so a newly copied
vX.Y.Z.md appears in the index without hand-editing.
"""
import re
from pathlib import Path

import mkdocs_gen_files

RELEASES = Path(__file__).parent / "docs" / "releases"

HIGHLIGHTS = {
    "v2.2.0": "Batch control-plane helpers: signal, cancel, terminate, remove many instances",
    "v2.1.0": "Atomic `SignalWithStart`",
    "v2.0.0": "v2 public-surface reset: `/v2` module path, `engine` storage port, top-level `postgres`",
    "v1.26.0": "Bounded database operations",
    "v1.9.0": "Durable cron and interval scheduler",
    "v1.7.0-postgres": "PostgreSQL becomes the only backend; promoted instance columns; new diagnostics UI",
}


def first_sentence(path: Path) -> str:
    """Fall back to the first prose line of the release note."""
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            words = line.split()
            return " ".join(words[:14]) + ("…" if len(words) > 14 else "")
    except OSError:
        pass
    return ""


def sort_key(name: str):
    m = re.match(r"v(\d+)\.(\d+)\.(\d+)", name)
    if m:
        return (0, int(m.group(1)), int(m.group(2)), int(m.group(3)), 0)
    # suffix releases (e.g. v1.7.0-postgres) sort after their base
    m = re.match(r"v(\d+)\.(\d+)\.(\d+)-(.+)", name)
    if m:
        return (0, int(m.group(1)), int(m.group(2)), int(m.group(3)), 1)
    return (1, 0, 0, 0, 0)


def table_for(major: int, files) -> str:
    rows = ["| Version | Highlights |", "|---|---|"]
    for f in files:
        ver = f.stem
        note = HIGHLIGHTS.get(ver) or first_sentence(f)
        rows.append(f"| [{ver}]({f.name}) | {note} |")
    return "\n".join(rows) + "\n"


all_files = sorted(
    (p for p in RELEASES.glob("v*.md") if p.name != "index.md"),
    key=lambda p: sort_key(p.stem),
    reverse=True,
)
v2 = [p for p in all_files if p.stem.startswith("v2")]
v1 = [p for p in all_files if p.stem.startswith("v1")]
latest = all_files[0].stem if all_files else "v2.2.0"

doc = f"""---
title: Releases
description: Release notes for every go-workflows version
---

# Releases

Release notes for every version, newest first. The latest release is [{latest}]({latest}.md).

!!! note
    These pages are generated from `docs/release-notes/` in the repository at build time — add a new `vX.Y.Z.md` there and it appears here automatically.

## v2

{table_for(2, v2)}
## v1

{table_for(1, v1)}
"""

with mkdocs_gen_files.open("releases/index.md", "w") as f:
    f.write(doc)

mkdocs_gen_files.set_edit_path("releases/index.md", "gen_release_pages.py")
