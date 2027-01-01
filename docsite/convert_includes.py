#!/usr/bin/env python3
"""Convert Slate includes (docs/source/includes/*.md) into MkDocs pages."""
import re
from pathlib import Path

ROOT = Path(__file__).parent
DOCS = ROOT / "docs"
INC = ROOT.parent / "docs" / "source" / "includes"

FRONT = {
    "_guide.md": ("Guide", "guide/index.md", "Guide",
                  "The complete API-level reference for go-workflows"),
    "_samples.md": ("Samples", "samples/index.md", "Samples",
                    "Runnable example programs for every feature"),
    "_backends.md": ("Backends", "guide/backends.md", "Backends",
                     "PostgreSQL backend options and schema"),
    "_faq.md": ("FAQ", "guide/faq.md", "FAQ",
                "Versioning, upgrades, and frequently asked questions"),
}


def convert(text: str) -> str:
    # Slate image refs -> MkDocs-relative
    text = text.replace('src="./images/', 'src="../images/')

    # asides -> admonitions
    def aside(m):
        cls = m.group(1)
        body = m.group(2).strip()
        kind = "warning" if cls == "warning" else "note"
        body = body.replace("<code>", "`").replace("</code>", "`")
        body = re.sub(r"<[^>]+>", "", body)
        indented = "\n".join("    " + ln if ln.strip() else "" for ln in body.splitlines())
        return f"!!! {kind}\n\n{indented}\n"

    text = re.sub(
        r'<aside class="(\w+)">\s*(.*?)</aside>', aside, text, flags=re.S
    )

    # strip clear-both divs
    text = re.sub(r'<div style="clear: both"></div>\n?', "", text)

    # Slate "tab label" lines (`> Some label` right before a code fence) -> bold lead-in
    text = re.sub(
        r"^> (.+?)\s*:?\s*\n(?=\n?```)",
        lambda m: f"**{m.group(1).rstrip(':')}**\n\n",
        text,
        flags=re.M,
    )
    text = text.replace("****", "**")

    # multi-line `> **Security note:** ...` blockquotes -> admonition
    def quote_admonition(m):
        body = "\n".join(ln[2:] if ln.startswith("> ") else ln[1:]
                         for ln in m.group(1).splitlines())
        return f"!!! warning\n\n" + "\n".join(
            "    " + ln if ln.strip() else "" for ln in body.splitlines()) + "\n"

    text = re.sub(r"^> (.+(?:\n>.+)*)$", quote_admonition, text, flags=re.M)

    # fix internal links
    text = text.replace("docs/scheduler.md", "../internals/scheduler.md")
    text = text.replace("](#backends)", "](backends.md)")
    text = text.replace("](#queues)", "](../features/workers-queues.md)")
    text = text.replace("](#canceling-workflows)", "](#canceling-workflows)")

    # collapse >2 blank lines
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip() + "\n"


for src, (title, dst_rel, nav_title, desc) in FRONT.items():
    raw = (INC / src).read_text(encoding="utf-8")
    body = convert(raw)
    dst = DOCS / dst_rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    fm = (
        "---\n"
        f"title: {nav_title}\n"
        f"description: {desc}\n"
        "---\n\n"
    )
    dst.write_text(fm + body, encoding="utf-8")
    print(f"wrote {dst.relative_to(ROOT)}")
