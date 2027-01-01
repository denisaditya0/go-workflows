# Documentation

This repository has two kinds of documentation:

## 1. Documentation website (`docsite/`) — published to GitHub Pages

The user-facing documentation site, built with [MkDocs Material](https://squidfunk.github.io/mkdocs-material/). **It is deployed to GitHub Pages automatically on every push to `main`** (see `.github/workflows/docs.yml`) at:

**https://denisaditya0.github.io/go-workflows/**

Structure:

- `docsite/mkdocs.yml` — site config and navigation
- `docsite/docs/index.md` — landing page
- `docsite/docs/features/` — one page per feature (workflows, scheduler, signals, batch operations, …)
- `docsite/docs/guide/` — the full API-level guide, samples list, backends, FAQ
- `docsite/docs/internals/` — the internal design docs (copied from `docs/*.md` at build time)
- `docsite/docs/releases/` — release notes (copied from `docs/release-notes/` at build time)
- `docsite/docs/includes/` — shared snippets (e.g. the quickstart Go program)

### Editing content

- **Feature pages, landing page, guide pages**: edit the Markdown in `docsite/docs/` directly.
- **Release notes**: edit `docs/release-notes/vX.Y.Z.md` (the source of truth); the site copies them at build time. Add the highlight to `docsite/gen_release_pages.py`'s `HIGHLIGHTS` map so the index table shows a summary.
- **Internal design docs**: edit `docs/*.md` (the source of truth); the site copies them at build time.

### Previewing locally

```bash
pip install -r docsite/requirements.txt

# copy build-time sources (internals + release notes + images) — CI does this too
cp docs/images/*.png docsite/docs/images/
cp docs/release-notes/*.md docsite/docs/releases/
rm -f docsite/docs/releases/TEMPLATE.md
for f in architecture background chains dashboard decisions developer-guide flow metrics postgres-schema scheduler tutorial; do
  cp "docs/$f.md" docsite/docs/internals/
done
sed -i 's|\[`samples/`](\.\./samples)|[`Samples`](../samples/index.md)|; s|\[`samples/scheduler`](\.\./samples/scheduler)|[`samples/scheduler`](../samples/index.md)|' docsite/docs/internals/tutorial.md

# serve with live reload
mkdocs serve -f docsite/mkdocs.yml
# open http://localhost:8000
```

### Regenerating guide pages from Slate includes (rare)

`docsite/convert_includes.py` regenerates `guide/index.md`, `guide/backends.md`, `guide/faq.md`, and `samples/index.md` from the legacy Slate includes in `docs/source/includes/`. Only needed if those includes change:

```bash
cd docsite && python convert_includes.py
```

## 2. Plain-Markdown developer notes (`docs/*.md`)

Internal notes kept in the repository (source of truth for the site's *Internals* and *Releases* sections), including:

- `background.md` — what this fork inherits from upstream and what it drops
- `tutorial.md` — hands-on walkthrough from concepts to working code
- `architecture.md` — components and control flow
- `decisions.md` — design decisions and findings
- `scheduler.md` — the durable scheduler reference
- `metrics.md` — metric keys, kinds, units and cardinality rules
- `dashboard.md` — the optional HTTP/JSON control plane (workflows + schedules)
- `postgres-schema.md` — configurable schema support
- `developer-guide.md`, and the `fix-*.md` / `design-*.md` / `handoff-*.md` notes
- `release-notes/` — one file per released version

## 3. Legacy Slate source (`docs/source/`)

The upstream fork's Slate documentation (`docs/source/`), still buildable with `./serve.sh` / `./build.sh`. Its content has been ported into the MkDocs site (`docsite/convert_includes.py`); it is kept as the source the guide pages were generated from.
