# Release notes template

Copy this to `docs/release-notes/<tag>.md`, then fill it in. `make notes TAG=v1.28.0`
scaffolds the file from the commits in that release (grouped by section, with every
commit already linked).

```markdown
<One or two sentences: what changed, and why it matters. No heading — the
release is already titled with the tag.>

## Added

- **`Symbol`** — what it does, and why it matters. ([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))

## Changed

- **`Symbol`** — what changed, and what the reader has to do about it. ([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))

## Fixed

- **`Symptom`** — the bug and what it looked like from the outside. ([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))

## Internal

- Refactors, deps, tests, docs, CI. Only what a consumer might notice. ([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))

## Upgrade notes

- The one action a reader must take before upgrading. ([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))
```

## Rules

1. **No version heading.** The GitHub Release title is the tag, so do not start the
   body with `# v1.28.0` or `## v1.28.0`.
2. **No hard wrapping.** One entry per line, however long. Wrapping prose at 80
   columns puts line breaks in the middle of sentences, which shows up as broken
   text when the notes are copied or quoted.
3. **Sections in this order:** `Added`, `Changed`, `Fixed`, `Internal`, `Upgrade
   notes`. Delete the sections you do not need.
4. **One line per change.** Bold the symbol or symptom, then `—`, then the *why*.
   Put the detail in the clause, not in a sub-list.
5. **Every entry ends with a linked commit ref** —
   ``([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))``,
   with one link per commit when several commits make up one change. A bare hash is
   not clickable, and an unlinked hash is no use to the reader.
6. **No commit list at the bottom.** The refs on the entries are the reference, so a
   `## Commits` appendix is never added.
7. **`Upgrade notes` only when there is something to do** — a breaking change, a
   default change, or a migration. Omit the section otherwise.
8. **Leave out build/lint/test confirmations.** "Validated with `go build`" belongs
   in the commit message, not in the notes.
