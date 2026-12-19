# Releasing

Releases are a **semver tag on `main` plus a GitHub Release**. Pushing only a tag is
not enough: `go get` resolves tags, but the GitHub **Releases** page (and the
"Latest" marker) only shows Release objects. Always use `make release`, which does
both in one step.

## Versioning

- **patch** (`v1.13.3`) — fixes, docs, tests, additive internals.
- **minor** (`v1.14.0`) — new public API or opt-in features (new options, capability
  interfaces, new exported methods).
- **major** (`v2.0.0`) — behavior or default changes. Example: enabling task
  notifications by default changes the connection/DB-load profile and silently switches
  idle polling to backoff, so it belongs in a major.

## Before releasing

1. `main` is green in CI (`Build & Test`, `Workflow Analyzer Tests`, `Postgres Backend Tests`).
2. You are on `main` and the working tree is clean.
3. `gh auth status` succeeds (the GitHub CLI is required).
4. Write release notes. Put them in `docs/release-notes/vX.Y.Z.md`, following
   `docs/release-notes/TEMPLATE.md`. `make notes TAG=vX.Y.Z` scaffolds the file
   from the release's commits, grouped by section, with every entry carrying its
   commit ref. Without a notes file the target falls back to
   `gh release create --generate-notes`, which is sparse for direct pushes.

## Release notes

Every release follows one shape: a one- or two-sentence summary, then `Added`,
`Changed`, `Fixed`, `Internal` and `Upgrade notes` (only when there is an action to
take). One line per change, no hard wrapping, and every line ends with its commit
ref as a link — ``([`abc1234`](https://github.com/denisaditya0/go-workflows/commit/abc1234))``.
There is no separate commit list at the bottom; the refs on the entries are the
reference. See `docs/release-notes/TEMPLATE.md` for the skeleton and the full rules.

`make notes` writes the skeleton from the commit range of the tag (the previous
tag up to the tag, or up to `HEAD` when the tag does not exist yet), so every entry
already carries the commit it came from.

## Release

```sh
make notes TAG=v1.13.3                      # scaffold docs/release-notes/v1.13.3.md
make release TAG=v1.13.3 NOTES=docs/release-notes/v1.13.3.md
```

What it does, in order:

1. Fails fast unless you are on `main`, the tree is clean, the tag does not exist,
   the notes file exists, and `gh` is installed.
2. `go build ./...` and `go vet ./...`.
3. Creates the annotated tag and `git push origin main <tag>`.
4. `gh release create <tag> --title <tag> --notes-file <notes> --verify-tag --latest`
   (or `--generate-notes` when `NOTES` is omitted).

## Manual fallback

If `make` is unavailable:

```sh
git tag -a v1.13.3 -m v1.13.3
git push origin main v1.13.3
gh release create v1.13.3 --title v1.13.3 \
  --notes-file docs/release-notes/v1.13.3.md --verify-tag --latest
```

## Verify

```sh
gh release list --limit 3                 # newest should read "Latest"
git ls-remote --tags origin | grep v1.13.3
```

## Do not

- Push a tag without creating the Release (this is the gap `make release` closes).
- Reuse a tag or an already-applied migration number; add a new one.
- Move the "Latest" marker to an older patch (only the newest `make release` sets it).
