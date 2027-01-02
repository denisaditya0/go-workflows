# Handoff: v2.2.0 Shipped & v3 / Payload Offloading Design

Snapshot written: January 2, 2027, branch `v2` / `main`, latest release `v2.2.0`.

## 1. Current state of the repository

- **Latest Release:** `v2.2.0` (published Dec 21, 2026).
- **Branch status:** `v2` and `main` are fully in sync at HEAD `f5f39c7` (includes batch control-plane operations, atomic `SignalWithStart`, and the new MkDocs documentation site).
- **Documentation site:** Built with **MkDocs Material** (`docsite/`), fully populated with dedicated per-feature pages, guide, samples, internals, and release notes. Configured to deploy automatically to GitHub Pages on push to `main` via `.github/workflows/docs.yml` (requires "GitHub Actions" source in repo settings → Pages).
- **Module path:** `github.com/denisaditya0/go-workflows/v2` (Go 1.27.5).

---

## 2. What was recently added (v2.x cycle)

1. **Atomic `SignalWithStart` (v2.1.0):** `client.SignalWithStart` delivers a signal and starts a workflow in one atomic Postgres operation (`engine.WorkflowSignalWithStarter`).
2. **Batch Operations (v2.2.0):** `BatchSignalWorkflow`, `BatchCancelWorkflowInstances`, `BatchTerminateWorkflowInstances`, and `BatchRemoveWorkflowInstances` with bounded concurrency (default 8, tunable via `WithBatchConcurrency`) and aggregated `*BatchError` supporting `errors.Is`/`errors.As`.
3. **MkDocs Documentation Site:** Moved from Slate (Docker-based) to an MkDocs Material site in `docsite/`, featuring one page per feature, a generated releases index, and auto-deploy to GitHub Pages.

---

## 3. Future architecture roadmap: v3 "Blob-Centric" & Persistence Middleware

During discussions for large-scale data and RAG processing (where large payloads bloat PostgreSQL `history` and `attributes` tables), we designed a **v3 candidate architecture**:

### The Problem in v2
- Every event attribute and payload is serialized and inserted as a separate row in `attributes` (joined with `history`/`pending_events`).
- Large datasets (e.g., embeddings, RAG docs) bloat PostgreSQL, slow down replaying, and hit payload limits.

### The v3 Solution: Persistence Middleware (The "Blobber")
- **Core Invariant:** The `engine.Backend` port speaks only in *fully materialized events*. Storage encoding never escapes the backend boundary.
- **Backend Decorator Pattern:** A `Blobber` decorator wraps `engine.Backend`.
  - **Writes (Dehydrate):** Intercepts events above a size threshold (e.g. 8 KiB), computes a content-addressed SHA-256 key, puts the immutable bytes into a `BlobStore`, and replaces the attributes with a small `*history.BlobRef` envelope before writing to Postgres.
  - **Reads (Hydrate):** Intercepts history/task fetches, batch-retrieves blobs, verifies digests and sizes, decommresses, and deserializes back into typed attributes *before* the workflow executor ever sees them.
- **Why not hooks?** Workflow hooks (`middleware.Hook`) run *after* commit and never on replay; task middleware (`middleware.Middleware`) cannot cover client writes or history reads. The persistence layer *must* be at the `Backend` boundary so replay determinism is preserved.
- **Schema Migration Strategy (Zero Downtime):** Because an envelope is JSON starting with a `__blob_ref` key, the decoder can handle **dual formats inline**. Old inline rows remain readable forever; new rows use envelopes. No table rewrites or downtime required.

---

## 4. Quick reference for local development & testing

```bash
# Start Postgres
docker compose up -d

# Run short tests
go test -short -timeout 120s -race -count 1 -v ./...

# Run linters
make lint

# Preview documentation locally
cd docsite
pip install -r requirements.txt
# Copy build assets
cp ../docs/images/*.png docs/images/
cp ../docs/release-notes/*.md docs/releases/
rm -f docs/releases/TEMPLATE.md
for f in architecture background chains dashboard decisions developer-guide flow metrics postgres-schema scheduler tutorial; do
  cp "../docs/$f.md" docs/internals/
done
mkdocs serve
# Open http://localhost:8000
```
