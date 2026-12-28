# SearchX AI changelog

## Unreleased

### v2.0.0-beta.1 · proposed experimental portfolio release

- Added [release verification](RELEASE_NOTES.md), a [synthetic walkthrough](DEMO.md) and deployment, architecture and portfolio guides. No runtime changes in Phase 7.
- Scope is limited to local demonstrations. B7, multi-02, limited public correctness and pending reference review block production.

### Phase 6B.3 — frozen evidence selection candidate

- Added bounded sentence selection and verification against the original passages, with statement-specific polarity checks and attribute vetoes.
- Added isolated Qdrant and Gemma experiments, regression tests and a sealed 20-question comparison. Held-out strict correctness rose from 5/12 to 7/12. Conflicting schedules and a development recovery regression block production release.

### Phase 6B.2 — B12 and B13

- Check recognized compound requirements against verified sentences. Attempt at most one local extractive repair and revalidate the complete draft within the existing deadline.
- Added sanitized recovery measurements, a provisional reviewer worksheet, fresh public and synthetic fixtures, and paired Gemma results. Generalization failures block release.

### Phase 6B — B11 candidate

- Require complete cited extracts and reject an entire draft on failed support, relevance or verification. The answer contract is unchanged. Expect more abstentions on paraphrases and compound questions.
- Add fixed RAG diagnostic codes, local Gemma comparisons, long synthetic fixtures and regression coverage. [Quality release remains blocked](RAG_DIAGNOSIS.md#phase-6b-local-generation).

### Phase 5 — B08 and B09

- Routed AI questions through the browser origin with optional Docker DNS discovery and a local development proxy. Deploy the new network definition with the frontend. Separate AI projects need the shared network overlay described in README.md.
- Added keyword API liveness and bounded readiness checks. Compose now detects storage failures through the API and frontend. Redis outages allow degraded keyword service. The root discovery contract is unchanged.

### Documentation

- Added the [stabilization plan](STABILIZATION_PLAN.md) for B01–B10, migration safeguards, RAG diagnostics and release gates.
- Recorded the planning baseline of 81 passed and 10 skipped. Docker connectivity returned, while the frontend and keyword stack were stopped.

### Fixed locally — Phase 4

- B07 counts successful eligible cache hits, misses and numbered page requests through one post-response path. Optional Redis writes are never retried automatically.
- B10 removes historical searches from autocomplete and stats. Only five reviewed public topics qualify for internal counts. The sorted set expires as a unit after 24 hours. The versioned response cache uses keyed digests, omits input text and expires after five minutes.
- [Privacy limits and legacy cleanup](BUG_REPORT.md#privacy-and-accounting-policy) document operator steps. Existing Redis data was left untouched.

### Fixed locally — Phase 3

- B05 updates changed page titles and bounded text in place. Unchanged crawls keep their timestamp. A one-URL refresh bypasses the visited check without clearing Redis or following links.
- B06 enforces non-null directed pair uniqueness, keeps reverse and historical links and makes PostgreSQL replay idempotent. Existing installs need a separately approved [migration](migrations/003_directed_links.sql) before the updated crawler runs.
- Explicit Qdrant sync reuses embeddings for metadata-only changes. See the [rehearsal and operating limits](BUG_REPORT.md#phase-3--pre-fix-reproduction-at-4bcbb4a). No user installation was migrated.

### Fixed locally — Phase 2

- B01 ranks a bounded keyword candidate set before slicing, resolves ties by page ID and keeps the best safe result for each fragment-free URL. Public and read-only routes share the order.
- Corrected supported totals and final-page bounds, isolated old cache entries and allowed navigation beyond page seven. Index changes can still move page boundaries during the five-minute cache lifetime.
- Added regression, disposable Elasticsearch and Chromium checks. [Local results and limitations](BUG_REPORT.md#phase-2--b01-pagination).

### Fixed locally — Phase 1

- B02 isolates API requests with bounded PostgreSQL leases.
- B04 rolls back failed transactions, discards broken clients and closes pools during shutdown.
- B03 commits pages and links together, marks visited after commit and acknowledges processed Kafka offsets explicitly.

Added isolated PostgreSQL and Kafka regressions. [Verification and replay limits](BUG_REPORT.md) include Redis failures after commit. No schema migration or deployment.

## Implementation baseline · 4ad6aa2

The feature branch includes optional semantic retrieval, grounded answers, MCP tools, LangGraph routing, security controls, browser modes and CI. See [progress](PROGRESS.md) for historical verification. The original main baseline is c697774.
