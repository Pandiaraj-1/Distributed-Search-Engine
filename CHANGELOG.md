# SearchX AI changelog

## Unreleased

### Documentation

- Added the [stabilization plan](STABILIZATION_PLAN.md) for B01–B10, migration safeguards, RAG diagnostics and release gates.
- Recorded the planning baseline of 81 passed and 10 skipped. Docker connectivity returned, while the frontend and keyword stack were stopped.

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
