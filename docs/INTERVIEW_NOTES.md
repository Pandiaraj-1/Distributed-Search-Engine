# SearchX interview preparation

**How would you explain the architecture?** Kafka distributes crawl jobs. PostgreSQL preserves readable pages and the link graph. Elasticsearch serves keyword ranking with PageRank, and Redis caches results. The optional agent embeds overlapping passages in Qdrant and uses LangChain for evidence-bound answers. Stopping AI leaves the keyword path available.

**Why use PostgreSQL for embeddings?** The indexer ties Elasticsearch IDs to pages.id. Reading stored text in a read-only transaction keeps passage extraction independent of keyword analysis. The crawler's 10,000-character limit bounds what can be recovered.

**How do you demonstrate idempotence?** Repeat ingestion and inspect the dry run for unchanged sources. Stable identifiers avoid duplicate points. Source deletion, stale keyword IDs and embedding model changes still need explicit reconciliation or migration.

**What does MCP add?** A separate stdio server implements discovery, schemas and authorized read-only calls. LangGraph controls dispatch and fallback. Explain how a failed semantic request reaches keyword search once and why invalid input must be rejected before dispatch.

**What did you measure?** Semantic hit@5 was 5/5 against keyword 3/5, yet only one question yielded a cited answer. A page match may omit the relevant passage. Inspect chunk boundaries, evidence scores, model output and citation validation separately before changing thresholds. The sample is too small for a general quality claim.

**Describe a failure you diagnosed.** Stopping Qdrant exposed a DNS delay longer than the health budget. Bounding the wait produced a predictable 503. Chromium verified keyword search with AI stopped. Restoring AI preserved the fixture data. Explain why cancellation of a waiting coroutine may leave a worker thread active.

**What would you improve first?** Rotate the historical database credential, close old host bindings after backup verification, migrate to user-scoped authorization and isolate crawler egress. Then expand the evaluation set with unanswerable and adversarial questions and measure latency under load.

**Demo sequence** — Use the [runbook](../README.md) to show a keyword result, compare semantic results, inspect a citation or abstention and list tools via the MCP client. Use the isolated CI rehearsal for failure demonstrations.
