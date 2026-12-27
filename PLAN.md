# SearchX AI implementation plan

Extend SearchX with optional semantic search and cited answers over the existing corpus. Keep keyword search available when every AI component is offline. Work incrementally on `feature/searchx-ai` under [AGENTS.md](AGENTS.md). Track execution and test evidence in [PROGRESS.md](PROGRESS.md).

## Verified starting point

| Path | Behavior confirmed in source |
| --- | --- |
| [crawler/crawler.py](crawler/crawler.py) | `push_urls_to_kafka()` sends URL and depth to `urls-to-crawl`. Three `kafka_worker()` threads use group `crawler-workers`. Redis DB 0 tracks visited URLs. |
| [crawler/crawler.py](crawler/crawler.py) | `crawl_page()` extracts text. `save_page()` stores the first 10,000 characters in PostgreSQL `pages.content` and skips existing URLs. `save_links()` records up to 20 outgoing links per crawl in `links`. |
| [indexer/indexer.py](indexer/indexer.py) | `compute_pagerank()` scores the link graph. `index_all_pages()` indexes stemmed `clean_text()` output in `web-pages` with Elasticsearch `_id` equal to PostgreSQL `pages.id`. |
| [search_api/main.py](search_api/main.py) | `search()` combines 70% Elasticsearch score and 30% PageRank, strips URL fragments and caches results in Redis DB 1 for 300 seconds. The response omits the document ID and body. |
| [frontend/src/App.tsx](frontend/src/App.tsx) | `handleSearch()` and `handleTyping()` call localhost directly. [Nginx](frontend/nginx.conf) already proxies `/api/`. |

**Data protection.** [Compose](docker-compose.yml) can start the batch indexer before crawling finishes. `create_search_index()` deletes the current index before rebuilding. Use isolated fixtures for tests. Never invoke the legacy indexer to populate Qdrant or start the entire stack against existing volumes for a baseline check.

## Proposed design

- A separate `agent_service/` reads permitted PostgreSQL pages in ID order, splits readable text, embeds passages and upserts them into a private Qdrant collection. The ingestion job runs explicitly. Preserve the existing crawler, Kafka topic, Redis keys and keyword index.
- For keyword candidates, retain Elasticsearch hit IDs internally and fetch authorized PostgreSQL rows with parameterized queries. Verify ID and source URL correspondence before using evidence. Skip missing or mismatched records. Avoid joining on the public result URL because it loses fragments.
- For semantic candidates, keep `page_id`, chunk position, title, URL, source timestamp, content hash, model and chunking version. Fuse rankings at page level, then choose distinct passages. Resolve citations against the selected evidence.
- Expose additive `GET /ai/health` and `POST /ai/semantic-search`, `/ai/hybrid-search` and `/ai/ask` routes. Keep the existing four GET routes and their response fields unchanged. The UI and MCP server share retrieval and authorization rules.
- Treat indexed text as untrusted input. Enforce authorization before retrieval and tool execution, restrict model context to permitted evidence and keep credentials out of prompts and logs. Use approved public or synthetic data only.

## Seven-day delivery sequence

Each day is a proposed milestone. Run relevant tests after each change and record commands, outcomes and remaining issues in the tracker.

### Day 1 — Establish the baseline and isolate AI services

- Capture Pytest contracts for `/`, `/search`, `/autocomplete` and `/stats`, including pagination, validation, caching and score fields. Add Playwright coverage for search, suggestions, result links and pagination.
- Use disposable data stores. Avoid unguarded imports of crawler and indexer modules because they initialize external resources.
- Add optional Compose services for Qdrant and the typed FastAPI agent, a separate persistent vector volume, readiness checks, pinned dependencies and a secret-free `.env.example`. Leave AI disabled by default.

**Exit check.** Existing flows pass with AI disabled. The isolated AI service reports dependency readiness without triggering crawling or indexing.

### Day 2 — Backfill readable passages

- Build `agent_service/app/ingestion/` with a read-only loader, LangChain splitter, configurable embeddings and a dry-run report. Validate vector dimensions against the selected model.
- Start evaluation at 500 tokens per passage and 75 tokens of overlap. Use deterministic point IDs, retryable batches and content hashes. Reconcile stale chunks only after successful replacement. Keep the previous collection available during model changes.

**Exit check.** Repeating a fixture backfill yields identical point IDs and counts. Test empty text, changed documents, interrupted batches and missing sources. Verify no writes to PostgreSQL or Elasticsearch.

### Day 3 — Evaluate hybrid retrieval

- Implement lexical, semantic and hybrid retrieval in `agent_service/app/retrieval/`. Start with reciprocal rank fusion and deduplicate pages before selecting passages.
- Label a small question set with expected source IDs. Compare keyword, vector and hybrid Recall@5, mean reciprocal rank and retrieval latency.

**Exit check.** Fixed inputs yield repeatable ordering. Every passage resolves to an authorized page. When Qdrant fails, return clearly identified keyword evidence if available.

### Day 4 — Generate cited answers with LangChain

- Implement `agent_service/app/rag/` and typed Pydantic request and response models. Bound question length, passage count, context size and generation time.
- Build citations from server-held source metadata. Reject unknown references. Return `insufficient_evidence` when the corpus cannot support an answer. Distinguish dependency failures from missing evidence.

**Exit check.** Mocked model tests cover valid answers, fabricated citations, hostile page instructions, irrelevant evidence and timeouts. Review factual support separately from citation ID validity.

### Day 5 — Bound the LangGraph workflow

- Implement typed state and nodes in `agent_service/app/graph/`. Validate and authorize, retrieve, select evidence, generate, validate citations and finish.
- Permit at most one correction attempt within an overall deadline. Record outcome and timing without raw queries or document text.

**Exit check.** Tests demonstrate termination on every branch, including authorization denial, repeated invalid citations and unavailable dependencies.

### Day 6 — Add read-only MCP tools and the optional UI

- Use the official MCP Python SDK in `mcp_server/`. Expose bounded keyword, semantic and hybrid search, authorized document lookup and sanitized index statistics. Reject arbitrary SQL, commands, URLs and write requests.
- Extend `frontend/src/App.tsx` and `frontend/nginx.conf` with optional Ask AI controls, safe citation links, loading and failure states. Keep local development routing and existing results functional.

**Exit check.** Test invalid tool inputs and denied documents. Playwright confirms a user can switch modes, open a cited source and continue searching after an AI failure.

### Day 7 — Validate, document and rehearse rollback

- Run Pytest and Playwright with AI enabled and disabled. Simulate Qdrant, MCP and model outages. Compare retrieval results with Day 3 and record limitations.
- Review published database ports, hardcoded credentials, permissive CORS, query logging and crawler destination restrictions before any shared deployment.
- Document tested startup, backfill and recovery commands. Disable AI routing and optional services, preserve all volumes and verify legacy behavior again.

**Exit check.** Record passing checks, failures and untested scenarios. Release only when legacy regressions are resolved, unauthorized retrieval is blocked and rollback has been demonstrated.

## Decisions pending measurement

Live document counts, ID alignment, Kafka partitions, latency and machine capacity remain unverified. Select the embedding model, generation provider and package pins after compatibility checks. The initial corpus cannot recover text beyond the crawler's storage limit. Defer recrawl policy changes, event-driven embedding updates and ranking rewrites to separate reviews.
