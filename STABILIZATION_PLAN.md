# SearchX AI stabilization plan

**Approval pending. No fixes applied.** Work on fix/searchx-stabilization at 4ad6aa2, shared with feature/searchx-ai. Main remains at c697774. The requested stabilization branch supersedes the original feature-branch instruction for this work. Preserve the existing APIs, authentication, separate AI profile and independent keyword path. Make each phase separately reviewable. Approval for Phase 1 does not authorize migrations, deployment or Git operations.

## Evidence and limits

Reviewed [repository rules](AGENTS.md), [original plan](PLAN.md), [execution history](PROGRESS.md) and [bug report](BUG_REPORT.md). The report and both planning files were zero bytes on inspection. IDs and severity come from the supplied review. The implementation at HEAD takes precedence over historical proposals. In particular the current batch indexer upserts and the current answer route is /api/ai/ask.

**Reproduced** means current Python function bodies executed with synthetic dependencies, without service imports or live writes. **Source** means the cited logic is present. Timing failures, production data counts and outage impact remain unmeasured unless explicitly stated. All tests and acceptance gates below are proposed. The earlier four high and six medium classifications are retained for traceability. Privacy remains a release blocker regardless of severity.

### Baseline and Docker diagnosis

- Ran git status -sb, git log -2 --oneline and git branch -v. Only the three untracked Markdown placeholders were present. No tracked diff.
- WSL now reaches Docker Desktop 4.61.0 via /var/run/docker.sock. Both client and engine reported 29.2.1. Compose v5.0.2 passed `docker compose --profile ai --profile batch config -q`. Earlier connectivity failure has cleared. Its original cause is unknown.
- docker ps -a showed agent healthy and Qdrant running. Frontend, search API, PostgreSQL and Redis exited 0. Elasticsearch exited 137 with OOMKilled=false. Kafka and ZooKeeper exited 1 and crawler was Created. These codes do not explain root cause. Localhost port 3000 refused connection. No restart or data access attempted.
- docker inspect showed existing stopped PostgreSQL, Redis and Elasticsearch containers configured to publish 5432, 6379 and 9200 without a host IP. Starting them unchanged risks external exposure. Current Compose omits those bindings. Verify mount identity, backups, restore procedure and firewall before any approved migration. Inspect sanitized service logs and resource limits in isolation before attributing failures.
- Using the existing /tmp/searchx-review virtual environment, `PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -rs -p no:cacheprovider tests` returned **81 passed, 10 skipped in 4.85s**. `python -m pip check` passed. Missing SEARCHX_FRONTEND skipped one tests/test_day1.py and eight tests/test_day6.py browser cases. Missing SEARCHX_LIVE skipped tests/test_live.py. These are explicit opt-ins. Docker availability alone cannot enable them. The live probe writes Redis through public search. No browser functionality verified in this run.

## Phase 1 — PostgreSQL isolation

**Dependency order** — B02 establishes API ownership. B04 defines its failure paths. B03 applies the same transaction boundaries to the crawler before freshness work. No schema changes in this phase.

### B02 · High · Source — Search requests share state

[search_api/main.py](search_api/main.py) lines 41–48 and 95–115, 250–315. Synchronous stats() shares one module cursor across calls and readonly_stats() delegates to it. indexed_document() opens a separate cursor on the same connection. Overlapping execute/fetch pairs can exchange or lose results. No live race reproduced.

- **Change** — Use a bounded thread-safe pool per API process and a scoped cursor per unit of work. Return connections on all exits. Keep PostgreSQL work separate from Redis and Elasticsearch waits. Size the total across processes against the database connection budget.
- **Regression** — Add tests/test_stabilization_db.py. Force interleaving with barriers between execute and fetch using distinct page and link totals. Run parallel /stats, authenticated /readonly/stats and /readonly/documents/{page_id} against disposable PostgreSQL. Exercise more callers than pool slots and inspect checkout counts.
- **Pass** — Every successful response matches its fixture, authorization and URL matching hold, no shared cursor or leaked checkout, bounded saturation produces a sanitized 503 and subsequent calls recover.

### B03 · High · Source — Crawler writes share a transaction

[crawler/crawler.py](crawler/crawler.py) lines 38, 83–153, 186–229 and 290–318. Three kafka_worker() threads share a connection and cursor. save_page() and save_links() commit separately and swallow failures. crawl_page() marks Redis visited before persistence. One rollback can affect another worker and incomplete data can be marked complete.

- **Change** — Scope one transaction to each successfully parsed page and its link writes. Pass its cursor to both helpers. Commit before marking visited and propagate failures for bounded retry or explicit batch failure. Keep network fetches outside transactions. Include startup and final count cursors in ownership review. Preserve Kafka topic, group and normal crawl mode.
- **Regression** — In disposable PostgreSQL run three concurrent workers with synthetic URLs. Pause after insert, inject one link failure and verify the other workers commit. Retry the failed page. Simulate Redis failure after commit and check retry behavior. Use fixtures for HTTP and worker scheduling.
- **Pass** — No cross-worker rollback, partial page/link commit or premature visited flag. Failure is observable and retriable. No connection remains checked out. Duplicate suppression on replay is completed by B06.

### B04 · High · Source — Failed transactions survive the request

[search_api/main.py](search_api/main.py) stats() and indexed_document() convert exceptions to HTTP errors without ending the shared PostgreSQL transaction. A failed statement can poison subsequent requests. Successful reads can also leave idle transactions. Crawler rollback exists but shares the B03 boundary.

- **Change** — Finish read transactions explicitly or use scoped autocommit for independent reads. Roll back failed transactions before reuse. Discard broken connections, bound reconnects and preserve existing 404/503 semantics. Avoid retrying ambiguous writes.
- **Regression** — Reuse a one-slot pool after a deliberate SQL error, cancellation, clean no-row result and simulated disconnect. Assert rollback or discard before next checkout. Verify the following valid stats and document reads without restarting. Inspect test sessions for idle transactions.
- **Pass** — No aborted or idle transaction survives return. Healthy requests recover after dependency restoration. Unavailable storage produces bounded sanitized failures without credentials or SQL in responses.

## Phase 2 — B01 · High · Reproduced — Pagination

[search_api/main.py](search_api/main.py) search(), readonly_search() and _ranked_search(), lines 68–85 and 116–191. Elasticsearch advances by size but fetches twice that many. URL filtering, fragment deduplication, 70/30 score blending and sorting occur independently inside each window. Raw totals precede filtering. [frontend/src/App.tsx](frontend/src/App.tsx) handleSearch() consumes those totals.

- **Reproduction** — Six ordered hits with IDs 0–5, scores 1 minus 0.01 times ID, PageRank 0.5 for ID 2 and 0.01 otherwise. Size two yielded [2,0] then [2,3]. ID 2 repeated and ID 1 was missing from the first four positions.
- **Change** — Establish one deterministic order for a fixed index snapshot, then select the best safe result per fragment-free URL before slicing. Preserve score fields and MCP page IDs. Compare bounded candidate processing against Elasticsearch scoring with a sortable unique tie-breaker. Do not silently introduce a mapping change. Align total and last-page validation with the supported result window. Version cache keys to avoid serving old page boundaries.
- **Regression** — Add tests/test_stabilization_search.py for the fixture above, equal scores, fragments spanning pages, unsafe URLs, empty results, changing page sizes, last legal and first invalid offsets, cold and warm cache and read-only search. Compare against an independent sorted unique reference and a real disposable index.
- **Pass** — For a stable corpus, concatenated pages exactly match the reference without gaps or overlaps. Totals describe retrievable unique results. Repeated requests are stable. Public fields and protected tool results remain compatible. Recheck after B06 changes graph weights.

## Phase 3 — Freshness and link integrity

**Dependency** — B03 must isolate each write first. B05 preserves identity for both indexes. B06 stabilizes the graph used in B01.

### B05 · Medium · Source — Existing URLs retain old text

[crawler/crawler.py](crawler/crawler.py) create_tables(), save_page() and crawl_page() use ON CONFLICT (url) DO NOTHING. The first 10,000 characters are stored. Re-fetching a changed URL cannot refresh that row. [indexer/indexer.py](indexer/indexer.py) index_all_pages() and [vector sync](agent_service/app/ingestion/sync.py) sync() depend on those rows.

- **Change** — Update changed title, bounded content and timestamp in place. Preserve ID and existing rank until recomputation. Avoid unnecessary timestamp churn for identical input. Refresh keyword and vector indexes through their existing explicit jobs and account for the 300-second cache.
- **Regression** — Crawl A, identical A and shorter B under one URL. Check ID, timestamp, title, truncation and link consistency. Refresh both disposable indexes. Verify old text and excess chunks disappear, updated text resolves through MCP and citations, and a repeat sync is unchanged.
- **Pass** — One stable row and Elasticsearch ID, current passages and no obsolete evidence after completed sync and cache expiry. Unchanged crawls cause no embedding rewrite. No claim of automatic propagation between jobs.

### B06 · Medium · Source — Duplicate directed edges

[crawler/crawler.py](crawler/crawler.py) create_tables() and save_links() append unconstrained rows. [indexer/indexer.py](indexer/indexer.py) compute_pagerank() counts repeated rows in incoming and outgoing lists. Uneven duplication can bias rankings. Actual duplicate volume is unknown.

- **Change** — Agree on exact directed URL-pair equality. Deduplicate within the existing 20-link storage policy and enforce uniqueness in PostgreSQL after reviewed cleanup. Use conflict-safe writes. Decide separately whether removed edges should expire. Avoid silently discarding historical links.
- **Regression** — Seed duplicates, reversed edges, nulls and repeated anchors in a clone. Replay concurrent identical crawls, then run migration twice. Compare distinct edges, database counts and PageRank against a deduplicated reference.
- **Pass** — Each accepted directed pair stored once, reverse edges retained, repeat runs stable, null policy explicit, no unrelated row changes. Verify ranking and stats again.

### Migration gate

Source DDL in crawler/crawler.py lines 58–81 defines pages(id SERIAL PRIMARY KEY, url TEXT UNIQUE, title TEXT, content TEXT, page_rank FLOAT DEFAULT 1.0, crawled_at TIMESTAMP DEFAULT NOW()) and links(source_url TEXT, target_url TEXT). Both endpoint columns are nullable. No link key or foreign key is declared. Live schema, drift and row counts have not been checked. CREATE TABLE IF NOT EXISTS cannot upgrade existing tables.

1. Before writes, inventory columns, indexes, nulls, duplicates, orphan edges, long transactions, disk headroom and dependent consumers on an approved snapshot. PostgreSQL uniqueness alone permits multiple nulls. External target pages can be legitimate.
2. Require explicit data-owner approval, a verified backup and a tested restore on a clone before cleanup. Pause writers for the chosen cutover or demonstrate an equivalent race-free migration. Estimate locks, WAL and disk cost. Set lock and statement deadlines.
3. Rehearse deterministic survivor selection, preserving a recoverable copy of original rows. Resolve nulls before enforcing constraints. Verify uniqueness before enabling conflict-target writes. A concurrent unique index build needs separate transaction handling and invalid-index recovery. A fresh install and an upgraded clone must converge.
4. Reconcile page IDs, edge counts and ranks, then refresh disposable Elasticsearch and Qdrant and verify keyword cache behavior. If checks fail, stop rollout, keep writers paused and use the rehearsed compatible application and snapshot recovery procedure. Removing a constraint alone cannot restore lost rows. No migration or volume operations are authorized here.
## Phase 4 — Popularity and privacy

**Dependency** — Set the B10 publication policy before increasing counts in B07. Deliver both together. B01 changes cache behavior. Redis DB 1 stores search responses and the popular_searches sorted set. DB 0 visited_urls is unrelated.

### B07 · Medium · Reproduced — Cache hits bypass counting

[search_api/main.py](search_api/main.py) _ranked_search() returns at the cache hit before zincrby(). Two different pages followed by four repeat requests produced two increments for six successful calls.

- **Change** — Define one count per successful eligible public search request, including pagination. Use a single shared accounting path for hits and misses. Keep /readonly/search free of cache and popularity writes. Require an approved policy for analytics outages and exclusions.
- **Regression** — Exercise six eligible calls across both cache paths, concurrent increments, mixed case, denied terms, invalid requests, upstream failures and MCP calls using a disposable Redis instance.
- **Pass** — Six increments for six eligible requests with healthy Redis. Zero for excluded and read-only calls. No duplicate increments from retries inside a request. Preserve cache behavior and service availability if optional accounting fails.

### B10 · Medium · Reproduced for suggestions, source for stats — Query disclosure

[search_api/main.py](search_api/main.py) _ranked_search(), autocomplete(), stats() and readonly_stats(). A synthetic term taken from the popularity write appeared in a second mocked prefix lookup without any Elasticsearch titles. Public /stats returns top terms and counts. The MCP projection already excludes them. Search cache keys and cached responses also contain query text.

- **Change** — Default to withholding arbitrary user-entered terms from public responses. Preserve title suggestions and response fields. Only explicitly approved public vocabulary may qualify for published counts. A frequency threshold alone cannot guarantee privacy. Define retention, cache minimization and safe handling of existing sorted-set members before rollout. Do not flush shared Redis.
- **Regression** — In tests/test_stabilization_privacy.py seed legacy private markers, high-frequency synthetic identifiers and approved terms. Use two independent clients. Check suggestions, stats, MCP projection, logs, error paths and expired entries. Update tests/test_day1.py fixtures to distinguish approved vocabulary from raw history.
- **Pass** — No private marker reaches another client or logs, even after repetition. Approved counts match B07, fields remain compatible, title suggestions work and old entries cannot bypass policy.

## Phase 5 — Deployment configuration and readiness

### B08 · Medium · Source — Browser ignores configured agent port

[frontend/src/AiSearch.tsx](frontend/src/AiSearch.tsx) AiSearch.submit() line 115 sends the bearer to a fixed loopback URL on 8001. [Compose](docker-compose.yml) maps AGENT_PORT, and [CI](ci/verify.sh) uses 18001. [Browser mocks](tests/test_day6.py) intercept requests and cannot establish real connectivity. A mismatched host port could send credentials to the wrong local listener.

- **Change** — Choose a trusted deployment-configured destination or a same-origin proxy that resolves the optional agent without blocking frontend startup. Account for separate Compose networks, development mode, CORS, browser loopback and TLS. Never derive the destination from query parameters or retrieved text.
- **Regression** — Extend Playwright with default and alternate ports and a controlled HTTP agent with a mocked provider. Assert the actual destination and authorization boundary without recording the token. Remove the agent and retry Web Search. Test invalid configuration and separate AI project startup.
- **Pass** — Both port configurations reach the intended service. Invalid configuration fails closed. No credential reaches another origin. AI outage leaves keyword navigation and search available.

### B09 · Medium · Reproduced static response, source for Compose — False readiness

[search_api/main.py](search_api/main.py) root() returned running with no dependency clients initialized in the isolated harness. Compose checks / and the frontend checks /api/ through [Nginx](frontend/nginx.conf). Startup ordering cannot detect subsequent dependency loss via a constant response.

- **Change** — Preserve the legacy root payload for liveness. Point dependency readiness at bounded PostgreSQL, Elasticsearch and Redis probes using B02/B04 handling. Exclude AI, Kafka and batch workers. Distinguish reachable empty storage from broken dependencies so first boot can precede ingestion. Keep detailed errors private.
- **Regression** — Add tests/test_stabilization_health.py for healthy, fresh empty, timeout, connection loss and recovery states. Test each dependency independently in isolated Compose and inspect health transitions, frontend ordering and behavior with both AI services absent.
- **Pass** — Liveness stays available, readiness returns 503 within the configured probe timeout on required dependency failure, restores 200 without a manual API restart and never depends on AI. Existing / contract remains intact.

## Phase 6 — RAG investigation only

[Recorded evaluation](evaluation/day7.json) contains five semantic rank-one matches and one answered case, giving Hit@5 of 100% and coverage of 20%. Four responses abstained. These are historical results verified from JSON. No fresh model measurement or cause established. A URL hit does not guarantee answer-bearing evidence.

1. After B05/B06 reconciliation, freeze the approved corpus, provider, model, thresholds and chunking version. Repeat [evaluation/release.py](evaluation/release.py) on an isolated copy. Compare retrieval at five with the two passages used for answering. Separate repeat-query provenance from actual supplied evidence.
2. Trace [semantic retrieval](agent_service/app/semantic.py), [run_pipeline() and validate_answer()](agent_service/app/rag/pipeline.py) using synthetic fixtures. Classify missing evidence, score exclusion, minimum length, 3,000-character per-hit and 12,000-character total clipping, model abstention, malformed JSON, invalid source numbers and non-verbatim quotes. These are hypotheses for the four cases.
3. Include answerable, unanswerable and injection cases. Use mocked providers routinely. Measure answerable coverage, justified abstention, claim support, exact citation provenance, Hit@5, MRR and latency by outcome. Record counts and environment without secrets or private passages.
4. **Pass** — Account for each baseline abstention or mark it unresolved with evidence needed. Human-review claims against selected passages. Require zero unsupported citations and correct abstention on negative controls. Agree on quality thresholds before release. No automatic threshold relaxation or RAG feature changes.

## Phase 7 — Full regression and release decision

Run only after implementation approval in an isolated environment. [CI workflow](.github/workflows/ci.yml) and ci/verify.sh provide the starting point. Reserve ports 13000, 18000 and 18001. Verify project isolation, generated credentials and synthetic fixtures before startup. Do not target user volumes.

1. Run pip check, git diff --check, focused tests per phase and the complete Pytest suite. Confirm new regressions fail on the old behavior and pass after fixes. Use pinned test requirements and Playwright Chromium.
2. Run the isolated Compose build and verification script with browser support. While its populated stack is active, run the **entire** suite with both SEARCHX_FRONTEND and SEARCHX_LIVE set to http://localhost:13000. The script stops its project on exit, so schedule the full run inside that window. Verify all ten previously skipped cases execute. A browser-disabled run is diagnostic only.
3. Verify real API routing alongside mocked browser responses. Check authentication, timeouts, injection defenses, all four MCP tools and fallback. Rehearse dependency loss, AI shutdown, keyword-only operation, recovery and unchanged repeat ingestion. Retain user data and volumes.
4. Record versions, commands, test counts, skipped reasons, before/after metrics, migration rehearsal and rollback evidence in the release review. Review the entire diff for secrets, unexpected dependencies and compatibility. Update the changelog only with completed work.

### Release blockers

Hold release if **any** of the following applies.

- Any B01–B10 acceptance check fails or lacks evidence, especially cross-request state, lost writes, query disclosure, wrong bearer destination or inaccurate readiness.
- A migration lacks approval, restore evidence, bounded locking, data reconciliation or a tested rollback. Old host bindings or historical credentials remain unsafe for the intended deployment.
- Required CI, live integration, Chromium or failure-recovery checks fail or skip. Keyword operation requires AI, or public API, MCP authorization or citation regressions appear.
- RAG evidence quality remains unreviewed, agreed quality gates are unmet or unsupported citations appear. Five seed URLs alone cannot justify release.
- Working tree changes exceed the approved scope or the release review lacks explicit sign-off.

**Next decision** — Approve Phase 1 only for B02, B03 and B04 with scoped database ownership, failure recovery and isolated regression tests. All later phases remain pending.
