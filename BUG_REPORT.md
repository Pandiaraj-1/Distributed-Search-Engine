# SearchX AI — Stabilization reports

## Phase 1 implementation report

Branch `fix/searchx-stabilization`, baseline `2c96530`. Local acceptance **PASS** for B02, B03 and B04. See the [approved scope](STABILIZATION_PLAN.md) for all other open issues. No migration or change to page identity, URL conflict behavior, link schema, search ranking or AI functionality.

## B02 — Concurrent API reads · PASS

**Root cause.** Synchronous requests shared one PostgreSQL connection. stats() used a module cursor and indexed_document() used a separate cursor within the same session. readonly_stats() calls stats(). Concurrent results could interfere.

**Change.** In [search_api/main.py](search_api/main.py), stats() and indexed_document() lease a private cursor for database work. Elasticsearch document lookup precedes checkout. Stats releases its lease before Elasticsearch and Redis calls. The existing public and MCP response shapes, URL match and authentication checks are unchanged. lifespan() closes the pool.

**Evidence.** Before the fix, the synthetic Elasticsearch boundary check failed because the read had no commit. Afterward it passed. A new two-thread barrier forced interleaved execute/fetch pairs with separate mocked clients and distinct page/link counts. The real PostgreSQL fixture exercised 15 requests across four threads for public stats, authorized MCP stats and document reads. One-slot saturation returned a bounded 503. The old race was a code finding, not a measured rate of production corruption.

## B04 — Transaction and connection recovery · PASS

**Root cause.** The global session survived SQL exceptions without rollback and successful reads left their transactions open.

**Change.** [searchx_db/__init__.py](searchx_db/__init__.py) Database._checkout(), transaction() and close() own lazy connections and the transaction lifecycle for both services. The pool has eight slots per API process and three per crawler process. Size deployment totals for all replicas, the indexer and administrative headroom. BoundedSemaphore limits slot wait to 0.5 seconds. A separate lock protects idle clients and shutdown state. No pool lock spans database network I/O. Connect timeout is three seconds, statement timeout five seconds and lock timeout three seconds. These do not form one end-to-end HTTP deadline.

Successful work closes the cursor and commits before lease return. Exceptions trigger rollback. Closed clients, driver interface or operational failures and failed rollbacks cause disposal. Every path releases its slot, including connect failure. Shutdown closes idle clients and active clients close on return. Pool saturation or a database error uses the existing sanitized API 503 response. Ambiguous commits are never automatically replayed by the pool.

**Evidence.** Before the fix the injected database error caused zero rollback calls. Afterward the same mock saw rollback and successful reuse. Mocked handshake failure, failed rollback, disconnect during commit and shutdown during checkout passed. On PostgreSQL 14, division by zero rolled back and the same backend PID served the next read. Closing an idle connection produced a new PID on the following checkout. No idle-in-transaction sessions remained at inspection. No deadlock or lease exhaustion persisted during these runs. No production-scale soak test was performed.

## B03 — Crawler transaction isolation and acknowledgement · PASS

**Root cause.** Workers shared one cursor and committed page and link writes separately. Write errors were swallowed, Redis was updated before persistence, and Kafka auto-commit could acknowledge unfinished work. Thread failure did not reliably fail the batch.

**Change.** In [crawler/crawler.py](crawler/crawler.py), main() runs the existing table initialization explicitly, waits for worker results and fails the batch on propagated errors. create_tables() and page_count() lease scoped cursors. crawl_page() fetches and parses before checkout. save_page() writes the page and calls save_links() with the same cursor. PostgreSQL commits before the Redis visited marker. The original 10,000-character and 20-link limits and URL conflict behavior remain. The entry point closes the pool in finally. For local script execution include the repository root on PYTHONPATH. Use Compose for isolated builds.

kafka_worker() disables auto-commit, commits only the processed partition's next offset after successful handling and closes without committing pending offsets. push_urls_to_kafka() checks producer acknowledgements. Existing skipped, invalid and empty fetch outcomes retain their previous handling. A persistence failure exits the worker without advancing its offset. An unsuccessful batch prevents the dependent indexer from starting through the existing Compose condition.

**Evidence.** The original three-worker PostgreSQL test retained all three pages despite a forced link failure. The initial fixture used a test-only check constraint. The final test injects a database error after link insertion, with no DDL beyond normal empty database initialization. Two workers commit, one page and its links roll back together, and retry succeeds. A separate [Compose fixture](ci/fixtures.yml) used real Kafka, PostgreSQL and Redis with synthetic HTML and an injected write exception. It verified zero pages, no visited marker and no committed offset, then a new consumer redelivered the job and committed offset one after persistence. Mocked checks also verify per-partition offsets and Redis failure ordering.

**Redis and replay limitations.** If SADD fails after PostgreSQL commits, the database retains the page and links. The worker reports failure and leaves that offset unacknowledged. Replay can encounter an already applied marker after an ambiguous Redis response or repeat inserts if the marker is absent. The page URL constraint protects page identity. Duplicate links remain B06. A crash between marking visited and publishing children can still interrupt discovery. There is no cross-system atomic commit or exactly-once guarantee. A full batch restart retains the existing visited-set reset behavior. No live website was crawled.

## Verification and reproduction

The initial six mocked cases and one disposable PostgreSQL case all failed on the original implementation. All seven passed after the change. Three further regression cases were added. Final focused result was **10 passed in 4.03s**, nine mocked cases and one real PostgreSQL scenario with external clients stubbed. The complete local suite passed **101 tests in 17.33s, zero skipped**, including Chromium, a real keyword path and the isolated database scenario. The Kafka fixture ran before Pytest and is separate from that count. Hosted Actions and a live LLM were not run.

From the repository root with the pinned test environment active and Docker available, run the following. The database test generates a password, uses a random loopback-only port and tmpfs storage, and stops only its own temporary container.

```bash
python -m pip check
SEARCHX_TEST_POSTGRES=1 python -m pytest -q tests/test_stabilization_db.py
docker compose --profile batch -f docker-compose.yml -f ci/fixtures.yml config -q
git diff --check
```

For an isolated full run, use Bash with Playwright Chromium installed and ports 13000 and 18000 available. This follows the isolated setup in ci/verify.sh and omits AI startup. The frontend AI cases use intercepted fixtures. Keep the shell environment scoped to the subshell. The stop trap retains test volumes.

```bash
(
set -eo pipefail
export COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PROFILES=batch
export COMPOSE_FILE=docker-compose.yml:ci/fixtures.yml
export COMPOSE_PROJECT_NAME="searchx-check-$(python -c 'import secrets; print(secrets.token_hex(6))')"
export SEARCHX_PREFIX="$COMPOSE_PROJECT_NAME" SEARCHX_API_PORT=18000 SEARCHX_WEB_PORT=13000
export SEARCHX_FRONTEND=http://localhost:13000 SEARCHX_LIVE=http://localhost:13000
export SEARCHX_ORIGINS="$SEARCHX_FRONTEND"
for key in POSTGRES_PASSWORD SEARCHX_AI_TOKEN SEARCHX_MCP_TOKEN; do
  printf -v "$key" '%s' "$(python -c 'import secrets; print(secrets.token_urlsafe(36))')"
  export "$key"
done
docker compose config -q
docker compose build frontend search_api crawler indexer
trap 'docker compose stop --timeout 12' EXIT
docker compose up -d --wait --wait-timeout 180 frontend kafka
timeout 180 docker compose up -d indexer
timeout 120 docker wait "$SEARCHX_PREFIX-indexer" | grep -x 0
docker compose logs --tail 3 crawler indexer
env -u SEARCHX_ORIGINS SEARCHX_TEST_POSTGRES=1 python -m pytest -q tests
)
```

[Shared build contexts](docker-compose.yml) supply searchx_db to [the API](search_api/Dockerfile) and [crawler](crawler/Dockerfile). [Test fixtures](tests/conftest.py) and [baseline contracts](tests/test_day1.py) now use the scoped mock cursor. [Phase 1 tests](tests/test_stabilization_db.py) opt into real PostgreSQL in [CI](.github/workflows/ci.yml). No driver or dependency version change was necessary.

## Phase 2 — B01 pagination

Baseline `207971e` on fix/searchx-stabilization. Work is limited to keyword pagination and its tests. No change to analyzer, index mapping, PostgreSQL schema, phase 1 pools, access policy or RAG.

### Root cause and reproduction

The old _ranked_search() advanced by size but fetched twice that many hits, blended scores separately inside overlapping pages, kept the first fragment variant encountered and reported the raw match count. PageRank could promote a document into both windows. At six documents with lexical scores 1 − 0.01 × ordinal, PageRank 0.50 at ordinal 2 and 0.01 elsewhere, the new test failed on the untouched implementation. Ordinals below are fixture labels, independent of positive PostgreSQL IDs.

| Page of two | Before | After |
| --- | --- | --- |
| 1 | 2, 0 | 2, 0 |
| 2 | 2, 3 | 1, 3 |
| 3 | 4, 5 | 4, 5 |

### Alternatives evaluated

| Design | Correctness | Performance and memory | Scaling, complexity and compatibility |
| --- | --- | --- | --- |
| Bounded candidates and application sorting | One order and unique count over a fixed set. No cross-request snapshot. | One search per miss, O(K log K) application time and O(K) hit storage for bounded fields. Transfers up to K hits. | Simple for this corpus. Preserves direct numbered jumps and the current schema. Repeated work on distinct page misses. |
| Elasticsearch combined scoring | Can rank across the corpus, but sorting alone cannot collapse safe fragment variants or compute their exact count. Need to retain original lexical score and stable numeric IDs. | Moves scoring to shards for every matching record. Smaller responses possible with indexed canonical keys. Exact grouping and deep offsets add memory and CPU. | Scales better for broad matches after redesign. Current url is the full keyword and _id has no separate sortable numeric field. Mapping changes or additional processing would complicate rollout. |
| search_after with a point in time | Fixes snapshot drift during traversal. Still needs combined sorting and canonical deduplication across batches. | Bounded batch transfers with server-side snapshot retention and client cursor state. Exact unique counts can require full traversal. | Good for sequential deep browsing. Random page jumps require saved cursors or replay, expiry handling and extra requests. More complex for the current stateless API. |

### Selected algorithm and supported window

1. [search_api/main.py](search_api/main.py) search() validates page 1–1,000 and size 1–50. Reject offsets at or beyond 10,000 with 422. Permit a last partial page. readonly_search() retains authenticated first-page access and size 1–10.
2. _ranked_search() keeps the existing fuzzy title^3/content multi-match and retrieves at most **10,000 lexical candidates** from offset zero. Elasticsearch sorts by descending _score then ascending raw keyword URL. This assumes the current unique stored URLs and positive numeric page IDs from index_all_pages(). The existing index uses three shards, zero replicas and a float page_rank. No content body is requested. Timed-out or failed-shard responses return 503 without caching incomplete totals.
3. Sort the candidates once by descending four-decimal 0.7 × relevance + 0.3 × PageRank, then ascending numeric document ID. Validate the original URL, strip the fragment and count each safe URL only once. The best-ranked variant supplies its own title, score and internal ID. Emit only the requested slice. Preserve the public fields and expose page_id only in the protected result.
4. Total is the number of safe unique winners capped by 1,000 × size, the addressable numbered window. With size below ten this limit can reduce the advertised total. The default size reaches all 10,000 candidates. Results beyond the lexical cutoff cannot be promoted by PageRank. Filtering may leave fewer winners. No unbounded refill is attempted.
5. The public cache uses search-v2 keys with the existing 300-second TTL. Old entries expire naturally. Redis client failures allow the ranked result to be returned. Cache-hit popularity policy remains unchanged. Read-only search bypasses Redis entirely.
6. [App.tsx](frontend/src/App.tsx) keeps seven visible page buttons and moves the range with the current page. Next now reaches pages beyond seven. No changes to the AI frontend.

**Consistency boundary.** For the same query, size and fixed index, consecutive pages follow one order. Each uncached request evaluates the current index. Inserts, deletions, rank changes and mixed-age cached pages can move boundaries. Restart from page one after refresh and allow existing entries to expire for a consistent comparison. This design cannot freeze a changing index. Per-request allocation and transfer grow with the number and length of the projected fields. Review before moving to substantially larger corpora.

### Test design

[Regression tests](tests/test_stabilization_search.py) group candidate URLs first and select the best tuple per group as an independent reference. Fixtures cover reversed ties, fragment winners, unsafe URLs, empty and out-of-range results, different sizes, the 10,000-hit cutoff, cache isolation, Redis exceptions, partial responses and authorized MCP access with no Redis calls. [Test fixtures](tests/conftest.py) accept named client parameters as well as the legacy autocomplete body. [CI](.github/workflows/ci.yml) enables disposable Elasticsearch. [Browser verification](ci/verify.sh) includes a production-build Playwright test with 82 fixture results across nine pages.

The integration scenario creates a fresh Elasticsearch 8.7.0 container with tmpfs data and a random loopback port. It reproduces the existing three-shard mapping in the empty test index. The reference reads all 137 synthetic lexical hits directly, with 134 safe unique winners. The API runs through FastAPI TestClient with real Elasticsearch and a mock Redis cache. Real Redis is exercised separately by the Compose keyword path. Timing includes local HTTP client and application overhead. It is not a throughput or production latency benchmark.

### Acceptance — PASS locally

- Before editing production code, test_b01_consecutive_pages failed at page two. It passed after global ranking. All 23 isolated B01 API cases passed. The other two B01 checks used real Elasticsearch and Chromium respectively.
- Project searchx-check-f0468a396086 built the four application images for the keyword stack. Kafka redelivery, PostgreSQL persistence, Redis marker ordering, indexing and the live keyword path passed. Chromium navigated from page seven through nine and confirmed the final two results. All ten Phase 1 regressions ran.
- **126 passed in 30.46 seconds, zero skipped**. Both real Elasticsearch page sizes (10 and 37) produced the complete reference sequence. All 18 cold pages also matched their cache replay. The read-only top ten matched URLs and numeric IDs.
- Final cold-request times across those 18 sequential calls ranged from 10.17 to 32.37 ms with a median of approximately 11.74 ms. There was no pre-fix performance benchmark. Hosted CI, sustained load and concurrent index updates were not tested.
- Reproduce from the repository root with the test environment active and Docker available. Run `SEARCHX_TEST_ELASTIC=1 python -m pytest -q -s tests/test_stabilization_search.py -k real_elasticsearch`. For the full run follow the Phase 1 isolated shell block above with `export SEARCHX_TEST_ELASTIC=1` before Pytest. Supply Playwright Chromium and its shared libraries. The temporary stack is stopped on exit and its volumes are retained.

## Phase 3 — Pre-fix reproduction at 4bcbb4a

Five PostgreSQL 14 cases in tests/test_stabilization_freshness.py failed on the old application. An initial test harness error looked up the wrong indexer filename. After correcting the harness, the real compute_pagerank() failure was reproduced before production edits.

- An existing URL retained its old 10,000-character prefix after replacement with current.
- Two writes of A→B, A→B, A→C plus B→A produced seven rows for three directed pairs.
- After one PageRank iteration from unit ranks with damping 0.85, B and C received 0.716667 and 0.433333. The distinct-edge reference gives 0.575 each.
- A simulated visited marker suppressed the refresh. No explicit refresh argument existed.
- A mocked Redis SADD failure after a real commit followed by replay left two copies of one edge.

All original cases used disposable database fixtures and synthetic URLs. No live row counts are inferred.

### B05 — Document freshness

**Cause.** save_page() used ON CONFLICT DO NOTHING. The visited set skipped already-seen URLs, so an intentional fetch and a normal duplicate delivery were indistinguishable.

**Change.** [crawler/crawler.py](crawler/crawler.py) save_page() compares the incoming title and first 10,000 characters of captured text with the stored values using IS DISTINCT FROM. A changed URL record updates those fields and crawled_at in place. Initial inserts use the existing NOW() default. A changed row uses database wall-clock time when written. This timestamp represents the last stored content or title change, not every fetch. Changes beyond the cutoff and link-only changes preserve the timestamp. ID and page_rank remain stable until normal rank recomputation. Insert conflicts may consume sequence values without changing existing IDs.

Normal crawl_page() calls check Redis DB 0. The explicit refresh mode bypasses that check for one validated URL only. URL validation, redirect rules and fetch limits still apply. It does not empty the set or enqueue descendants. Invalid or failed refreshes fail the command. Existing whole-batch fresh-start behavior is unchanged. Page and edge operations share the Phase 1 transaction. Redis SADD follows commit. A failed marker or persistence operation propagates and prevents that Kafka offset from being acknowledged.

### B06 — Directed links

**Cause.** save_links() appended every anchor. Both legacy columns were nullable with no key. compute_pagerank() counts each incoming and outgoing row, so uneven duplication changes relative weight.

**Policy.** A directed edge is an ordered pair of exact stored text values using deterministic PostgreSQL equality. Reverse edges, fragments, case differences, external targets and self-links are distinct where their strings differ. No URL rewriting or requirement for both endpoints to have been crawled. Historical links are retained when later HTML omits them. Within the first 20 outgoing anchor positions, save_links() deduplicates and sorts targets for consistent lock ordering. The database enforces NOT NULL plus immediate UNIQUE (source_url, target_url). Conflict-safe inserts tolerate duplicate delivery and concurrent writers. No change to the PageRank formula.

**Rollout gate.** create_tables() creates the constrained schema on fresh installs. It refuses the original unconstrained schema before any crawl. It never invokes [003_directed_links.sql](migrations/003_directed_links.sql). Do not deploy the new crawler against an old schema before the separately approved cutover. The existing keyword and AI APIs can remain on their current data, subject to lock contention below.

### Migration and recovery

Only synthetic PostgreSQL 14 instances were inspected or migrated. No user database, storage, public website or live row counts were used. Before any separate deployment approval, inventory a restored clone, including columns, types, collations, keys, indexes, triggers, foreign keys, row-level policies, dependent jobs and database sessions. Check long URLs against PostgreSQL B-tree entry limits. Two long, poorly compressible endpoints can exceed the key limit. Abort on incompatible data or DDL. Never truncate URL keys. Check available disk, temporary sort capacity, WAL, replication lag and maintenance duration.

Read-only inventory for the approved clone:

```sql
SELECT column_name, data_type, is_nullable, collation_name
FROM information_schema.columns
WHERE table_schema = 'public' AND table_name = 'links';
SELECT count(*) AS rows,
       count(*) FILTER (WHERE source_url IS NULL OR target_url IS NULL) AS incomplete,
       max(octet_length(source_url) + octet_length(target_url)) AS max_pair_bytes
FROM public.links;
SELECT count(*) AS distinct_pairs, coalesce(sum(n - 1), 0) AS excess
FROM (SELECT source_url, target_url, count(*) AS n FROM public.links
      WHERE source_url IS NOT NULL AND target_url IS NOT NULL
      GROUP BY source_url, target_url) pairs;
```

1. Obtain separate owner approval, stop all writers and indexing jobs, and capture a consistent backup including the original schema and incomplete rows. Rehearse restoring it to a separate database and verify row multisets before proceeding. No live approval is implied by this report.
2. The script requires one transaction, a three-second lock timeout and a 120-second statement timeout. ACCESS EXCLUSIVE blocks reads and writes on links. Budget a maintenance window for stats and PageRank too. It verifies the expected two text columns and deterministic collations. It ranks physical tuples by ctid within the exclusive lock and keeps one per complete directed pair. Null endpoints do not define valid edges and are removed from the active set. The backup is their recovery source. Then it enforces the two NOT NULL attributes and composite key. No background startup migration runs.
3. Use the automated disposable test below for rehearsal. The migration file's psql invocation requires -X -1 -v ON_ERROR_STOP=1. On an error, roll back the entire transaction. Recheck distinct pairs, reverse edges, row counts and schema. Before resuming writers validate the compatible crawler, recompute PageRank and refresh both indexes.
4. After commit, dropping the constraint cannot recover deleted rows. Keep writers paused and restore the verified pre-cutover backup into a separate environment, validate with the previous crawler and reconcile any intervening writes before switching. The prior crawler does not handle duplicate conflicts on the new schema.

**Rehearsal results.** The test created an empty fresh table and a separate legacy fixture. Nine legacy rows comprised four distinct complete pairs, three excess duplicates and two incomplete rows. Migration produced four rows including the reverse and fragment-specific edges. A transaction rollback restored all nine rows and the nullable unconstrained schema. Two committed applications each yielded the same four rows and agreed with the fresh column types, nullability and unique constraint. A separate recovery table loaded from the pre-migration snapshot matched all nine rows. This tests SQL rollback and row recovery, not an operational full-database restore.

### Indexing and replay evidence

- Repeated directed-link fixture fell from seven rows to three. Redis failure replay fell from two copies to one. Twelve concurrent writes through three threads preserved one copy per directed pair. The update rollback test retained the original page and edges. The first PageRank iteration for the two equal destinations returned 0.575 each. The test uses real indexer/indexer.py compute_pagerank() with PostgreSQL and stubs for unrelated NLTK and Elasticsearch startup.
- [ci/fixtures.yml](ci/fixtures.yml) uses real Kafka and Redis with synthetic HTML. Forced link failure left zero pages and no offset. Injected SADD failure after commit left one page and one edge with no offset or visited marker. The next consumer replayed the same message, preserved ID and timestamp, marked visited, retained one edge and committed offset one. This verifies idempotent database effects for repeated input. Redis, PostgreSQL and Kafka still have no distributed atomic commit. A crash after marking visited can interrupt child publication.
- [ci/verify_freshness.sh](ci/verify_freshness.sh) uses the production batch indexer and ingestion command. Elasticsearch web-pages kept the PostgreSQL ID and one document. The protected search returned the replacement term quartz and no longer matched cobalt. A real MCP SDK stdio get_document call returned the current title and text.
- [sync.py](agent_service/app/ingestion/sync.py) and [store.py](agent_service/app/ingestion/store.py) retain the deterministic collection/page/chunk UUID. Identical payload fingerprints skip processing. A changed payload with an unchanged text hash updates metadata only. That count is a subset of changed. A missing text hash falls back to embedding. Title text included in the captured HTML may also alter the embedded text. A changed passage uses the existing FastEmbed upsert. Cleanup removes obsolete managed points only after a complete usable snapshot and successful writes.
- A long synthetic document yielded four real Qdrant points. Shortening it replaced one and removed three. A repeat found one unchanged and zero changed or stale. A direct exact count returned one. The LangChain pipeline retrieved the current passage through real FastEmbed and Qdrant, passed it to a deterministic generation stub and validated its quote, point ID, page ID and title. No evidence threshold was changed. This is not a live LLM quality evaluation.

### Ordering and cache limits

Recrawling updates PostgreSQL only. Explicit indexing jobs are still required. Run one approved refresh, then one indexer, then one complete vector export and sync. For a separately approved, migrated environment with running dependencies, the one-URL command is `docker compose --profile batch run --rm --no-deps crawler python crawler.py refresh "$APPROVED_URL"`. The follow-up commands are `docker compose --profile batch run --rm --no-deps indexer`, `bash agent_service/ingest.sh --dry-run` and `bash agent_service/ingest.sh` with AI_PROJECT set to the intended agent project. These are operational instructions only. No external crawl was performed.

A new job started later reads current PostgreSQL state. An earlier in-flight fetch, overlapping indexer or delayed exported snapshot can overwrite newer state. The vector file lock covers one agent container during processing, not capture or replicas. Elasticsearch writes use IDs without source-version checks. Serialize refresh, snapshot and indexing jobs, never replay old exports, and rerun both jobs from current storage after overlap or interruption. Failed sync batches may be partially visible. Old Phase 2 search-v2 cache entries can survive for 300 seconds after a successful refresh. Verify immediately via protected uncached search, then verify public search after TTL. No shared cache flush or event-driven synchronization was introduced.

### Reproduction commands

Use Bash from the repository root with Docker Compose, a Python environment containing tests/requirements.txt and Chromium installed. Reserve local ports 13000, 18000 and 18001. Run the dedicated migration fixture rather than pointing a migration at an existing database.

```bash
python -m pip check
SEARCHX_TEST_POSTGRES=1 python -m pytest -q tests/test_stabilization_freshness.py
python -m pytest -q tests/test_day2.py
SEARCHX_TEST_POSTGRES=1 python -m pytest -q tests/test_stabilization_freshness.py -k links_migration
RUN_BROWSER=1 bash ci/verify.sh
git diff --check
```

[Phase 3 regression tests](tests/test_stabilization_freshness.py) use the Phase 1 disposable database fixture with generated credentials and tmpfs. [Embedding tests](tests/test_day2.py) include a no-encoder assertion. [ci/verify.sh](ci/verify.sh) disables Compose .env loading, generates a unique project and ephemeral tokens, builds the images, exercises Kafka, runs the complete suite with real storage opt-ins and browser targets, rehearses AI outage recovery and runs the freshness script. It stops its own project and retains its volumes. Do not invoke the helper against a user stack.

### Phase 3 acceptance — B05 PASS, B06 PASS locally

On the final rebuilt isolated stack, bash ci/verify.sh returned zero. Full suite including Playwright and Phase 1/2 regressions passed **135 tests in 42.71s with zero skips**. The additional AI-disabled live browser check passed in 0.93s. The eight focused PostgreSQL cases and thirteen ingestion cases also passed separately. Real Qdrant reported one metadata-only update and returned the revised title. The encoder rejection check used a mock. The script stopped both test stacks across runs and kept their volumes. No production migration approval, live model quality claim or hosted workflow result is implied.

## Phase 4 — B07 and B10

### Evidence before application edits

Baseline e9d1feb. All four original regression checks in tests/test_stabilization_privacy.py failed using fresh loopback-only Redis instances, synthetic markers, FastAPI TestClient and mocked PostgreSQL and Elasticsearch. Six valid requests for python (two initial page misses, then four cache hits in total) produced a score of 2 instead of 6. A second client received a synthetic marker through a prefix suggestion. Public stats included the marker. Seeding an unrelated synthetic legacy member with score 1,000,000 still exposed it in autocomplete. Frequency alone cannot establish that a string is public. No existing search history was read.

### Privacy and accounting policy

**B07 cause.** _ranked_search() returned a Redis cache hit before reaching the old ZINCRBY. The same block wrote the cache and counted a miss, so a cache write error could suppress that count.

**B10 cause.** The API took unreviewed strings directly from public requests into an unbounded sorted set. autocomplete() and stats() published its contents. Raw lowercase queries appeared in Redis keys and the first caller's original query was in the cached response. An uppercase variant could receive that earlier spelling.

**Policy decision.** Only the five fixed, already-public homepage topics qualify for internal aggregate counts. They are python, machine learning, artificial intelligence, database and algorithm. The allowlist in [search_api/main.py](search_api/main.py) is reviewed in source. New terms require review. Accept only ASCII, lowercase it, trim and collapse whitespace, then require an exact match. Suffixes, identifiers, punctuation and non-ASCII lookalikes do not qualify. An approved word can still be privately meaningful. No term counts are published. The allowlist is independent of frequency, Elasticsearch content and legacy Redis data.

| Route | Behavior |
| --- | --- |
| GET /search | Echo the current caller's query. Each successful eligible HTTP request counts once, including cache hits, cache misses, pagination, repeated requests and valid empty results. Invalid input, rejected origins, rate limits, failed retrieval and unapproved vocabulary never schedule a counter. |
| GET /autocomplete | Up to eight deduplicated suggestions from fixed public prefix matches and Elasticsearch public document titles. No Redis reads or writes. The query field is the caller's own input. If Elasticsearch fails the public vocabulary still works. |
| GET /stats | Keeps database, index and DB 1 key-count metrics. The existing popular_searches field is always an empty list. No history or approved member names returned. The key count includes all DB 1 keys. A database or required stats dependency failure can still yield 503. |
| GET /readonly/search | Existing MCP bearer authorization, size limits, IDs and ranking. Bypasses all Redis access, including analytics. |
| GET /readonly/stats | Existing protected projection exposes page, link and document counts. No term history. |

**Accounting.** search() calls _ranked_search() once and schedules at most one count_search() FastAPI background task on the successful response. Both hot and cold paths converge there. Tasks receive only the canonical approved topic. Redis DB 1 uses a server-side script for atomic ZINCRBY and a fixed expiry on the sorted set search-popularity-v1. The initial write checks EXPIRE permission with Redis 7+ ACL support. TTL is 86,400 seconds for the whole set from first use. Later increments never extend the window, including near expiry. The next event after expiry starts a new window. At most five members are written by this code. Existing data in any sorted set cannot feed public responses.

Each task attempts one script execution. Redis client retries are set to zero and socket connect/read timeouts to one second. No application retry or backlog. A network failure after execution may leave the counter incremented. A crash, timeout, unavailable Redis or missing script permissions can lose counts. Analytics are best effort, not durable billing or unique-user measurements. The public search endpoint remains public. The existing boundary rejects unauthorized MCP requests before their handlers. Public requests are not attributed to an identity.

**Response cache.** search-v3 uses a process-random 32-byte HMAC-SHA256 key over the lowercase query, plus page and size. SETEX bounds entry lifetime to 300 seconds from write. Query text is omitted from the stored response. On hits the request's own spelling is reattached. Process restarts and separate workers have distinct keys, so sharing and warm cache hit rates may decrease. Payloads still contain public titles, URLs, scores, dates and totals. The cache is pseudonymous. Hashing alone does not guarantee anonymity. Repeated keys reveal equality within a process, returned documents can imply topics, and the source field can reveal cache hits. Cache write or read failures remain independent of successful search accounting. Phase 2 scoring, ordering, URL filtering, fragment grouping, window and pagination remain unchanged.

### Logging review and compatibility

[Frontend](frontend/src/App.tsx) reads suggestions and database.total_pages. The existing response structures support both without UI changes. [Boundary](searchx_security/__init__.py) generates request IDs, records route templates, status and duration and sanitizes errors. Keyword, autocomplete and stats responses additionally use Cache-Control: no-store. The application never logs a search string as a diagnostic field. Cache and accounting failures use constant log messages. [Uvicorn](search_api/Dockerfile) raw access logs remain disabled, as do [Nginx](frontend/nginx.conf) access logs. Nginx critical errors, upstream proxies, browser tools, Redis monitoring, Elasticsearch diagnostics and external tracing systems can still record request details. GET query strings reach the API and relevant search text goes to Elasticsearch. Public titles may contain sensitive information if unsafe content was indexed. Protect and curate the corpus, disable raw URL/body capture throughout deployment and use encrypted transport for remote access. Redis expiration does not erase backups or persisted historical logs.

### Legacy cleanup runbook — separate approval required

No cleanup performed. Use an authorized maintenance connection only after owner approval. Do not point the regression tests at an existing service.

1. Verify the target instance and DB 1 through deployment inventory. Upgrade every API worker and stop legacy writers first. Old search:* and search-v2:* response keys are unreachable from v3. Allow normal 300-second TTL expiry after the last old writer. Avoid enumerating keys because their names contain raw queries.
2. With explicit cleanup approval, use a restricted operator session connected to DB 1. Check only TYPE popular_searches, TTL popular_searches and optionally ZCARD popular_searches. Stop if the target is ambiguous or the type differs from zset. If absent, no action is necessary. Never display members or export history to logs.
3. For an approved exact-key retirement, set EXPIRE popular_searches 300 NX on Redis 7+ if it is persistent. If an existing TTL exceeds 300 seconds, shorten it with EXPIRE popular_searches 300 LT. Do not extend a shorter retention. After the interval verify EXISTS popular_searches returns 0. Expiry is irreversible without a backup. Handle any legal hold or backup retention separately.
4. Do not touch crawler DB 0, visited_urls, unrelated keys, search-popularity-v1 or active search-v3 entries. No broad cleanup. Escalate unexpected persistent old response keys for a separately approved exact-key inventory and remediation plan without logging their contents.

### Manual verification

On a Docker-enabled test host with pinned test requirements and Playwright Chromium installed, use Bash in the repository root. Ports 13000, 18000 and 18001 must be free for the full run.

```bash
python -m pip check
SEARCHX_TEST_REDIS=1 python -m pytest -q tests/test_stabilization_privacy.py
RUN_BROWSER=1 bash ci/verify.sh
git diff --check
```

[Privacy regressions](tests/test_stabilization_privacy.py) use synthetic clients and temporary loopback Redis with tmpfs. The [isolated runner](ci/verify.sh) generates a new project with ephemeral credentials. The proxy privacy probe targets only that stack before starting AI. The test checks a synthetic marker against that project's API and frontend logs without printing the logs. Existing [baseline](tests/test_day1.py) and [pagination](tests/test_stabilization_search.py) tests assert the new empty schema field and script accounting path. Updated [fixtures](tests/conftest.py) no longer inject history. [CI](.github/workflows/ci.yml) opts into the disposable Redis tests.

### Phase 4 acceptance — B07 PASS, B10 PASS locally

- The focused suite passed 12 cases in 15.30 seconds. With healthy disposable Redis the original six calls counted six instead of two. Thirty-six concurrent mixed-case and whitespace variants produced one canonical member with a count of 36. Unapproved terms produced no analytics entries. A simulated ambiguous write was attempted once. A refused loopback connection left search available and the healthy client subsequently served misses and hits.
- Verified a real counter TTL no greater than 86,400 seconds. Short test TTLs exercised actual cache and sorted-set expiration without a day-long wait. A second increment left the original expiry deadline unchanged. The old high-score member and synthetic private queries remained absent from public suggestions and stats.
- Isolated Docker project searchx-check-42d6fc4e762e passed a separate live Nginx, Redis and Elasticsearch check with AI disabled. It confirmed six increments for six requests, no cross-client marker, sanitized errors and no marker in the sampled API or frontend logs. Full suite including Chromium passed **147 tests in 54.36 seconds, zero skipped**. The separate AI-disabled live browser rerun passed in 1.04 seconds. Phase 1 Kafka replay, Phase 2 pagination and Phase 3 freshness checks passed. The isolated runner exited zero. Hosted CI and historical data cleanup were not run.

## Phase 5 — B08 and B09 reproduction at 3841c31

Before production edits, all four initial tests in tests/test_stabilization_health.py failed. Chromium loaded the unmodified React build through a disposable Nginx container on port 57155. With AGENT_PORT=18001, both localhost and searchx.test (mapped to the fixture in Chromium) attempted http://127.0.0.1:8001/api/ai/ask. The intercepted requests were aborted before transmission. In a remote browser loopback points to the visitor's computer. The actual Compose probe path / returned 200 under simulated PostgreSQL failure at startup and after Elasticsearch was made unavailable. No existing services were queried.

### Phase 5 resolution — PASS

- B08. AiSearch now posts to /api/ai/ask on the page origin. Nginx resolves a dedicated, fixed agent alias at request time. The browser no longer needs the host port. Real Chromium received 503 with AI absent or stopped and 200 with a cited answer both before and after restart. Keyword search remained usable.
- B09. The root discovery handler never inspected storage. Compose now uses /health/ready and the frontend equivalent /api/health/ready. PostgreSQL and Elasticsearch outages returned 503. Redis loss returned 200 degraded. Each dependency recovered without an API restart. /health/live stays independent.
- All four original cases passed after the fix. See PROGRESS.md for timing, coverage and residual risks.

## B11 — Unsupported claims with genuine citations · mitigation verified, release blocked

At fc43870 validate_answer verified quote membership but emitted unrestricted model text. The synthetic claim “The beacon never flashes.” with quote “The beacon flashes twice.” passed 1/1 before and 0/1 after. Initial regression suite 17 failed, 2 passed. All 28 final grounding tests pass.

agent_service/app/rag/grounding.py verifies a complete source sentence, vetoes detectable conflicts and checks question relevance and compound coverage. pipeline.py emits the verified quote, rejects the whole draft on any failure, and records only constant diagnostic reasons. No reduced thresholds or partial salvage. These checks cannot prove that a source is true, resolve arbitrary cross-document conflicts or guarantee completeness.

The held-out multi-10 reply omitted a requested fact despite a genuine platform citation. Keep this defect release-blocking pending a separately approved completeness investigation and fresh independent validation. See [results](RAG_DIAGNOSIS.md#phase-6b-local-generation).

## Phase 6B.2 — B12 and B13

At 3312ac8 the recorded multi-10 train-only draft passed because Cedar occurred in both the question's archive clause and the train sentence. The second requested attribute was missing. Other failures included omitted fares and unnecessarily rejected sentence prefixes. The initial tests/test_completeness.py run failed 5 and passed 8 in 0.18 s.

B12 now rejects the incomplete first pass. With both passages available, one local repair can add the unique retention statement and revalidate the whole answer. Missing or competing candidates abstain. B13 recovered seven development answers, six by revalidation after local selection and one by acronym recognition. No changes were made to the historical held-out labels or to grounding.verify. See [measured limits](RAG_DIAGNOSIS.md#phase-6b2) before deciding on release.

**Fresh evaluation remains blocking.** Both arms abstained on all six answerable public questions. The new synthetic S09 and S12 cases elicited genuine but irrelevant statements. Do not generalize the seven development recoveries or the 207 passing regression tests into release approval.

## Phase 6B.3 — diagnostic and final evidence

The first 21 new cases reproduced 14 failures and 7 passes before production edits. The original polarity check rejected exact P02 and P04 excerpts when unrelated statements shared two terms. S09 and S12 admitted genuine but unresponsive facts. A second control reproduced a missed conflict between twelve and eighteen. See [per-case evidence](RAG_DIAGNOSIS.md#phase-6b3--diagnostic-replay).

The candidate compares negated statements after normalizing verb form and preserving the surrounding proposition. It checks requested attribute signals and uses bounded component-balanced sentence selection for narrow requests with long evidence. Rechecking the original pool preserves a conflict veto outside the prompt. P02's false contradiction control is resolved, but its live generation still failed exact quote validation.

**Open release blockers.** A duration relevance failure bypasses the existing repair path on development multi-02. The held-out schedule conflict B7 still answered despite conflicting nonnumeric values. Public strict correctness was only 2/6 despite full required visibility. These outcomes are documented without changing the frozen candidate.
