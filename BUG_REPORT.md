# SearchX AI — Phase 1 implementation report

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
