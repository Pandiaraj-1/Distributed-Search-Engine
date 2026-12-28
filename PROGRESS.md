# SearchX AI progress

**Current stage:** Phase 6B.3 complete on fix/searchx-stabilization. Production acceptance blocked on contradictory values, a recovery regression, limited public answer quality and independent review. Hosted CI and deployment hardening remain open. See [frontend access](frontend/README.md), [evaluation](evaluation/README.md) and [security limitations](SECURITY.md).

Branch at inspection was `feature/searchx-ai`. See [PLAN.md](PLAN.md) for scope and acceptance checks and [AGENTS.md](AGENTS.md) for repository rules.

## Completed work

- [x] Inspect service code, manifests, Docker configuration, API routes, storage schemas and test inventory.
- [x] Trace Kafka crawl jobs through PostgreSQL persistence, PageRank, Elasticsearch and Redis caching.
- [x] Identify the source join for RAG. Elasticsearch `_id` maps to PostgreSQL `pages.id` in the indexer. Use readable `pages.content` for passages.
- [x] Document the seven-day delivery sequence, compatibility requirements and rollback approach.

## Milestone tracker

| Day | Deliverable | Status | Evidence required |
| --- | --- | --- | --- |
| 1 | Baseline and optional infrastructure | Complete | 12 passing tests and live agent readiness. Broker failure documented below |
| 2 | PostgreSQL to Qdrant ingestion and semantic API | Complete | 589 passages, zero repeat writes, 24 passing tests |
| 3 | LangChain cited answers | Complete | 46 tests passed and a real Qdrant citation verified with mocked generation |
| 4 | Read-only MCP and LangGraph routing | Complete | Four live stdio calls, 54 passing tests |
| 5 | Authentication, authorization and security review | Complete | 73 tests passed, authenticated live RAG and MCP checks |
| 6 | React search modes and evaluation | Complete | 88 tests passed, including 15 Day 6 cases. Live cited answer and five retrieval probes verified. |
| 7 | Release validation | Complete locally | [Report and rollback evidence](docs/IMPLEMENTATION_REPORT.md) |

## Next action

Prioritize database credential rotation and safe recreation of old infrastructure port bindings after verifying persistence and backups. Hybrid ranking from the original plan remains unimplemented. Review the JVM workaround separately before restarting messaging services. Avoid launching the batch indexer against populated volumes because `create_search_index()` deletes `web-pages`.

## Open checks

- [x] Verify counts and URL alignment for every ID. Inspect stored length and duplicate content statistics.
- [ ] Confirm Kafka partition count and worker assignments. Three threads alone do not establish parallel consumption.
- [x] Verify local FastEmbed model and pinned dependencies.
- [ ] Select an approved generation provider before Day 4.
- [x] Review credentials, exposed ports, crawler destination controls and query privacy.
- [ ] Rotate the previous database credential and migrate legacy published ports during maintenance.

## Activity and evidence

### 2026-12-26 — Day 6 React search modes and evaluation

- Extended frontend/src/App.tsx and added AiSearch.tsx and searchModes.css. Kept Web Search as the default with existing cards, autocomplete and pagination. AI Search uses a masked, memory-only token and the authenticated agent directly. No server credentials were embedded. Switching back preserves web results. Status, semantic retrieval and elapsed time are public execution metadata.
- Extracted the existing API test fixture into tests/conftest.py. Added tests/test_day6.py and the evaluation directory. Local gemma3:4b drafted two questions using evaluation/generate.py. The user approved both questions with their exact excerpt and source expectations before inclusion. Six fixed cases and a separate five-query live probe are documented in evaluation/README.md.
- Ran docker compose build frontend and docker compose up -d --no-deps --wait frontend. The final production build compiled successfully. Initial Chromium checks caught a Cancel button resubmission and narrow-screen logo overflow. Both were fixed and retested at 390px width.
- Ran python -m pytest -q tests --tb=short with SEARCHX_FRONTEND and SEARCHX_LIVE set to http://localhost:3000, using the Day 1 WSL browser settings. **88 passed in 12.49 seconds** including six fixed evaluation cases, one cross-mode API check and eight new Chromium cases. API fixtures mock model and storage responses. Browser tests cover clickable source popups, unsupported evidence, cancellation, retry, denied access, limits, timeouts, unsafe URLs and keyword recovery.
- A separate live Chromium request using local Ollama and real Qdrant answered “How do computers learn from examples?” with HTTP 200 and one clickable Machine learning citation in 7.9 seconds. This was one observation. python evaluation/retrieve.py returned Hit@5 5/5 and MRR@5 1.000 on five labeled seed topics. These results do not measure general answer accuracy. pip check and git diff --check passed.
- Only the frontend was redeployed. Database credentials and live infrastructure port migration remain pending from Day 5.


### 2026-12-26 — Day 5 security review

- Added searchx_security, crawler/fetch.py, SECURITY.md, tests/conftest.py and tests/test_day5.py. Updated both FastAPI services and Docker builds, Compose, Nginx, crawler and indexer configuration and logging, MCP policy, typed validation, regression tests, example environment and guides.
- Generated independent AI and MCP credentials in the ignored mode-600 .env and moved the existing database credential there without changing the live role. No credentials are recorded here. The original database password still requires rotation.
- Ran docker compose --profile ai config -q, built search_api, frontend, crawler and the isolated agent, then used up --no-deps only for the APIs and frontend. API and frontend bindings are loopback. Live PostgreSQL, Elasticsearch and Redis retain old public bindings until maintenance. No volume changes, database resets or batch jobs.
- With the Day 1 browser environment and SEARCHX_LIVE enabled, python -m pytest -q tests --tb=short reported **73 passed in 5.98 seconds**. The initial middleware assumption about optional ASGI more_body was corrected before the successful rerun. pip check, git diff --check and Python compilation of crawler and indexer passed.
- Live checks verified 401 for anonymous protected requests, 403 for the MCP token on ask, 200 for authenticated semantic search and HTTP 200 answered with one citation from local Ollama. All four permitted tools worked over SDK stdio. Both services logged matching request IDs without the submitted test marker or configured bearer keys in sampled recent logs.
- Tested crawler redirects and size limits with mocks. Previously exposed infrastructure, process-local quotas, prompt injection residuals and trusted launcher assumptions are documented in SECURITY.md.


### 2026-12-26 — Day 4 official MCP and LangGraph

- Added mcp_server contracts, server, client, workflow, demo, pinned requirements and [run instructions](mcp_server/README.md). Updated search_api/main.py, tests/requirements.txt and tests/test_day1.py. Added tests/test_day4.py. No RAG or UI changes.
- Ran docker compose up -d --build --no-deps search_api. The first curl during startup reset. Subsequent read-only search, document and Nginx checks succeeded. No crawler or indexer restart. The two new HTTP routes share the legacy unauthenticated API. Use only with the public corpus.
- Ran python -m mcp_server.client and python -m mcp_server.demo. The SDK initialized a child process over stdio and discovered exactly four tools. Keyword search returned Python page 1. Semantic search returned Machine learning page 13. Document 13 matched its source URL and returned 10,000 characters. Aggregate stats reported 172 pages, 8,140 links and 172 indexed documents. No fallback was needed.
- Ran python -m pytest -q tests --tb=short with the Day 1 browser environment and SEARCHX_LIVE enabled. **54 passed in 5.09 seconds**. Tests include real MCP subprocesses with fixture HTTP services, strict inputs, unknown tools, refusal, fallback bounds, timeout, transport closure, document matching and Redis write isolation. pip check and git diff --check passed.
- The workflow is an explicit tool router with one optional keyword fallback. It does not autonomously select actions from document text or change answer generation.


### 2026-12-26 — Day 3 LangChain cited answers

The requested Day 3 scope supersedes the original hybrid milestone in PLAN.md. Only the isolated agent exposes POST /api/ai/ask on port 8001. See [setup, pipeline and API behavior](agent_service/RAG.md).

- Added app/rag/pipeline.py and providers.py under agent_service, registered the router in main.py and extracted shared retrieval in semantic.py. Pinned langchain-core, configured agent-only environment variables in Compose and .env.example, linked the guide from the agent README and added tests/test_day3.py.
- Ran docker compose --profile ai config -q and docker compose -p searchx-day1 --profile ai up --no-deps --build --wait -d agent_service. Agent health reported Qdrant ready and an empty question returned HTTP 422. No legacy containers were restarted.
- Ran python -m pytest -q tests --tb=short with the Day 1 browser environment and SEARCHX_LIVE enabled. **46 passed in 3.46 seconds** including 22 Day 3 cases. Both provider protocols used mocks. Verified deadlines, abstention, input bounds, errors and rejection of invented or out-of-context citations.
- Ran a separate HTTPX ASGI check inside the rebuilt agent with live FastEmbed and Qdrant and an in-process generator stub. HTTP 200 answered. The returned Machine learning citation matched the semantic search chunk ID, URL and exact quote. No live model was called or API key required. Provider compatibility and factual entailment still require separate evaluation.


### 2026-12-26 — Day 1 baseline and isolated health service

**Implemented** in `agent_service/{Dockerfile,.dockerignore,requirements.txt,app/main.py}`, `.env.example`, `docker-compose.yml` and `tests/{requirements.txt,test_day1.py,test_live.py}`. AI is opt-in. No legacy service definition changed. No ingestion, model calls or RAG routes were added.

**Live evidence** from `docker compose config --services`, `docker compose --profile ai config --services`, `docker compose ps -a`, `docker compose logs` and local HTTP probes.

| Component | Observed result |
| --- | --- |
| Compose | Nine default services, eleven with the ai profile. Compose v5.0.2 validated the configuration. |
| PostgreSQL, Redis, Elasticsearch | All reported healthy. Stats returned 172 pages, 8,140 links and 172 indexed documents. Equal counts do not prove ID alignment. |
| Search API | Root, stats, autocomplete for py and search for python responded. The initial cached Python query reported eight hits. |
| Frontend | Port 3000 served React. Nginx /api/ and Chromium search against the live backend passed. |
| Indexer | Existing batch exited 0. Its logs reported 172 successes and zero errors. It was not rerun. |
| ZooKeeper, Kafka, crawler | ZooKeeper exited 1 with a JVM cgroup v2 NullPointerException. Kafka exited 1 after failing to resolve ZooKeeper. The crawler remained Created. |
| Isolated agent and Qdrant | Project searchx-day1 started only these two services. GET /ai/health returned HTTP 200 with qdrant_ready true. The agent checks Qdrant /readyz. Timeout to HTTP 503 was tested with a mock. |

**Startup proposal, not applied.** Both Confluent 7.3.0 images reproduced the cgroup crash with `java -Xmx128m -Dcom.sun.management.jmxremote -version` in disposable network-free probes with tmpfs mounts. Both probes passed with `-XX:-UseContainerSupport`. For a local workaround, test that option through JAVA_TOOL_OPTIONS for both JVMs with explicit service-appropriate heap limits because automatic container sizing is disabled. The probe heap is not a broker sizing recommendation. Gate Kafka on ZooKeeper readiness. Prefer a tested image with a corrected JVM long term. Full broker recovery and partition counts remain unverified. Never use a full-stack restart as a diagnostic because the indexer deletes web-pages.

**Test results.** 12 passed in 2.30 seconds with one Starlette TestClient deprecation warning about httpx. The first 11 cover fixture-backed API contracts, mocked agent readiness and the real React build with intercepted API requests. The final opt-in test exercises live Nginx, API and Chromium. Live searches may update normal Redis cache and popularity records. No volumes were deleted or databases reset. `pip check` and `git diff --check` passed.

**Reproduce from the repository root** with the legacy frontend and API already running. The dedicated Compose project keeps the agent separate from legacy networks and volumes.

```bash
docker compose -p searchx-day1 --profile ai up -d --build --wait --wait-timeout 75 agent_service
curl -fsS http://127.0.0.1:8001/ai/health
python3 -m venv /tmp/searchx-day1-venv
source /tmp/searchx-day1-venv/bin/activate
pip install -r tests/requirements.txt
playwright install chromium --only-shell
export SEARCHX_FRONTEND=http://localhost:3000
export SEARCHX_LIVE=http://localhost:3000
python -m pytest -q tests --tb=short
```

On the inspected Ubuntu 26.04 WSL host, Playwright 1.58.0 required `export PLAYWRIGHT_HOST_PLATFORM_OVERRIDE=ubuntu24.04-x64` before installation and testing. Missing libnspr4, libnss3 and libasound2t64 packages were downloaded with apt and extracted using dpkg-deb into the temporary environment. Tests used `export LD_LIBRARY_PATH=$VIRTUAL_ENV/libs/usr/lib/x86_64-linux-gnu`. Omit SEARCHX_LIVE to skip real searches and SEARCHX_FRONTEND to skip the fixture browser test. To stop only the optional services, use `docker compose -p searchx-day1 --profile ai stop agent_service qdrant`.



### 2026-12-26 — Day 2 local ingestion and semantic search

- Inspected PostgreSQL with psql schema and aggregate queries and Elasticsearch with GET /web-pages/_mapping, _count and _search. All 172 IDs matched the same URL in both systems. The pages table held 814,696 characters, 824 to 10,000 per row, 100 distinct bodies and 125 fragment-free URLs. The links table retained 8,140 rows.
- Reused the existing private Compose Qdrant service in searchx-day1. Added agent_service/ingest.sh, app/ingestion modules, app/semantic.py, model download script, Docker build and dependency changes, tests/test_day2.py and [setup instructions](agent_service/README.md). Registered POST /ai/semantic-search on the agent only. No changes to legacy search routes.
- Built the isolated agent with the pinned BGE small English model. Ran bash agent_service/ingest.sh --dry-run, then two full runs. First run indexed 589 passages from 172 pages with zero skipped. Second run found 589 unchanged, zero changed and zero stale. Qdrant exact count was 589 after rebuilding the agent. Source counts remained 172 each. No legacy indexing or crawl job ran.
- A live semantic query about learning from examples returned Machine learning and Computer science passages. Fragment URLs initially yielded duplicate hits. Filtering by content hash preserved distinct passages and source metadata. This smoke check does not measure overall relevance.
- Ran python -m pytest -q tests --tb=short with both browser environment variables below enabled. **24 passed in 2.08 seconds** including 12 Day 2 cases covering overlap, changes, missing sources, interrupted batches, retries, dimension checks, invalid requests, outages and duplicate results. Compose config validation, bash -n agent_service/ingest.sh, git diff --check and pip check in both environments passed.
- Limitations include non-atomic batch visibility during sync and a single-container writer lock. The non-root image emitted benign ONNX device ID persistence and pip cache warnings. See the setup guide for rerun behavior and the local-only API boundary.

### 2026-12-26 — Static audit and planning

- Reviewed repository files with `Get-Content`, `Get-ChildItem`, `rg` and in-memory design document extraction via `tar.exe -xOf`.
- Added `PLAN.md` and `PROGRESS.md`. No application, infrastructure or data changes.
- No application tests executed. The repository contains an indexer smoke function and frontend test tooling. No dedicated regression suite or Locust scenario was found.
- No containers started or live data inspected. Documentation claims about corpus size, latency and cache performance remain unverified.

## Updating this tracker

After each milestone, record the date, changed paths, exact commands, test outcomes, known limitations and next action. Identify mocked versus live checks. Mark a milestone complete only when its exit check in the plan has supporting evidence.

## Day 7 — Release verification

- Added GitHub Actions, isolated Compose fixtures, live evaluation and [interview notes](docs/INTERVIEW_NOTES.md). See the [implementation report](docs/IMPLEMENTATION_REPORT.md) for changes, commands and limitations.
- Full local Pytest and Chromium suite passed 91 tests in 13.40 seconds. The isolated CI script passed 30 enabled tests and one AI-disabled browser check. Qdrant recovery retained the fixture. No live infrastructure recreation.
- Five live questions yielded keyword hit@5 of 60%, semantic hit@5 of 100%, one supported citation and four abstentions. Seven explicit MCP routing outcomes matched expectations.
- Hosted CI, live port migration, credential rotation and broader quality measurement remain open.

## Stabilization Phase 1 — B02, B03 and B04

Local acceptance **PASS**. [Implementation report and commands](BUG_REPORT.md). Only the approved database and persistence boundaries changed. Shared searchx_db uses the existing psycopg2-binary 2.9.11. No user volume access, migration, deployment or Git publication.

- Initial regression run against 2c96530 failed all seven cases. Real PostgreSQL retained a page after its link failure. The first seven passed after implementation.
- Expanded focused run with SEARCHX_TEST_POSTGRES=1 passed 10 in 4.03 seconds. Nine mock cases and one disposable PostgreSQL 14 case covered interleaving, atomicity, saturation, rollback, retry, shutdown and broken connections. Two new mock tests initially lacked a test password and were corrected to use the ephemeral credential fixture.
- First full run had 97 passes and one CORS failure caused by passing the isolated frontend origin into the default-origin test. Kept the container origin intact and unset SEARCHX_ORIGINS only for the test process. No CORS application change.
- Fresh project searchx-check-8f8826456fdb built frontend, search_api, crawler and indexer. Real Kafka redelivery and Redis marker ordering passed with synthetic HTML. Indexer exited zero. All 101 tests passed in 17.33 seconds with no skips, including Chromium and live keyword search without the AI profile running in that stack. Both temporary Compose stacks stopped. Volumes retained.
- pip check, Compose validation and git diff --check passed. Hosted CI and prolonged stress testing remain unverified. Other stabilization phases are pending approval.

## Stabilization Phase 2 — B01

**PASS locally.** Baseline 207971e. [Design, evidence and commands](BUG_REPORT.md#phase-2--b01-pagination). The six-document regression failed before implementation with [2, 0], [2, 3], [4, 5]. The fixed order is [2, 0], [1, 3], [4, 5]. Global ranking and URL deduplication precede slicing. The visible seven-button range now moves through the available pages.

- 23 focused API tests passed. A separate three-shard Elasticsearch 8.7.0 test passed. Its initial run identified a deprecated body argument, replaced with named arguments and retested.
- Isolated Compose project searchx-check-f0468a396086 built frontend, API, crawler and indexer. Kafka redelivery and indexing passed. The complete suite passed 126 tests in 30.46 seconds without skips, including PostgreSQL, all Phase 1 cases, Chromium and live keyword search.
- Real Elasticsearch returned 134 safe unique winners from 137 synthetic hits at both tested sizes. Median uncached latency was approximately 11.74 ms across 18 sequential local TestClient requests with mocked Redis. No production performance claim.
- pip check, bash -n ci/verify.sh and git diff --check passed. No mapping migration, RAG edits, user volume access or deployment. The test stack stopped with volumes retained. Hosted CI remains unverified. Phase 3 is pending approval.

## Stabilization Phase 3 — B05 and B06

[Detailed report](BUG_REPORT.md#phase-3--pre-fix-reproduction-at-4bcbb4a). Baseline 4bcbb4a. The five pre-fix behaviors were reproduced before production edits. The initial PageRank test harness needed a corrected module path.

- Focused PostgreSQL suite passed 8 tests in 12.80s. Repeated crawling produced three distinct edges instead of seven rows. One Redis failure replay retained one instead of two copies. One iteration gave 0.575 for both destinations. The nine-row migration fixture produced four directed pairs, matched fresh schema, survived two committed applications and recovered all nine original rows on rollback.
- Day 2 ingestion suite passed 13 tests including the metadata-only no-encoder check. No evidence thresholds changed. pip check, shell syntax checks and git diff --check passed.
- First isolated run searchx-check-d92b72f447ab passed 135 tests in 41.37s. Rebuilt searchx-check-f8d879ad1025 with final crawler and agent changes. Full Pytest and Chromium verification passed 135 tests in 42.71s with zero skips. The live keyword browser probe also passed with AI stopped in 0.93s. These reruns are not additional unique cases.
- The complete run uses bash ci/verify.sh with a temporary test environment. WSL used /tmp/searchx-review/bin/activate, LD_LIBRARY_PATH=$VIRTUAL_ENV/libs/usr/lib/x86_64-linux-gnu and PLAYWRIGHT_HOST_PLATFORM_OVERRIDE=ubuntu24.04-x64. Freshness checks use synthetic HTML and real PostgreSQL, Redis, Kafka, Elasticsearch, FastEmbed, Qdrant and MCP stdio. Failure injection and answer generation are mocked.
- Final isolated script exited zero. Qdrant went from four chunks to one, removed three stale points, skipped an identical rerun and applied one title-only metadata update. Elasticsearch, MCP and RAG citation checks passed. Both isolated stacks were stopped with volumes retained. No user database migration, external crawl or hosted CI run. Phase 4 is pending approval.

## Stabilization Phase 4 — B07 and B10

Baseline e9d1feb. [Privacy policy, test evidence and operator runbook](BUG_REPORT.md#phase-4--b07-and-b10). Scope covers public keyword accounting, history isolation and cache minimization only.

- Four failing pre-fix cases showed two increments for six successful requests, cross-client autocomplete disclosure, public stats disclosure and disclosure of a synthetic legacy member with a score of one million.
- The final focused suite passed 12 tests in 15.30s. Eight cases used temporary Redis with mocked search infrastructure. The other four exercised rejection, authorization, logging, vocabulary fallback and ambiguous write behavior with mocks. A real connection refusal followed by a switch back to the healthy fixture verified the degraded search path.
- On searchx-check-42d6fc4e762e, a live proxy probe with AI stopped verified two misses plus four hits gave six Redis increments, two-client history isolation, sanitized validation errors and no synthetic marker in the sampled frontend and API logs. The complete suite passed 147 tests in 54.36s with zero skips, including Playwright and all prior phases.
- Reproduction used /tmp/searchx-review/bin/activate with LD_LIBRARY_PATH=$VIRTUAL_ENV/libs/usr/lib/x86_64-linux-gnu, PLAYWRIGHT_HOST_PLATFORM_OVERRIDE=ubuntu24.04-x64 and bash ci/verify.sh. The script enabled SEARCHX_TEST_REDIS=1 alongside the existing PostgreSQL, Elasticsearch and browser targets.
- Local acceptance PASS. The AI-disabled live Chromium rerun passed in 1.04s. Docker verification exited zero including Kafka replay, restoration, MCP and vector freshness. No user data cleanup or migration performed. Hosted CI remains unverified. Phase 5 is pending approval.

## Phase 5 — B08 and B09 — PASS

At 3841c31 all four new reproductions failed in 1.59 s. The production browser used its own loopback port 8001 even with AGENT_PORT=18001. The original root health probe stayed green during simulated storage loss. After implementation all four passed and the expanded focused suite passed 9 tests in 1.61 s.

### Routing and authorization

AiSearch uses same-origin POST /api/ai/ask. Nginx resolves searchx-agent.invalid:8001 on demand with a two-second DNS cache. Only this exact path forwards the AI bearer. The development proxy accepts only a numeric trusted loopback port. A separate Compose project must join the web project's trusted agent_http network using docker-compose.agent-network.yml. See frontend/README.md for timeout settings and README.md for installation.

In disposable project searchx-check-48878a9c24e6 Chromium used searchx.test:13000 mapped locally, with the agent published at 18001. Without AI, and again after stopping it, AI returned 503 and Web Search worked. Both enabled and restored runs reached the real agent via Nginx and produced a validated Python citation using Qdrant and a synthetic Ollama provider. The provider checked that no user Authorization header arrived. Missing bearer returned 401, wrong role 403, destination query 400, unknown AI path 404 and disallowed origin 403. Sampled logs passed the synthetic credential check.

The independent split-project run on ports 23000/28000/28001 rejected missing network configuration. It passed the keyword check, anonymous 401 and authenticated request validation 422. The Node harness passed default 8001, alternate 18001 and invalid destination checks.

### Dependency transitions

GET /health/live returned 200 during outages. GET /health/ready returned status and three dependency booleans. The API and Nginx Compose probes use readiness every five seconds with three retries, ten seconds of startup grace and a four-second container timeout. PostgreSQL supports document lookup and stats. Elasticsearch supports uncached search. Redis cache and analytics are optional. AI, Kafka and batch jobs are outside this check.

| Disposable condition | HTTP and status | Observed elapsed | Restored 200 |
|---|---|---:|---:|
| Empty storage | 200 ready | 6 ms | — |
| PostgreSQL stopped | 503 unavailable | 13 ms | 3 ms |
| Elasticsearch stopped | 503 unavailable | 2003 ms | 3 ms |
| Redis stopped | 200 degraded | 2003 ms | 5 ms |

These are individual samples. Required failures changed Compose health and recovery needed no API restart. No idle PostgreSQL transactions remained at inspection. The Phase 1 transaction context releases SELECT 1 checkouts. Concurrent checks share one pending task per dependency per process and wait up to two seconds. A slow native call can finish later. Cluster health and connectivity do not verify schema, index contents or every endpoint.

### Verification

The isolated runner exited zero. Full pytest including integrations and Playwright passed 156 tests in 66.33 s with zero skipped. The separate AI-disabled live rerun passed one test in 1.20 s. Counts overlap. Earlier privacy, pagination, Kafka replay and freshness checks passed. Compose configuration, shell syntax and pip check passed.

From the repository root with the project test environment active, Chromium installed and Docker available, run

~~~bash
docker compose --profile ai --profile batch config -q
bash ci/verify.sh
bash ci/verify_split.sh
docker run --rm --network none -v "$PWD/frontend/src/setupProxy.js:/frontend/src/setupProxy.js:ro" -v "$PWD/ci/verify_dev_proxy.js:/ci/verify_dev_proxy.js:ro" node:18-alpine node /ci/verify_dev_proxy.js
~~~

The runners create isolated projects and stop them without deleting volumes. Hosted CI, sustained load, a complete npm start session and public TLS termination were not exercised. Use HTTPS for remote access, configure exact origins and restrict the shared Docker network to trusted services. Internal HTTP relies on network trust. No Phase 5 release blocker observed in the tested setup.

## Phase 6B — B11 controlled grounding

The initial B11 tests reproduced 17 failures and 2 passes before implementation. The [frozen candidate](evaluation/phase6b.freeze) passed 28 grounding tests. Full verification in searchx-check-4685abec07b4 passed 188 tests in 62.17 s with no skips or deselections. The separate AI-disabled browser rerun passed in 1.02 s. The runner exercised real PostgreSQL, Elasticsearch, Redis, Kafka, Qdrant, MCP and Chromium, including AI absence, startup, stop and restoration. Migration SQL ran only in the existing random postgres:14 fixture, with a temporary data filesystem and a randomly published loopback port. No existing database or data volume was attached.

Docker's default address pool was exhausted during Phase 6A. For this run a temporary archive of fc43870 plus the production and regression changes used unused subnets 10.233.61.0/24 through 10.233.63.0/24 for default, ai_private and agent_http. Only the temporary fixture YAML changed. No network or volume cleanup was performed.

The [live synthetic evaluation](RAG_DIAGNOSIS.md#phase-6b-local-generation) used local Gemma and frozen retrieval. Correct abstention rose from 12/20 to 20/20. Answerable coverage fell from 29/30 to 23/30. Held-out multi-10 was incomplete. Production approval remains blocked. Phase 7 has not started.

## Phase 6B.2 — B12 and B13

At 3312ac8 all three prior frozen checksums matched. Initial regression 5 failed and 8 passed. Full isolated run searchx-check-dcd7a09b36bf exited zero with 207 passing tests in 74.90 s, no skips or deselections, including all 188 previous cases and 19 new cases. The separate AI-disabled Playwright rerun passed in 18.77 s. Browser proxy restoration, Kafka replay, MCP, Redis privacy, health transitions, freshness and Qdrant checks passed. The migration fixture uses a dedicated random postgres:14 container with tmpfs and a random loopback port. No migration ran on existing storage.

The Docker address review found previous allocations in 10.233.51–53 and 61–63. An isolated temporary archive with candidate files used 10.233.71.0/24 through 10.233.73.0/24 for the three Compose networks. No existing networks or volumes were removed. The independent fresh retrieval runs used an isolated network-disabled Qdrant namespace.

See [paired results and release blockers](RAG_DIAGNOSIS.md#phase-6b2). The seven previously lost development answers were recovered. The twenty-two new questions showed no improvement in answer outcomes. Phase 7 has not started.

## Phase 6B.3 — final planned optimization

Verified the 1ab6bfb historical manifests before editing. No historical measurements were modified. The 22 previously exposed cases were used for diagnostic comparisons only. Measured 110 local selections, 22 diagnostic candidate runs and 40 paired final runs. The two final arms had identical retrieval pools for all 20 distinct new questions. Production and final fixture checksums passed after evaluation. See [diagnosis and detailed tables](RAG_DIAGNOSIS.md#phase-6b3--diagnostic-replay).

Docker Desktop startup initially required explicit authorization because containers might restart. After approval the daemon was available. A registry TLS timeout resolved after pulling the pinned base tag. The isolated baseline project searchx-check-add07355ad14 passed all 207 tests in 60.62 seconds. The candidate project searchx-check-eb79ae7f7fad passed **230 tests in 57.19 seconds, zero skips and zero deselections**, including 23 new tests. The separate AI-disabled Playwright rerun passed in 1.01 seconds. Browser routing, AI absence, startup, stop, restoration, privacy, health transitions, Kafka redelivery, MCP, PostgreSQL, Elasticsearch, Redis, FastEmbed, Qdrant and document freshness checks passed. Both isolated runners exited zero. Browser and freshness checks use a stub generator. Quality measurements use the real local provider.

For the regression runs, temporary archives used explicit unused Compose subnets 10.233.91–93 and 10.233.81–83 respectively, each /24. Only temporary fixtures supplied the subnet overrides. Migration tests used the dedicated random postgres:14 tmpfs fixture on a random loopback port. No existing database migration, network pruning, volume deletion, commit or push. The isolated project containers were stopped and the dedicated local Ollama process was stopped.

Release decision remains BLOCKED. The final candidate gained two strict answers but still failed the conflicting time case. Development multi-02 regressed. A portfolio demonstration should label AI experimental, include inspection of original evidence and explicitly show known failures. No additional optimization or release phase was initiated.
