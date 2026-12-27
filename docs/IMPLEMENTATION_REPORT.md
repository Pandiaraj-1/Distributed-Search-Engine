# Day 7 implementation report

**Local verification passed. Hold shared deployment** until existing public infrastructure bindings and the historical database password are addressed. No user databases were reset, volumes removed, changes staged, commits made or branches published.

## Review against AGENTS.md and PLAN.md

The existing feature branch preserves the keyword API and independent AI profile. The later daily instructions changed the original sequence. Day 3 delivered LangChain answers, Day 4 delivered four MCP tools and LangGraph dispatch, Day 5 added security controls and Day 6 added browser modes. Hybrid search, graph-driven answer correction and a hybrid MCP tool from the original proposal remain outside the implemented scope. No comparable Day 3 ranking benchmark exists. The five Day 6 retrieval probes gave the same aggregate result as Day 7.

## Release changes and failure diagnosis

- **docker-compose.yml** separates default, batch and AI startup. PostgreSQL, Redis and Elasticsearch readiness precede search_api. Nginx checks the proxied API after search_api is healthy. Qdrant /readyz precedes authenticated agent readiness. ZooKeeper readiness precedes Kafka topic listing. The crawler waits for Kafka, Redis and PostgreSQL. The indexer requires successful crawler completion, PostgreSQL and Elasticsearch. Batch now requires explicit selection.
- **Broker startup** failed during JVM container detection. Explicit heaps and CPU count with container detection disabled worked for both Confluent 7.3.0 images. Corrected the ZooKeeper probe to use cub zk-ready with a host and timeout. Verified a new three-partition topic, message round trip and fixture persistence. Existing topics are unchanged.
- **indexer/indexer.py and Dockerfile** retain compatible indexes and upsert by page ID. Empty or partially failed runs signal failure. Only required NLTK stopwords download during build. Existing mappings, stale documents and the Redis cache need operational attention.
- **agent_service/app/main.py** bounds the Qdrant probe after DNS delays exceeded seven seconds in an outage rehearsal. A 2.5-second async deadline limits caller wait. Underlying worker calls can outlive that deadline.
- **frontend/** uses the Nginx proxy for production keyword requests. The Dockerfile uses npm ci. Repaired a missing yaml lock entry and removed unused test and web-vitals packages. Updated browser fixtures in tests/test_day6.py. Removed a duplicate HTTP client requirement in tests/requirements.txt.
- **.github/workflows/ci.yml, ci/fixtures.yml and ci/verify.sh** run Python tests, build all five application images, exercise a real isolated service stack and run Chromium. The fixture substitutes a controlled crawl for external websites. CI uses temporary credentials and no generation provider. Stopped local test projects retain storage.
- **evaluation/release.py, evaluation/day7.json and tests/test_day7.py** provide live measurements and regression checks. See the [runbook](../README.md), [evaluation guide](../evaluation/README.md), [progress log](../PROGRESS.md), [security review](../SECURITY.md) and [interview notes](INTERVIEW_NOTES.md).

## Executed checks

| Check | Observed result |
| --- | --- |
| Compose v5.0.2, both profiles, build and startup | Passed locally including PostgreSQL 14, Elasticsearch 8.7.0 and Qdrant 1.13.6 |
| pip check | Passed in the test environment and all four Python service images |
| SEARCHX_FRONTEND=http://localhost:3000 SEARCHX_LIVE=http://localhost:3000 python -m pytest -q tests | 91 passed in 13.40 seconds on WSL Python 3.14.4 with Playwright 1.58.0 |
| bash ci/verify.sh | Exit 0. Keyword probe before AI, repeated ingestion and semantic retrieval passed. 30 tests passed in 8.57 seconds with AI enabled |
| Outage and rollback in that script | Qdrant stopped, agent returned 503. Agent stopped, Chromium Web Search passed in 0.94 seconds. Restored services and confirmed one unchanged vector source |
| MCP and generation failures | Controlled unavailable semantic endpoint exercised real stdio fallback. Deterministic tests cover provider failures. No shutdown of the user's model server |
| Hosted CI | Pending a GitHub run. Local shell validation cannot verify hosted runner capacity or network access |

## Measurements

Local snapshot of 172 pages, 8,140 links, 172 Elasticsearch documents and 589 passages. Five sequential questions with one labeled URL each, ignoring fragments. Times include HTTP overhead. With five samples the nearest-rank p95 is the maximum.

| Endpoint | Hit@5 | MRR@5 | Median ms | p95 ms |
| --- | --- | --- | --- | --- |
| Read-only keyword | 3/5 | 0.600 | 52.9 | 65.0 |
| Semantic | 5/5 | 1.000 | 23.9 | 144.3 |
| Ask with two passages, gemma3:4b | — | — | 1511.6 | 1597.3 |

Keyword missed the AI and machine learning labels. Semantic ranked every label first. Only the machine learning query produced an answer. **Answer coverage was 1/5**. The one citation matched the expected URL, page 4, chunk 2, title, excerpt and inline marker against an independent top-two retrieval. This measures provenance with a repeat query. It cannot establish general factual correctness or prove the exact internal retrieval trace. Answer timing includes four abstentions.

The LangGraph/MCP probe matched **7/7 expected outcomes** across four direct calls, two rejected requests and one semantic-to-keyword fallback. These are explicit tool requests. Natural-language intent classification and concurrent throughput were not evaluated.

## Diff review and release risks

Reviewed tracked changes against HEAD plus untracked source, tests and configuration. No new credential identified by pattern and local-value checks. Historical credentials still require rotation. Browser origins, request logging, tool grants and crawler redirects have controls. DNS rebinding, per-process quotas, shared credentials, database concurrency and unauthenticated internal services remain concerns. See the [security checklist](../SECURITY.md).

Running legacy containers still expose ports 5432, 6379 and 9200 on all interfaces. Schedule a backed-up migration and verify Redis and Kafka persistence before recreation. The new configuration was tested in isolation. No production migration, external recrawl, full Git history scan, load test or dependency vulnerability audit was performed. Review Node 18, Create React App, floating image tags and older infrastructure versions before deployment. Expand relevance and abstention labels before tuning evidence thresholds.
