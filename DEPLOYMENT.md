# Local deployment guide

For a verified synthetic installation follow [the demo](DEMO.md). The standard commands below are for a new trusted workstation. Run them in a different shell without the fixture overlay. Never mix these two environments.

## Install on a fresh machine

Use Linux or WSL, Bash, Python 3.11 and recent Docker Compose with BuildKit, additional build contexts and wait support. Run from the repository root. Allow network access for first builds and model downloads. For an existing installation retain its project names, database credentials and volumes. Read [migration risks](SECURITY.md) before recreating containers.

Generate a private configuration once for **empty storage**. Exclusive creation protects an existing file.

```bash
umask 077
python3 - <<'PY'
from pathlib import Path
from secrets import token_urlsafe
with Path(".env").open("x") as out:
    for name in ("POSTGRES_PASSWORD", "SEARCHX_AI_TOKEN", "SEARCHX_MCP_TOKEN"):
        print(name, "=", token_urlsafe(36), sep="", file=out)
    print("SEARCHX_MCP_TOOLS=keyword_search,semantic_search,get_document,get_index_stats", file=out)
PY
docker compose --profile batch --profile ai config -q
docker compose up -d --build --wait frontend
docker compose ps
```

Open http://localhost:3000. Set SEARCHX_WEB_PORT and SEARCHX_API_PORT for other loopback ports. Set SEARCHX_ORIGINS to the exact browser origins including scheme and non-default port. The examples assume the defaults.

### Service health

```bash
curl -fsS http://localhost:8000/health/live
curl -i http://localhost:3000/api/health/ready
```

- GET / still returns the original discovery payload. GET /health/live returns 200 alive without contacting storage. These indicate process responsiveness.
- GET /health/ready reports status plus postgresql, elasticsearch and redis booleans. An unavailable PostgreSQL session or red/unreachable Elasticsearch returns 503 unavailable. PostgreSQL is required for stats and MCP document lookup. Elasticsearch is required for uncached keyword retrieval. Empty, reachable storage is acceptable. Readiness cannot guarantee that pages, tables or a populated index exist.
- Redis loss alone returns 200 degraded. Search bypasses unavailable cache and analytics. Stats may fail and crawls require Redis. A healthy cached search can also succeed during an Elasticsearch outage. Readiness describes the API as a whole.
- Compose checks the API directly and through Nginx. Health changes do not restart the API. A 2-second shared probe deadline fits inside the 3-second HTTP check and 4-second container budget. Agent, Qdrant, Kafka and batch jobs are independent. The agent keeps its separate authenticated /ai/health check.

## Incremental dataset expansion

This path is opt-in. Do not run the legacy batch command alongside it. Legacy kafka mode clears visited_urls, uses ten seeds, three workers, depth three and up to 100 records per worker. The expansion path never clears that set. It uses a separate broker project and topic, the existing trusted Docker network and existing application storage. Do not start all services of the overlay.

### Stage A · Stop on historical integrity issues

Use Bash at repository root with the original project configuration and working keyword and optional AI services. Set AI_PROJECT for your existing vector project and EXPANSION_NETWORK for the application network. Use the existing .env and matching database role. Do not generate new credentials on populated storage.

```bash
export AI_PROJECT=searchx-day1
export EXPANSION_NETWORK=distributed-search-engine_default
docker compose ps -a
curl -fsS http://localhost:8000/health/ready
bash crawler/status.sh 1000
docker compose exec -T postgres sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
BEGIN READ ONLY;
SELECT count(*) AS rows,count(DISTINCT (source_url,target_url)) AS pairs,
 count(*) FILTER(WHERE source_url IS NULL OR target_url IS NULL) AS incomplete FROM links;
\d links
COMMIT;
SQL
```

Fresh databases enforce a unique directed pair and non-null endpoints. For a legacy database with complete endpoints and repeated edges, pause all writers. Require a private pg_dump backup, a verified disposable restore and approval before applying [004](migrations/004_preserve_links.sql). Never run migration 003 on that database. The following is the legacy setup step only, once per approved installation.

```bash
docker compose exec -T postgres sh -c 'psql -X -1 -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < migrations/004_preserve_links.sql
```

The trigger claims directed pairs in searchx_edge_keys within the inserting transaction. A repeated pair skips insertion. The primary key serializes competing inserts. Rollback releases a failed claim. Existing links remain intact and the indexer selects distinct edges. Treat this graph as append-only. The trigger blocks changes to edge endpoints and the ledger retains keys even after manual deletion. Keep administrators from bypassing the trigger or independently editing the ledger. Before resuming, compare the old page and link multisets, check the ledger against distinct pairs and verify the enabled trigger. Stop on new duplicates, missing rows or null endpoints.

The 1,000 target counts nonempty URL strings before the first fragment separator. Physical page and search totals retain fragment variants. Vector counts track chunks, with potentially multiple chunks per page. URL identity cannot detect identical content hosted at different addresses.

### Stages B and C · First 1,000 unique URLs

After source review and schema clearance, use the following with no competing broker on this network. The wrapper starts private Kafka and ZooKeeper under searchx-expansion. It never starts the legacy broker or a second database. Use only the wrapper commands. Reserve sufficient disk for indexes, embeddings and retained Kafka logs.

```bash
bash crawler/batch.sh build
bash crawler/batch.sh broker
bash crawler/batch.sh crawl --target 1000 --workers 3 --depth 3 --delay 1 --domain 50000
bash crawler/batch.sh status --target 1000
bash crawler/status.sh 1000
```

Check remaining is zero, Kafka lag, failed and duplicate states, directed pairs and resource use. Run these indexing steps only once crawling has stopped. Inspect dry-run skipped and stale counts before applying. Stop if unexpected reconciliation would remove vectors.

```bash
INDEX_BATCH_SIZE=100 bash crawler/batch.sh index
bash agent_service/ingest.sh --dry-run
# After inspecting the full snapshot
bash agent_service/ingest.sh
bash agent_service/ingest.sh --dry-run
bash crawler/status.sh 1000
```

### Verify and stop at 1,000

Use the ai_header helper defined under Enable AI and the existing local provider. Inspect the cited text before relying on a result.

```bash
curl -fsS 'http://localhost:8000/search?q=physics&page=1&size=5'
ai_header | curl -fsS -H @- -H 'Content-Type: application/json' -d '{"query":"physics"}' http://localhost:8001/ai/semantic-search
ai_header | curl -fsS -H @- -H 'Content-Type: application/json' -d '{"question":"What is physics?"}' http://localhost:3000/api/ai/ask
export SEARCHX_MCP_TOKEN="$(sed -n 's/^SEARCHX_MCP_TOKEN=//p' .env)"
export SEARCHX_MCP_TOOLS=keyword_search
python -m mcp_server.client keyword_search '{"query":"physics","limit":2}'
bash crawler/batch.sh stop
```

Compare returned citations with actual source passages. Generation can abstain. Keyword cache entries may take five minutes to expire. Larger targets (5,000, 10,000, 25,000 and 50,000) remain available for future approvals only.

### Verified 1,000-page checkpoint

The local expansion retained 172 original records representing 125 fragment-free URLs. New pages by scheduling group were general 176, programming 131, science 132, technology 88, AI 87, history 87, education 87 and India 87. All 875 additions came from the permitted English Wikipedia paths. No automatic follow-up crawl is needed. Pending discovery rows can remain after Kafka lag reaches zero.

The run retained 8,140 original links including 5,182 historical repeats. The final 34,699 links represent 29,517 directed pairs. The indexer recomputes page_rank on existing records. Identity, title, URL, content and crawl timestamp were checked separately.

After a truncated export, repeat the full dry run and inspect its page count and unchanged fingerprints before resuming. The observed retry embedded only 77 remaining chunks. The final preview counted 4,506 unchanged, zero changed, zero stale and zero skipped. Do not feed a partial snapshot to reconciliation.

For a live example, try **What is physics?** with top_k=2 and the local gemma3:4b provider. The original verification matched the quote to the retrieved chunk. Seven other topic questions abstained at this setting. With top_k=5 all eight abstained. These are smoke observations, not accuracy estimates.

### Scheduling and recovery

- Default 1,000 total, three workers, depth three (seeds at zero), 50,000 total on the one permitted host. The 66 seed titles use weights of 200 general knowledge, 150 programming, 150 science, and 100 each for technology, AI, history, education and India. Change crawler/seeds.json and rebuild to add reviewed titles. Prioritize underfilled seed categories by successful stores per unit weight. Cross-topic links make this an acquisition mix, not a verified topic classification. Existing pages are included in the global target only.
- PostgreSQL expansion_jobs is created at first eligible run. Each URL has a unique frontier row. A coordinator sends bounded batches of IDs to partition zero of searchx-expansion-v1. Workers accept only current IDs. Page storage, edges, new jobs and job completion commit together. A short pages write lock serializes the count and insert. No fetch runs in that transaction. The coordinator owns a separate advisory lock shared with indexing. Run vector sync separately.
- Redis only hints at stored URLs. Persistent PostgreSQL state controls resumption and safe replay. Offsets advance in order after worker success. Missing, corrupt or obsolete deliveries cannot introduce URLs. Pending jobs are redispatched. Failed policy or infrastructure calls halt the run. Terminal non-HTML, denied and low-quality pages have failed job state. Duplicate counts refer to redundant stored pages encountered, not every repeated anchor. last_minute counts new successful stores. Kafka lag measures deliveries, not the full pending frontier.
- On interruption, check no old process is active, restore the failed dependency and repeat the same crawl command. A raised depth can use already discovered jobs. Stop on repeated source failures or a depleted queue. Completed pages are retained. Indexing replays from the beginning using stable IDs and bounded keyset batches. PageRank stores incoming indexed edges in memory. Qdrant streams fingerprints but retains the ID map in memory. It embeds in groups of 16 and removes obsolete chunks after a complete input snapshot. Monitor memory before increasing targets. Search results still have the 10,000-candidate window.

### Source policy

Only English Wikipedia article text is enabled. See the [robot policy](https://wikitech.wikimedia.org/wiki/Robot_policy), [robots file](https://en.wikipedia.org/robots.txt) and [reuse terms](https://foundation.wikimedia.org/wiki/Policy:Terms_of_Use). Recheck permission and rate rules before a new run. SearchXBot identifies the project. Requests use gzip, one concurrent fetch, at least one second between requests, five-second socket timeouts, three attempts on transient errors and the existing decompressed size limit. Access denials, throttling or unavailable robots rules stop the run. Robots are rechecked hourly. Redirects are rejected. Article selection deliberately excludes many valid titles, including non-ASCII paths. No other domains are approved.

Keep the article URL for contributor attribution and link the [CC BY-SA 4.0 license](https://creativecommons.org/licenses/by-sa/4.0/). Text is extracted and shortened. Check any additional notices and applicable share-alike terms before redistribution. No corpus is bundled. Respect source limits and avoid publishing private data.

## Enable AI

See [.env.example](.env.example) and the [agent guide](agent_service/README.md). Retrieval needs no generation provider. For local answers set LLM_PROVIDER=ollama, LLM_MODEL to an installed model and LLM_BASE_URL to a container-reachable endpoint such as http://host.docker.internal:11434 in .env. Keep provider credentials server-side. Keep RAG_MIN_SCORE at 0.5. Set RAG_TIMEOUT_SECONDS within 1–120 seconds. Recreate only the agent after configuration changes.

```bash
# Default for an existing separate AI project. Start the web project first.
export SEARCHX_AGENT_NETWORK="$(docker compose config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["networks"]["agent_http"]["name"])')"
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --build --wait agent_service
bash agent_service/ingest.sh --dry-run
bash agent_service/ingest.sh
bash agent_service/ingest.sh --dry-run
```

The [split-project overlay](docker-compose.agent-network.yml) joins the agent to the web project's agent_http network. Use that overlay for all subsequent agent up commands. Only connect trusted services. Do not run two agents on this network. The network must exist first. Keep Qdrant on its private project network. For a new single-project installation use `docker compose --profile ai up -d --build --wait agent_service` instead and set AI_PROJECT to the web Compose project name before ingestion. Never switch project names on a populated installation just to change routing.

AGENT_PORT controls direct CLI and MCP access. The built UI uses the same browser origin regardless of AGENT_PORT. See [routing and local development](frontend/README.md). Keep the same AI project for subsequent runs. Set AI_PROJECT for another project. The exporter reads pages.content, splits text into overlapping chunks and stores embeddings with URL, title and page/chunk identifiers. The second preview should show no changes for an unchanged corpus.

Select AI Search and enter SEARCHX_AI_TOKEN from your private environment. For CLI use with the generated unquoted tokens, pass the header through stdin.

```bash
ai_header() { sed -n 's/^SEARCHX_AI_TOKEN=/Authorization: Bearer /p' .env; }
ai_header | curl -fsS -H @- http://localhost:8001/ai/health
ai_header | curl -fsS -H @- -H 'Content-Type: application/json' \
  -d '{"query":"machine learning","top_k":5}' http://localhost:8001/ai/semantic-search
ai_header | curl -fsS -H @- -H 'Content-Type: application/json' \
  -d '{"question":"How do machine learning algorithms learn?","top_k":2}' http://localhost:8001/api/ai/ask
```

## MCP and security

[Client commands and tool schemas](mcp_server/README.md) cover keyword_search and semantic_search (query and limit), get_document (positive page_id) and get_index_stats (empty object). The server enforces grants and strict inputs. The MCP credential permits scoped access to /readonly/search, /readonly/documents/{page_id}, /readonly/stats and semantic retrieval. Keep it separate from the UI token.

Use loopback bindings and explicit SEARCHX_ORIGINS. Request limits, timeouts, request IDs and structured logs help control and diagnose failures. Treat retrieved text as untrusted. Verify citations before relying on answers. Shared tokens, local rate limits and private-network databases require further hardening for public deployments. Review [security limitations](SECURITY.md) before exposing any service or sharing passages with an external provider.

## Troubleshooting

- For startup failures inspect `docker compose ps -a` and service logs. Use the same project and profile flags as startup. Check port conflicts, Docker memory and the first unhealthy dependency.
- For empty results verify batch exit codes and /stats. Check database credentials against the existing volume. Changing .env does not change a stored PostgreSQL password.
- For 401 or 403 check token type, tool grants and allowed browser origin. For a 503 check Qdrant readiness, provider settings and model availability from the container. “Answer generation is not configured” requires provider configuration.
- For insufficient evidence inspect semantic hits and the source text. A matching URL alone cannot establish an answer.
- For the split project only, to disable AI while keeping Web Search available run `docker compose -p searchx-day1 --profile ai stop agent_service qdrant`. Restart with the AI startup command above.

## Reproduce the Phase 7 local model smoke test

Use Docker Desktop with host.docker.internal access to a loopback service. Use only an already approved installed gemma3:4b model. Start a dedicated Windows PowerShell session and run the following in the foreground. Stop it with Ctrl+C after the check.

```powershell
$env:OLLAMA_HOST='127.0.0.1:21562'
ollama serve
```

In the [synthetic demo](DEMO.md) shell after ingestion and before stopping, run this one-off check. It invokes the production Ask function in a separate container with the existing fixture vector index. The browser continues using the scripted provider. The digest assertion deliberately stops on model drift. If Docker cannot reach host loopback, skip live generation and keep the fixture. Never publish Ollama to the LAN.

```bash
docker compose run --rm --no-deps -T -e LLM_PROVIDER=ollama -e LLM_MODEL=gemma3:4b -e LLM_BASE_URL=http://host.docker.internal:21562 -e RAG_TIMEOUT_SECONDS=90 agent_service python - <<'PY'
import asyncio, httpx
from app.rag.pipeline import ask, AskRequest
models=httpx.get("http://host.docker.internal:21562/api/tags",trust_env=False).json()["models"]
assert any(m["name"]=="gemma3:4b" and m["digest"]=="a2af6cc3eb7fa8be8504abaf9b04e88f17a119ec3f04a3addf55f92841195f5a" for m in models)
print(asyncio.run(ask(AskRequest(question="What is Python?"))).model_dump_json())
PY
```

For the regular single-project agent without the fixture overlay, use the same LLM_PROVIDER, LLM_MODEL, LLM_BASE_URL and RAG_TIMEOUT_SECONDS values in .env with the normal agent startup command. Health checks cover Qdrant and do not confirm model availability.

### Docker network capacity

The Phase 7 local runner used a clean clone and appended this mapping to ci/fixtures.yml in that clone only. Check `docker network inspect $(docker network ls -q) --format '{{json .IPAM.Config}}'` and local routes first. These example ranges are now allocated on the test host. Choose unused non-overlapping subnets if automatic allocation fails. Do not prune existing networks or volumes.

```yaml
networks:
  default: {ipam: {config: [{subnet: 10.233.101.0/24}]}}
  agent_http: {ipam: {config: [{subnet: 10.233.102.0/24}]}}
  ai_private: {ipam: {config: [{subnet: 10.233.103.0/24}]}}
```

Do not apply historical migrations or remove legacy Redis entries as part of installation. Those are separate maintenance decisions requiring backup, review and explicit authorization.
