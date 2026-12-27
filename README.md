# SearchX

SearchX combines keyword search with optional semantic retrieval and cited answers. Web Search works with the AI services stopped.

[Release report](docs/IMPLEMENTATION_REPORT.md) · [Interview notes](docs/INTERVIEW_NOTES.md) · [Progress](PROGRESS.md) · [Security](SECURITY.md)

## Architecture

- **Default** — React and TypeScript served by Nginx on localhost port 3000. Nginx proxies keyword requests under /api to FastAPI on port 8000. The API uses PostgreSQL 14, Elasticsearch 8.7.0 and Redis.
- **batch** — ZooKeeper and Kafka carry crawl jobs. The crawler saves pages and links to PostgreSQL. After a successful crawl the indexer computes PageRank and upserts web-pages in Elasticsearch using pages.id as the document ID. Redis caches keyword results for five minutes.
- **ai** — A read-only PostgreSQL export feeds FastEmbed and Qdrant 1.13.6. The browser posts to /api/ai/ask on its own origin. Nginx resolves the optional agent on a trusted Docker network. LangChain asks the configured provider for an answer using retrieved passages. The service validates citations and can abstain.
- **Local tooling** — A LangGraph client calls an MCP subprocess over stdio. It uses existing HTTP APIs and runs separately from the browser answer path.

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

A fresh installation still needs data. Review seeds and crawl permissions before running the networked batch below. Skip it for populated indexes. For a synthetic local test use the CI script instead.

```bash
docker compose --profile batch up -d --build indexer
docker compose --profile batch wait indexer
docker compose --profile batch ps -a
curl -fsS 'http://localhost:8000/search?q=python&page=1&size=5'
curl -fsS 'http://localhost:8000/autocomplete?q=py'
curl -fsS http://localhost:8000/stats
```

Check that crawler and indexer both exited successfully. Upserts retain stale IDs after source deletions. No automated schema migration runs.

## Enable AI

See [.env.example](.env.example) and the [agent guide](agent_service/README.md). Retrieval needs no generation provider. For local answers set LLM_PROVIDER=ollama, LLM_MODEL to an installed model and LLM_BASE_URL to a container-reachable endpoint such as http://host.docker.internal:11434 in .env. Keep provider credentials server-side. Adjust RAG_TIMEOUT_SECONDS and RAG_MIN_SCORE for your model and corpus. Recreate only the agent after configuration changes.

```bash
# Default for an existing separate AI project. Start the web project first.
export SEARCHX_AGENT_NETWORK="$(docker compose config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["networks"]["agent_http"]["name"])')"
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --build --wait agent_service
bash agent_service/ingest.sh --dry-run
bash agent_service/ingest.sh
bash agent_service/ingest.sh --dry-run
```

The [split-project overlay](docker-compose.agent-network.yml) joins the agent to the web project's agent_http network. Use that overlay for all subsequent agent up commands. Only connect trusted services. Do not run two agents on this network. The network must exist first. Keep Qdrant on its private project network. For a new single-project installation use `docker compose --profile ai up -d --build --wait agent_service` instead and set AI_PROJECT to the web Compose project name before ingestion. Never switch project names on a populated installation just to change routing.

AGENT_PORT controls direct CLI and MCP access. The production UI uses the same browser origin regardless of AGENT_PORT. See [routing and local development](frontend/README.md). Keep the same AI project for subsequent runs. Set AI_PROJECT for another project. The exporter reads pages.content, splits text into overlapping chunks and stores embeddings with URL, title and page/chunk identifiers. The second preview should show no changes for an unchanged corpus.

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

## Tests and evaluation

```bash
python3.11 -m venv /tmp/searchx-tests
source /tmp/searchx-tests/bin/activate
python -m pip install -r tests/requirements.txt
python -m pip check
python -m pytest -q tests
python -m playwright install --with-deps chromium --only-shell
bash ci/verify.sh
# With an existing populated local installation and configured provider
python -m evaluation.release
```

Browser tests skip without their target URLs. The [CI workflow](.github/workflows/ci.yml) runs the isolated Compose check with Chromium. Reserve ports 13000, 18000 and 18001. Use RUN_BROWSER=0 for the shell check on hosts without Chromium support. It stops its own project and retains volumes. Live [evaluation](evaluation/README.md) sends sample questions and passages to the configured model and records measurements separately from deterministic CI.

## Troubleshooting

- For startup failures inspect `docker compose ps -a` and service logs. Use the same project and profile flags as startup. Check port conflicts, Docker memory and the first unhealthy dependency.
- For empty results verify batch exit codes and /stats. Check database credentials against the existing volume. Changing .env does not change a stored PostgreSQL password.
- For 401 or 403 check token type, tool grants and allowed browser origin. For a 503 check Qdrant readiness, provider settings and model availability from the container. “Answer generation is not configured” requires provider configuration.
- For insufficient evidence inspect semantic hits and the source text. A matching URL alone cannot establish an answer.
- To disable AI while keeping Web Search available run `docker compose -p searchx-day1 --profile ai stop agent_service qdrant`. Restart with the AI startup command above.
