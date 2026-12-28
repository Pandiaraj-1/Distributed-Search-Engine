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

A fresh installation still needs data. The networked batch clears visited_urls and follows links beyond seed domains. Review crawler/crawler.py, restrict egress and get permission for every target before running it. Skip it for populated indexes. For a synthetic local test use the CI script instead.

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
