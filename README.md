# SearchX

SearchX combines keyword search with optional semantic retrieval and cited answers. Web Search works with the AI services stopped.

[Release report](docs/IMPLEMENTATION_REPORT.md) · [Interview notes](docs/INTERVIEW_NOTES.md) · [Progress](PROGRESS.md) · [Security](SECURITY.md)

## Architecture

- **Default** — React and TypeScript served by Nginx on localhost port 3000. Nginx proxies keyword requests under /api to FastAPI on port 8000. The API uses PostgreSQL 14, Elasticsearch 8.7.0 and Redis.
- **batch** — ZooKeeper and Kafka carry crawl jobs. The crawler saves pages and links to PostgreSQL. After a successful crawl the indexer computes PageRank and upserts web-pages in Elasticsearch using pages.id as the document ID. Redis caches keyword results for five minutes.
- **ai** — A read-only PostgreSQL export feeds FastEmbed and Qdrant 1.13.6. The browser calls the agent on localhost port 8001. LangChain asks the configured provider for an answer using retrieved passages. The service validates citations and can abstain.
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

Open http://localhost:3000. Readiness verifies dependencies. A fresh installation still needs data. Review seeds and crawl permissions before running the networked batch below. Skip it for populated indexes. For a synthetic local test use the CI script instead.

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
docker compose -p searchx-day1 --profile ai up -d --build --wait agent_service
bash agent_service/ingest.sh --dry-run
bash agent_service/ingest.sh
bash agent_service/ingest.sh --dry-run
```

Keep the same AI project for subsequent runs. Set AI_PROJECT for another project. The exporter reads pages.content, splits text into overlapping chunks and stores embeddings with URL, title and page/chunk identifiers. The second preview should show no changes for an unchanged corpus.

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
