# Five-minute SearchX AI walkthrough

Use a fresh Bash session in a clean checkout with the [test environment](README.md#tests-and-evaluation) active. Allow extra time before presenting for image builds, Kafka and vector ingestion. Reserve loopback ports 13010, 18010 and 18011. Use an isolated Docker host with three free subnets. Keep the same shell. The credentials below are ephemeral. Never enable shell tracing.

## Prepare before presenting

This uses real Kafka, PostgreSQL, Redis, Elasticsearch, FastEmbed and Qdrant with synthetic HTML and a **scripted model**. The provider supplies one Python sentence. The crawler deliberately tests rollback and redelivery. Run once per fresh project.

```bash
set -eo pipefail
export COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_FILE=docker-compose.yml:ci/fixtures.yml COMPOSE_PROFILES=batch,ai
export COMPOSE_PROJECT_NAME="sx-demo-$(python -c 'import secrets;print(secrets.token_hex(6))')"
export SEARCHX_PREFIX="$COMPOSE_PROJECT_NAME" AI_PROJECT="$COMPOSE_PROJECT_NAME"
export SEARCHX_WEB_PORT=13010 SEARCHX_API_PORT=18010 AGENT_PORT=18011
export SEARCHX_ORIGINS=http://localhost:13010 SEARCHX_MCP_TOOLS=get_document
export SEARCHX_API_URL=http://127.0.0.1:18010 SEARCHX_AGENT_URL=http://127.0.0.1:18011
unset LLM_API_KEY LLM_PROVIDER LLM_MODEL LLM_BASE_URL QDRANT_URL
for key in POSTGRES_PASSWORD SEARCHX_AI_TOKEN SEARCHX_MCP_TOKEN; do
  printf -v "$key" '%s' "$(python -c 'import secrets;print(secrets.token_urlsafe(36))')"
  export "$key"
done
docker compose config -q
docker compose build
docker compose up -d --wait frontend kafka
docker compose up -d indexer
docker wait "$SEARCHX_PREFIX-indexer" | grep -x 0
docker compose up -d --wait model_fixture agent_service
bash agent_service/ingest.sh
```

## 0–2 minutes · Availability and ordering

Open http://localhost:13010 and search for python. Show the dependency flags and pages 1, 2 and 1 again. The single row returns on page one, page two is empty and the last call can hit cache. The multi-page regression below covers larger datasets.

## 2–4 minutes · Evidence and tool access

Run the following block. Compare the semantic passage, quoted answer and authenticated MCP source content. The fixture URL identifies synthetic HTML. Inspect the stored page through the tool instead of visiting the URL. The unrelated Neptune question returned insufficient_evidence with no citations. A failed insert can consume an ID, so always read page_id from the response.

```bash
curl -fsS http://localhost:13010/api/health/ready
for p in 1 2 1; do curl -fsS "http://localhost:13010/api/search?q=python&page=$p&size=1"; done
ai() { printf 'Authorization: Bearer %s\n' "$SEARCHX_AI_TOKEN" | curl -fsS -H @- -H 'Content-Type: application/json' -d "$2" "$1"; }
ai "$SEARCHX_AGENT_URL/ai/semantic-search" '{"query":"python"}'
ai http://localhost:13010/api/ai/ask '{"question":"Python is a programming language."}'
ai http://localhost:13010/api/ai/ask '{"question":"What is the orbital period of Neptune?"}'
page_id=$(ai "$SEARCHX_AGENT_URL/ai/semantic-search" '{"query":"python"}' | python -c 'import json,sys;print(json.load(sys.stdin)["results"][0]["page_id"])')
python -m mcp_server.client get_document "$(printf '{"page_id":%s}' "$page_id")"
```

Only get_document is granted to the local stdio server. The browser Ask path never invokes this tool.

## 4–5 minutes · Show the boundary

```bash
sha256sum -c evaluation/phase63.freeze
python -m pytest -q tests/test_evidence_selection.py
```

Show [the real local model comparison](RAG_DIAGNOSIS.md) separately. Gemma achieved 7/12 strict matches including 2/6 on public material. B7 selected noon despite conflicting timetables. Explain why a correct quote alone is insufficient. See [full isolated regression](README.md#tests-and-evaluation) for pagination, browser tests and recovery.

Stop only this project, including after an interrupted presentation. Exit the temporary shell to discard its environment. Containers, networks and volumes remain.

```bash
docker compose stop --timeout 15
exit
```
