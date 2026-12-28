#!/usr/bin/env bash
# Validate a fresh project only. Do not load .env or attach existing data volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_DISABLE_ENV_FILE=1
export COMPOSE_FILE=docker-compose.yml:ci/fixtures.yml
export COMPOSE_PROFILES=batch,ai
export COMPOSE_PROJECT_NAME="searchx-check-$(python -c 'import secrets; print(secrets.token_hex(6))')"
export SEARCHX_PREFIX="$COMPOSE_PROJECT_NAME" AI_PROJECT="$COMPOSE_PROJECT_NAME"
export SEARCHX_API_PORT=18000 SEARCHX_WEB_PORT=13000 AGENT_PORT=18001
export SEARCHX_FRONTEND=http://localhost:13000 SEARCHX_LIVE=http://localhost:13000
export SEARCHX_MCP_TOOLS=get_document
export SEARCHX_ORIGINS="$SEARCHX_FRONTEND,http://searchx.test:13000"
unset LLM_PROVIDER LLM_BASE_URL LLM_API_KEY LLM_MODEL QDRANT_URL
for key in POSTGRES_PASSWORD SEARCHX_AI_TOKEN SEARCHX_MCP_TOKEN; do
  printf -v "$key" '%s' "$(python -c 'import secrets; print(secrets.token_urlsafe(36))')"
  export "$key"
done
echo "Isolated verification project $COMPOSE_PROJECT_NAME"
docker compose config -q
docker compose build
cleanup() {
  if [[ $? != 0 ]]; then docker compose logs --tail 8 crawler indexer kafka zookeeper; fi
  docker compose ps -a
  docker compose stop --timeout 15
}
trap cleanup EXIT
docker compose up -d --wait --wait-timeout 180 frontend kafka
python ci/verify_deployment.py health
timeout 180 docker compose up -d indexer
timeout 120 docker wait "$SEARCHX_PREFIX-indexer" | grep -x 0
docker compose logs --tail 3 crawler indexer
for service in crawler indexer search_api agent_service; do
  docker compose run --rm --no-deps -T "$service" python -m pip check
done
probe() {
  python - <<'PY'
import os, httpx
s = httpx.get(os.environ["SEARCHX_LIVE"]+"/api/search", params={"q":"python"},trust_env=False)
assert s.raise_for_status().json()["results"][0]["title"] == "Python programming"
print("Keyword search passed")
PY
}
probe
# Synthetic clients on this disposable project only. Exercise the real proxy
# and the API client retry settings before starting any AI dependencies.
python - <<'PRIVACY'
import os
import secrets
import subprocess
import time
import httpx

base = os.environ["SEARCHX_LIVE"] + "/api/"
marker = "synthetic-private-" + secrets.token_hex(10)
with httpx.Client(base_url=base, trust_env=False) as first:
    sources = [first.get("search", params={"q": "database", "page": page})
               .raise_for_status().json()["source"] for page in (1, 2, 1, 2, 1, 2)]
    assert sources == ["elasticsearch"] * 2 + ["cache"] * 4
    private = first.get("search", params={"q": marker}).raise_for_status()
    assert private.headers["cache-control"] == "no-store"
    invalid = first.get("search", params={"q": marker, "page": "invalid"})
    assert invalid.status_code == 422 and marker not in invalid.text
with httpx.Client(base_url=base, trust_env=False) as second:
    suggestions = second.get("autocomplete", params={"q": "synthetic"}).raise_for_status()
    stats = second.get("stats").raise_for_status()
    assert marker not in suggestions.text + stats.text
    assert stats.json()["popular_searches"] == []

def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], stderr=subprocess.STDOUT,
                                   timeout=15, text=True)

for _ in range(10):
    score = compose("exec", "-T", "redis", "redis-cli", "-n", "1", "ZSCORE",
                    "search-popularity-v1", "database").strip()
    if score == "6":
        break
    time.sleep(0.1)
assert score == "6"
logs = compose("logs", "--no-color", "frontend", "search_api")
if marker in logs or "GET /api/search?" in logs:
    raise AssertionError("Synthetic request leaked to application or proxy logs")
print("Live proxy privacy, two clients, logs and six increments passed")
PRIVACY
if [[ "${RUN_BROWSER:-1}" == 1 ]]; then python ci/verify_deployment.py absent; fi
docker compose up -d --wait --wait-timeout 120 model_fixture agent_service
bash agent_service/ingest.sh
bash agent_service/ingest.sh | grep '"unchanged": 1'
python - <<'PY'
import os, httpx
url = "http://127.0.0.1:18001/ai/semantic-search"
with httpx.Client(timeout=20,trust_env=False) as client:
    assert client.post(url, json={"query":"python"}).status_code == 401
    client.headers["Authorization"] = "Bearer " + os.environ["SEARCHX_AI_TOKEN"]
    result = client.post(url, json={"query":"python"}).raise_for_status().json()
    assert result["results"][0]["title"] == "Python programming"
    print("Authenticated vector retrieval passed")
PY
if [[ "${RUN_BROWSER:-1}" == 1 ]]; then
  python ci/verify_deployment.py enabled
  env -u SEARCHX_ORIGINS SEARCHX_TEST_POSTGRES=1 SEARCHX_TEST_ELASTIC=1 SEARCHX_TEST_REDIS=1 python -m pytest -q tests
fi
docker compose stop qdrant
python - <<'PY'
import httpx,os
r=httpx.get("http://127.0.0.1:18001/ai/health", headers={"Authorization":"Bearer "+os.environ["SEARCHX_AI_TOKEN"]},timeout=6,trust_env=False)
assert r.status_code == 503
print("Qdrant outage detected")
PY
docker compose stop agent_service
probe
if [[ "${RUN_BROWSER:-1}" == 1 ]]; then
  python ci/verify_deployment.py stopped
  python -m pytest -q tests/test_live.py
fi
docker compose up -d --wait --wait-timeout 120 agent_service
bash agent_service/ingest.sh --dry-run | grep '"unchanged": 1'
if [[ "${RUN_BROWSER:-1}" == 1 ]]; then python ci/verify_deployment.py restored; fi
echo "Rollback and restoration passed"
bash ci/verify_freshness.sh
bash ci/verify_expansion.sh
