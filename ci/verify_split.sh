#!/usr/bin/env bash
# Separate projects, synthetic credentials, new project-scoped volumes only.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_DISABLE_ENV_FILE=1
unset COMPOSE_FILE COMPOSE_PROFILES SEARCHX_AGENT_NETWORK
export SEARCHX_PREFIX="searchx-split-$(python -c 'import secrets; print(secrets.token_hex(6))')"
export SEARCHX_API_PORT=28000 SEARCHX_WEB_PORT=23000 AGENT_PORT=28001
export SEARCHX_ORIGINS=http://localhost:23000
for key in POSTGRES_PASSWORD SEARCHX_AI_TOKEN SEARCHX_MCP_TOKEN; do
  printf -v "$key" '%s' "$(python -c 'import secrets; print(secrets.token_urlsafe(36))')"
  export "$key"
done
web() { docker compose -p "$SEARCHX_PREFIX" -f docker-compose.yml "$@"; }
agent() {
  docker compose -p "$SEARCHX_PREFIX-ai" -f docker-compose.yml \
    -f docker-compose.agent-network.yml --profile ai "$@"
}
if agent config -q 2>/dev/null; then echo "Missing network accepted"; exit 1; fi
export SEARCHX_AGENT_NETWORK="${SEARCHX_PREFIX}_agent_http"
trap 'agent stop --timeout 10 agent_service qdrant; web stop --timeout 10' EXIT
web up -d --build --wait --wait-timeout 180 frontend
agent up -d --build --wait --wait-timeout 120 agent_service
python - <<'PY'
import httpx, os
with httpx.Client(base_url="http://127.0.0.1:23000", timeout=8, trust_env=False) as client:
    assert client.get("/api/health/ready").status_code == 200
    path = "/api/ai/ask"
    assert client.post(path, json={}).status_code == 401
    # Authorized empty question fails schema validation at the second project's agent.
    response = client.post(path, json={}, headers={"Authorization": "Bearer " + os.environ["SEARCHX_AI_TOKEN"]})
    assert response.status_code == 422 and response.json()["error"]["code"] == "invalid_arguments"
    print("Separate AI project and missing-network guard passed")
PY
