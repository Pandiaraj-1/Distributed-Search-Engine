# SearchX security review and local operations

## Scope and access policy

**Beta boundary.** Use a clean local project with synthetic fixtures. Avoid untrusted Compose overlays, shared networks and arbitrary MCP upstream environment values. A local process holding the MCP token can call the underlying read-only APIs directly. Tool grants apply inside the server. The final B7 contradiction demonstrates that authenticated answers can still mislead. See [release findings](RELEASE_NOTES.md).

Use this deployment with approved public documents on a trusted development machine. Keep bearer tokens out of React, URLs, prompts and commits. A bearer token grants access to anyone holding it.

| Boundary | Required permission |
| --- | --- |
| GET /, /health/live, /health/ready, /search, /autocomplete, /stats on 8000 | Public keyword service, independently usable without an agent |
| GET /readonly/search, /readonly/documents/{page_id}, /readonly/stats | MCP service token |
| GET /ai/health and POST /api/ai/ask on 8001, same-origin POST /api/ai/ask via Nginx | AI user token |
| POST /ai/semantic-search on 8001 | AI user or MCP service token |
| Agent docs and OpenAPI schema | Public metadata on loopback |
| MCP stdio | Trusted process launcher, service credential and explicit server tool grants |

The shared [HTTP boundary](searchx_security/__init__.py) runs before model and database work. It rejects missing, short, duplicate and invalid authorization headers. HTTP errors use a stable code and a new request ID, for example `{"error":{"code":"unauthorized","request_id":"..."}}`. Use the X-Request-ID response header to correlate logs. Health can also report its existing typed dependency status. CORS allows the configured exact origins, defaulting to localhost and 127.0.0.1 on port 3000. CORS is a browser policy, not authentication.

### Proxy trust boundary

Use a trusted HTTPS terminator for remote access. Preserve the original Origin and the fixed /api/ai/ask path. Set SEARCHX_ORIGINS on both services to exact external origins, including scheme and port. Never reflect arbitrary origins. Keep direct service ports loopback-only. Disable query-string and authorization logging at every external hop. Nginx access logging stays off. See [routing](frontend/README.md) for header handling and limits.

The Docker network and aliases are a trust boundary. Only attach trusted containers to the frontend networks. A party with Docker control can redirect traffic. Internal HTTP has no independent TLS identity. The agent destination cannot be supplied through a URL, query parameter, forwarded header or document. Unknown AI paths are rejected. The generic keyword proxy strips Authorization except on protected /api/readonly/ routes. The API and agent retain separate authorization checks. Keep local development loopback ports reserved for the intended services.

## Configure once

The ignored root `.env` is used by Compose. This workspace already has separate random AI and MCP tokens. For **new deployments** copy `.env.example` only if no local file exists. Generate each secret independently. Run in Bash from the repository root with tracing disabled.

```bash
umask 077
test -e .env || cp .env.example .env
chmod 600 .env
python3 - <<'PY'
from pathlib import Path
from secrets import token_urlsafe
p = Path(".env")
lines = p.read_text().splitlines()
for key in ("SEARCHX_AI_TOKEN", "SEARCHX_MCP_TOKEN"):
    if key + "=" in lines:
        lines[lines.index(key + "=")] = key + "=" + token_urlsafe(36)
    elif not any(line.startswith(key + "=") for line in lines):
        lines.append(key + "=" + token_urlsafe(36))
p.write_text("\n".join(lines) + "\n")
PY
```

Set POSTGRES_PASSWORD separately in the protected environment. Use a fresh random value for a new database. An existing initialized volume requires its actual role password. Changing Compose variables alone does not rotate it. Leave LLM_PROVIDER empty to disable generation. See [RAG setup](agent_service/RAG.md) for local and hosted provider settings.

For existing populated services, build with Compose so the two Dockerfiles receive the shared security build context. Do not start the batch indexer during a security update.

```bash
docker compose --profile ai config -q
docker compose up -d --build --no-deps search_api frontend
# When using the separate agent with the web UI, first set SEARCHX_AGENT_NETWORK as in DEPLOYMENT.md at the repository root.
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --build --wait agent_service
```

Use the same AI project name as the populated vector volume. The following helper passes a generated single-line token through stdin so the token does not appear in curl's command line. Use it only with the local agent.

```bash
ai_header() {
  awk -F= '$1=="SEARCHX_AI_TOKEN" {print "Authorization: Bearer " $2}' .env
}
ai_header | curl -fsS -H @- http://127.0.0.1:8001/ai/health
ai_header | curl -sS -H @- http://127.0.0.1:8001/api/ai/ask \
  -H 'Content-Type: application/json' \
  -d '{"question":"How do computers learn from examples?","top_k":2}'
```

For MCP, give each trusted launcher only the required subset of tools. Example with all four granted for the [demo](mcp_server/README.md):

```bash
(
  export SEARCHX_MCP_TOKEN="$(sed -n 's/^SEARCHX_MCP_TOKEN=//p' .env)"
  export SEARCHX_MCP_TOOLS=keyword_search,semantic_search,get_document,get_index_stats
  python -m mcp_server.demo
)
```

The SDK server intersects the configured allowlist with its four known tools. Missing grants deny discovery and calls. Direct calls are checked again, including calls made outside LangGraph. Arguments cannot supply a grant, destination, token or tool selection policy. Only trusted operators may set SEARCHX_API_URL and SEARCHX_AGENT_URL. The stdio child receives the service credential, not the user or model keys. Treat process access as privileged. This is process-level policy and does not provide per-user identity or tenant isolation.

## Limits and data handling

- HTTP request bodies are capped at 16 KiB including streamed chunks. Query strings are capped at 4 KiB. Duplicate JSON fields, unknown AI fields and invalid sizes are rejected. Search text and questions are bounded at 512 characters. The API caps Elasticsearch result windows.
- Per-process rolling 60-second limits cover AI requests (60), health (60), search (600) and denied authentication (120). Overload returns 429. Concurrent application execution is capped at eight AI or 32 search calls, with health probes exempt. The HTTP deadline is 15 seconds, or 125 seconds for ask. RAG_TIMEOUT_SECONDS caps generation and retrieval together at 120 seconds. A cancelled request may leave native or synchronous work finishing.
- The server limits tool calls to 60 per minute per stdio process. The graph uses fixed routes, at most two calls, a five-step recursion limit and an 18-second deadline. The CLI budget is 25 seconds. Only empty or unavailable semantic results can fall back to granted keyword search. Permission denial never triggers fallback.
- Crawled pages, tool responses and model drafts are untrusted. Source links require HTTP(S) without credentials. Model prompts separate untrusted text from policy. There is no model-controlled tool execution. Quotes must occur in the visible passage. Unknown fields and invented references fail closed. Treat answer and passage strings as plain text. Quote validation cannot prove that a claim is true or entirely prevent prompt injection.
- HTTP logs record route templates, status, server-generated IDs and elapsed time. MCP emits JSON diagnostics on stderr without arguments or retrieved data. Uvicorn and Nginx raw access logging is disabled in the supplied images. Do not log resolved Compose configuration, shell environments or request headers. Autocomplete uses fixed public topics and indexed document titles. Stats omits term history. Only approved topics enter internal 24-hour aggregate counters. The five-minute Redis response cache uses process-keyed digests and omits the submitted query field. GET URLs, cache patterns, public documents, proxy diagnostics and backups can still reveal interests. Never enter confidential queries. See the [privacy policy and separately authorized legacy cleanup](BUG_REPORT.md#privacy-and-accounting-policy).

## Open risks and operational follow-up

1. **Live infrastructure ports.** Compose no longer publishes PostgreSQL 5432, Redis 6379, Elasticsearch 9200 or Kafka 9092. Qdrant and ZooKeeper stay internal. Earlier reviews observed legacy PostgreSQL, Redis and Elasticsearch bindings on all host interfaces. Their current state was not rechecked. Limit host firewall access now. Verify backups, mount identities and restoration before scheduling recreation. Redis and Kafka lack explicit named persistent volumes. Check the result with docker compose ps. Do not use volume deletion or a full stack restart. The opt-in indexer upserts documents and retains stale IDs.
2. **Credentials and transport.** The existing database password was previously in source control. Rotate the live role and consumers together during maintenance. Use least-privilege database roles and managed secret storage for deployment. Local files and container environments remain visible to privileged host users. Internal services still need authenticated, encrypted connections before shared deployment. Static tokens need rotation and revocation procedures. Require HTTPS and a trusted gateway before remote access.
3. **Resource isolation.** Quotas are process-local, shared among callers and reset on restart. Add distributed rate limits, ingress header and connection limits and user-specific quotas for shared service. Application request IDs identify individual boundaries, not a distributed trace.
4. **Crawler egress.** Crawl jobs and redirects are checked for HTTP(S), standard ports and globally routable addresses. HTML parsing is capped at 5 MiB with five fetch attempts. DNS can change between validation and connection. Enforce an egress firewall or controlled proxy and approved domain policy. The crawler was tested with fixtures, not restarted against live websites.
5. **Operational state.** The broker startup fix passed isolated verification. Existing brokers were left untouched. No live infrastructure migration, database rotation, penetration test or full dependency vulnerability audit was performed.

## Verification

Install `tests/requirements.txt` in a virtual environment and run `python -m pytest -q tests/test_day5.py`. The complete suite includes additional route, MCP subprocess, browser and live keyword tests. See [PROGRESS.md](PROGRESS.md) for executed checks.
