# SearchX MCP and LangGraph

The official Python MCP SDK client spawns a separate local server over stdio. It initializes a session, requests tools/list, then sends tools/call. The server writes protocol messages to stdout and has no listening TCP socket. The client and server share typed contracts, but the client never imports the tool handlers.

## Run from the repository root

Use Python 3.11 or later. SearchX must already have populated PostgreSQL and Elasticsearch stores. Semantic search also requires the [Day 2 vector index](../agent_service/README.md). No model provider is needed. Leave the batch profile disabled when using existing data.

```bash
python3 -m venv /tmp/searchx-mcp
source /tmp/searchx-mcp/bin/activate
python -m pip install -r mcp_server/requirements.txt

# Update just the keyword API with the two read-only routes, if needed.
docker compose up -d --build --no-deps search_api
# Use the existing AI project to retain the vector volume.
# When using the separate agent with the web UI, first set SEARCHX_AGENT_NETWORK as in DEPLOYMENT.md at the repository root.
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --wait agent_service

# The trusted launcher grants only these operations. See ../SECURITY.md.
export SEARCHX_MCP_TOKEN="$(sed -n 's/^SEARCHX_MCP_TOKEN=//p' .env)"
export SEARCHX_MCP_TOOLS=keyword_search,semantic_search,get_document,get_index_stats
python -m mcp_server.client
python -m mcp_server.client keyword_search '{"query":"python","limit":1}'
python -m mcp_server.client semantic_search '{"query":"machine learning","limit":3}'
python -m mcp_server.client get_document '{"page_id":13}'
python -m mcp_server.client get_index_stats
python -m mcp_server.demo
```

For another MCP host, configure a trusted local stdio process with command `/tmp/searchx-mcp/bin/python`, arguments `-m mcp_server.server` and the repository root as its working directory. Override SEARCHX_API_URL and SEARCHX_AGENT_URL in the launching shell if needed. Defaults are http://127.0.0.1:8000 and http://127.0.0.1:8001. Tool inputs cannot override destinations. No database or LLM credentials are needed by MCP.

## Tool boundaries

| Tool | Input | Backend and output |
| --- | --- | --- |
| keyword_search | query, optional limit | GET /readonly/search shares normal ranking and returns IDs without writing Redis or recording popularity. |
| semantic_search | query, optional limit | POST /ai/semantic-search returns passage text, chunk identity, source metadata and cosine scores. |
| get_document | page_id | GET /readonly/documents/{page_id} requires Elasticsearch ID and URL correspondence with PostgreSQL. Returns up to 10,000 characters. |
| get_index_stats | empty object | GET /readonly/stats returns counts and index name through an explicit projection. Popular searches, cache details and user queries are excluded. |

The server rejects unknown arguments and tools, blank or over-512-character queries, noninteger limits outside the declared integer contract, limits outside 1–10 (default 5) and IDs outside 1–2147483647. Treat returned text as untrusted. This setup assumes a public corpus. The read-only HTTP routes require the MCP bearer token. The server denies ungranted tools. See [SECURITY.md](../SECURITY.md). Keep it private or add access controls before serving restricted documents. The server cannot crawl, fetch arbitrary URLs, execute SQL or modify documents.

## Routing and failure behavior

The CLI uses a typed LangGraph state. Validate the requested name and arguments, discover the available tools and dispatch one MCP call. Only empty or unavailable semantic results can trigger a single keyword call with the same query and limit. Inspect attempted and fallback_reason to distinguish keyword fallback from vector results. Direct SDK calls via client.invoke return the requested tool result without fallback.

The graph is acyclic with a five-step recursion limit and at most two calls. Timeouts are eight seconds per HTTP operation, nine per server handler, ten per SDK request, eighteen for the graph and twenty-five for the CLI including startup. Invalid input, unknown tools, missing documents, transport failures and timeouts end execution. Failures return short error codes and the CLI exits nonzero. No LLM participates in routing. Neither search service depends on MCP.

## Verify

```bash
python -m pip install -r tests/requirements.txt
python -m pytest -q tests/test_day4.py
```

The tests exercise real SDK subprocesses against local fixture HTTP services, including refusal, missing documents and invalid inputs. Separate tests cover deadlines and closed transports. The live demo uses a single session, disallows fallback and checks the document URL against the semantic hit.
