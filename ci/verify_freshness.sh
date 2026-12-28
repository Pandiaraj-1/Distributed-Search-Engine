#!/usr/bin/env bash
# Called only by verify.sh with a unique synthetic stack.
set -euo pipefail
[[ "$COMPOSE_PROJECT_NAME" =~ ^searchx-check-[0-9a-f]{12}$ ]]
[[ "$AI_PROJECT" == "$COMPOSE_PROJECT_NAME" && "$SEARCHX_PREFIX" == "$AI_PROJECT" ]]
[[ "$COMPOSE_FILE" == docker-compose.yml:ci/fixtures.yml && "$COMPOSE_DISABLE_ENV_FILE" == 1 ]]
export SEARCHX_API_URL="http://127.0.0.1:$SEARCHX_API_PORT"

refresh() {
  docker compose run --rm --no-deps -T crawler python - "$1" <<'PY'
from unittest.mock import patch
import crawler, sys
url = "https://example.org/python"
old = "<title>Python cobalt</title>" + "Cobalt records describe the former Python archive. " * 170
new = "<title>Python quartz</title>Python quartz stores the current reference manual."
assert crawler.r.sismember("visited_urls", url)
with patch.object(crawler, "is_valid_url", return_value=True), patch.object(
        crawler, "fetch_html", return_value=old if sys.argv[1] == "old" else new) as fetch:
    assert crawler.crawl_page(url) == []
    fetch.assert_not_called()
    crawler.crawl_page(url, refresh=True)
    fetch.assert_called_once_with(url)
crawler.db.close()
PY
}

check_index() {
  docker compose run --rm --no-deps -T indexer python indexer.py >/dev/null
  docker compose exec -T search_api python - "$1" "$PAGE_ID" <<'PY'
from main import es
import sys
word, page_id = sys.argv[1:]
other = "cobalt" if word == "quartz" else "quartz"
es.indices.refresh(index="web-pages")
doc = es.get(index="web-pages", id=page_id)["_source"]
assert doc["title"] == "Python " + word
assert word in doc["content"] and other not in doc["content"]
assert es.count(index="web-pages")["count"] == 1
PY
  python - "$1" <<'PY'
import httpx, os, sys
headers = {"Authorization": "Bearer " + os.environ["SEARCHX_MCP_TOKEN"]}
def search(word):
    return httpx.get(os.environ["SEARCHX_API_URL"] + "/readonly/search", params={"q": word},
                     headers=headers, trust_env=False).raise_for_status().json()["results"]
assert search(sys.argv[1])[0]["page_id"] == int(os.environ["PAGE_ID"])
assert not search("cobalt" if sys.argv[1] == "quartz" else "quartz")
PY
}

export PAGE_ID
PAGE_ID=$(docker compose exec -T postgres sh -c 'psql -XAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT id FROM pages"')
[[ "$PAGE_ID" =~ ^[1-9][0-9]*$ ]]
refresh old
check_index cobalt
old=$(bash agent_service/ingest.sh)
echo "$old"
refresh new
check_index quartz
new=$(bash agent_service/ingest.sh)
echo "$new"
refresh new
repeat=$(bash agent_service/ingest.sh)
echo "$repeat"
python - "$old" "$new" "$repeat" <<'PY'
import asyncio, json, os, sys
from mcp_server.client import connect, invoke
old, new, repeat = map(json.loads, sys.argv[1:])
assert old["chunks"] > 1 and new["chunks"] == new["changed"] == 1
assert new["stale"] == old["chunks"] - 1
assert repeat["unchanged"] == 1 and repeat["changed"] == repeat["stale"] == 0

async def check():
    async with connect() as session:
        data = (await invoke(session, "get_document", {"page_id": int(os.environ["PAGE_ID"])}))["data"]
        assert data["title"] == "Python quartz" and "current reference manual" in data["content"]
        assert "cobalt" not in data["content"].lower()
asyncio.run(check())
print("Stable PostgreSQL/Elasticsearch ID, keyword replacement and MCP stdio freshness passed")
PY

docker compose exec -T agent_service python - "$PAGE_ID" <<'PY'
import asyncio, json, sys
from unittest.mock import patch
import httpx
from app.ingestion.store import VectorStore
from app.rag import pipeline
from app.rag.providers import Settings
import os
quote = "Python quartz stores the current reference manual."
with httpx.Client(trust_env=False) as client:
    store = VectorStore(client)
    assert store.request("POST", "/points/count", exact=True)["count"] == 1
    point = store.request("POST", "/points/scroll", limit=2, with_payload=True)["points"][0]
    payload = point["payload"]
    assert payload["page_id"] == int(sys.argv[1]) and payload["chunk_index"] == 0
    assert quote in payload["text"] and "cobalt" not in payload["text"].lower()

async def generation(prompt, settings):
    passages = json.loads(prompt.messages[-1].content)["passages"]
    assert len(passages) == 1 and quote in passages[0]["text"]
    return json.dumps({"claims": [{"source": 1, "quote": quote, "text": quote}]})

settings = Settings(provider="ollama", model="stub", base_url="http://localhost",
                    key=None, timeout=30, min_score=float(os.environ["RAG_MIN_SCORE"]))
with patch.object(pipeline, "complete", generation):
    answer = asyncio.run(pipeline.run_pipeline(pipeline.AskRequest(question=quote), settings))
assert answer.status == "answered"
citation, = answer.citations
assert citation.page_id == int(sys.argv[1]) and citation.chunk_id == point["id"]
assert citation.quote == quote and citation.title == "Python quartz"
print("Real FastEmbed, Qdrant point count, LangChain evidence and citation passed (stub generation)")
PY

# Exercise title-only updates when the captured text itself did not change.
docker compose run --rm --no-deps -T crawler python - <<'PY'
import crawler
with crawler.db.transaction() as cur:
    cur.execute("SELECT url, content FROM pages")
    url, text = cur.fetchone()
crawler.save_page(url, "Python quartz revised", text)
crawler.db.close()
PY
check_index_title="Python quartz revised"
docker compose run --rm --no-deps -T indexer python indexer.py >/dev/null
metadata=$(bash agent_service/ingest.sh)
echo "$metadata"
python - "$metadata" <<'PY'
import json, sys
report = json.loads(sys.argv[1])
assert report["metadata_only"] == report["changed"] == 1
PY
docker compose exec -T agent_service python - "$check_index_title" <<'PY'
import httpx, sys
from app.ingestion.store import VectorStore
with httpx.Client(trust_env=False) as client:
    point, = VectorStore(client).request("POST", "/points/scroll", limit=2, with_payload=True)["points"]
    assert point["payload"]["title"] == sys.argv[1]
print("Qdrant metadata-only title refresh passed")
PY
