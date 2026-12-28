#!/usr/bin/env bash
# Only called at the end of verify.sh's fresh synthetic project.
set -euo pipefail
[[ "$COMPOSE_PROJECT_NAME" =~ ^searchx-check-[a-f0-9]{12}$ ]]
[[ "$COMPOSE_FILE" == docker-compose.yml:ci/fixtures.yml && "$COMPOSE_DISABLE_ENV_FILE" == 1 ]]
docker compose run --rm --no-deps -T crawler python - <<'PY'
from types import SimpleNamespace
from threading import Event
from unittest.mock import patch
import os
import crawler, expand
from kafka import KafkaConsumer

weights = expand.configure(crawler.db, expand.SEEDS)
assert crawler.page_count() == 1
def fixture(self, url):
    return "<title>Fixture</title><main><p>" + ("Orbit science. " * 42) + "</p></main>"

for target in (4,7,7):
    args = SimpleNamespace(workers=3, depth=1, delay=1, target=target, domain=10)
    consumer = KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BROKER"], group_id=expand.GROUP,
        enable_auto_commit=False, auto_offset_reset="earliest", api_version=(2,5,0))
    try:
        consumer.assign([expand.PART])
        with patch.object(expand.Policy, "read", fixture):
            expand.schedule(crawler, consumer, weights, args, Event())
        assert crawler.page_count() == target
        assert consumer.committed(expand.PART) == consumer.end_offsets([expand.PART])[expand.PART]
    finally:
        consumer.close(autocommit=False)
PY
docker compose run --rm --no-deps -T -e INDEX_BATCH_SIZE=2 indexer python indexer.py
bash agent_service/ingest.sh
docker compose exec -T agent_service python - <<'PY'
import httpx
from app.ingestion.store import VectorStore
with httpx.Client(trust_env=False) as client:
    points = VectorStore(client).request("POST", "/points/scroll", limit=100, with_payload=True)["points"]
    assert len({p["payload"]["page_id"] for p in points}) == 7
PY
python - <<'PY'
import os, httpx
with httpx.Client(trust_env=False) as client:
    assert client.get(os.environ["SEARCHX_LIVE"] + "/api/stats").json()["search_engine"]["indexed_documents"] == 7
PY
echo "Expansion restart, Kafka offsets, Elasticsearch and vector sync passed"
