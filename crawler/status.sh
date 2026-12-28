#!/usr/bin/env bash
# Run at the repository root. No documents, token values or search strings are printed.
set -euo pipefail
target=${1:-1000}
[[ "$target" =~ ^(1000|5000|10000|25000|50000)$ ]]
docker compose exec -T postgres sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v target="$1"' sh "$target" <<'SQL'
BEGIN READ ONLY;
SELECT :target AS target,count(*) AS stored_rows,
 count(DISTINCT split_part(url,'#',1)) AS unique_urls,
 greatest(0,:target-count(DISTINCT split_part(url,'#',1))) AS remaining
 FROM pages WHERE url IS NOT NULL AND url<>'';
SELECT to_regclass('public.expansion_jobs') IS NOT NULL AS active \gset
\if :active
 SELECT category,state,count(*) AS jobs FROM expansion_jobs GROUP BY category,state ORDER BY category,state;
 SELECT count(*) AS stored_last_minute FROM expansion_jobs WHERE state='stored' AND completed_at>now()-interval '1 minute';
\endif
COMMIT;
SQL
docker compose exec -T search_api python - <<'PY'
import json, urllib.request
print("Elasticsearch documents",json.load(urllib.request.urlopen("http://127.0.0.1:8000/stats",timeout=5))["search_engine"]["indexed_documents"])
PY
docker compose -p "${AI_PROJECT:-searchx-day1}" --profile ai exec -T agent_service python - <<'PY'
import httpx
from app.ingestion.store import VectorStore
with httpx.Client(trust_env=False,timeout=15) as client:
    store = VectorStore(client)
    seen, count, offset = set(), 0, None
    while True:
        result = store.request("POST","/points/scroll",limit=256,offset=offset,with_payload=["page_id"],with_vector=False)
        count += len(result["points"])
        seen.update(p["payload"]["page_id"] for p in result["points"])
        offset = result["next_page_offset"]
        if offset is None:
            break
    print("Qdrant documents",len(seen),"chunks",count)
PY
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' | grep -E '^searchx-|^distributed-search-engine-'
docker compose exec -T postgres df -h /var/lib/postgresql/data
