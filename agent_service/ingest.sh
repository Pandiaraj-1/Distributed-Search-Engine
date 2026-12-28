#!/usr/bin/env bash
# Run from the repository root. Only SELECT results cross into the AI project.
set -euo pipefail
docker compose exec -T postgres sh -c '
  exec psql -X -qAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"
' <<'SQL' | docker compose -p "${AI_PROJECT:-searchx-day1}" --profile ai exec -T agent_service python -m app.ingestion "$@"
BEGIN READ ONLY;
\set FETCH_COUNT 50
  SELECT row_to_json(p) FROM (
    SELECT id, url, title, content, crawled_at FROM public.pages ORDER BY id
  ) p;
COMMIT;
\echo END_OF_SNAPSHOT
SQL
