#!/usr/bin/env bash
# Run from a checkout with test requirements installed. Never load .env.
set -euo pipefail
cd "$(dirname "$0")/.."
tag="searchx-eval-$(python -c 'import secrets;print(secrets.token_hex(6))')"
docker build -q --build-context security=searchx_security -t "$tag" agent_service >&2
cid=$(docker run -d --network none --tmpfs /qdrant/storage --tmpfs /qdrant/snapshots qdrant/qdrant:v1.13.6)
trap 'docker stop -t 5 "$cid" >&2' EXIT
if [[ "${1:-}" == "--fresh" ]]; then
  docker run --rm --network "container:$cid" -v "$PWD/evaluation:/fixture:ro" -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 "$tag" python /fixture/retrieve62.py
  exit
fi
if [[ "${1:-}" == "--long" ]]; then
  docker run --rm --network "container:$cid" -v "$PWD/evaluation:/fixture:ro" -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 "$tag" python /fixture/long6b.py
  exit
fi
docker run --rm --network "container:$cid" -v "$PWD/evaluation:/fixture:ro" \
  -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 "$tag" python /fixture/trace6.py |
  python -m evaluation.phase6
