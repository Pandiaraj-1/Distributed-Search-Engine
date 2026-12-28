#!/usr/bin/env bash
# Run from root. Never start a second set of application databases.
set -euo pipefail
export EXPANSION_NETWORK=${EXPANSION_NETWORK:-distributed-search-engine_default}
export SEARCHX_PREFIX=searchx-expansion
batch() {
  docker compose -p searchx-expansion -f docker-compose.yml -f docker-compose.expansion.yml --profile batch "$@"
}
case "${1:-}" in
  build) batch config -q; batch build crawler indexer ;;
  broker) batch up -d --wait --wait-timeout 180 kafka ;;
  crawl) shift; batch run --rm --no-deps -T crawler python expand.py "$@" ;;
  status) shift; batch run --rm --no-deps -T crawler python expand.py --status "$@" ;;
  index) batch run --rm --no-deps -T -e INDEX_BATCH_SIZE="${INDEX_BATCH_SIZE:-100}" indexer python indexer.py ;;
  stop) batch stop kafka zookeeper ;;
  *) echo "Usage: bash crawler/batch.sh build|broker|crawl|status|index|stop" >&2; exit 2 ;;
esac
