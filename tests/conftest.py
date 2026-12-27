"""Ephemeral test credentials keep real deployment secrets out of the suite."""
import secrets
import importlib.util
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import pytest


@pytest.fixture
def ai_headers(monkeypatch):
    token = secrets.token_urlsafe(36)
    monkeypatch.setenv("SEARCHX_AI_TOKEN", token)
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def mcp_headers(monkeypatch):
    token = secrets.token_urlsafe(36)
    monkeypatch.setenv("SEARCHX_MCP_TOKEN", token)
    monkeypatch.setenv("POSTGRES_PASSWORD", secrets.token_urlsafe(36))
    monkeypatch.setenv("SEARCHX_MCP_TOOLS", "keyword_search,semantic_search,get_document,get_index_stats")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def api(mcp_headers):
    path = Path(__file__).resolve().parents[1] / "search_api/main.py"
    spec = importlib.util.spec_from_file_location("legacy_api", path)
    module = importlib.util.module_from_spec(spec)
    with (
        patch("psycopg2.connect") as connect,
        patch("redis.Redis") as redis,
        patch("elasticsearch.Elasticsearch") as elastic,
    ):
        spec.loader.exec_module(module)
        cache = {}
        module.r.get.side_effect = cache.get
        module.r.setex.side_effect = lambda key, ttl, data: cache.update({key: data})
        module.r.zrevrangebyscore.return_value = [b"python"]
        module.r.zscore.return_value = 2
        module.r.dbsize.return_value = 1
        connect.return_value.closed = 0
        cursor = connect.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(12,), (20,), ("first", "last")]
        module.es.indices.stats.return_value = {"_all": {"total": {"docs": {"count": 12}}}}

        def search(index, body=None, **options):
            body = body or options
            assert index == "web-pages"
            hits = [
                {"_id": str(i + 1), "_score": 2, "_source": {
                    "url": f"https://example.org/{i}#section",
                    "title": f"Python result {i}", "page_rank": 1,
                    "crawled_at": "2026-01-01",
                }} for i in range(12)
            ]
            offset = body.get("from", 0)
            return {"hits": {"total": {"value": 12}, "hits": hits[offset:offset + body["size"]]}}

        module.es.search.side_effect = search
        with TestClient(module.app, headers=mcp_headers) as client:
            client.legacy = module
            client.db_cursor = cursor
            yield client
