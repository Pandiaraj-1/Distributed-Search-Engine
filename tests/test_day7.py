"""Regression tests for the release measurements and outage reporting."""
import asyncio
from unittest.mock import patch

from fastapi.testclient import TestClient

from agent_service.app.main import app
from evaluation.release import metrics, rank, summary, verify


def test_rank_keeps_original_positions_and_counts_misses():
    source = "https://example.org/label"
    hits = [{"url": "https://example.org/other"}, {"url": source + "#section"}]
    assert rank(hits, source) == 2
    assert rank(hits * 0, source) is None
    assert rank([hits[0]] * 5 + hits, source) is None
    assert metrics([{"rank": 2}, {"rank": None}], "rank") == {"hit_at_5": 1, "mrr_at_5": .25}
    assert summary([5, 4, 1, 2, 3]) == {"n": 5, "median_ms": 3, "p95_ms": 5}


def test_citation_check_requires_identity_and_visible_quote():
    meta = dict(page_id=4, chunk_id="one", chunk_index=0, url="https://example.org/", title="A")
    answer = {"answer": "Claim [1]", "citations": [{**meta, "quote": "original text", "source_id": 1}]}
    hit = {**meta, "text": "The original text is here."}
    assert verify(answer, [hit], meta["url"])[0]["quote_match"]
    assert not verify(answer, [{**hit, "chunk_id": "other"}], meta["url"])[0]["quote_match"]
    assert not verify(answer, [{**hit, "text": "x" * 3001 + hit["text"]}], meta["url"])[0]["quote_match"]
    assert not verify(answer, [hit], "https://example.org/different")[0]["label_match"]
    assert not verify({**answer, "answer": "Claim"}, [hit], meta["url"])[0]["inline"]


def test_agent_health_reports_deadline_as_unavailable(ai_headers):
    with patch("agent_service.app.main.qdrant_ready", side_effect=asyncio.TimeoutError), TestClient(app, headers=ai_headers) as client:
        result = client.get("/ai/health")
        assert result.status_code == 503
        assert result.json() == {"status": "unavailable", "qdrant_ready": False}
