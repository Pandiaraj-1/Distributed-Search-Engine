"""B07/B10 tests. Only generated markers and freshly provisioned Redis data."""
import os
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from redis import Redis
from redis.exceptions import RedisError

MARKER = "synthetic-private-4721"
COUNTERS = "search-popularity-v1"


@pytest.fixture
def isolated(api):
    if os.getenv("SEARCHX_TEST_REDIS") != "1":
        pytest.skip("Set SEARCHX_TEST_REDIS=1 for disposable Redis")
    name = "searchx-privacy-" + secrets.token_hex(6)

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()

    docker("run", "--rm", "-d", "--name", name, "--tmpfs", "/data",
           "-p", "127.0.0.1::6379", "redis:alpine")
    try:
        port = int(docker("port", name, "6379/tcp").split(":")[-1])
        with Redis(host="127.0.0.1", port=port, db=1, socket_timeout=2) as client:
            assert client.ping()
            api.legacy.r = client
            yield client
    finally:
        docker("stop", "-t", "3", name)


def test_six_successful_requests(api, isolated):
    responses = [api.get(f"/search?q=python&page={page}").json()
                 for page in (1, 2, 1, 2, 1, 2)]
    assert [r["source"] for r in responses] == ["elasticsearch"] * 2 + ["cache"] * 4
    total = sum(isolated.zscore(key, "python") or 0 for key in ("popular_searches", COUNTERS))
    assert total == 6


def test_two_clients_cannot_share_history(api, isolated):
    assert api.get("/search", params={"q": MARKER}).status_code == 200
    other = TestClient(api.app)
    try:
        suggestions = other.get("/autocomplete?q=synthetic").json()["suggestions"]
        assert MARKER not in suggestions
    finally:
        other.close()


def test_stats_do_not_expose_terms(api, isolated):
    api.get("/search", params={"q": MARKER}).raise_for_status()
    stats = api.get("/stats").json()
    assert MARKER not in str(stats)
    assert stats["popular_searches"] == []


def test_high_frequency_legacy_data_is_never_public(api, isolated):
    isolated.zadd("popular_searches", {MARKER: 1000000})
    assert MARKER not in api.get("/autocomplete?q=syn").text
    assert MARKER not in api.get("/stats").text


def test_concurrent_public_counts_and_normalization(api, isolated):
    variants = ["Machine Learning", " MACHINE  LEARNING ", "machine\tlearning"] * 12
    with ThreadPoolExecutor(max_workers=6) as workers:
        responses = list(workers.map(lambda q: api.get("/search", params={"q": q}), variants))
    assert all(r.status_code == 200 for r in responses)
    assert isolated.zrange(COUNTERS, 0, -1, withscores=True) == [(b"machine learning", 36)]
    assert 0 < isolated.ttl(COUNTERS) <= 86400
    assert isolated.exists("popular_searches") == 0


def test_unapproved_repetitions_and_legacy_cache(api, isolated):
    isolated.setex("search-v2:python:1:10", 300, '{"query":"' + MARKER + '"}')
    for q in [MARKER] * 8 + ["python " + MARKER, "pythön", "database-1", "python!"]:
        assert api.get("/search", params={"q": q}).status_code == 200
    assert not isolated.exists(COUNTERS)
    assert MARKER not in api.get("/search?q=python").text
    assert isolated.zrange(COUNTERS, 0, -1) == [b"python"]
    assert MARKER not in api.get("/autocomplete?q=syn").text
    assert MARKER not in api.get("/stats").text


def test_retention_and_cache_minimization(api, isolated, monkeypatch):
    assert api.legacy.CACHE_TTL == 300 and api.legacy.COUNTER_TTL == 86400
    monkeypatch.setattr(api.legacy, "COUNTER_TTL", 2)
    monkeypatch.setattr(api.legacy, "CACHE_TTL", 1)
    api.get("/search?q=python").raise_for_status()
    deadline = isolated.pexpiretime(COUNTERS)
    assert deadline > 0
    api.get("/search", params={"q": MARKER}).raise_for_status()
    echoed = api.get("/search", params={"q": MARKER.upper()}).json()
    assert echoed["source"] == "cache" and echoed["query"] == MARKER.upper()
    keys = list(isolated.scan_iter(match="search-v3:*"))
    assert len(keys) == 2
    for key in keys:
        payload = isolated.get(key)
        assert MARKER.encode() not in key + payload
        assert b'"query"' not in payload
        assert 0 < isolated.pttl(key) <= 1000
    time.sleep(1.1)
    assert not isolated.exists(*keys)
    assert api.get("/search?q=python").json()["source"] == "elasticsearch"
    assert isolated.pexpiretime(COUNTERS) == deadline
    assert isolated.zscore(COUNTERS, "python") == 2
    time.sleep(1.1)
    assert not isolated.exists(COUNTERS)


def test_exclusions_and_readonly(api):
    cache = api.legacy.r
    assert api.get("/readonly/search?q=python").status_code == 200
    api.headers.pop("authorization")
    assert api.get("/readonly/search?q=python").status_code == 401
    assert api.get("/search?q=python&page=0").status_code == 422
    assert api.get("/search?q=python&page=201&size=50").status_code == 422
    assert api.get("/search?q=python", headers={"Origin": "https://elsewhere.invalid"}).status_code == 403
    assert not cache.method_calls
    api.legacy.es.search.side_effect = RedisError(MARKER)
    failed = api.get("/search?q=python")
    assert failed.status_code == 500 and MARKER not in failed.text
    cache.eval.assert_not_called()
    cache.setex.assert_not_called()


def test_autocomplete_has_only_public_sources(api):
    api.legacy.r.zrevrangebyscore.side_effect = AssertionError("must not read history")
    response = api.get("/autocomplete?q=py")
    assert response.json()["suggestions"][:2] == ["python", "Python result 0"]
    assert response.headers["cache-control"] == "no-store"
    api.legacy.es.search.side_effect = RuntimeError(MARKER)
    assert api.get("/autocomplete?q=ma").json()["suggestions"] == ["machine learning"]
    assert api.get("/autocomplete?q=synthetic").json()["suggestions"] == []
    assert not api.legacy.r.method_calls


def test_ambiguous_write_not_replayed(api):
    cache = api.legacy.r
    cache.eval.side_effect = RedisError(MARKER)
    assert api.get("/search?q=python").status_code == 200
    cache.eval.assert_called_once()
    cache.eval.side_effect = None
    assert api.get("/search?q=python").json()["source"] == "cache"
    assert cache.eval.call_count == 2
    cache.setex.side_effect = RedisError(MARKER)
    assert api.get("/search?q=algorithm").status_code == 200
    assert cache.eval.call_count == 3


def test_logs_errors_and_headers(api):
    from unittest.mock import patch
    from searchx_security import LOG

    api.legacy.r.get.side_effect = RedisError(MARKER)
    with patch.object(LOG, "info") as logs, patch.object(api.legacy.log, "warning") as warnings:
        good = api.get("/search", params={"q": MARKER})
        assert good.status_code == 200 and good.headers["cache-control"] == "no-store"
        api.legacy.es.search.side_effect = RuntimeError(MARKER)
        failure = api.get("/search", params={"q": MARKER})
        invalid = api.get("/search", params={"q": MARKER, "page": MARKER})
        assert failure.status_code == 500 and invalid.status_code == 422
        assert logs.call_count == 3
        assert MARKER not in str(logs.call_args_list) + str(warnings.call_args_list)
        assert MARKER not in failure.text + invalid.text + str(good.headers)


def test_redis_connection_failure_and_recovery(api, isolated):
    import socket
    from redis.retry import Retry
    from redis.backoff import NoBackoff

    # A bound non-listening socket gives a real connection refusal without touching Redis.
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        with Redis(host="127.0.0.1", port=unavailable.getsockname()[1],
                   retry=Retry(NoBackoff(), 0), db=1) as offline:
            api.legacy.r = offline
            assert api.get("/search?q=python").json()["source"] == "elasticsearch"
    api.legacy.r = isolated
    assert api.get("/search?q=python").json()["source"] == "elasticsearch"
    assert api.get("/search?q=python").json()["source"] == "cache"
    assert isolated.zscore(COUNTERS, "python") == 2
