"""B01 regression tests for the two existing keyword routes."""
from collections.abc import Iterable
from urllib.parse import urlsplit
import os
import secrets
import subprocess
import time

import pytest
from elasticsearch import Elasticsearch
from redis.exceptions import RedisError


def hit(number: int, relevance: float, rank: float, url: str | None = None) -> dict:
    return {"_id": str(number + 1), "_score": relevance, "_source": {
        "url": url or f"https://example.org/{number}", "page_rank": rank,
        "title": str(number), "crawled_at": "2026-01-01"}}


def reference(hits: Iterable[dict]) -> list[tuple[str, int]]:
    """Group independently, choose the best document, then order the winners."""
    groups = {}
    for item in hits:
        src = item["_source"]
        parsed = urlsplit(src["url"])
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username:
            continue
        url = parsed._replace(fragment="").geturl()
        score = round((7 * item["_score"] + 3 * src["page_rank"]) / 10, 4)
        groups.setdefault(url, []).append((-score, int(item["_id"])))
    winners = sorted((min(group), url) for url, group in groups.items())
    return [(url, key[1]) for key, url in winners]


def serve(api, hits):
    def search(index, body=None, **options):
        body = body or options
        assert index == "web-pages"
        start = body.get("from", 0)
        return {"hits": {"total": {"value": len(hits)},
                         "hits": hits[start:start + body["size"]]}}
    api.legacy.es.search.side_effect = search


def test_b01_consecutive_pages(api):
    hits = [hit(i, 1 - i * .01, .5 if i == 2 else .01) for i in range(6)]
    serve(api, hits)
    pages = [api.get(f"/search?q=fixture&page={n}&size=2").json() for n in (1, 2, 3)]
    actual = [[int(row["title"]) for row in page["results"]] for page in pages]
    assert actual == [[2, 0], [1, 3], [4, 5]]
    assert [row["url"] for page in pages for row in page["results"]] == [
        url for url, _ in reference(hits)]


def mixed_hits():
    return [
        hit(6, 3, 1, "https://example.org/shared#low"),
        hit(9, 3, 1, "javascript:alert(1)"),
        hit(8, 3, 1, "https://user:pass@example.org/"),
        hit(11, 2, 1), hit(2, 2, 1), hit(1, 2, 1),
        hit(4, 1, 9, "https://example.org/shared#best"),
        hit(5, 1, 1), hit(0, .5, 1),
    ]


@pytest.mark.parametrize("size", [1, 2, 3, 4, 10, 50])
def test_reference_pages(api, size):
    hits = mixed_hits()
    serve(api, hits)
    expected = reference(hits)
    result = []
    for start in range(0, len(expected) + size, size):
        page = start // size + 1
        data = api.get("/search", params={"q": "rank", "size": size, "page": page}).json()
        assert (data["page"], data["size"], data["total"]) == (page, size, len(expected))
        assert all("page_id" not in row for row in data["results"])
        result.extend(row["url"] for row in data["results"])
    assert result == [url for url, _ in expected]
    assert len(set(result)) == len(result)


def test_fragment_winner_readonly(api):
    hits = mixed_hits()
    for candidate_order in (hits, hits[::-1]):
        serve(api, candidate_order)
        data = api.get("/readonly/search?q=rank&size=10").json()
        assert [(row["url"], row["page_id"]) for row in data["results"]] == reference(hits)
        assert data["results"][0]["page_id"] == 5
        assert data["total"] == 6
    api.headers.pop("authorization")
    assert api.get("/readonly/search?q=rank").status_code == 401
    assert not api.legacy.r.method_calls


def test_empty(api):
    serve(api, [])
    data = api.get("/search?q=absent").json()
    assert data["results"] == [] and data["total"] == 0


@pytest.mark.parametrize("query", [
    "size=0", "page=-1", "page=1001&size=1", "size=51", "page=201&size=50",
    "page=272&size=37", "page=foo",
])
def test_invalid_window(api, query):
    assert api.get("/search?q=rank&" + query).status_code == 422
    api.legacy.es.search.assert_not_called()


def test_window_boundary(api):
    serve(api, [hit(i, 1, 1) for i in range(10001)])
    for page, size, count, total in [(200, 50, 50, 10000), (271, 37, 10, 10000),
                                     (1000, 10, 10, 10000), (1000, 1, 1, 1000)]:
        data = api.get(f"/search?q=rank&page={page}&size={size}").json()
        assert data["total"] == total and len(data["results"]) == count
        assert int(data["results"][-1]["title"]) == total - 1
        body = api.legacy.es.search.call_args.kwargs
        assert body.get("from", 0) == 0 and body["size"] == 10000


def test_old_cache_ignored(api):
    cache = api.legacy.r
    cache.setex("search:rank:1:2", 300, '{"results":[]}')
    serve(api, mixed_hits())
    path = "/search?q=rank&size=2"
    first = api.get(path).json()
    assert first["source"] == "elasticsearch" and len(first["results"]) == 2
    assert api.get(path).json() == {**first, "source": "cache"}
    api.legacy.es.search.assert_called_once()
    assert cache.setex.call_args.args[1] == 300


@pytest.mark.parametrize("operation", ["get", "setex", "zincrby"])
def test_redis_unavailable(api, operation):
    getattr(api.legacy.r, operation).side_effect = RedisError("private")
    serve(api, mixed_hits())
    data = api.get("/search?q=rank&size=2&page=2").json()
    assert [r["url"] for r in data["results"]] == [u for u, _ in reference(mixed_hits())[2:4]]
    assert data["total"] == 6


@pytest.mark.parametrize("failure", [{"timed_out": True}, {"_shards": {"failed": 1}}])
def test_incomplete_search_not_cached(api, failure):
    api.legacy.es.search.side_effect = None
    api.legacy.es.search.return_value = failure
    assert api.get("/search?q=rank").status_code == 503
    api.legacy.r.setex.assert_not_called()


@pytest.mark.skipif(not os.getenv("SEARCHX_FRONTEND"), reason="Requires isolated React build")
def test_browser_beyond_seven(api):
    from playwright.sync_api import expect, sync_playwright

    serve(api, [hit(i, 1, 1) for i in range(82)])
    frontend = os.environ["SEARCHX_FRONTEND"]

    def respond(route):
        url = urlsplit(route.request.url)
        if url.path == "/api/search":
            route.fulfill(json=api.get("/search?" + url.query).json())
        elif url.path.startswith("/api/") or url.netloc != urlsplit(frontend).netloc:
            route.abort()
        else:
            route.continue_()

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        page.route("**/*", respond)
        page.goto(frontend)
        field = page.get_by_role("textbox")
        field.fill("fixture")
        field.press("Enter")
        page.get_by_role("button", name="7", exact=True).click()
        page.get_by_role("button", name="Next").click()
        expect(page.locator('a[target="_blank"]').first).to_have_attribute("href", "https://example.org/70")
        page.get_by_role("button", name="9", exact=True).click()
        expect(page.locator('a[target="_blank"]')).to_have_count(2)
        expect(page.get_by_role("button", name="Next")).to_have_count(0)
        browser.close()


@pytest.fixture
def disposable_es():
    """Never accept an external cluster URL or reuse an existing index."""
    if os.getenv("SEARCHX_TEST_ELASTIC") != "1":
        pytest.skip("Set SEARCHX_TEST_ELASTIC=1 to start disposable Elasticsearch")
    name = "searchx-b01-" + secrets.token_hex(6)

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()

    docker("run", "--rm", "-d", "--name", name, "--tmpfs",
           "/usr/share/elasticsearch/data:mode=1777", "-p", "127.0.0.1::9200",
           "-e", "discovery.type=single-node", "-e", "xpack.security.enabled=false",
           "-e", "ES_JAVA_OPTS=-Xms512m -Xmx512m", "elasticsearch:8.7.0")
    try:
        port = docker("port", name, "9200/tcp").split(":")[-1]
        with Elasticsearch(f"http://127.0.0.1:{port}", max_retries=0, request_timeout=5) as client:
            for _ in range(90):
                if client.ping():
                    break
                time.sleep(1)
            else:
                pytest.fail("Disposable Elasticsearch failed to start")
            yield client
    finally:
        docker("stop", "-t", "10", name)


def test_real_elasticsearch(api, disposable_es):
    es = disposable_es
    es.indices.create(index="web-pages", settings={
        "number_of_shards": 3, "number_of_replicas": 0,
        "analysis": {"analyzer": {"custom_analyzer": {"type": "standard", "stopwords": "_english_"}}},
    }, mappings={"properties": {
        "url": {"type": "keyword"}, "page_rank": {"type": "float"}, "crawled_at": {"type": "date"},
        "title": {"type": "text", "analyzer": "custom_analyzer"},
        "content": {"type": "text", "analyzer": "custom_analyzer"},
    }})
    rows = mixed_hits() + [hit(i, 0, (i % 7) / 4) for i in range(12, 140)]
    operations = []
    for n, row in enumerate(rows):
        operations.extend([{"index": {"_index": "web-pages", "_id": row["_id"]}},
                           {**row["_source"], "content": "fixture " * (1 + n % 4)}])
    assert not es.bulk(operations=operations, refresh=True)["errors"]
    api.legacy.es = es
    lexical = es.search(index="web-pages", size=len(rows), query={
        "multi_match": {"query": "fixture", "fields": ["title^3", "content"], "fuzziness": "AUTO"}})
    assert len(lexical["hits"]["hits"]) == len(rows)
    expected = reference(lexical["hits"]["hits"])
    assert len(expected) == 134
    elapsed = []
    for size in (10, 37):
        actual = []
        for start in range(0, len(expected), size):
            path = f"/search?q=fixture&page={1 + start // size}&size={size}"
            before = time.perf_counter()
            result = api.get(path).json()
            elapsed.append((time.perf_counter() - before) * 1000)
            assert result["source"] == "elasticsearch" and result["total"] == len(expected)
            actual.extend(r["url"] for r in result["results"])
            assert api.get(path).json() == {**result, "source": "cache"}
        assert actual == [url for url, _ in expected]
    data = api.get("/readonly/search?q=fixture&size=10").json()
    assert [(row["url"], row["page_id"]) for row in data["results"]] == expected[:10]
    print(f"Elasticsearch uncached ms ({len(elapsed)} requests): {sorted(round(t, 2) for t in elapsed)}")
