"""Baseline contracts. The legacy API initializes clients during import."""
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from agent_service.app import main as agent


def test_status_and_stats(api):
    assert api.get("/").json()["status"] == "running"
    stats = api.get("/stats").json()
    assert stats["database"]["total_pages"] == 12
    assert stats["database"]["total_links"] == 20
    assert stats["search_engine"] == {"indexed_documents": 12, "index_name": "web-pages"}
    assert stats["popular_searches"] == [{"query": "python", "count": 2}]


def test_search_cache_and_pagination(api):
    first = api.get("/search?q=python").json()
    assert first["source"] == "elasticsearch"
    assert first["total"] == 12 and len(first["results"]) == 10
    assert first["results"][0] == {
        "title": "Python result 0", "url": "https://example.org/0",
        "score": 1.7, "tfidf_score": 2, "page_rank": 1, "crawled_at": "2026-01-01",
    }
    assert api.get("/search?q=python").json() == {**first, "source": "cache"}
    second = api.get("/search?q=python&page=2").json()
    assert second["page"] == 2 and len(second["results"]) == 2
    assert second["results"][0]["title"] == "Python result 10"


def test_autocomplete(api):
    data = api.get("/autocomplete?q=py").json()
    assert data["query"] == "py"
    assert data["suggestions"][:2] == ["python", "Python result 0"]
    assert len(data["suggestions"]) <= 8


@pytest.mark.parametrize("path", [
    "/search", "/search?q=", "/search?q=x&page=0",
    "/search?q=x&size=51", "/autocomplete?q=",
])
def test_validation(api, path):
    assert api.get(path).status_code == 422


@pytest.mark.parametrize("ready", [True, False])
def test_agent_health(ready, ai_headers):
    with patch.object(agent, "urlopen") as request, TestClient(agent.app, headers=ai_headers) as client:
        if ready:
            request.return_value.__enter__.return_value.status = 200
        else:
            request.side_effect = TimeoutError()
        response = client.get("/ai/health")
        assert response.status_code == (200 if ready else 503)
        assert response.json()["qdrant_ready"] is ready


def test_frontend(api):
    """Use the running React build with the fixture API, without touching live stores."""
    import os
    from urllib.parse import urlsplit

    from playwright.sync_api import expect, sync_playwright

    frontend = os.getenv("SEARCHX_FRONTEND")
    if not frontend:
        pytest.skip("Set SEARCHX_FRONTEND to the running frontend URL")

    def route_request(route):
        url = urlsplit(route.request.url)
        path = url.path.removeprefix("/api")
        if path in {"/stats", "/search", "/autocomplete"}:
            response = api.get(f"{path}?{url.query}")
            route.fulfill(status=response.status_code, json=response.json(),
                          headers={"Access-Control-Allow-Origin": "*"})
        elif url.netloc == urlsplit(frontend).netloc:
            route.continue_()
        else:
            route.abort()

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.route("**/*", route_request)
        page.goto(frontend)
        page.get_by_role("textbox").fill("py")
        page.get_by_text("python", exact=True).first.click()
        expect(page.get_by_role("link", name="Python result 0")).to_have_attribute(
            "href", "https://example.org/0"
        )
        page.get_by_role("button", name="2", exact=True).click()
        expect(page.get_by_role("link", name="Python result 10")).to_be_visible()
        browser.close()


def test_readonly_route_does_not_update_popularity_or_cache(api):
    response = api.get("/readonly/search?q=python&size=1")
    assert response.json()["results"][0]["page_id"] == 1
    api.legacy.r.get.assert_not_called()
    api.legacy.r.setex.assert_not_called()
    api.legacy.r.zincrby.assert_not_called()
    assert "page_id" not in api.get("/search?q=python&size=1").json()["results"][0]


def test_document_requires_matching_index_source(api):
    url = "https://example.org/4"
    api.legacy.es.get.return_value = {"_source": {"url": url}}
    cursor = api.legacy.conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    assert api.get("/readonly/documents/4").status_code == 404
    assert cursor.execute.call_args.args[1] == (4, url)
    cursor.fetchone.return_value = (url, "Title", "Body")
    assert api.get("/readonly/documents/4").json()["content"] == "Body"
    assert api.get("/readonly/documents/0").status_code == 422


def test_public_routes_do_not_require_mcp_and_internal_routes_do(api):
    api.headers.pop("authorization")
    assert api.get("/search?q=public").status_code == 200
    for path in ("/readonly/search?q=test", "/readonly/documents/4", "/readonly/stats"):
        assert api.get(path).status_code == 401
    assert api.get("/search?q=a&q=b").status_code == 422
    assert api.get("/search", params={"q": "x" * 513}).status_code == 422
