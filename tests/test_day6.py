"""Replay the frozen evaluation set through the authenticated HTTP contract."""
import json
import os
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit

import pytest
from fastapi.testclient import TestClient
from playwright.sync_api import expect, sync_playwright

from agent_service.app import semantic
from agent_service.app.main import app
from agent_service.app.rag import pipeline

ROOT = Path(__file__).resolve().parents[1] / "evaluation"
PAGES = {p["id"]: p for p in json.loads((ROOT / "passages.json").read_text())}
REVIEWED = json.loads((ROOT / "reviewed.json").read_text())
CASES = REVIEWED + json.loads((ROOT / "controls.json").read_text())
ASK = "/api/ai/ask"


@pytest.fixture
def replay(monkeypatch, ai_headers):
    monkeypatch.setenv("LLM_PROVIDER", "ollama")
    monkeypatch.setenv("LLM_MODEL", "fixture")
    monkeypatch.setenv("RAG_MIN_SCORE", "0.5")
    monkeypatch.setenv("RAG_TIMEOUT_SECONDS", "5")
    monkeypatch.delenv("LLM_BASE_URL", raising=False)
    monkeypatch.setattr(semantic, "query_vector", lambda query: [0.0] * 384)

    def configure(case):
        hits = []
        for number in case["hits"]:
            page = PAGES[number]
            hits.append({"score": 0.85, "payload": {
                "page_id": number, "url": page["url"], "title": page["title"],
                "text": page["text"], "crawled_at": None, "chunk_index": 0,
                "chunk_id": f"p{number}", "content_hash": f"fixture-{number}",
            }})
        monkeypatch.setattr(semantic.VectorStore, "request", Mock(return_value={"points": hits}))
        position = case["claim"]
        claims = []
        if position:
            quote = hits[min(position, len(hits)) - 1]["payload"]["text"]
            claims.append({"text": quote, "source": position, "quote": quote})
        model = AsyncMock(return_value=json.dumps({"claims": claims}))
        monkeypatch.setattr(pipeline, "complete", model)
        return model
    return configure


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_evaluation(case, replay, ai_headers):
    if case in REVIEWED:
        assert case["review"] == "user-approved"
    model = replay(case)
    with TestClient(app, headers=ai_headers) as client:
        response = client.post(ASK, json={"question": case["question"], "top_k": 2})
    assert response.status_code == 200
    data = response.json()
    assert set(data) == {"answer", "status", "citations"}
    assert data["status"] == case["status"]
    assert model.await_count == int(bool(case["hits"]))
    if case["expected_source"] is None:
        assert data["citations"] == []
    else:
        page = PAGES[case["expected_source"]]
        assert data["answer"] == page["text"] + " [1]"
        assert data["citations"] == [{
            "source_id": 1, "page_id": page["id"], "title": page["title"], "url": page["url"],
            "quote": page["text"], "chunk_id": f"p{page['id']}", "chunk_index": 0,
        }]


def test_mode_contracts_and_failure_isolation(api, replay, ai_headers):
    model = replay(REVIEWED[0])
    model.side_effect = TimeoutError("internal details")
    body = {"question": REVIEWED[0]["question"]}
    with TestClient(app) as client:
        assert client.post(ASK, json=body).status_code == 401
        response = client.post(ASK, json=body, headers=ai_headers)
        assert response.status_code == 504
        assert response.json()["error"]["code"] == "timeout"
        assert "internal details" not in response.text
    api.headers.pop("authorization")
    assert api.get("/search?q=python").json()["results"]
    assert api.get("/autocomplete?q=py").json()["suggestions"]


@pytest.fixture
def browser_page(api, replay, ai_headers):
    frontend = os.getenv("SEARCHX_FRONTEND")
    if not frontend:
        pytest.skip("Set SEARCHX_FRONTEND for production-build browser tests")
    requests = []
    pending = []
    scenario = {"case": REVIEWED[0], "failure": None}
    cors = {"Access-Control-Allow-Origin": frontend, "Access-Control-Allow-Headers": "authorization,content-type",
            "Access-Control-Allow-Methods": "POST,GET,OPTIONS"}

    with TestClient(app) as agent, sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(5000)

        def handle(route):
            req = route.request
            url = urlsplit(req.url)
            if req.method == "OPTIONS":
                return route.fulfill(status=204, headers=cors)
            if url.hostname == "example.org":
                return route.fulfill(content_type="text/plain", body="Fixture source")
            path = url.path.removeprefix("/api")
            if path in {"/search", "/stats", "/autocomplete"}:
                requests.append(path)
                assert "authorization" not in req.headers
                if scenario["failure"] == "web" and path == "/search":
                    return route.fulfill(status=503, headers=cors)
                response = api.get(path + "?" + url.query)
                return route.fulfill(status=response.status_code, json=response.json(), headers=cors)
            if url.netloc == urlsplit(frontend).netloc and url.path != ASK:
                return route.continue_()
            if url.path != ASK:
                return route.abort()
            requests.append(ASK)
            failure = scenario["failure"]
            if failure == "hold":
                pending.append(route)
                return
            if isinstance(failure, int):
                return route.fulfill(status=failure, json={"detail": "PRIVATE_ERROR"}, headers=cors)
            replay(scenario["case"])
            response = agent.post(ASK, json=req.post_data_json,
                                  headers={"Authorization": req.headers.get("authorization", "")})
            data = response.json()
            data["reasoning"] = "PRIVATE_REASONING"
            if failure == "unsafe":
                data["citations"][0]["url"] = "javascript:alert(1)"
            route.fulfill(status=response.status_code, json=data, headers=cors)

        page.context.route("**/*", handle)
        page.goto(frontend)
        yield page, scenario, requests, pending, ai_headers["Authorization"].split()[1]
        browser.close()


def open_ai(page, token):
    page.get_by_role("button", name="AI Search", exact=True).click()
    page.get_by_label("AI access token").fill(token)
    page.get_by_label("Question").fill(REVIEWED[0]["question"])
    page.get_by_role("button", name="Ask AI").click()


def test_modes_and_citations(browser_page):
    page, scenario, requests, _, token = browser_page
    page.get_by_label("Search the web").fill("python")
    page.get_by_label("Search the web").press("Enter")
    result = page.get_by_role("link", name="Python result 0")
    expect(result).to_be_visible()
    open_ai(page, token)
    expect(page.get_by_text("Answered", exact=True)).to_be_visible()
    expect(page.get_by_text("Semantic search", exact=True)).to_be_visible()
    expect(page.locator("blockquote")).to_have_text(PAGES[1]["text"])
    expect(page.locator("body")).not_to_contain_text("PRIVATE_REASONING")
    expect(page.get_by_role("link", name="Machine learning", exact=False).last).to_have_attribute(
        "href", PAGES[1]["url"])
    with page.expect_popup() as popup:
        page.get_by_role("link", name="Citation 1: Machine learning").click()
    expect(popup.value).to_have_url(PAGES[1]["url"])
    popup.value.close()
    assert requests.count("/search") == 1
    assert page.evaluate("localStorage.length + sessionStorage.length") == 0
    page.get_by_role("button", name="Web Search").click()
    expect(result).to_be_visible()


@pytest.mark.parametrize("failure,notice", [
    (401, "access token"), (429, "Too many"), (503, "unavailable"),
    (504, "too long"), ("unsafe", "could not be verified"),
])
def test_ai_failure_and_retry(browser_page, failure, notice):
    page, scenario, requests, _, token = browser_page
    scenario["failure"] = failure
    open_ai(page, token)
    expect(page.get_by_role("alert")).to_contain_text(notice)
    expect(page.locator("body")).not_to_contain_text("PRIVATE_ERROR")
    expect(page.locator(".ai-answer a")).to_have_count(0)
    scenario["failure"] = None
    page.get_by_role("button", name="Retry").click()
    expect(page.get_by_text("Answered", exact=True)).to_be_visible()
    assert "/autocomplete" not in requests


def test_loading_cancel_abstention_and_web_recovery(browser_page):
    page, scenario, _, pending, token = browser_page
    page.set_viewport_size({"width": 390, "height": 840})
    scenario["failure"] = "hold"
    with page.expect_request("**/api/ai/ask"):
        open_ai(page, token)
    expect(page.get_by_role("status")).to_be_visible()
    page.get_by_role("button", name="Cancel").click()
    pending[0].abort()
    expect(page.get_by_role("status")).to_have_count(0)
    assert len(pending) == 1
    scenario.update(case=CASES[3], failure=None)
    page.get_by_label("Question").fill(CASES[3]["question"])
    page.get_by_role("button", name="Ask AI").click()
    expect(page.get_by_text("Insufficient evidence", exact=True)).to_be_visible()
    expect(page.locator(".ai-answer a")).to_have_count(0)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.get_by_role("button", name="Web Search").click()
    scenario["failure"] = "web"
    page.get_by_label("Search the web").fill("python")
    page.get_by_label("Search the web").press("Enter")
    expect(page.get_by_role("alert")).to_contain_text("Web Search is unavailable")
    scenario["failure"] = None
    page.get_by_role("button", name="Retry").click()
    expect(page.get_by_role("link", name="Python result 0")).to_be_visible()


def test_failure_preserves_keyword_results_and_token_can_be_cleared(browser_page):
    page, scenario, requests, _, token = browser_page
    page.get_by_label("Search the web").fill("python")
    page.get_by_label("Search the web").press("Enter")
    result = page.get_by_role("link", name="Python result 0")
    expect(result).to_be_visible()
    scenario["failure"] = 503
    open_ai(page, token)
    expect(page.get_by_role("alert")).to_be_visible()
    page.get_by_role("button", name="Clear access token").click()
    expect(page.get_by_label("AI access token")).to_have_value("")
    page.get_by_role("button", name="Web Search").click()
    expect(result).to_be_visible()
    assert requests.count("/search") == 1
