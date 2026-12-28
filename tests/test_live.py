"""Opt in explicitly. A real search can populate Redis and update popularity."""
import os

import httpx
import pytest
from playwright.sync_api import expect, sync_playwright


@pytest.mark.skipif(not os.getenv("SEARCHX_LIVE"), reason="Set SEARCHX_LIVE to the frontend URL")
def test_live_search():
    frontend = os.environ["SEARCHX_LIVE"]
    with httpx.Client(base_url=f"{frontend}/api/", timeout=10) as client:
        assert client.get("").raise_for_status().json()["status"] == "running"
        stats = client.get("stats").raise_for_status().json()
        assert stats["database"]["total_pages"] > 0
        assert stats["search_engine"]["indexed_documents"] > 0
        assert client.get("autocomplete?q=py").raise_for_status().json()["suggestions"]
        result = client.get("search?q=python").raise_for_status().json()["results"][0]

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.route("https://fonts.**", lambda route: route.abort())
        page.goto(frontend, wait_until="domcontentloaded")
        field = page.get_by_role("textbox")
        field.fill("python")
        field.press("Enter")
        expect(page.locator('a[target="_blank"]').first).to_have_attribute("href", result["url"])
        browser.close()
