"""B08 routing and B09 service health contracts."""
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[1]


def compose_probe():
    manifest = (ROOT / "docker-compose.yml").read_text()
    return re.search(r"127[.]0[.]0[.]1:8000(/[^']*)'", manifest).group(1)


def healthy(api):
    api.db_cursor.fetchone.side_effect = None
    api.db_cursor.fetchone.return_value = (1,)
    api.legacy.es.options.return_value.cluster.health.return_value = {"status": "green"}
    api.legacy.r.ping.return_value = True


def test_startup_storage_unavailable(api):
    healthy(api)
    api.db_cursor.execute.side_effect = RuntimeError("sensitive SQL")
    assert api.get(compose_probe()).status_code == 503


def test_loss_after_startup(api):
    healthy(api)
    assert api.get(compose_probe()).status_code == 200
    api.legacy.es.options.return_value.cluster.health.side_effect = ConnectionError()
    assert api.get(compose_probe()).status_code == 503


@pytest.mark.parametrize("host", ["localhost", "searchx.test"])
@pytest.mark.skipif(not os.getenv("SEARCHX_FRONTEND"), reason="Requires React build")
def test_browser_destination(host):
    from playwright.sync_api import sync_playwright

    origin = f"http://{host}:{urlsplit(os.environ['SEARCHX_FRONTEND']).port}"
    with sync_playwright() as pw:
        browser = pw.chromium.launch(args=["--host-resolver-rules=MAP searchx.test 127.0.0.1",
                                           "--no-proxy-server"])
        page = browser.new_page()
        destinations = []

        def intercept(route):
            url = route.request.url
            if "/api/ai/ask" in url:
                destinations.append(url)
                return route.abort()
            if url.startswith(origin + "/") and "/api/" not in url:
                return route.continue_()
            return route.abort()

        page.route("**/*", intercept)
        page.goto(origin + "/?agent=https://ignored.invalid")
        page.get_by_role("button", name="AI Search", exact=True).click()
        page.get_by_label("AI access token").fill("synthetic-test-only")
        page.get_by_label("Question").fill("Python")
        page.get_by_role("button", name="Ask AI").click()
        page.get_by_role("alert").wait_for(timeout=5000)
        assert destinations == [origin + "/api/ai/ask"]
        browser.close()


@pytest.mark.parametrize("dependency,code,state", [
    ("redis", 200, "degraded"), ("postgresql", 503, "unavailable"),
    ("elasticsearch", 503, "unavailable")])
def test_sanitized_recovery(api, dependency, code, state):
    healthy(api)
    targets = {"redis": api.legacy.r.ping, "postgresql": api.db_cursor.execute,
               "elasticsearch": api.legacy.es.options.return_value.cluster.health}
    targets[dependency].side_effect = RuntimeError("private database address")
    assert api.get("/").json()["status"] == "running"
    assert api.get("/health/live").json() == {"status": "alive"}
    assert not any(target.called for target in targets.values())
    response = api.get("/health/ready")
    assert response.status_code == code
    assert response.json() == {"status": state, **{name: name != dependency for name in targets}}
    assert response.headers["cache-control"] == "no-store"
    targets[dependency].side_effect = None
    assert api.get("/health/ready").json()["status"] == "ready"


def test_bounded_slow_probe(api):
    import threading
    import time

    healthy(api)
    api.legacy.PROBE_TIMEOUT = .1
    release = threading.Event()
    api.db_cursor.execute.side_effect = lambda _: release.wait(timeout=3)
    try:
        start = time.monotonic()
        for _ in range(2):
            assert api.get("/health/ready").status_code == 503
        assert time.monotonic() - start < 1
        api.db_cursor.execute.assert_called_once_with("SELECT 1")
    finally:
        release.set()
    assert api.get("/health/ready").status_code == 200
    assert api.cursor_context.__exit__.called


def test_cluster_state_and_repeated_pool_reuse(api):
    healthy(api)
    es = api.legacy.es.options.return_value.cluster.health
    for health, code in [({"status": "red"}, 503), ({"status": "green", "timed_out": True}, 503),
                         ({"status": "yellow"}, 200)]:
        es.return_value = health
        assert api.get("/health/ready").status_code == code
    for _ in range(12):
        assert api.get("/health/ready").status_code == 200
    assert api.cursor_context.__exit__.call_count == 15
