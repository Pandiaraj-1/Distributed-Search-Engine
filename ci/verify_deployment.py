"""Integration assertions for ci/verify.sh's disposable project only."""
import os
import re
import subprocess
import sys
import time

import httpx

PROJECT = os.environ["COMPOSE_PROJECT_NAME"]
WEB = os.environ["SEARCHX_FRONTEND"]
API = "http://127.0.0.1:" + os.environ["SEARCHX_API_PORT"]


def docker(*args: str) -> str:
    return subprocess.check_output(["docker", *args], text=True, timeout=35).strip()


def health() -> None:
    with httpx.Client(base_url=API, timeout=4, trust_env=False) as client:
        def inspect(service: str) -> str:
            return docker("inspect", "-f", "{{.State.Health.Status}}", PROJECT + "-" + service)

        def wait_for(state: str) -> None:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                if all(inspect(name) == state for name in ("api", "frontend")):
                    return
                time.sleep(2)
            raise AssertionError("Health transition failed: " + state)

        def check(status: int, expected: str, missing: str = "") -> None:
            start = time.perf_counter()
            response = client.get("/health/ready")
            elapsed = time.perf_counter() - start
            print("Readiness", missing or "all", response.status_code, round(elapsed, 3), "seconds")
            assert elapsed < 2.8 and response.status_code == status
            assert response.json() == {"status": expected, **{
                dep: dep != missing for dep in ("postgresql", "elasticsearch", "redis")}}
            assert client.get("/health/live").json() == {"status": "alive"}
            assert client.get("/").json()["status"] == "running"

        check(200, "ready")
        for name in ("postgres", "elasticsearch", "redis"):
            target = PROJECT + "-" + name
            assert docker("inspect", "-f", '{{index .Config.Labels "com.docker.compose.project"}}',
                          target) == PROJECT
            docker("stop", "-t", "15", target)
            try:
                if name == "redis":
                    check(200, "degraded", name)
                    wait_for("healthy")
                else:
                    dep = "postgresql" if name == "postgres" else name
                    check(503, "unavailable", dep)
                    wait_for("unhealthy")
            finally:
                docker("start", target)
            wait_for("healthy")
            for _ in range(15):
                if client.get("/health/ready").json()["status"] == "ready":
                    break
                time.sleep(1)
            check(200, "ready")
        pending = docker("compose", "exec", "-T", "postgres", "psql", "-U", "admin",
                         "-d", "searchdb", "-Atc",
                         "SELECT count(*) FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'")
        assert pending == "0"
        print("Empty storage, Docker health transitions, probe recovery and pool checks passed")


def browser(stage: str) -> None:
    from playwright.sync_api import expect, sync_playwright

    enabled = stage in ("enabled", "restored")
    origin = WEB.replace("localhost", "searchx.test")
    with sync_playwright() as pw:
        chromium = pw.chromium.launch(args=["--host-resolver-rules=MAP searchx.test 127.0.0.1",
                                           "--no-proxy-server"])
        page = chromium.new_page()
        page.set_default_timeout(20000)
        page.goto(origin + "/?agent=https://ignored.invalid", wait_until="domcontentloaded")
        page.get_by_role("button", name="AI Search", exact=True).click()
        page.get_by_label("AI access token").fill(os.environ["SEARCHX_AI_TOKEN"])
        page.get_by_label("Question").fill("Python is a programming language.")
        with page.expect_response(origin + "/api/ai/ask") as pending:
            page.get_by_role("button", name="Ask AI").click()
        response = pending.value
        assert response.status == (200 if enabled else 503), (stage, response.status)
        if enabled:
            expect(page.get_by_text("Answered", exact=True)).to_be_visible()
            expect(page.locator("blockquote")).to_have_text("Python is a programming language.")
        else:
            expect(page.get_by_role("alert")).to_contain_text("unavailable")
        page.get_by_role("button", name="Web Search", exact=True).click()
        field = page.get_by_label("Search the web")
        field.fill("python")
        field.press("Enter")
        expect(page.locator('a[target="_blank"]').first).to_have_attribute("href", "https://example.org/python")
        chromium.close()
    if enabled:
        with httpx.Client(base_url=WEB, trust_env=False) as client:
            path = "/api/ai/ask"
            assert client.post(path, json={}).status_code == 401
            assert client.post(path, json={}, headers={
                "Authorization": "Bearer " + os.environ["SEARCHX_MCP_TOKEN"]}).status_code == 403
            assert client.post(path + "?target=https://ignored.invalid", json={}).status_code == 400
            assert client.post("/api/ai/other", json={}).status_code == 404
            assert client.post(path, json={}, headers={"Origin": "https://ignored.invalid"}).status_code == 403
        logs = docker("compose", "logs", "--no-color", "frontend", "agent_service", "model_fixture")
        if any(os.environ[key] in logs for key in ("SEARCHX_AI_TOKEN", "SEARCHX_MCP_TOKEN")):
            raise AssertionError("Credential in synthetic deployment logs")
    print("Real browser routing and keyword search passed", stage)


if __name__ == "__main__":
    if not re.fullmatch(r"searchx-check-[a-f0-9]{12}", PROJECT) or os.getenv("SEARCHX_PREFIX") != PROJECT:
        raise SystemExit("Only run inside ci/verify.sh")
    if sys.argv[1] == "health":
        health()
    else:
        browser(sys.argv[1])
