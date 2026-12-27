"""Phase 1 contract tests. Real mode creates only its own ephemeral database."""
import importlib.util
import os
import secrets
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import psycopg2
import pytest
from fastapi.testclient import TestClient

from searchx_db import Database, PoolUnavailable

ROOT = Path(__file__).resolve().parents[1]


def load_service(name):
    path = ROOT / name / ("main.py" if name == "search_api" else "crawler.py")
    spec = importlib.util.spec_from_file_location("phase_one_" + name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def services(monkeypatch, mcp_headers):
    monkeypatch.syspath_prepend(str(ROOT / "crawler"))
    with patch("redis.Redis"), patch("kafka.KafkaProducer"), patch("elasticsearch.Elasticsearch"):
        api = load_service("search_api")
        crawler = load_service("crawler")
        monkeypatch.setattr(crawler, "is_valid_url", lambda url: True)
        monkeypatch.setattr(crawler, "fetch_html", lambda url: '<title>T</title><a href="/b">B</a>')
        crawler.r.sismember.return_value = False
        api.es.indices.stats.return_value = {"_all": {"total": {"docs": {"count": 1}}}}
        api.r.dbsize.return_value = 0
        api.r.zrevrangebyscore.return_value = []
        with TestClient(api.app, headers=mcp_headers) as client:
            yield api, crawler, client
        if hasattr(crawler, "db"):
            crawler.db.close()


@pytest.fixture
def mocked(monkeypatch, request):
    with patch("psycopg2.connect") as connect:
        conn = connect.return_value
        conn.closed = 0
        cur = conn.cursor.return_value
        cur.__enter__.return_value = cur
        api, crawler, client = request.getfixturevalue("services")
        conn.reset_mock()
        yield conn, cur, api, crawler, client


def test_stats_transaction_ends_before_elasticsearch(mocked):
    conn, cur, api, _, client = mocked
    cur.fetchone.side_effect = [(2,), (3,), (None, None)]
    def check_release(**kwargs):
        conn.commit.assert_called_once()
        return {"_all": {"total": {"docs": {"count": 1}}}}

    api.es.indices.stats.side_effect = check_release
    assert client.get("/stats").status_code == 200


def test_rollback_and_recovery(mocked):
    conn, cur, _, _, client = mocked
    cur.execute.side_effect = [psycopg2.DatabaseError("private"), None, None, None]
    cur.fetchone.side_effect = [(2,), (3,), (None, None)]
    response = client.get("/stats")
    assert response.status_code == 503 and "private" not in response.text
    conn.rollback.assert_called_once()
    assert client.get("/stats").status_code == 200


def test_link_failure_is_atomic(mocked):
    conn, cur, _, crawler, _ = mocked
    cur.execute.side_effect = [None, psycopg2.DatabaseError("broken link")]
    with pytest.raises(RuntimeError):
        crawler.crawl_page("https://example.org/a")
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()
    crawler.r.sadd.assert_not_called()


def test_redis_failure_after_commit(mocked):
    conn, _, _, crawler, _ = mocked
    def fail(*args):
        conn.commit.assert_called_once()
        raise ConnectionError("redis offline")
    crawler.r.sadd.side_effect = fail
    with pytest.raises(RuntimeError):
        crawler.crawl_page("https://example.org/a")
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()


@pytest.mark.parametrize("fail", [True, False])
def test_worker_offsets(mocked, fail):
    _, _, _, crawler, _ = mocked
    consumer = MagicMock()
    consumer.__iter__.return_value = [
        SimpleNamespace(topic="urls-to-crawl", partition=2, offset=7,
                        value={"url": "https://example.org", "depth": 0})]
    with patch.object(crawler, "KafkaConsumer", return_value=consumer) as factory, \
            patch.object(crawler, "crawl_page", return_value=[]) as crawl:
        if fail:
            crawl.side_effect = RuntimeError("persistence")
            with pytest.raises(RuntimeError):
                crawler.kafka_worker(0)
            consumer.commit.assert_not_called()
        else:
            crawler.kafka_worker(0)
            offsets = consumer.commit.call_args.kwargs["offsets"]
            assert [(key.partition, value.offset) for key, value in offsets.items()] == [(2, 8)]
        assert factory.call_args.kwargs["enable_auto_commit"] is False
        consumer.close.assert_called_once()


@pytest.fixture
def postgres(monkeypatch, mcp_headers):
    if os.getenv("SEARCHX_TEST_POSTGRES") != "1":
        pytest.skip("Set SEARCHX_TEST_POSTGRES=1 for an isolated Docker PostgreSQL test")
    name = "searchx-phase1-" + secrets.token_hex(6)
    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, timeout=45).strip()
    docker("run", "--rm", "-d", "--name", name, "--tmpfs", "/var/lib/postgresql/data",
           "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD", "postgres:14")
    try:
        port = docker("port", name, "5432/tcp").split(":")[-1]
        for k, v in dict(POSTGRES_HOST="127.0.0.1", POSTGRES_USER="postgres",
                         POSTGRES_DB="postgres", PGPORT=port).items():
            monkeypatch.setenv(k, v)
        for _ in range(60):
            try:
                conn = psycopg2.connect(host="127.0.0.1", user="postgres", dbname="postgres",
                                        password=os.environ["POSTGRES_PASSWORD"], connect_timeout=2)
                break
            except psycopg2.OperationalError:
                time.sleep(.3)
        else:
            pytest.fail("Temporary PostgreSQL unavailable")
        conn.autocommit = True
        try:
            yield conn
        finally:
            conn.close()
    finally:
        docker("stop", "-t", "3", name)


def test_real_postgres(postgres, services):
    api, crawler, client = services
    crawler.create_tables()
    with postgres.cursor() as admin:
        insert_links = crawler.save_links

        def fault(cur, source, targets):
            insert_links(cur, source, targets)
            if source == urls[1]:
                cur.execute("SELECT 1/0")

        urls = [f"https://example.org/{i}" for i in range(3)]
        barrier = threading.Barrier(3)
        def crawl(url):
            barrier.wait(timeout=5)
            return crawler.crawl_page(url)
        with patch.object(crawler, "save_links", fault), ThreadPoolExecutor(3) as executor:
            jobs = [executor.submit(crawl, u) for u in urls]
            assert jobs[0].result() and jobs[2].result()
            admin.execute("SELECT url FROM pages ORDER BY url")
            assert admin.fetchall() == [(urls[0],), (urls[2],)]
            assert isinstance(jobs[1].exception(), RuntimeError)
        admin.execute("SELECT id FROM pages WHERE url=%s", (urls[0],))
        page_id = admin.fetchone()[0]
        api.es.get.return_value = {"_source": {"url": urls[0]}}
        paths = ["/stats", "/readonly/stats", f"/readonly/documents/{page_id}"] * 5
        with ThreadPoolExecutor(4) as executor:
            for path, response in zip(paths, executor.map(client.get, paths)):
                assert response.status_code == 200
                if "documents" in path:
                    assert response.json()["url"] == urls[0]
                else:
                    assert response.json()["database"]["total_pages"] == 2
                    assert response.json()["database"]["total_links"] == 2
        # A retried job can commit after the synthetic link fault is removed.
        assert crawler.crawl_page(urls[1]) == ["https://example.org/b"]
        assert crawler.page_count() == 3
        admin.execute("SELECT count(*) FROM links")
        assert admin.fetchone() == (3,)
        api.db.close()
        api.db = Database(1, timeout=0.05)
        with api.db.transaction() as cur:
            cur.execute("SELECT pg_backend_pid()")
            pid = cur.fetchone()[0]
            started = time.monotonic()
            response = client.get("/stats")
            assert response.status_code == 503 and "pool" not in response.text.lower()
            assert time.monotonic() - started < 2
        with pytest.raises(psycopg2.errors.DivisionByZero):
            with api.db.transaction() as cur:
                cur.execute("SELECT 1/0")
        assert client.get("/stats").status_code == 200
        with api.db.transaction() as cur:
            cur.execute("SELECT pg_backend_pid()")
            assert cur.fetchone() == (pid,)
            existing = cur.connection
        existing.close()
        assert client.get(f"/readonly/documents/{page_id}").status_code == 200
        with api.db.transaction() as cur:
            cur.execute("SELECT pg_backend_pid()")
            assert cur.fetchone() != (pid,)
        admin.execute("SELECT count(*) FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'")
        assert admin.fetchone() == (0,)


def test_broken_rollback_and_checkout_failure_release_slot(mcp_headers):
    db = Database(1, timeout=0.02)
    broken, valid = MagicMock(closed=0), MagicMock(closed=0)
    broken.rollback.side_effect = psycopg2.InterfaceError()
    with patch("psycopg2.connect", side_effect=[psycopg2.OperationalError(), broken, valid]):
        with pytest.raises(psycopg2.OperationalError):
            with db.transaction():
                pytest.fail("checkout should fail")
        with pytest.raises(ValueError):
            with db.transaction():
                raise ValueError()
        broken.close.assert_called_once()
        with db.transaction():
            db.close()
            valid.close.assert_not_called()
        valid.commit.assert_called_once()
        valid.close.assert_called_once()
        with pytest.raises(PoolUnavailable):
            with db.transaction():
                pytest.fail("pool reopened")


def test_commit_disconnect_not_replayed(mcp_headers):
    db = Database(1)
    broken, valid = MagicMock(closed=0), MagicMock(closed=0)
    broken.commit.side_effect = psycopg2.OperationalError()
    with patch("psycopg2.connect", side_effect=[broken, valid]):
        with pytest.raises(psycopg2.OperationalError):
            with db.transaction() as cur:
                cur.execute("SELECT 1")
        broken.close.assert_called_once()
        valid.cursor.assert_not_called()
        with db.transaction():
            pass
        db.close()
        valid.close.assert_called_once()


def test_concurrent_stats_own_distinct_cursors(mocked):
    _, _, api, _, client = mocked
    barrier = threading.Barrier(2)
    def open_connection(**kwargs):
        conn = MagicMock(closed=0)
        cur = conn.cursor.return_value.__enter__.return_value
        cur.execute.side_effect = lambda sql: barrier.wait(timeout=3)
        cur.fetchone.side_effect = [(4,), (9,), ("first", "last")]
        return conn

    with patch("psycopg2.connect", side_effect=open_connection) as connect:
        with ThreadPoolExecutor(2) as executor:
            responses = list(executor.map(client.get, ["/stats", "/readonly/stats"]))
        assert connect.call_count == 2
        for response in responses:
            assert response.status_code == 200
            assert response.json()["database"]["total_pages"] == 4
            assert response.json()["database"]["total_links"] == 9
