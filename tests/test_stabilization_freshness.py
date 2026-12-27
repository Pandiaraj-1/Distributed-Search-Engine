"""B05/B06. Only the Phase 1 temporary Docker PostgreSQL is writable."""
import runpy
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

import pytest

from test_stabilization_db import ROOT, postgres, services

A, B, C = ("https://example.org/" + suffix for suffix in "abc")


@pytest.fixture
def source(postgres, services, monkeypatch):
    _, crawler, _ = services
    crawler.create_tables()
    monkeypatch.setattr(crawler, "time", MagicMock())
    return crawler


def row(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT id,title,content,crawled_at,page_rank FROM pages WHERE url=%s", (A,))
        return cur.fetchone()


def edges(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT source_url,target_url FROM links ORDER BY 1,2")
        return cur.fetchall()


def test_refresh_identity_and_timestamp(postgres, source):
    source.save_page(A, "first", "a" * 11000)
    original = row(postgres)
    assert len(original[2]) == 10000
    source.save_page(A, "first", "a" * 10000 + "tail")
    assert row(postgres) == original
    source.save_page(A, "first", "current")
    changed = row(postgres)
    assert changed[2][:12] == "current"
    assert changed[3] > original[3]
    source.save_page(A, "new title", "current")
    final = row(postgres)
    assert final[1] == "new title" and final[3] > changed[3]
    assert original[0] == changed[0] == final[0]
    assert original[4] == final[4]


def test_repeated_edges(postgres, source):
    for _ in range(2):
        source.save_page(A, "title", "body", [B, B, C])
    source.save_page(B, "reverse", "body", [A])
    assert len(edges(postgres)) == 3
    assert edges(postgres) == [(A, B), (A, C), (B, A)]


def test_pagerank(postgres, source):
    source.save_page(A, "A", "body", [B, B, C])
    for url in (B, C):
        source.save_page(url, "sink", "body")
    # Exercise the real graph algorithm without loading the NLTK corpus or external ES.
    with patch.dict("sys.modules", {name: MagicMock() for name in ("nltk", "nltk.corpus", "nltk.stem")}):
        indexer = SimpleNamespace(**runpy.run_path(str(ROOT / "indexer/indexer.py")))
    try:
        ranks = indexer.compute_pagerank(iterations=1)
        assert (ranks[B], ranks[C]) == pytest.approx((0.575, 0.575))
    finally:
        indexer.conn.close()


def test_explicit_refresh_only(postgres, source):
    source.save_page(A, "old", "old")
    source.r.sismember.return_value = True
    assert source.crawl_page(A) == []
    assert row(postgres)[1] == "old"
    source.crawl_page(A, refresh=True)
    assert row(postgres)[1] == "T"
    assert source.crawl_page(A) == []
    source.r.delete.assert_not_called()


def test_redis_replay(postgres, source):
    source.r.sadd.side_effect = [ConnectionError(), 1]
    with pytest.raises(source.CrawlFailure):
        source.crawl_page(A)
    original = row(postgres)
    source.crawl_page(A)
    assert row(postgres) == original
    assert len(edges(postgres)) == 1


def test_concurrent_replay_and_rollback(postgres, source):
    source.save_page(A, "old", "old", [B])
    before = row(postgres)
    with patch.object(source, "save_links", side_effect=RuntimeError("fault")):
        with pytest.raises(source.CrawlFailure):
            source.crawl_page(A, refresh=True)
    assert row(postgres) == before
    source.r.sadd.assert_not_called()
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(lambda _: source.save_page(A, "latest", "new", [C, C]), range(12)))
    assert edges(postgres) == [(A, B), (A, C)]
    assert row(postgres)[0] == before[0]
    assert row(postgres)[1:3] == ("latest", "new")


def test_single_refresh_cli(postgres, source, monkeypatch):
    source.r.sismember.return_value = True
    monkeypatch.setattr("sys.argv", ["crawler.py", "refresh", A])
    with patch.object(source, "push_urls_to_kafka") as send:
        source.main()
        send.assert_not_called()
    assert edges(postgres) == [(A, B)]
    source.r.delete.assert_not_called()
    source.r.sadd.assert_called_once_with("visited_urls", A)
    with patch.object(source, "is_valid_url", return_value=False):
        with pytest.raises(source.CrawlFailure):
            source.main()


def test_links_migration(postgres, source):
    sql = (ROOT / "migrations/003_directed_links.sql").read_text()
    with postgres.cursor() as cur:
        def schema():
            cur.execute("SELECT attname,atttypid,attnotnull FROM pg_attribute "
                        "WHERE attrelid='public.links'::regclass AND attnum>0 ORDER BY attnum")
            columns = cur.fetchall()
            cur.execute("SELECT conname,pg_get_constraintdef(oid) FROM pg_constraint "
                        "WHERE conrelid='public.links'::regclass")
            return columns, cur.fetchall()

        fresh = schema()
        cur.execute("CREATE SCHEMA pristine")
        cur.execute("ALTER TABLE public.links SET SCHEMA pristine")
        cur.execute("CREATE TABLE public.links(source_url TEXT,target_url TEXT)")
        legacy = schema()
        pairs = [(A, B), (A, B), (A, B), (B, A), (A, C), (A, C),
                 (A, C + "#top"), (None, B), (A, None)]
        cur.executemany("INSERT INTO links VALUES (%s,%s)", pairs)
        cur.execute("CREATE TABLE pristine.snapshot AS TABLE public.links")
        with pytest.raises(source.CrawlFailure):
            source.create_tables()
        original = edges(postgres)
        assert len(original) == 9 and sum(None in edge for edge in original) == 2
        assert not any(column[2] for column in legacy[0])
        expected = [(A, B), (A, C), (A, C + "#top"), (B, A)]
        cur.execute("BEGIN")
        cur.execute(sql)
        assert edges(postgres) == expected and schema() == fresh
        cur.execute("ROLLBACK")
        assert schema() == legacy and edges(postgres) == original
        for _ in range(2):
            cur.execute("BEGIN")
            cur.execute(sql)
            cur.execute("COMMIT")
            assert schema() == fresh and edges(postgres) == expected
        # Test post-commit recovery into another isolated table, never overwrite data.
        cur.execute("CREATE TABLE pristine.restored(source_url TEXT,target_url TEXT)")
        cur.execute("INSERT INTO pristine.restored TABLE pristine.snapshot")
        cur.execute("SELECT * FROM pristine.restored ORDER BY 1,2")
        assert cur.fetchall() == original
        source.create_tables()
        source.save_page(A, "after", "after", [B, C])
        assert edges(postgres) == expected
