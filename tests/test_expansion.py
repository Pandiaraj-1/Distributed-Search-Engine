from concurrent.futures import Future, ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from crawler import articles, expand
from test_stabilization_db import postgres, services


@pytest.mark.parametrize("path", ["Special:Login", "Talk:Science", "Test?oldid=1", "Test.pdf",
                                  "../Login", "%2Fsecret", "List_of_animals", "1999"])
def test_filter(path):
    assert articles.normalize(articles.ROOT + path) is None


def test_extract():
    assert not articles.normalize("https://en.wikipedia.org.evil/wiki/Science")
    url = articles.ROOT + "Earth"
    assert articles.normalize(url + "#Life") == url
    html = "<title>Earth</title><main><p>" + "life " * 110
    html += '<a href="/wiki/Mars#A">Mars</a><a href="./Mars">Mars</a><a href="https://en.wikipedia.org/wiki/Sun">Sun</a><a href="https://example.org/wiki/Test">Test</a></p></main>'
    assert articles.extract(url, html)[2] == [articles.ROOT + "Mars", articles.ROOT + "Sun"]
    assert not articles.extract(url, html.replace("life ", ""))


def test_policy(monkeypatch):
    fetch = MagicMock(return_value="User-agent: *\nDisallow: /wiki/Earth")
    monkeypatch.setattr(articles, "fetch_html", fetch)
    monkeypatch.setattr(articles.time, "sleep", lambda _: None)
    policy = articles.Policy(1)
    assert not policy.read(articles.ROOT+"Earth")
    fetch.assert_called_once()
    fetch.side_effect = PermissionError()
    for _ in range(2):
        with pytest.raises(PermissionError):
            policy.read(articles.ROOT+"Mars")
    assert fetch.call_count == 2


def test_failed_offset():
    consumer = MagicMock()
    first, second = Future(), Future()
    first.set_result("stored")
    second.set_exception(RuntimeError())
    with pytest.raises(RuntimeError):
        expand.deliver(consumer, [(SimpleNamespace(offset=7), first), (SimpleNamespace(offset=8), second)])
    consumer.commit.assert_called_once()
    assert consumer.commit.call_args.kwargs["offsets"][expand.PART].offset == 8


@pytest.mark.parametrize("target,domain", [(3, 50), (50, 2)])
def test_concurrent_resume(postgres, services, target, domain):
    source = services[1]
    source.create_tables()
    source.save_page(articles.ROOT+"Old", "Original", "untouched")
    weights = expand.configure(source.db, expand.SEEDS)
    jobs = expand.select_jobs(source.db, weights, 0, 9)
    def task(job):
        with source.db.transaction() as cur:
            return expand.persist(cur, job, ("title", "text", [articles.ROOT+"Moon"]), target, domain)
    with ThreadPoolExecutor(3) as pool:
        results = list(pool.map(task, jobs))
    assert results.count("stored") == min(target, domain)-1
    assert source.page_count() == min(target, domain)
    expand.configure(source.db, expand.SEEDS)
    assert task(jobs[results.index("stored")]) == "replay"
    with postgres.cursor() as cur:
        cur.execute("SELECT content FROM pages WHERE title='Original'")
        assert cur.fetchone() == ("untouched",)
        cur.execute("SELECT id FROM expansion_jobs WHERE depth=1")
        child, = cur.fetchone()
    assert child not in expand.select_jobs(source.db, weights, 0, 200)
    assert child in expand.select_jobs(source.db, weights, 1, 200)
    assert expand.progress(source.db, target)["unique"] == min(target, domain)


def test_large_graph_batches(postgres, services):
    import runpy
    from unittest.mock import patch
    from test_stabilization_db import ROOT
    services[1].create_tables()
    with postgres.cursor() as cur:
        cur.execute("""INSERT INTO pages(url,title,content)
            SELECT 'https://example.org/'||n,'fixture','sample' FROM generate_series(1,5000) n""")
        cur.execute("""INSERT INTO links(source_url,target_url)
            SELECT url,'https://example.org/1' FROM pages WHERE id>1""")
    with patch.dict("sys.modules", {k: MagicMock() for k in ("nltk", "nltk.corpus", "nltk.stem")}):
        module = runpy.run_path(str(ROOT / "indexer/indexer.py"))
    try:
        ranks = module["compute_pagerank"]()
        assert len(ranks) == 5000
        assert ranks["https://example.org/1"] > ranks["https://example.org/2"]
        sizes = [len(rows) for rows in module["batches"](module["cursor"], 99)]
        assert sum(sizes) == 5000 and max(sizes) == 99
    finally:
        module["conn"].close()
