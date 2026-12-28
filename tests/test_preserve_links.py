from concurrent.futures import ThreadPoolExecutor
import json

import psycopg2
import pytest

from crawler import expand
from test_stabilization_db import ROOT, postgres, services


def test_target_weights():
    seeds = json.loads(expand.SEEDS.read_text())
    assert [x[0] for x in seeds.values()] == [200, 150, 150, 100, 100, 100, 100, 100]
    assert len({url for x in seeds.values() for url in x[1:]}) == 66


def test_preserve_legacy(postgres, services):
    source = services[1]
    sql = (ROOT / "migrations/004_preserve_links.sql").read_text()
    with postgres.cursor() as cur:
        cur.execute("CREATE TABLE links(source_url text,target_url text)")
        cur.execute("INSERT INTO links VALUES ('a','b'),('a','b'),('a','b')")
        for _ in range(2):
            with source.db.transaction() as writer:
                writer.execute(sql)
        source.create_tables()
        with pytest.raises(RuntimeError):
            with source.db.transaction() as writer:
                source.save_links(writer, 'b', ['a'])
                raise RuntimeError()
        cur.execute("SELECT count(*) FROM searchx_edge_keys")
        assert cur.fetchone() == (1,)
        def write(i):
            with source.db.transaction() as writer:
                if i % 2:
                    writer.execute("INSERT INTO links VALUES ('b','a'),('a','b')")
                else:
                    source.save_links(writer, 'b', ['a'])
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(write, range(12)))
        cur.execute("SELECT source_url,target_url,count(*) FROM links GROUP BY 1,2 ORDER BY 1")
        assert cur.fetchall() == [('a','b',3),('b','a',1)]
        with pytest.raises(psycopg2.Error):
            cur.execute("UPDATE links SET target_url='b' WHERE source_url='b'")
        expand.configure(source.db, expand.SEEDS)
        job = expand.select_jobs(source.db, {"general": 1}, 0, 1)[0]
        for outcome in ("stored","replay"):
            with source.db.transaction() as writer:
                assert expand.persist(writer,job,("test","body",["a","a"]),1000,1000) == outcome
        cur.execute("SELECT count(*) FROM links")
        assert cur.fetchone() == (5,)
