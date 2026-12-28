"""Single coordinator with durable PostgreSQL frontier and Kafka delivery."""
import argparse
import json
import os
import signal
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import psycopg2
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition
from psycopg2.extras import execute_values

if __package__:
    from .articles import ROOT, Policy, extract, normalize
else:
    from articles import ROOT, Policy, extract, normalize

TOPIC = "searchx-expansion-v1"
PART = TopicPartition(TOPIC, 0)
GROUP = "expansion-v1"
LOCK = 7531001
COUNT = """SELECT count(DISTINCT split_part(url,'#',1)),
           count(DISTINCT split_part(url,'#',1)) FILTER (WHERE lower(split_part(url,'/',3))='en.wikipedia.org')
           FROM pages WHERE url IS NOT NULL AND url <> ''"""
SEEDS = Path(__file__).with_name("seeds.json")


def configure(db, seeds: Path) -> dict[str, int]:
    topics = json.loads(seeds.read_text())
    rows = []
    for category, (weight, *names) in topics.items():
        if type(weight) is not int or weight < 1 or not names:
            raise ValueError("Invalid seed group")
        for name in names:
            if normalize(ROOT + name) != ROOT + name:
                raise ValueError("Unsupported article")
            rows.append((ROOT + name, category))
    with db.transaction() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS expansion_jobs (
            id bigserial PRIMARY KEY, url text UNIQUE NOT NULL, category text NOT NULL,
            depth int NOT NULL DEFAULT 0, state text NOT NULL DEFAULT 'pending',
            completed_at timestamptz)""")
        cur.execute("""CREATE INDEX IF NOT EXISTS expansion_pending
                       ON expansion_jobs(category,depth,id) WHERE state='pending'""")
        execute_values(cur, """INSERT INTO expansion_jobs(url,category) VALUES %s
                       ON CONFLICT(url) DO NOTHING""", rows)
    return {k: v[0] for k, v in topics.items()}


def select_jobs(db, weights: dict, depth: int, size: int) -> list[int]:
    with db.transaction() as cur:
        cur.execute("SELECT category,count(*) FROM expansion_jobs WHERE state='stored' GROUP BY category")
        totals = dict(cur.fetchall())
        candidates = []
        for category, weight in weights.items():
            cur.execute("""SELECT id FROM expansion_jobs WHERE category=%s AND depth<=%s
                           AND state='pending' ORDER BY depth,id LIMIT %s""", (category, depth, size))
            candidates.extend(((totals.get(category, 0) + n) / weight, row[0])
                              for n, row in enumerate(cur, 1))
    return [job for _, job in sorted(candidates)[:size]]


def persist(cur, job: int, result, target: int, domain: int) -> str:
    # Serialize the count, insert and frontier transition. No HTTP inside this transaction.
    cur.execute("LOCK TABLE pages IN SHARE ROW EXCLUSIVE MODE")
    cur.execute("SELECT url,category,depth FROM expansion_jobs WHERE id=%s AND state='pending' FOR UPDATE", (job,))
    row = cur.fetchone()
    if not row:
        return "replay"
    url, category, depth = row
    cur.execute(COUNT)
    total, host = cur.fetchone()
    if total >= target or host >= domain:
        return "limit"
    state = "failed"
    if result:
        title, text, links = result
        cur.execute("""INSERT INTO pages(url,title,content)
            SELECT %s,%s,%s WHERE NOT EXISTS (
            SELECT 1 FROM pages WHERE split_part(url,'#',1)=%s)
            ON CONFLICT(url) DO NOTHING RETURNING id""", (url, title, text, url))
        state = "stored" if cur.fetchone() else "duplicate"
        if links:
            if state == "stored":
                execute_values(cur, """INSERT INTO links(source_url,target_url) VALUES %s
                    ON CONFLICT DO NOTHING""", [(url, link) for link in links])
            execute_values(cur, """INSERT INTO expansion_jobs(url,category,depth) VALUES %s
                ON CONFLICT(url) DO NOTHING""", [(link, category, depth+1) for link in links])
    cur.execute("UPDATE expansion_jobs SET state=%s,completed_at=now() WHERE id=%s", (state, job))
    return state


def process(source, policy, job: int, target: int, domain: int) -> str:
    with source.db.transaction() as cur:
        cur.execute("SELECT url FROM expansion_jobs WHERE id=%s AND state='pending'", (job,))
        row = cur.fetchone()
    if not row:
        return "replay"
    url = row[0]
    if normalize(url) != url:
        raise ValueError("Unexpected frontier URL")
    # Redis is a hint only. Replay stored links to continue discovery after interruption.
    if source.r.sismember("visited_urls", url):
        with source.db.transaction() as cur:
            cur.execute("SELECT 1 FROM pages WHERE url=%s", (url,))
            if cur.fetchone():
                cur.execute("SELECT target_url FROM links WHERE source_url=%s ORDER BY target_url", (url,))
                links = list(dict.fromkeys(u for (ref,) in cur if (u := normalize(ref))))[:32]
                if links:
                    return persist(cur, job, ("", "", links), target, domain)
    html = policy.read(url)
    result = extract(url, html) if html else None
    with source.db.transaction() as cur:
        outcome = persist(cur, job, result, target, domain)
    if outcome in ("stored", "duplicate"):
        source.r.sadd("visited_urls", url)
    return outcome


def deliver(consumer, messages) -> None:
    # Resolve in offset order. A failed future stops commits at its own offset.
    for message, future in messages:
        future.result()
        consumer.commit(offsets={PART: OffsetAndMetadata(message.offset+1, "", -1)})


def progress(db, target: int) -> dict:
    with db.transaction() as cur:
        cur.execute(COUNT)
        count, host = cur.fetchone()
        report = dict(target=target, unique=count, remaining=max(0, target-count), domain=host)
        cur.execute("SELECT to_regclass('public.expansion_jobs')")
        if cur.fetchone()[0]:
            cur.execute("SELECT state,count(*) FROM expansion_jobs GROUP BY state")
            report.update(cur.fetchall())
            cur.execute("""SELECT count(*) FROM expansion_jobs WHERE state='stored'
                           AND completed_at > now()-interval '1 minute'""")
            report["last_minute"] = cur.fetchone()[0]
    return report


def schedule(source, consumer, weights, args, stop: Event) -> None:
    policy = Policy(args.delay)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        while not stop.is_set():
            report = progress(source.db, args.target)
            print(json.dumps(report), flush=True)
            if not report["remaining"]:
                return
            if report["domain"] >= args.domain:
                raise RuntimeError("Domain limit reached before target")
            jobs = select_jobs(source.db, weights, args.depth, min(args.workers, report["remaining"]))
            if not jobs:
                raise RuntimeError("Frontier exhausted. Review policy, seeds and depth.")
            last = None
            for job in jobs:
                last = source.producer.send(TOPIC, job, partition=0).get(timeout=15).offset
            # Drain earlier uncommitted batches before this one. Never trust a URL from Kafka.
            pending = set(jobs)
            while not stop.is_set():
                records = consumer.poll(timeout_ms=15000, max_records=args.workers).get(PART, [])
                if not records:
                    raise RuntimeError("Delivery stalled. Retry the same command.")
                tasks = []
                for record in records:
                    try:
                        key = json.loads(record.value)
                    except (ValueError, UnicodeError):
                        key = None
                    if type(key) is int and key in pending:
                        pending.remove(key)
                        future = pool.submit(process, source, policy, key, args.target, args.domain)
                    else:
                        # Expired, malformed or duplicate delivery. Durable pending rows are reissued.
                        future = pool.submit(str, "ignored")
                    tasks.append((record, future))
                deliver(consumer, tasks)
                if records[-1].offset >= last:
                    break


def main() -> None:
    import crawler as source

    cli = argparse.ArgumentParser()
    cli.add_argument("--target", type=int, choices=[1000,5000,10000,25000,50000], default=1000)
    cli.add_argument("--domain", type=int, default=50000)
    cli.add_argument("--workers", type=int, choices=range(1, 13), default=3)
    cli.add_argument("--depth", type=int, choices=range(11), default=3)
    cli.add_argument("--delay", type=float, default=1)
    cli.add_argument("--seeds", type=Path, default=SEEDS)
    cli.add_argument("--status", action="store_true")
    args = cli.parse_args()
    if not 1 <= args.domain <= 50000 or not 1 <= args.delay <= 60:
        cli.error("Invalid domain limit or request interval")
    if args.status:
        report = progress(source.db, args.target)
        consumer = KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BROKER"], group_id=GROUP,
                                 enable_auto_commit=False, api_version=(2,5,0))
        try:
            if TOPIC in consumer.topics():
                report["kafka_lag"] = consumer.end_offsets([PART])[PART] - (consumer.committed(PART) or 0)
        finally:
            consumer.close(autocommit=False)
        print(json.dumps(report))
        return
    source.db.close()
    source.db = source.Database(size=args.workers, timeout=5)
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    guard = psycopg2.connect(host=os.environ["POSTGRES_HOST"], user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"], dbname=os.environ["POSTGRES_DB"], connect_timeout=3)
    guard.autocommit = True
    try:
        with guard.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK,))
            if not cur.fetchone()[0]:
                raise RuntimeError("Expansion or indexer active")
        source.create_tables()
        weights = configure(source.db, args.seeds)
        consumer = KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BROKER"], group_id=GROUP,
                                 enable_auto_commit=False, auto_offset_reset="earliest",
                                 api_version=(2,5,0))
        try:
            consumer.assign([PART])
            schedule(source, consumer, weights, args, stop)
        finally:
            consumer.close(autocommit=False)
    finally:
        guard.close()
        source.db.close()


if __name__ == "__main__":
    main()
