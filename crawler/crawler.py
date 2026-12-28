import redis             
from psycopg2.extensions import cursor as Cursor
from searchx_db import Database
import time             
import logging          
import re               
from bs4 import BeautifulSoup        
from urllib.parse import urljoin
from fetch import fetch_html, is_valid_url
from dotenv import load_dotenv       
import os                            

from kafka import KafkaProducer, KafkaConsumer
import json
from concurrent.futures import ThreadPoolExecutor
from kafka.structs import OffsetAndMetadata, TopicPartition

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)


r = redis.Redis(
    host=os.getenv('REDIS_HOST', 'localhost'),
    port=int(os.getenv('REDIS_PORT', 6379)),
    db=0
)

db = Database(size=3)


class CrawlFailure(RuntimeError):
    """The job must remain unacknowledged."""


# KAFKA SETUP
try:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv('KAFKA_BROKER', 'localhost:9092'),
        # Convert Python dict to JSON text before sending
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        # Wait max 1 second for Kafka to confirm receipt
        request_timeout_ms=1000,
        api_version=(2, 5, 0)
    )
    log.info("Connected to Kafka!")
except Exception as e:
    log.error("Kafka initialization failed")
    producer = None

def create_tables() -> None:
    with db.transaction() as cursor:
        # Pages table — stores every webpage we crawl
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS pages (
                id          SERIAL PRIMARY KEY,
                url         TEXT UNIQUE,
                title       TEXT,
                content     TEXT,
                page_rank   FLOAT DEFAULT 1.0,
                crawled_at  TIMESTAMP DEFAULT NOW()
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS links (
                source_url  TEXT NOT NULL,
                target_url  TEXT NOT NULL,
                CONSTRAINT links_directed_pair UNIQUE (source_url, target_url)
            )
        """)
        # CREATE IF NOT EXISTS cannot upgrade legacy tables. Never clean up
        # historical rows implicitly during a crawler startup.
        cursor.execute("""
            SELECT (EXISTS (
                SELECT FROM pg_constraint
                WHERE conrelid = 'public.links'::regclass AND contype = 'u'
                  AND NOT condeferrable
                  AND pg_get_constraintdef(oid) = 'UNIQUE (source_url, target_url)'
            ) AND (
                SELECT count(*) FROM pg_attribute
                WHERE attrelid = 'public.links'::regclass AND attnotnull
                  AND attname IN ('source_url', 'target_url')
            ) = 2) OR EXISTS (
                SELECT FROM pg_trigger
                WHERE tgrelid='public.links'::regclass
                  AND tgname='searchx_preserve_edges' AND tgenabled IN ('O','A')
                  AND tgfoid=to_regprocedure('public.searchx_claim_edge()')
                  AND tgtype=23 AND to_regclass('public.searchx_edge_keys') IS NOT NULL
            )
        """)
        if not cursor.fetchone()[0]:
            log.error("Missing directed edge guard. Review schema before crawling")
            raise CrawlFailure("Directed link constraint missing")


def page_count() -> int:
    with db.transaction() as cur:
        cur.execute("SELECT COUNT(*) FROM pages")
        return cur.fetchone()[0]


def save_links(cur: Cursor, source_url: str, target_urls: list[str]) -> None:
    for target in sorted(set(target_urls)):
        cur.execute(
            "INSERT INTO links (source_url, target_url) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING",
            (source_url, target),
        )


def save_page(url: str, title: str, content: str, links: list[str] | None = None) -> None:
    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO pages (url, title, content)
            VALUES (%s, %s, %s)
            ON CONFLICT (url) DO UPDATE SET
                title = EXCLUDED.title,
                content = EXCLUDED.content,
                crawled_at = clock_timestamp()
            WHERE (pages.title, pages.content)
                  IS DISTINCT FROM (EXCLUDED.title, EXCLUDED.content)
            """,
            (url, title, content[:10000]),
        )
        save_links(cur, url, links or [])


def crawl_page(url: str, *, refresh: bool = False) -> list[str]:
    """Refresh bypasses only this URL's visited check, never URL or fetch safety."""
    if not is_valid_url(url):
        if refresh:
            raise CrawlFailure("Invalid refresh URL")
        return []

    if not refresh and r.sismember("visited_urls", url):
        log.info("Already visited")
        return []

    try:
        html = fetch_html(url)
        if not html:
            if refresh:
                raise CrawlFailure("Refresh fetch failed")
            return []

        soup = BeautifulSoup(html, 'html.parser')

        title_tag = soup.find('title')
        title = title_tag.text.strip() if title_tag else "No Title"

        for script in soup(["script", "style"]):
            script.decompose()
        content = soup.get_text(separator=' ', strip=True)

        links = []
        for a_tag in soup.find_all('a', href=True):
         
            full_url = urljoin(url, a_tag['href'])
            if is_valid_url(full_url):
                links.append(full_url)

        try:
            save_page(url, title, content, links[:20])
        except Exception:
            raise CrawlFailure("Page transaction failed") from None
        try:
            r.sadd("visited_urls", url)
        except Exception:
            raise CrawlFailure("Page committed but visited marker unavailable") from None

        log.info("Crawl completed")
        time.sleep(1)

        return links

    except CrawlFailure:
        raise
    except Exception:
        if refresh:
            raise CrawlFailure("Refresh processing failed") from None
        log.error("Page processing failed")
        return []

# KAFKA PRODUCER FUNCTION

def push_urls_to_kafka(urls: list[str], depth: int = 0) -> None:

    if not producer:
        raise CrawlFailure("Kafka producer unavailable")

    for url in urls:
        message = {
            'url': url,
            'depth': depth
        }
        producer.send('urls-to-crawl', message).get(timeout=10)

    producer.flush()  # make sure all messages are sent
    log.info(f"Pushed {len(urls)} URLs to Kafka queue")


# KAFKA WORKER FUNCTION

def kafka_worker(worker_id: int) -> None:
    
    log.info(f"Worker {worker_id} started!")

    # Each worker creates its own Kafka consumer
    consumer = KafkaConsumer(
        'urls-to-crawl',
        bootstrap_servers=os.getenv('KAFKA_BROKER', 'localhost:9092'),

        group_id='crawler-workers',
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='earliest',
        consumer_timeout_ms=30000,  # stop if no messages for 30 seconds
        api_version=(2, 5, 0)
    )

    try:
        for index, message in enumerate(consumer):
            if index >= 100:
                break
            data = message.value
            if isinstance(data, dict):
                depth = data.get("depth", 0)
                if type(depth) is int and 0 <= depth <= 3:
                    new_links = crawl_page(data.get("url"))
                    fresh = [link for link in new_links[:5]
                             if not r.sismember("visited_urls", link)]
                    if fresh:
                        push_urls_to_kafka(fresh, depth=depth + 1)

            # Acknowledge only this record. Never commit prefetched offsets.
            partition = TopicPartition(message.topic, message.partition)
            consumer.commit(offsets={partition: OffsetAndMetadata(message.offset + 1, "", -1)})
    finally:
        consumer.close(autocommit=False)


def start_crawl(seed_urls, max_pages=200, fresh_start=True):


    if fresh_start:
        r.delete("visited_urls")
        log.info("Cleared previous visited URLs from Redis")

    queue = list(seed_urls)
    crawled_count = 0

    log.info(f"Starting crawl with {len(seed_urls)} seed URLs")
    log.info(f"Target: {max_pages} pages")

    while queue and crawled_count < max_pages:
        url = queue.pop(0)
        new_links = crawl_page(url)

        fresh_links = [
            link for link in new_links
            if not r.sismember("visited_urls", link)
        ]

        # Add up to 10 fresh links to queue
        queue.extend(fresh_links[:10])

        # Remove duplicates from queue
        queue = list(dict.fromkeys(queue))

        crawled_count += 1
        log.info(f"Progress: {crawled_count}/{max_pages} | Queue size: {len(queue)}")

    log.info(f"Crawling complete! Total pages crawled: {crawled_count}")
    
    # Show final count in database
    total = page_count()
    log.info(f"Total pages in database: {total}")

def main() -> None:
    import sys

    create_tables()

 

    mode = sys.argv[1] if len(sys.argv) > 1 else "normal"

    seed_urls = [
        "https://en.wikipedia.org/wiki/Python_(programming_language)",
        "https://en.wikipedia.org/wiki/Computer_science",
        "https://en.wikipedia.org/wiki/Artificial_intelligence",
        "https://en.wikipedia.org/wiki/Machine_learning",
        "https://en.wikipedia.org/wiki/Web_scraping",
        "https://en.wikipedia.org/wiki/Data_structure",
        "https://en.wikipedia.org/wiki/Algorithm",
        "https://en.wikipedia.org/wiki/Database",
        "https://en.wikipedia.org/wiki/Computer_network",
        "https://en.wikipedia.org/wiki/Operating_system",
    ]

    if mode == "refresh":
        if len(sys.argv) != 3:
            raise CrawlFailure("Expected one valid URL")
        # Do not enqueue discovered links or reset the visited set.
        crawl_page(sys.argv[2], refresh=True)
    elif mode == "kafka":
        # DISTRIBUTED MODE 
        # 3 workers crawl in parallel via Kafka
        log.info("Starting DISTRIBUTED crawler with 3 Kafka workers!")

        r.delete("visited_urls")
        log.info("Cleared Redis visited URLs")

        push_urls_to_kafka(seed_urls)
        with ThreadPoolExecutor(max_workers=3) as workers:
            # Surface worker exceptions to Compose so indexing cannot follow a failed batch.
            list(workers.map(kafka_worker, range(3)))
        total = page_count()
        log.info(f"Distributed crawl complete!")
        log.info(f"Total pages in database: {total}")

    else:
        # NORMAL SINGLE MODE 
        start_crawl(seed_urls, max_pages=200, fresh_start=True)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.error("Crawl batch failed")
        raise SystemExit(1) from None
    finally:
        db.close()
