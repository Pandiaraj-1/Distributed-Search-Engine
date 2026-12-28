import asyncio
from collections.abc import Callable
from typing import Literal

from fastapi import Response, BackgroundTasks, FastAPI, Query, HTTPException
from searchx_security import install
from pydantic import BaseModel, HttpUrl, ValidationError
from elasticsearch import Elasticsearch, NotFoundError
import redis
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator
from searchx_db import Database
import json
import os
import logging
import hmac
import secrets
from redis.backoff import NoBackoff
from redis.retry import Retry
from dotenv import load_dotenv

load_dotenv()

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)

db = Database(size=8)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    try:
        yield
    finally:
        db.close()


app = FastAPI(
    lifespan=lifespan,
    title="Distributed Search Engine API",
    description="Search 172+ Wikipedia pages with TF-IDF + PageRank ranking",
    version="1.0.0"
)

install(app, agent=False)

es = Elasticsearch(
    os.getenv('ELASTIC_HOST', 'http://localhost:9200'), request_timeout=5, max_retries=0
)
r = redis.Redis(
    host=os.getenv('REDIS_HOST', 'localhost'),
    port=int(os.getenv('REDIS_PORT', 6379)),
    socket_timeout=1, socket_connect_timeout=1,
    # Never repeat an increment if the server applied it but the reply was lost.
    retry=Retry(NoBackoff(), 0),
    db=1  # db=1 to separate from crawler's db=0
)

@app.get("/")
def root():
    """Health check endpoint"""
    return {
        "status": "running",
        "message": "Search Engine API is live!",
        "version": "1.0.0",
        "endpoints": {
            "search": "/search?q=your+query",
            "autocomplete": "/autocomplete?q=py",
            "stats": "/stats",
            "docs": "/docs"  
        }
    }


class Readiness(BaseModel):
    status: Literal["ready", "degraded", "unavailable"]
    postgresql: bool
    elasticsearch: bool
    redis: bool


@app.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "alive"}


def postgres_ready() -> bool:
    with db.transaction() as cur:
        cur.execute("SELECT 1")
        return cur.fetchone() == (1,)


def elastic_ready() -> bool:
    result = es.options(request_timeout=1, max_retries=0).cluster.health(local=True, timeout="1s")
    return not result.get("timed_out") and result.get("status") in ("green", "yellow")


PROBE_TIMEOUT = 2.0
# Accessed on the ASGI loop only. A slow DNS/native call may outlive the response.
# Share each outstanding probe instead of queueing threads on every retry.
_probes: dict[str, asyncio.Task[bool]] = {}


def probe(check: Callable[[], bool]) -> bool:
    try:
        return bool(check())
    except Exception:
        return False


@app.get("/health/ready")
async def ready(response: Response) -> Readiness:
    checks = {"postgresql": postgres_ready, "elasticsearch": elastic_ready, "redis": r.ping}
    for name, check in checks.items():
        if name not in _probes or _probes[name].done():
            _probes[name] = asyncio.create_task(asyncio.to_thread(probe, check))
    current = _probes.copy()
    done, _ = await asyncio.wait(current.values(), timeout=PROBE_TIMEOUT)
    flags = {name: task in done and task.result() for name, task in current.items()}
    if not flags["postgresql"] or not flags["elasticsearch"]:
        response.status_code = 503
        return Readiness(status="unavailable", **flags)
    return Readiness(status="ready" if flags["redis"] else "degraded", **flags)


CANDIDATE_LIMIT = 10_000
MAX_PAGES = 1_000
CACHE_TTL = 300
CACHE_SECRET = secrets.token_bytes(32)
# Explicitly reviewed public topics from the homepage. Never learned from users.
PUBLIC_TOPICS = ("python", "machine learning", "artificial intelligence", "database", "algorithm")
COUNTERS = "search-popularity-v1"
COUNTER_TTL = 24 * 60 * 60
# One expiry for the entire sorted set, fixed at the first increment.
INCREMENT = """
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 and not redis.acl_check_cmd('EXPIRE', KEYS[1], ARGV[2]) then
    return redis.error_reply('Expiry required')
end
redis.call('ZINCRBY', KEYS[1], 1, ARGV[1])
if ttl < 0 then
    redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 1
"""


def count_search(topic: str) -> None:
    if topic not in PUBLIC_TOPICS:
        return
    try:
        r.eval(INCREMENT, 1, COUNTERS, topic, COUNTER_TTL)
    except redis.exceptions.RedisError:
        log.warning("Optional search accounting unavailable")


def public_topic(q: str) -> str | None:
    if q.isascii():
        normalized = " ".join(q.lower().split())
        if normalized in PUBLIC_TOPICS:
            return normalized
    return None


@app.get("/search")
def search(
    background_tasks: BackgroundTasks,
    q: str = Query(..., min_length=1, max_length=512, pattern=r"\S", description="Search query"),
    page: int = Query(1, ge=1, le=MAX_PAGES, description="Page number"),
    size: int = Query(10, ge=1, le=50, description="Results per page")
):

    if (page - 1) * size >= CANDIDATE_LIMIT:
        raise HTTPException(422, "Page out of range")
    result = _ranked_search(q, page, size, read_only=False)
    topic = public_topic(q)
    if topic:
        # Run after the successful response. Both cache paths converge here.
        background_tasks.add_task(count_search, topic)
    return result


@app.get("/readonly/search")
def readonly_search(q: str = Query(min_length=1, max_length=512, pattern=r"\S"),
                    size: int = Query(5, ge=1, le=10)):
    """Use the normal ranking without touching Redis or popularity counters."""
    return _ranked_search(q, 1, size, read_only=True)


def safe_link(value: str) -> bool:
    try:
        url = HttpUrl(value)
        return not url.username and not url.password
    except ValidationError:
        return False


@app.get("/readonly/documents/{page_id}")
def indexed_document(page_id: int):
    """Only serve stored public pages matching an indexed ID and source URL."""
    if not 1 <= page_id <= 2147483647:
        raise HTTPException(422, "Invalid page ID")
    try:
        hit = es.get(index="web-pages", id=page_id, source_includes=["url"])
        with db.transaction() as cur:
            cur.execute(
                "SELECT url, title, LEFT(content, 10000) FROM pages WHERE id = %s AND url = %s",
                (page_id, hit["_source"]["url"]),
            )
            row = cur.fetchone()
    except NotFoundError:
        row = None
    except Exception:
        raise HTTPException(503, "Document service unavailable") from None
    if not row or not row[2] or not safe_link(row[0]):
        raise HTTPException(404, "Indexed document not found")
    return {"page_id": page_id, "url": row[0], "title": row[1] or "Untitled", "content": row[2]}


def _ranked_search(q: str, page: int, size: int, *, read_only: bool) -> dict:
    if not read_only:
        digest = hmac.digest(CACHE_SECRET, q.lower().encode(), "sha256").hex()
        cache_key = f"search-v3:{digest}:{page}:{size}"
        try:
            cached = r.get(cache_key)
            if cached:
                result = json.loads(cached)
                result["query"] = q
                result["source"] = "cache"
                return result
        except redis.exceptions.RedisError:
            log.warning("Keyword cache read unavailable")

    try:
        response = es.search(
            index="web-pages",
            query={"multi_match": {
                "query": q,
                "fields": ["title^3", "content"],
                "fuzziness": "AUTO",
            }},
            # Full URLs are unique in pages and mapped as keyword. Include
            # them to stabilize lexical ties at the cross-shard cutoff.
            size=CANDIDATE_LIMIT,
            sort=[{"_score": "desc"}, {"url": "asc"}],
            source_includes=["url", "title", "page_rank", "crawled_at"],
        )
    except Exception:
        log.error("Keyword search failed")
        raise HTTPException(status_code=500, detail="Search engine error")

    if response.get("timed_out") or response.get("_shards", {}).get("failed"):
        raise HTTPException(503, "Incomplete search results")

    def rank(hit: dict) -> tuple[float, int]:
        relevance = hit["_score"] or 0
        page_rank = hit["_source"].get("page_rank", 1.0)
        return -round(0.7 * relevance + 0.3 * page_rank, 4), int(hit["_id"])

    # The first safe occurrence in global score order owns the displayed URL.
    start = (page - 1) * size
    seen: set[str] = set()
    results = []
    for hit in sorted(response["hits"]["hits"], key=rank):
        source = hit["_source"]
        url = source.get("url")
        if not safe_link(url):
            continue
        url = url.partition("#")[0]
        if url in seen:
            continue
        seen.add(url)
        if start < len(seen) <= start + size:
            negative_score, page_id = rank(hit)
            results.append({
                **({"page_id": page_id} if read_only else {}),
                "url": url,
                "title": source.get("title", "No Title"),
                "score": -negative_score,
                "tfidf_score": round(hit["_score"] or 0, 4),
                "page_rank": round(source.get("page_rank", 1.0), 4),
                "crawled_at": source.get("crawled_at", "")
            })
    # The existing API accepts at most 1,000 numbered pages.
    total = min(len(seen), MAX_PAGES * size)
    final_response = {
        "source": "elasticsearch",
        "query": q,
        "total": total,
        "page": page,
        "size": size,
        "results": results
    }

    if read_only:
        return final_response

    try:
        payload = {k: v for k, v in final_response.items() if k != "query"}
        r.setex(cache_key, CACHE_TTL, json.dumps(payload))
    except redis.exceptions.RedisError:
        log.warning("Keyword cache write unavailable")

    return final_response

@app.get("/autocomplete")
def autocomplete(
    q: str = Query(..., min_length=1, max_length=512, pattern=r"\S", description="Partial search query")
):
    """Suggest public vocabulary and indexed titles, independent of search history."""
    prefix = " ".join(q.lower().split())
    suggestions = [topic for topic in PUBLIC_TOPICS if topic.startswith(prefix)]
    try:
        es_response = es.search(
            index="web-pages",
            body={
                "query": {
                    "match_phrase_prefix": {
                        "title": {
                            "query": q,
                            "max_expansions": 10
                        }
                    }
                },
                "size": 5,
                "_source": ["title"]
            }
        )
        for hit in es_response["hits"]["hits"]:
            title = hit["_source"].get("title", "")
            if title and title not in suggestions:
                suggestions.append(title)
    except Exception:
        log.warning("Autocomplete source unavailable")
    # Return max 8 unique suggestions
    unique_suggestions = list(dict.fromkeys(suggestions))[:8]

    return {
        "query": q,
        "suggestions": unique_suggestions
    }

@app.get("/readonly/stats")
def readonly_stats():
    """Keep the public stats response compatible while limiting the MCP projection."""
    result = stats()
    return {"database": {key: result["database"][key] for key in ("total_pages", "total_links")},
            "search_engine": result["search_engine"]}


@app.get("/stats")
def stats():
    """
    Returns system statistics:
    - Total pages crawled
    - Total links collected
    - Elasticsearch document count
    - Cache statistics
    - Legacy empty popularity list for response compatibility
    """
    try:
        with db.transaction() as cursor:
            cursor.execute("SELECT COUNT(*) FROM pages")
            total_pages = cursor.fetchone()[0]

            cursor.execute("SELECT COUNT(*) FROM links")
            total_links = cursor.fetchone()[0]

            cursor.execute("SELECT MIN(crawled_at), MAX(crawled_at) FROM pages")
            date_range = cursor.fetchone()

        # Elasticsearch stats
        es_stats = es.indices.stats(index="web-pages")
        es_doc_count = es_stats["_all"]["total"]["docs"]["count"]

        # Redis stats
        cache_keys = r.dbsize()
        return {
            "database": {
                "total_pages": total_pages,
                "total_links": total_links,
                "first_crawled": str(date_range[0]),
                "last_crawled": str(date_range[1])
            },
            "search_engine": {
                "indexed_documents": es_doc_count,
                "index_name": "web-pages"
            },
            "cache": {
                "total_cache_keys": cache_keys
            },
            "popular_searches": []
        }

    except Exception:
        log.error("Stats unavailable")
        raise HTTPException(503, "Stats unavailable") from None

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        access_log=False
    )

