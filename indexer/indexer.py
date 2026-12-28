import psycopg2            
from elasticsearch import Elasticsearch 
import nltk                
import re                   
import os                   
import logging               
from datetime import datetime
from dotenv import load_dotenv
from nltk.corpus import stopwords   
from nltk.stem import PorterStemmer # Reduce words to root form

load_dotenv()

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)


es = Elasticsearch(
    os.getenv('ELASTIC_HOST', 'http://localhost:9200')
)

# Test Elasticsearch connection
if es.ping():
    log.info("Connected to Elasticsearch!")
else:
    log.error("SCannot connect to Elasticsearch!")
    exit(1)

# Connect to PostgreSQL (where crawler saved pages)
conn = psycopg2.connect(
    host=os.getenv('POSTGRES_HOST', 'localhost'),
    database=os.getenv('POSTGRES_DB', 'searchdb'),
    user=os.getenv('POSTGRES_USER', 'admin'),
    password=os.environ['POSTGRES_PASSWORD']
)
cursor = conn.cursor()
log.info("Connected to PostgreSQL!")


# CREATE ELASTICSEARCH INDEX

def create_search_index():
    index_name = "web-pages"

    # Reuse a compatible index. Document IDs are stable across batch runs.
    if es.indices.exists(index=index_name):
        log.info("Updating existing search index in place")
        return

    # Create new index with settings
    es.indices.create(
        index=index_name,
        body={
            "settings": {
               
                "number_of_shards": 3,
                "number_of_replicas": 0,  # 0 replicas for local dev
                "analysis": {
                    "analyzer": {
                        "custom_analyzer": {
                            "type": "standard",
                            "stopwords": "_english_"
                        }
                    }
                }
            },
            "mappings": {
                "properties": {
                    "url": {
                        "type": "keyword"  # exact match, not analyzed
                    },
                    "title": {
                        "type": "text",
                        "analyzer": "custom_analyzer",
                    },
                    "content": {
                        "type": "text",
                        "analyzer": "custom_analyzer"
                    },
                    "page_rank": {
                        "type": "float"  # number for ranking
                    },
                    "crawled_at": {
                        "type": "date"  # date field for sorting
                    }
                }
            }
        }
    )
    log.info(f" Created search index: {index_name}")

# TEXT PROCESSING
stemmer = PorterStemmer()
stop_words = set(stopwords.words('english'))

def clean_text(text):
    
    if not text:
        return ""
    text = text.lower()
    text = re.sub(r'[^a-zA-Z0-9\s]', ' ', text)
    text = re.sub(r'\s+', ' ', text).strip()
    words = text.split()
    cleaned_words = []
    for word in words:
       
        if len(word) > 2 and word not in stop_words:
        
            stemmed = stemmer.stem(word)
            cleaned_words.append(stemmed)

    return ' '.join(cleaned_words)

#  PAGERANK ALGORITHM

def compute_pagerank(iterations=30, damping=0.85):
 
    log.info(" Starting PageRank calculation...")

    # Get all page URLs
    cursor.execute("SELECT DISTINCT url FROM pages")
    all_pages = [row[0] for row in cursor.fetchall()]

    # Keep only indexed edges in memory. External targets still count in outdegree.
    graph = conn.cursor(name="pagerank_edges")
    graph.itersize = 1000
    graph.execute("""
        WITH edges AS (SELECT DISTINCT source_url,target_url FROM links)
        SELECT e.source_url, p.url, count(*) OVER (PARTITION BY e.source_url)
        FROM edges e LEFT JOIN pages p ON p.url=e.target_url
    """)
    incoming = {url: [] for url in all_pages}
    for src, dest, degree in graph:
        if dest in incoming:
            incoming[dest].append((src, degree))
    graph.close()
    rank = dict.fromkeys(all_pages, 1.0)
    for _ in range(iterations):
        rank = {url: (1-damping) + damping * sum(
            rank.get(src, 1.0) / degree for src, degree in links)
            for url, links in incoming.items()}
    return rank


def batches(cur, size: int):
    if not 1 <= size <= 500:
        raise ValueError("Invalid INDEX_BATCH_SIZE")
    last = -1
    while True:
        cur.execute("""SELECT id,url,title,content,crawled_at FROM pages
                       WHERE id>%s ORDER BY id LIMIT %s""", (last, size))
        rows = cur.fetchall()
        if not rows:
            return
        last = rows[-1][0]
        yield rows


def index_all_pages(pagerank_scores):
    from elasticsearch.helpers import bulk
    from psycopg2.extras import execute_values

    count = 0
    size = int(os.getenv("INDEX_BATCH_SIZE", "100"))
    for rows in batches(cursor, size):
        conn.commit()
        actions = []
        updates = []
        for page_id, url, title, content, crawled_at in rows:
            score = pagerank_scores.get(url, 1.0)
            updates.append((page_id, score))
            actions.append({"_index": "web-pages", "_id": page_id, "_source": {
                "url": url, "title": title or "No Title",
                "content": clean_text(content or "")[:50000],
                "page_rank": score,
                "crawled_at": (crawled_at or datetime.now()).isoformat()}})
        done, errors = bulk(es, actions, chunk_size=size, max_chunk_bytes=5000000,
                            stats_only=True, raise_on_error=False)
        if errors or done != len(rows):
            raise RuntimeError("Incomplete Elasticsearch batch. Replay by stable ID.")
        execute_values(cursor, """UPDATE pages p SET page_rank=v.rank
            FROM (VALUES %s) AS v(id,rank) WHERE p.id=v.id AND p.page_rank IS DISTINCT FROM v.rank""", updates)
        conn.commit()
        count += done
        log.info("Indexed %d pages", count)
    if not count:
        raise RuntimeError("Empty index source")
    return count


def test_search(query="python"):
    """
    Test that our index is working by
    running a quick search
    """
    log.info("Testing search")
    es.indices.refresh(index="web-pages")

    response = es.search(
        index="web-pages",
        body={
            "query": {
                "multi_match": {
                    "query": query,
                    "fields": ["title^3", "content"],
                    "fuzziness": "AUTO"  # handles typos
                }
            },
            "size": 5  # return top 5 results
        }
    )

    hits = response["hits"]["hits"]
    total = response["hits"]["total"]["value"]

    log.info("Search matched %d records", total)
    log.info(" Top 5 results:")

    for i, hit in enumerate(hits, 1):
        title = hit["_source"]["title"]
        score = hit["_score"]
        pr = hit["_source"]["page_rank"]
        log.info("Rank %d score %.2f PageRank %.3f", i, score, pr)
    return hits

if __name__ == "__main__":
    cursor.execute("SELECT pg_try_advisory_lock(7531001)")
    if not cursor.fetchone()[0]:
        raise RuntimeError("Expansion or indexer active")
    log.info(" Starting Indexer Pipeline...")
    log.info("=" * 50)

    log.info("Step 1: Creating Elasticsearch index...")
    create_search_index()

 
    log.info(" Step 2: Computing PageRank...")
    pagerank_scores = compute_pagerank(iterations=30)

    # Show top 5 highest ranked pages
    if pagerank_scores:
        top_pages = sorted(
            pagerank_scores.items(),
            key=lambda x: x[1],
            reverse=True
        )[:5]
        log.info("🏆 Top 5 pages by PageRank:")
        for url, score in top_pages:
            log.info("PageRank %.3f", score)
    log.info("Step 3: Indexing pages into Elasticsearch...")
    total_indexed = index_all_pages(pagerank_scores)

    # Step 4: Test search works
    log.info(" Step 4: Testing search...")
    test_search("python programming")
    test_search("machine learning")
    test_search("artificial intelligence")

    log.info("=" * 50)
    log.info(f" Indexer complete! {total_indexed} pages now searchable!")
    log.info(" Ready to build the Search API next!")

