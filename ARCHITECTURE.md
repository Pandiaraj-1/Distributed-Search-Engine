# SearchX AI architecture

The keyword service owns the public search contract. Every AI dependency can be stopped while users search indexed pages.

| Path | Implementation | Important boundary |
| --- | --- | --- |
| Discovery and persistence | `crawler/fetch.py`, `crawler/crawler.py`, `searchx_db/` | HTTP and redirect checks, bounded response size, Kafka group offsets |
| Indexing | `indexer/indexer.py` | Explicit snapshot job, graph in memory |
| Serving | `frontend/src/`, `frontend/nginx.conf`, `search_api/main.py` | Same-origin proxy, pooled SQL, optional Redis |
| Vector copy | `agent_service/ingest.sh`, `app/ingestion/` under agent_service | Read-only SQL export, local FastEmbed, private Qdrant |
| Answering | `agent_service/app/semantic.py`, `agent_service/app/rag/` | Bounded retrieval, untrusted evidence, structured claims |
| Tools | `mcp_server/`, `searchx_security/` | Local stdio session, grants, bearer-protected HTTP |

### Write path

Three workers consume urls-to-crawl. Each updates a page by URL and inserts unique directed links in one PostgreSQL transaction. Reverse edges remain distinct. Old edges survive recrawls. A Redis visit marker follows commit. A failed marker write can replay a committed page. Workers acknowledge individual records after processing. Discovery, storage and Kafka publication have no shared transaction. A crash after marking a URL can lose follow-up discovery.

The indexer calculates PageRank and writes web-pages under stable page IDs. Run vector sync separately after changes. It reconciles chunks and avoids unchanged embeddings. Serialize refresh, indexing and sync jobs. There is no consistent snapshot across all stores or automatic deletion propagation.

### Read paths

1. Keyword search ranks up to 10,000 Elasticsearch candidates by 70% relevance plus 30% PageRank rounded to four decimals, then numeric ID. It filters unsafe URLs and deduplicates fragment variants before slicing. Page numbers stop at 1,000. Totals describe the accessible window. Updates or five-minute cache differences can change consecutive pages.
2. Direct Ask uses LangChain and Qdrant. The default score floor is 0.5. Small requests can inspect five candidates and select short sentences from long evidence. The pipeline checks references, verbatim evidence, relevance, completeness and conflicts with bounded recovery. [Grounding limits](KNOWN_LIMITATIONS.md) apply.
3. The separate [LangGraph client](mcp_server/README.md) uses explicit routes and at most two tool calls. A local SDK subprocess discovers and invokes keyword_search, semantic_search, get_document or get_index_stats according to grants. Permission denial stops execution. No model selects tools.
