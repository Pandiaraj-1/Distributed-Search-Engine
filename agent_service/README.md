# Local semantic search

**Authentication required.** Define the Bash function `ai_header` from [SECURITY.md](../SECURITY.md) in this shell before running the examples. The AI token is separate from provider credentials.

For optional cited answers using this retriever, see [Day 3 RAG setup and API](RAG.md).

Run these commands from the repository root in Bash with Docker Compose and the existing SearchX PostgreSQL container running. The optional `ai` profile already contains Qdrant v1.13.6 with private networking and persistent storage. Keep the same Compose project name to reuse its volume. Do not start the entire legacy stack to ingest data. Batch indexing is separately enabled and upserts documents.

## Start and inspect

```bash
docker compose ps postgres
# When using the separate agent with the web UI, first set SEARCHX_AGENT_NETWORK as in DEPLOYMENT.md at the repository root.
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --build --wait agent_service
ai_header | curl -fsS -H @- http://127.0.0.1:8001/ai/health
bash agent_service/ingest.sh --dry-run
```

The image build downloads the pinned BGE English small v1.5 ONNX model and tokenizer from Hugging Face. FastEmbed runs locally on CPU. Documents and queries stay local. Health checks Qdrant connectivity only. Search needs a populated collection. For a different agent project set `AI_PROJECT` for the script and use the same value for Compose `-p`. The port defaults to 8001 via `AGENT_PORT`.

## Populate and verify

Review the dry-run page, changed and stale counts before writing. Run only against an approved public corpus. The endpoint requires a bearer token and is bound to loopback.

```bash
bash agent_service/ingest.sh
bash agent_service/ingest.sh --dry-run
```

- The script runs psql inside the legacy PostgreSQL container using its existing environment. A read-only transaction streams ordered rows from public.pages in groups of 50. The agent receives JSON through stdin and has no PostgreSQL credentials. Elasticsearch is never written or queried by ingestion.
- The LangChain splitter uses BGE token offsets for 500-token windows with 75-token overlap. It retains readable text within the crawler's existing 10,000-character limit. Empty text and invalid HTTP(S) sources are skipped.
- Qdrant collection `searchx_bge_small_en_v1_5_v1` uses 384-dimensional cosine vectors. Stable UUIDs derive from collection, page ID and chunk index. Fingerprints cover text and metadata. Identical passages at different source IDs remain traceable. Bump the collection version when changing model or splitting rules.
- A rerun skips matching fingerprints. The full sync removes obsolete managed points for shortened, invalid or missing pages only after a complete nonempty snapshot and successful upserts. Never pipe partial data as a complete snapshot. Failed jobs can leave successful batches visible. Rerun to finish. A file lock serializes writers within a single agent container. Use one writer container per collection.
- Dry runs never create collections, generate embeddings or write points. A synchronized corpus reports zero changed and stale chunks. The comparison keeps one fingerprint per indexed point in memory.

## Search

```bash
ai_header | curl -fsS -H @- http://127.0.0.1:8001/ai/semantic-search \
  -H 'Content-Type: application/json' \
  -d '{"query":"How do computers learn from examples?","top_k":3}'
```

The response includes `query` and ranked `results` with score, text, page_id, title, url, crawled_at, chunk_id, chunk_index and content_hash. Scores are cosine similarities. Results collapse exact duplicate passages within four times the requested candidate count, so fewer than top_k may be returned. Queries accept 1–512 characters after trimming and top_k accepts 1–20 (default 5). Invalid requests return 422. A missing collection or unavailable backend returns 503. The endpoint returns passages only.

## Test and stop

```bash
python3 -m venv /tmp/searchx-tests
source /tmp/searchx-tests/bin/activate
pip install -r tests/requirements.txt
python -m pytest -q tests/test_day2.py
docker compose -p searchx-day1 --profile ai stop agent_service qdrant
```

Day 2 unit tests use synthetic documents, a tiny tokenizer and test doubles. No model download, running services or database access is needed for these unit tests. See [PROGRESS.md](../PROGRESS.md) for browser setup and live regression commands.
