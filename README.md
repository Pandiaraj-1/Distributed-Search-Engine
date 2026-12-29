# SearchX AI

**Distributed Search Engine · Semantic Retrieval · Experimental RAG & MCP Integration**

`v2.0.0-beta.1` baseline | Portfolio project | Local deployment

SearchX AI is an end-to-end search platform that combines event-driven web crawling, ranked keyword retrieval, semantic vector search and citation-backed question answering. Built around independently operated services, it is designed to keep conventional search available even when AI infrastructure is unavailable.

The latest development iteration expands the local corpus to 1,000 unique webpages, introduces resumable crawling and non-destructive link deduplication, and improves indexing efficiency while preserving the frozen RAG evaluation baseline.

[Quick Start](#quick-start) · [Architecture](#system-architecture) · [Dataset](#verified-dataset) · [Testing](#testing-and-evaluation) · [Demo](DEMO.md) · [Deployment](DEPLOYMENT.md)

## Verified Dataset

| Metric | Result |
| --- | ---: |
| Unique normalized webpages | 1,000 |
| PostgreSQL page records | 1,047 |
| Elasticsearch documents | 1,047 |
| Qdrant indexed documents | 1,047 |
| Searchable vector chunks | 4,506 |
| Unique directed links | 29,517 |
| Automated regression tests passed | 246 |
| Frozen RAG artifact checksums matched | 6/6 |

The local expansion increased unique webpage coverage from 125 to 1,000 (8×), preserved all existing records and introduced no new duplicate directed links. The 47 retained historical URL-fragment variants explain the difference between normalized webpages and physical documents. The corpus, embeddings and database backups are not included in Git; fresh installations require their own approved crawl or synthetic demonstration.

## Key Features

- **Distributed crawling:** Kafka-based workers, persistent job tracking, configurable crawl limits, source-policy enforcement and resumable execution.
- **Ranked keyword search:** Elasticsearch relevance combined with PageRank, URL filtering, deterministic pagination and Redis caching.
- **Semantic retrieval:** FastEmbed embeddings and Qdrant vector search with stable chunk identities and incremental synchronization.
- **Experimental RAG:** LangChain evidence preparation and local Ollama inference, with quotation validation, required-fact checks, inspectable citations and abstention when evidence is insufficient.
- **MCP and workflow orchestration:** Four authenticated, read-only MCP tools and explicit LangGraph routes. Browser Ask uses the direct RAG pipeline; autonomous natural-language tool selection is not implemented.
- **Data integrity and recovery:** Thread-safe PostgreSQL persistence, atomic page-and-link transactions, database-backed duplicate prevention and Kafka replay protections.
- **Independent search availability:** Keyword search remains usable without the optional AI services.
- **Automated verification:** Pytest, Playwright, disposable Docker integration environments and GitHub Actions.

## Technology Stack

| Layer | Technologies |
| --- | --- |
| Frontend and gateway | React, TypeScript, Nginx |
| Backend | Python, FastAPI |
| Messaging and crawling | Apache Kafka, concurrent crawler workers |
| Persistence and caching | PostgreSQL, Redis |
| Search and ranking | Elasticsearch, PageRank |
| Vector retrieval | Qdrant, FastEmbed |
| AI and orchestration | LangChain, LangGraph, Ollama (Gemma 3 4B), MCP |
| Infrastructure and testing | Docker Compose, Pytest, Playwright, GitHub Actions |

## System Architecture

```mermaid
flowchart LR
  K[Kafka] --> C[Crawler workers] --> P[(PostgreSQL)]
  C --> K
  P --> I[PageRank and batch indexing] --> E[(Elasticsearch)]
  U[React / TypeScript] --> N[Nginx]
  N --> S[FastAPI keyword search] --> E
  S --> R[(Redis)]
  S --> P
  P --> F[Read-only export / FastEmbed] --> Q[(Qdrant)]
  N --> A[Experimental Ask API]
  A --> Q
  A --> L[LangChain / local Ollama]
  G[Explicit LangGraph route] --> M[MCP over stdio]
  M --> S
  M --> A2[Semantic endpoint] --> Q
```

1. **Crawl and persist:** Kafka distributes URL jobs. Workers commit pages and directed links atomically before marking visits.
2. **Index and rank:** Explicit batch jobs calculate PageRank and populate Elasticsearch. A separate synchronization job generates vector embeddings for Qdrant.
3. **Retrieve:** FastAPI serves ranked keyword results, with Redis caching and stable pagination. Semantic retrieval uses the vector index.
4. **Generate and validate:** The optional Ask API retrieves bounded evidence, prepares model input and checks citations and required facts before returning an answer or abstaining.
5. **Expose tools:** A separate MCP client accesses authenticated read-only APIs through explicit LangGraph routes.

See [ARCHITECTURE.md](ARCHITECTURE.md) for service boundaries and implementation details.

## Quick Start

### Prerequisites

- Linux or Windows Subsystem for Linux (WSL)
- Bash and Python 3.11
- Docker with Compose v2, BuildKit and `--wait` support
- Internet access for initial dependencies and approved crawling
- Available loopback ports; see [DEPLOYMENT.md](DEPLOYMENT.md) for overrides

### 1. Clone the repository

```bash
git clone https://github.com/Pandiaraj-1/Distributed-Search-Engine.git
cd Distributed-Search-Engine
```

Use the branch containing the dataset expansion if it has not yet been merged into the default branch. The `v2.0.0-beta.1` tag, if published, identifies the earlier beta baseline rather than necessarily including the latest expansion.

### 2. Prepare the test environment

```bash
python3.11 -m venv /tmp/searchx-tests
source /tmp/searchx-tests/bin/activate
python -m pip install -r tests/requirements.txt
python -m pip check
```

### 3. Configure and start the search services

Generate independent secrets using the [fresh-machine deployment instructions](DEPLOYMENT.md#install-on-a-fresh-machine). Refer to [.env.example](.env.example) for configuration names.

```bash
docker compose up -d --build --wait frontend
curl -fsS http://localhost:3000/api/health/ready
```

Open **http://localhost:3000**. A ready service may have an empty index. Follow [DEMO.md](DEMO.md) for a synthetic end-to-end demonstration or the approved expansion workflow below to populate the corpus.

### 4. Query the search API

After populating the index:

```bash
curl -fsS 'http://localhost:3000/api/search?q=python&page=1&size=5'
```

Stop services without removing persistent volumes:

```bash
docker compose stop
```

For optional AI profiles, local Ollama configuration, ingestion and authenticated POST examples, follow [DEPLOYMENT.md](DEPLOYMENT.md).

## Incremental Dataset Expansion

The default target is **1,000 total unique normalized URLs**, including existing pages. The crawler supports persistent discovery jobs, transactional target enforcement, configurable worker counts and rate limits. The verified live expansion used English Wikipedia as its enabled publisher; category scheduling weights are defined in [crawler/seeds.json](crawler/seeds.json).

Before any live write, complete [Stage A preflight and source-policy checks](DEPLOYMENT.md#incremental-dataset-expansion). Use the fresh unique constraint or the verified legacy edge guard as appropriate. Preserve existing data and take a verified backup before schema changes. Do not run the destructive historical migration `003_directed_links.sql` on a legacy database whose rows must be retained; follow the non-destructive compatibility procedure in the deployment guide.

Once preflight is cleared, execute each stage in order and verify its result before continuing:

```bash
bash crawler/status.sh 1000
bash crawler/batch.sh build
bash crawler/batch.sh broker
bash crawler/batch.sh crawl --target 1000
bash crawler/batch.sh index
bash agent_service/ingest.sh --dry-run
# Review skipped and stale counts before applying.
bash agent_service/ingest.sh
bash crawler/status.sh 1000
bash crawler/batch.sh stop
```

For the recorded local run, crawling and discovery recovery took approximately 32 minutes 37 seconds, Elasticsearch indexing took 9.06 seconds, and active vector synchronization took approximately 11 minutes 44 seconds, including recovery from an interrupted export. These are observed local measurements, not general performance guarantees.

## MCP Tools

The [MCP client and server documentation](mcp_server/README.md) describes authenticated access and explicit workflow routing.

| Tool | Purpose |
| --- | --- |
| `keyword_search` | Retrieve ranked keyword matches |
| `semantic_search` | Retrieve vector-based evidence |
| `get_document` | Inspect a stored source document |
| `get_index_stats` | Inspect index statistics |

All four tools passed the reported authenticated integration checks. Unauthorized semantic access was rejected. The tools are read-only; the browser Ask pipeline does not use MCP for autonomous tool selection.

## Testing and Evaluation

### Regression suite

```bash
sha256sum -c evaluation/phase63.freeze
python -m playwright install --with-deps chromium --only-shell
bash ci/verify.sh
```

Run the integration suite on a disposable Docker host with ports 13000, 18000 and 18001 available. CI creates isolated credentials and storage, stops its project after verification and retains its networks and volumes. Standalone pytest may skip integration cases.

The Phase 7 baseline passed 230 tests. The latest dataset expansion report records **246 passed, zero failed, skipped or deselected**, with all six frozen checksums matching. The suite covers concurrency, transactional recovery, Kafka replay, indexing, MCP authorization, Redis privacy and browser workflows.

### Frozen RAG benchmark

The following comparison uses the frozen live Gemma 3 4B evaluation on 20 cases (12 answerable and eight negative):

| Metric | Previous | Candidate |
| --- | ---: | ---: |
| Public strict answer matches | 1/6 | 2/6 |
| Synthetic strict answer matches | 4/6 | 5/6 |
| Overall strict answer matches | 5/12 | 7/12 |
| Correct abstentions | 7/8 | 7/8 |
| Input tokens | 18,053 | 7,936 |

Input tokens decreased by approximately 56% in this specific comparison. Candidate citations achieved 11/11 provenance and 10/11 relevance. Conflicting timetables still produced an incorrect answer in case B7, and development case multi-02 regressed. Evaluation labels remain provisional and are not an independently validated accuracy guarantee.

### Expanded corpus smoke test

Keyword and semantic retrieval returned results for all eight topic probes. This establishes retrieval availability, not independent relevance or answer accuracy. With the frontend's `top_k=2` configuration, the local model answered one of eight questions and abstained on seven; with `top_k=5`, it abstained on all eight. The frozen RAG algorithms were unchanged during dataset expansion.

[Evaluation procedure](evaluation/README.md) · [Results and failure analysis](RAG_DIAGNOSIS.md)

## Repository Structure

```text
crawler/            Distributed crawling, scheduling and source policies
indexer/            PageRank and Elasticsearch batch indexing
search_api/         FastAPI keyword search
agent_service/      Semantic retrieval and experimental RAG
mcp_server/         Authenticated MCP integration
frontend/           React and TypeScript interface
searchx_db/         Shared database policies
searchx_security/   Shared request and security policies
migrations/         Database schema and compatibility migrations
tests/              Automated regression tests
ci/                 Disposable integration orchestration
evaluation/         Frozen experiments and evaluation artifacts
```

## Security and Limitations

SearchX AI is an **experimental portfolio beta for controlled local use, not a production AI answer service**.

Keep services on loopback, credentials private and datasets synthetic or approved public content. Crawler validation, origin restrictions, request limits and scoped read-only tools reduce exposure, but do not establish production security. Respect source policies and licensing requirements; do not publish raw corpus data, embeddings, database backups or secrets inadvertently.

Production deployment remains blocked by unresolved conflicting-evidence handling, limited general answer coverage, pending independent human evaluation and operational hardening. The vector export interruption observed during expansion was recovered successfully, but remains an operational limitation. Always inspect cited sources; no general factual guarantee is provided.

See [SECURITY.md](SECURITY.md) and [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md) for further details.

## Documentation

| Document | Description |
| --- | --- |
| [DEMO.md](DEMO.md) | Five-minute end-to-end demonstration |
| [DEPLOYMENT.md](DEPLOYMENT.md) | Setup, configuration, ingestion and recovery |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Service architecture and data flow |
| [RELEASE_NOTES.md](RELEASE_NOTES.md) | Beta release review |
| [PORTFOLIO.md](PORTFOLIO.md) | Engineering overview and portfolio context |
| [PROGRESS.md](PROGRESS.md) | Historical development checkpoints |
| [docs/IMPLEMENTATION_REPORT.md](docs/IMPLEMENTATION_REPORT.md) | Original implementation report |

---

**Project focus:** distributed systems, backend reliability, information retrieval and evidence-grounded AI integration.
