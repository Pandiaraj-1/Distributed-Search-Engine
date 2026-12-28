# SearchX AI · v2.0.0-beta.1

**Experimental portfolio beta for local use.** SearchX crawls documents, ranks keyword matches and optionally answers questions with inspectable sources. The engineering challenge is to keep search available when model infrastructure fails and to show what each answer actually cites.

[Five-minute demo](DEMO.md) · [Deployment](DEPLOYMENT.md) · [Architecture](ARCHITECTURE.md) · [Release review](RELEASE_NOTES.md) · [Portfolio](PORTFOLIO.md)

## How it works

```mermaid
flowchart LR
  K[Kafka] --> C[Crawler workers] --> P[(PostgreSQL)]
  C --> K
  P --> I[PageRank batch] --> E[(Elasticsearch)]
  U[React and TypeScript] --> N[Nginx]
  N --> S[FastAPI keyword search] --> E
  S --> R[(Redis)]
  S --> P
  P --> F[Read-only export and FastEmbed] --> Q[(Qdrant)]
  N --> A[Experimental Ask API]
  A --> Q
  A --> L[LangChain and local Ollama]
  G[Explicit LangGraph route] --> M[MCP over stdio]
  M --> S
  M --> A2[Semantic endpoint] --> Q
```

- **Crawl** — Kafka distributes URLs. Workers commit pages and directed links together before marking visits. Indexing and vector sync are explicit jobs.
- **Search** — FastAPI combines Elasticsearch relevance and PageRank, filters URLs and paginates a stable ranked window. Redis accelerates repeats. AI can remain off.
- **Ask** — Qdrant retrieves chunks. LangChain supplies bounded evidence to the configured model. The API validates quotes and required facts and can abstain. Inspect the citations yourself.
- **Tools** — the separate [MCP client](mcp_server/README.md) uses authenticated read-only APIs. LangGraph follows explicit routes. Browser Ask runs directly without MCP or autonomous tool selection.

## Quick start

Use Linux or WSL, Bash, Python 3.11, Docker Compose v2 with BuildKit and wait support, and internet access for initial dependencies. Use an empty directory and free loopback ports. Before publication use the stabilization branch. After publication substitute the beta tag.

```bash
git clone -b fix/searchx-stabilization https://github.com/Pandiaraj-1/Distributed-Search-Engine.git
cd Distributed-Search-Engine
python3.11 -m venv /tmp/searchx-tests
source /tmp/searchx-tests/bin/activate
python -m pip install -r tests/requirements.txt
python -m pip check
```

Follow [DEMO.md](DEMO.md) for a synthetic crawl through to authenticated source inspection. For a standard installation [generate independent secrets](DEPLOYMENT.md#install-on-a-fresh-machine) first, then run the following in the repository root.

```bash
docker compose up -d --build --wait frontend
curl -fsS http://localhost:3000/api/health/ready
# After an approved batch has populated the index
curl -fsS 'http://localhost:3000/api/search?q=python&page=1&size=5'
docker compose stop
```

Open http://localhost:3000 while running. Empty storage can be ready. [Deployment](DEPLOYMENT.md) covers batch permissions, AI profiles, Ollama, ingestion, authenticated POST examples, port overrides and troubleshooting. See [.env.example](.env.example) for configuration names.

## Incremental crawling and indexing

Start with [Stage A and the source policy](DEPLOYMENT.md#incremental-dataset-expansion). The default and current final target is 1,000 normalized URLs, including existing pages. Use either the fresh unique constraint or the verified legacy edge guard. The following commands assume cleared preflight checks. Verify each stage before continuing.

```bash
bash crawler/status.sh 1000
bash crawler/batch.sh build
bash crawler/batch.sh broker
bash crawler/batch.sh crawl --target 1000
bash crawler/batch.sh index
bash agent_service/ingest.sh --dry-run
# Check skipped and stale counts before applying
bash agent_service/ingest.sh
bash crawler/status.sh 1000
bash crawler/batch.sh stop
```

The verified local run reached 1,000 distinct URL identities after removing fragments. It retained 47 historical variants, so the UI counts 1,047 page records. Elasticsearch and Qdrant covered those same 1,047 IDs, with 4,506 vector chunks. These data are local and excluded from Git. An empty checkout needs its own crawl. On this corpus Gemma answered one of eight topic probes with the UI's two-passage setting. More indexed pages do not guarantee an answer. See [seed weights](crawler/seeds.json) and the deployment guide for resume and monitoring commands.

## Tests and evaluation

```bash
sha256sum -c evaluation/phase63.freeze
python -m playwright install --with-deps chromium --only-shell
bash ci/verify.sh
```

Use a disposable Docker host with ports 13000, 18000 and 18001 available. CI creates fresh credentials and storage, stops its project and retains networks and volumes. Standalone pytest can skip integration cases. The full Phase 7 run passed 230 tests with zero skips or deselections.

| Frozen live Gemma 3 4B comparison | Previous | Candidate |
|---|---:|---:|
| Public strict matches | 1/6 | 2/6 |
| Synthetic strict matches | 4/6 | 5/6 |
| Correct abstentions | 7/8 | 7/8 |
| Input tokens across 20 cases | 18,053 | 7,936 |

Candidate citations had 11/11 provenance and 10/11 relevance. B7 answered noon despite conflicting timetables. Development case multi-02 regressed. Labels remain provisional. [Evaluation procedure](evaluation/README.md) · [Results and failure analysis](RAG_DIAGNOSIS.md)

## Repository guide

See [architecture](ARCHITECTURE.md) for service directories and entry points. Shared database and request policies live in `searchx_db/` and `searchx_security/`. Tests live in `tests/`, disposable orchestration in `ci/` and frozen experiments in `evaluation/`. [Progress](PROGRESS.md) and the [original implementation report](docs/IMPLEMENTATION_REPORT.md) are historical.

## Security and next steps

Keep services on loopback, tokens private and data synthetic or approved public. Crawler checks, origin restrictions, request limits and scoped tools reduce exposure. No general factual guarantee exists. **Production is blocked** pending conflict handling, independent human review, improved public performance and operational hardening. See [security controls](SECURITY.md) and [known limitations](KNOWN_LIMITATIONS.md).
