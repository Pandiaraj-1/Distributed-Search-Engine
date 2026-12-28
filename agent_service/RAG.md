# Cited answers with LangChain

**Authentication required.** Define the Bash function `ai_header` from [SECURITY.md](../SECURITY.md) in this shell before running the examples. The AI token is separate from provider credentials.

The isolated agent accepts `POST /api/ai/ask` on port 8001. CLI clients can use the direct loopback agent port. Browser clients use the same-origin Nginx /api/ai/ask route. Keyword search on port 8000 has no dependency on LangChain, Qdrant or an LLM.

## Enable generation

Use the existing [semantic search setup](README.md) to populate Qdrant once. Reuse the same AI project so its vector volume is available. The default configuration leaves generation disabled. Choose a provider in your local, ignored root `.env` or export variables in the shell. Do not commit secrets or print the resolved Compose configuration.

For a running Ollama server with an installed chat model, for example:

```bash
export LLM_PROVIDER=ollama
export LLM_MODEL=llama3.2:3b
export LLM_BASE_URL=http://host.docker.internal:11434
```

The URL must be reachable from the agent container. Docker Desktop provides host.docker.internal in typical setups. On other hosts use a reachable private address. Keep the Ollama server private. The adapter posts to /api/chat and never forwards an API key.

For an approved OpenAI or compatible HTTPS Chat Completions endpoint:

```bash
export LLM_PROVIDER=openai
export LLM_MODEL=gpt-4o-mini
export LLM_BASE_URL=https://api.openai.com/v1
read -rs -p "Provider key " LLM_API_KEY
export LLM_API_KEY
```

Choose a model available to your account that supports JSON mode and max_completion_tokens. The adapter appends /chat/completions. Only use a trusted endpoint because it receives the configured bearer token, question and selected passage text. Hosted calls may incur charges. Changing providers does not require re-embedding.

From the repository root, apply configuration only to the optional services:

```bash
# When using the separate agent with the web UI, first set SEARCHX_AGENT_NETWORK as in DEPLOYMENT.md at the repository root.
docker compose -p searchx-day1 -f docker-compose.yml -f docker-compose.agent-network.yml --profile ai up -d --build --wait agent_service
ai_header | curl -fsS -H @- http://127.0.0.1:8001/ai/health
ai_header | curl -sS -H @- http://127.0.0.1:8001/api/ai/ask \
  -H 'Content-Type: application/json' \
  -d '{"question":"What is machine learning?","top_k":5}'
```

Health checks Qdrant readiness only. To disable generation, clear LLM_PROVIDER and LLM_API_KEY in the environment and local configuration, then recreate the agent using the command above. Existing keyword and semantic searches continue independently.

## From a question to a citation

1. **Validate.** [AskRequest](app/rag/pipeline.py) trims the question, accepts 1–512 characters and limits top_k to 1–8 (default 5). Clients cannot supply passages, provider settings or source IDs.
2. **Retrieve.** [retrieve](app/semantic.py) embeds the question locally with the same FastEmbed model used during ingestion. [VectorStore.search](app/ingestion/store.py) queries Qdrant for cosine neighbors and collapses duplicate passage hashes. The ask route runs this synchronous work off the event loop.
3. **Select evidence.** Discard scores below RAG_MIN_SCORE (default 0.5, valid range −1 to 1). This starting threshold is uncalibrated. Drop text shorter than eight characters. Send up to 3,000 characters per passage and 12,000 total. Empty evidence bypasses generation.
4. **Generate.** A LangChain ChatPromptTemplate places instructions in the system message. The human message holds JSON with the question and numbered text only. Treat the corpus as untrusted. A RunnableLambda invokes the [configured provider](app/rag/providers.py) once with a 768-token output budget. There are no tools or autonomous actions.
5. **Verify.** A second runnable parses up to six structured claims. Each must identify an in-range passage and quote 8–400 characters verbatim from the exact excerpt supplied. The server creates inline citation labels and resolves page, chunk, title and URL from that request's retrieved records. An invalid claim rejects the whole draft. Numbers in the answer follow claim order, so one chunk can support multiple citations.

Phase 6B requires a complete English sentence ending in a period. The verifier renders the original cited text. It accepts an exact copy or a narrow terminal frequency equivalence. Free paraphrases generally abstain. A conservative veto checks obvious conflicts, question anchors, requested attributes and compound coverage. Any rejected claim or verification exception rejects the entire draft. These heuristics can miss incomplete answers or reject good ones. Neither passage truth nor general entailment is guaranteed. The minimum score stays at 0.5 by default. Diagnostic audit events contain fixed reason codes only. Public response fields and HTTP status handling are unchanged. See [measured limitations](../RAG_DIAGNOSIS.md#phase-6b-local-generation).
6. **Respond.** A successful response contains status, answer and citations. Each citation has source_id, page_id, chunk_id, chunk_index, title, url and quote. Render strings as plain text. Use only the returned citations array for links.

The checks establish provenance and quote membership. They cannot prove a generated paraphrase follows logically from its quote. Review grounding quality separately. Bearer authentication is shared by role, without per-user accounts. Only index approved public data, keep loopback binding and avoid sending private questions to hosted providers.

## Outcomes and time limits

| HTTP | Meaning |
| --- | --- |
| 200 answered | Each claim has a verified citation. |
| 200 insufficient_evidence | No qualifying evidence, model abstention, malformed draft or unverified citation. Citations are empty. |
| 401 / 403 | Missing credential or insufficient permission. |
| 413 / 429 | Oversized request or exhausted request budget. |
| 422 | Invalid question, limit or unexpected field. |
| 503 | Missing configuration, unavailable retrieval, upstream HTTP failure or invalid provider envelope. |
| 504 | Retrieval or generation timed out. |

RAG_TIMEOUT_SECONDS bounds the combined retrieval and generation wait (default 30, greater than 0 and at most 120). Qdrant also has a five-second HTTP timeout. A timed-out request can leave a local embedding thread finishing in the background. The service makes no automatic model retries.

## Test without a model account

```bash
python -m pip install -r tests/requirements.txt
python -m pytest -q tests/test_day3.py
```

The tests mock retrieval and generation or intercept provider HTTP calls. They require no model credentials or live vector database. The full browser and live keyword regression commands are in [PROGRESS.md](../PROGRESS.md).

## Phase 6B.2 — compound questions

The [coverage module](app/rag/coverage.py) identifies English question parts and checks for distinguishing subjects and requested attributes in verified sentences. The pipeline can perform one local repair using only complete sentences from already selected passages. It never calls the provider again or changes authentication, evidence thresholds or the response schema. A repair must pass all grounding checks again. The same RAG_TIMEOUT_SECONDS deadline covers the operation. Recovery audit events report only fixed reasons, success, elapsed milliseconds and zero added tokens. A diagnostic rejection may precede a successful recovery. Treat completeness as a best-effort guard.

## Phase 6B.3 — long evidence

The ask pipeline fetches max(5, top_k) candidates, bounded at eight. The semantic endpoint itself is unchanged. Requests for fewer than five passages can select complete sentences when eligible passages exceed 400 characters. The selector cycles through requested components, ranks by shared terms with length normalization and cosine as a tie-breaker, and returns at most top_k excerpts of at most 400 characters. It skips leading fragments of later chunks. Short passages, wider requests and empty candidate sets retain the bounded whole-passage path. Score, global and per-passage limits still apply.

The verifier checks exact quote membership, original chunk identity, statement shape, relevance and coverage. Accepted answers receive an additional check against original eligible passages. A short prompt cannot bypass the original-pool conflict check. Rule-based polarity, quantities and attribute signals are incomplete. In the frozen evaluation the system failed to resolve two different departure times. Never rely on the answer without reading the cited documents. The API response, access controls and maximum one local repair are unchanged.
