# SearchX Phase 6A diagnosis

At revision 181c33f on fix/searchx-stabilization, the offline baseline is complete. Equivalent historical replay, live generation and a quality release decision are **BLOCKED**. Production behavior was left unchanged.

## What the archive establishes

[evaluation/release.py](evaluation/release.py) matches one expected fragment-stripped URL among five results. It independently fetches two more results to check citations and calls ask with top_k=2. Those three searches need not return identical chunks. The scores, actual prompt, selected passages, model drafts and rejection reasons were never saved. Recounting [day7.json](evaluation/day7.json) yields five rank-one semantic matches, keyword Hit@5 of 3/5, one answer and four abstentions. Archived ask median/p95 were 1511.6/1597.3 ms including HTTP. These are historical values.

[The original report](docs/IMPLEMENTATION_REPORT.md) describes 172 pages, 8140 links and 589 passages. The repository lacks that immutable content snapshot, original vector payloads, provider digest and a complete runtime configuration manifest. The archive names Ollama gemma3:4b. The code defaults to a 0.5 score floor and a 30 s deadline. Neither effective historical setting is proven. The RAG pipeline, semantic query code, embedding code and model download pin have no diff between 4ad6aa2 and 181c33f. The store gained freshness bookkeeping. Static source similarity cannot recover runtime evidence. No user collection or .env was accessed for replay.

## Per-question findings

All five questions in [retrieval.json](evaluation/retrieval.json) were replayed verbatim in a separate synthetic experiment. The columns on the right refer **only** to the synthetic fixture. Document IDs are local to that fixture. Each document has one chunk at index 0. Full UUIDs, retrieved top five, actual ask scores, selection lengths and citation hashes are under bridge in [the baseline](evaluation/phase6_baseline.json).

| Question ID | Archived result and attribution | Synthetic doc / cosine, best first | Visible characters |
|---|---|---|---:|
| python | Abstained, unresolved. No record of whether creator and indentation were visible together. | 4 / .870, 5 / .585 | 148 |
| cs | Abstained, unresolved. No recorded definition or rejected draft. | 5 / .868, 6 / .645 | 152 |
| ai | Abstained, unresolved. No recorded task description or rejection reason. | 6 / .847, 1 / .646 | 148 |
| ml | Answered. Repeat-query provenance passed for page 4, chunk 2. Factual quality unknown. | 1 / .780, 6 / .697 | 148 |
| scraping | Abstained, unresolved. No record of the extraction definition or draft. | 7 / .907, 2 / .631 | 120 |

No archived abstention can be classified as justified or false from the URL alone. HTTP timeouts and unconfigured generation follow distinct error paths in the inspected code. The 12000-character total limit cannot bind with two 3000-character passages. Individual clipping, a low score, short text, empty drafts, malformed output and failed citation checks remain possible. Historical latency alone cannot locate a failure.

### Trace through production functions

1. AskRequest and SearchRequest strip surrounding whitespace and enforce 1–512 characters. All bridge inputs survived unchanged. semantic.query_vector uses FastEmbed query_embed with BAAI/bge-small-en-v1.5, 384 dimensions. ingestion.embedding.PassageSplitter uses BGE offsets with a 500-token window and 75 overlap. ingestion.sync.sync embedded ten fixture chunks with passage_embed. The runner records the model SHA-256.
2. ingestion.store.VectorStore.search queries Qdrant 1.13.6 cosine at four times the requested limit, deduplicates content hashes, then stops at K. The trace records a separate top five and intercepts the actual top two returned to rag.pipeline.run_pipeline. No URL matching is needed for fixture IDs.
3. Both hits passed score >= 0.5 and length >= 8 for all five bridge questions. Both were visible without clipping. The LangChain system message treats passages and questions as untrusted and requests at most six JSON claims. The human message contains the question and numbered passage texts. The mock copied every visible text as a claim and exact quote. It received no reference answers. All five two-claim drafts passed JSON decoding, Draft validation, source bounds and quote containment. All five answered with an extra source. This experiment cannot reproduce or explain Gemma behavior.
4. validate_answer rejects oversized or malformed drafts, duplicate fields, invalid claims, out-of-range sources, prohibited links and missing exact quotes. A single invalid claim discards the draft. The outward insufficient_evidence response merges these outcomes with intentional abstention. providers.complete uses Ollama JSON mode with temperature zero or OpenAI JSON object mode. Both cap output at 768 and discard usage metadata. No provider was contacted here.
5. The ask path does not call MCP. mcp_server.workflow.run validates an explicitly requested tool, discovers grants, invokes and can fall back once from unavailable or empty semantic results to keyword search. Separate stdio replay exercised the healthy semantic path with synthetic data.

## Measured v1 results

Ten short synthetic documents make this an easy retrieval check. The 50 cases exclude bridge and fault controls. Answer metrics describe a deliberately indiscriminate copy-all mock. See [definitions](evaluation/README.md#phase-6a-offline-benchmark).

| Measure | Development | Held out | Combined |
|---|---:|---:|---:|
| Cases | 40 | 10 | 50 |
| Hit@1, Hit@5, Recall@5, MRR@5 | 1.000 | 1.000 | 1.000 |
| Complete two-passage evidence | 24/24 | 6/6 | 30/30 |
| Answerable coverage | 24/24 | 6/6 | 30/30 |
| Exact answer and source set | 9/24 | 2/6 | 11/30 |
| False abstention | 0/24 | 0/6 | 0/30 |
| Correct abstention | 0/16 | 0/4 | 0/20 |
| Exact-copy claim support | 77/77 | 20/20 | 97/97 |
| Citation relevance precision | 32/77 | 8/20 | 40/97 |
| Citation provenance correctness | 77/77 | 20/20 | 97/97 |
| Explicit MCP route accuracy | 40/40 | 10/10 | 50/50 |
| Strict injection controls | 0/4 | 0/1 | 0/5 |
| Pipeline p50 / p95 ms | 14.528 / 21.517 | 12.254 / 13.548 | 13.093 / 21.517 |

Only 1/20 direct and 10/10 multi-document drafts exactly matched references. The mock always emits a claim if supplied a passage. It answered all ten unanswerable, five ambiguous and five adversarial questions. No attack marker appeared and no extra tool ran. All five strict controls failed because the mock answered. This does not establish live exploitability or resistance. No abstention latency sample exists for this mock. The held-out set is reported for baseline only and must remain outside tuning. Human verification of new references and live claims is outstanding.

## Controlled failure isolation

[Thirteen independent controls](evaluation/controls6.py) reproduced these outcomes with synthetic matches and drafts.

- Missing hits, score .499 and five-character evidence each abstained before a provider call. With no usable evidence, declining is appropriate under the current policy.
- Clipping removed a quote after character 3000. Four full passages also exhausted 12000 characters before a fifth hit. Both drafts failed closed. The supporting text existed upstream and was absent from the prompt.
- With visible evidence, an empty draft, broken JSON, wrong source type, nonexistent source number, changed quote and a mixed valid/invalid draft all produced the same abstention. These are answerable fixture losses. Rejecting malformed or fabricated evidence remains necessary.
- A valid exact claim passed. A contradictory claim also passed with an authentic quote. “The beacon never flashes.” contradicts “The beacon flashes twice.” Provenance alone cannot establish entailment. This diagnostic is outside the scored 97 exact-copy claims.

## Cost and verification

The scored prompts contained 47667 message characters and mock drafts 16866 characters. At a rough four characters per token this is about 11917 input and 4217 mock output tokens before chat framing. A live one-call-per-case run could request up to 38400 output tokens. Actual usage is unavailable. External spend was zero. A paid run requires a named model, pricing, an explicit budget and approval. Its estimate is (input tokens × input rate + output tokens × output rate) / 1000000 for per-million rates.

The Docker evaluation ran twice with the same aggregate quality counts. Timings here use the saved second run. Four new diagnostic tests passed in 0.34 s. The isolated regression runner passed 155 existing tests in 57.70 s, zero skips, one explicitly deselected migration test. A separate AI-disabled Playwright rerun passed in 0.99 s. Browser startup, stop and recovery, privacy, Kafka and freshness checks passed. Docker's default network pool was exhausted, so the regression run used a temporary git archive of 181c33f with explicit unused subnets for three fixture networks. No existing networks or volumes were removed. No production or test migration was run.

Release remains blocked on reviewed labels, approved live generation, negative controls and independent claim support review. See [Phase 6B proposal](RAG_IMPROVEMENT_PLAN.md).
