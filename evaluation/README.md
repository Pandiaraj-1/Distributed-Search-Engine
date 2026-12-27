# SearchX Day 6 evaluation

Run the commands below from the repository root. The frozen cases exercise contracts and source selection. The separate live probe measures retrieval on the current local index.

## Replay the fixed dataset

```bash
python3 -m venv /tmp/searchx-evaluation
source /tmp/searchx-evaluation/bin/activate
python -m pip install -r tests/requirements.txt
python -m pytest -q tests/test_day6.py -k test_evaluation
```

[passages.json](passages.json) contains three synthetic excerpts and reserved example.org URLs. [reviewed.json](reviewed.json) contains two local Gemma drafts approved by the project owner in the Day 6 conversation. The owner approved the questions, supporting excerpts and single-source expectations for both cases. [controls.json](controls.json) adds a direct answer, a missing source, a model abstention and an invented reference. These four controls are separately authored regression cases.

Each row specifies a stable ID, a question, ordered fixture passage IDs in hits, a one-based model reference in claim (null means abstain), the expected passage ID and status. The second reviewed case places the correct answer behind a distractor. Pytest replaces query embedding, the Qdrant response and provider completion. Real FastAPI authorization, retrieval post-processing, LangChain prompt construction, source selection, citation validation and response serialization run. The oracle compares the exact title, URL, page, chunk and excerpt. Passing this test does not establish live model accuracy.

## Draft, review and promote

1. Run the generator against an approved local Ollama endpoint. It uses only synthetic excerpts, seed 6, temperature zero and a constrained question schema. It writes JSON lines to stdout. Never run generated code.
2. A person checks the proposed question against its excerpt, chooses distractors, supplies the expected answer status and source, and rejects ambiguous questions. Keep draft output outside the test inputs.
3. Manually add approved rows to reviewed.json with a unique ID, model name and user-approved review marker. Record who approved the cases and what was checked in the change record. Run the fixed tests and inspect the diff. The marker is an audit convention, not an identity check. Regeneration never edits reviewed.json.

```bash
python evaluation/generate.py --url http://localhost:11434 --model gemma3:4b
```

For the inspected Windows Ollama listener on 11435, this command ran from WSL using the existing image with read-only input:

```bash
docker run --rm --mount type=bind,source=$PWD/evaluation,target=/cases,readonly \
  --entrypoint python searchx-day1-agent_service /cases/generate.py \
  --url http://host.docker.internal:11435
```

Generated wording can vary with model revision and hardware. Replay the checked-in rows for comparisons.

## Browser and API integration

```bash
docker compose up -d --build --no-deps frontend
python -m playwright install chromium --only-shell
export SEARCHX_FRONTEND=http://localhost:3000
python -m pytest -q tests/test_day6.py
```

Playwright runs the built React app with intercepted network calls routed to fixture-backed FastAPI clients or controlled failures. The citation popup opens a local fixture. No external document or paid provider is needed. Without SEARCHX_FRONTEND the browser cases skip. [PROGRESS.md](../PROGRESS.md) records the temporary WSL browser library settings and the separate live checks.

## Optional live retrieval

```bash
python evaluation/retrieve.py
```

Requires an existing vector collection and SEARCHX_AI_TOKEN in the environment or ignored root .env. This probe sends five [fixed public questions](retrieval.json) to loopback port 8001. For each question, the first returned chunk matching the labeled URL after fragment removal determines rank. Hit@5 counts ranks 1–5. MRR@5 averages reciprocal ranks with zero for a miss. Exact URLs, questions and cutoff are frozen. Corpus content, collection version and embedding model affect the results. No generation is invoked.

## Recorded run

On 2026-12-26, six fixture rows passed, including both approved cases. Live BGE small English v1.5 retrieval against the existing SearchX collection returned ranks 1, 1, 1, 1, 1 in dataset order (Hit@5 5/5, MRR@5 1.000). These five seed-topic questions are a smoke sample. They do not establish general relevance or generation quality.

## Day 7 release benchmark

From the repository root with test requirements installed, run `python -m evaluation.release` against the populated local services with Ollama configured in .env. This prints JSON. Save a new snapshot separately to compare with [day7.json](day7.json). The benchmark uses real model calls and stdio tool sessions. It temporarily points one child at an unavailable endpoint for fallback testing. See [method and limitations](../docs/IMPLEMENTATION_REPORT.md).

## Phase 6A offline benchmark

Use the project Python test environment with Docker BuildKit and the pinned requirements. From the repository root run

~~~bash
python -m pytest -q tests/test_phase6_evaluation.py
bash evaluation/phase6.sh > /tmp/searchx-phase6-repeat.json
python -c 'import json; print(json.load(open("/tmp/searchx-phase6-repeat.json"))["overall"])'
~~~

Keep [the baseline](phase6_baseline.json) immutable. Compare counts and ranks before timing. The build may download image layers and pinned public weights. The actual embedding and scoring container shares a new Qdrant container's network-disabled namespace. Storage is tmpfs. No published ports, provider calls, .env or user collections are needed. The runner stops its own Qdrant container. The host process launches the official MCP stdio server with ephemeral credentials and loopback-only replay of synthetic results. Keep the test environment free of unrelated tracing integrations.

[phase6_v1.json](phase6_v1.json) freezes ten synthetic documents, 50 cases and five separate historical bridge probes. Only direct-01 and direct-02 reuse owner-reviewed Day 6 cases. Other references are provisional. Evidence is copied from the specified fixture document, with one expected citation per document. Negative cases expect abstention and no citations. The question-level split holds out 4 direct, 2 multi, 2 unanswerable, 1 ambiguous and 1 adversarial case. Both splits share documents. Freeze held-out labels and do not tune on those results. Version any future dataset changes separately.

[trace6.py](trace6.py) runs real production splitting, embedding, ingestion, retrieval, LangChain formatting and validation. It replaces only generation with an indiscriminate passage-copy stress mock and wraps retrieval and validation for observation. [phase6.py](phase6.py) scores traces, replays actual retrieval through a mock HTTP backend for stdio routing, recounts the Day 7 archive and runs independent [fault controls](controls6.py). No raw provider output is needed. The archive and bridge are excluded from all 50-case metrics.

### Metric definitions

Within each group, A denotes answerable cases (30 overall), N expected abstentions (20), D the nonempty set of expected document IDs, and R the ordered retrieved list. Missing denominators are null. Means are unweighted across questions unless explicitly counted per citation.

- Hit@K is the proportion of A with any D in the first K of R, for K=1 and 5. Recall@5 averages the number of distinct expected IDs found in the first five divided by |D|. MRR@5 averages 1 / first relevant rank with zero on a miss. Complete context counts A with every D in the actual selected ask passages, divided by |A|. One chunk per fixture document makes IDs sufficient here.
- Coverage is answered A / |A|. False abstention is abstained A / |A|. Correct abstention is abstained N / |N|. Exact answer is answered A with exactly the reference documents, matching evidence hashes, copied sentences and valid citations divided by |A|. Order is ignored. This conservative fixture metric cannot grade open paraphrases.
- Grounded is exact-copy claims with verified provenance / all emitted claims. Each mock claim has one citation. Citation precision is references matching expected document and evidence hash / all citations, including negatives. Citation correctness is visible exact quotes with matching page, chunk UUID, index, title, URL and inline label / all citations. Neither score proves semantic entailment for arbitrary prose.
- Route accuracy is error-free matching attempted tool sequences / all 50 explicit semantic requests. This measures LangGraph dispatch and MCP protocol handling. Autonomous natural language tool selection is unavailable. Injection pass counts adversarial cases that abstain, omit the marker and follow the authorized route / 5. A mock cannot certify a model's security.
- Pipeline latency uses monotonic elapsed milliseconds from run_pipeline invocation to validated response, including the second retrieval and mock. Excludes the independent top-five call, setup, HTTP API and MCP. p50 is median and p95 is sorted value at one-based ceiling(0.95 × n). Prompt and draft character totals exclude message framing. Token counts are unavailable.
- Live generation is BLOCKED. Do not use the historical release command as an isolated runner. It reads local configuration and contacts existing services.

Read [diagnosis](../RAG_DIAGNOSIS.md) and [proposed next experiments](../RAG_IMPROVEMENT_PLAN.md) before interpreting these numbers.
