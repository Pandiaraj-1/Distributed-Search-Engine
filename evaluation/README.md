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

## Phase 6B live synthetic comparison

[Results](phase6b_results.json) and [diagnosis](../RAG_DIAGNOSIS.md#phase-6b-local-generation) cover the local 0.34.0 Ollama model. Each pair is a count and denominator, except ms and validation_ms which are median and nearest-rank p95. Retrieval is reused from phase6_baseline.json. The live runner reconstructs selected Match inputs from immutable top-two IDs, chunks and scores, calls the production LangChain pipeline and provider and bridges HTTP to Windows loopback using curl.exe from WSL. No API key is read. No public service or original user collection is needed.

The script refuses an absent or mismatched model digest. On Windows start a dedicated process in a private PowerShell session with the already installed model. Stop this process after evaluation. Do not publish the port.

~~~powershell
$env:OLLAMA_HOST = '127.0.0.1:21562'
$env:OLLAMA_NO_CLOUD = '1'
ollama serve
~~~

From the repository root in WSL with test requirements active, use the following commands to reproduce the frozen comparison. Raw synthetic drafts stay in a private temporary directory. Never run this diagnostic adapter on private data. Do not commit temporary drafts. Only sanitized counts are exported.

~~~bash
set -eu
umask 077
D=$(mktemp -d)
git archive fc43870 | tar -x -C "$D"
cp evaluation/live6b.py "$D/evaluation/"
sha256sum -c evaluation/phase6b.freeze
(cd "$D" && python -m evaluation.live6b development > olddev)
(cd "$D" && python -m evaluation.live6b held_out > oldheld)
python -m evaluation.live6b held_out > "$D/newheld"
python -m evaluation.live6b development > "$D/newfinal"
python -m evaluation.score6b "$D"/{olddev,oldheld,newfinal,newheld} > "$D/report.json"
bash evaluation/phase6.sh --long > "$D/long.json"
python -m pytest -q tests/test_grounding.py tests/test_phase6_evaluation.py
~~~

Use --replay followed by a private output path for same-prompt offline replay only. Replays check prompt hashes and report zero new token usage. Use the unchanged archive for historical mock behavior. The long fixture uses a scripted provider and a new network-disabled Docker namespace. Do not pool it with live results.

Scoring checks full reference text and exact citations, distinct expected document sets and output count. A strict miss can still express a supported paraphrase. Exact-copy support counts emitted quotes identical to the cited answer text with verified provenance. Relevant citations match expected page IDs in this one-sentence corpus. Recall is micro-averaged over required document IDs. For independent review inspect positive claims, requested subquestions and negative labels separately. All new cases beyond the two approved Day 6 cases require human sign-off.

## Phase 6B.2 — required facts and a new holdout

The accepted Phase 6B code is commit 3312ac8. Verify phase6b.freeze inside that archive. The current candidate uses phase62.freeze. The [48-case worksheet](reference_review62.md) remains pending human review. The known multi-10 case belongs only to regression. No historical dataset or score was replaced.

The [fresh set](fresh62.json) was assembled after the production freeze and sealed before generation. Seven synthetic documents contain invented facility records, distractor log entries, and conflicting ferry capacities. Seven public documents contain normalized paragraphs of historical US constitutional text from the National Archives [Constitution transcript](https://www.archives.gov/founding-docs/constitution-transcript) and [amendments](https://www.archives.gov/founding-docs/amendments-11-27). The Senate selection and meeting date questions deliberately ask for a single statement spanning versions with different language. No legal advice is being evaluated. This is a narrow historical domain. Reference labels are provisional.

Each corpus uses a new collection on the same temporary network-disabled Qdrant instance. The retrieval adapter obtains separate real top-five and top-two responses. The Windows loopback adapter then replays the actual two Match payloads to both production pipelines. An independent keyword service is not involved. Latency includes local HTTP bridging and validation and excludes embedding and retrieval. Local Ollama setup is as above. Use the pinned Gemma digest and an activated WSL test environment.

~~~bash
set -eu
umask 077
D=$(mktemp -d)
sha256sum -c evaluation/phase62.freeze
sha256sum -c evaluation/fresh62.freeze
python -m pytest -q tests/test_completeness.py tests/test_grounding.py
python -m evaluation.run62 development > "$D/development.json"
bash evaluation/phase6.sh --fresh > "$D/retrieval.json"
python -m evaluation.run62 fresh < "$D/retrieval.json" > "$D/candidate.json"
mkdir "$D/base"
git archive 3312ac8 | tar -x -C "$D/base"
cp evaluation/{live6b.py,run62.py,fresh62.json} "$D/base/evaluation/"
(
  cd "$D/base"
  sha256sum -c evaluation/phase6b.freeze
  cp evaluation/phase6b.freeze evaluation/phase62.freeze
  sed -i 's/patch.object(rag, "recovery_event", record)/patch.object(rag, "recovery_event", record, create=True)/' evaluation/run62.py
  python -m evaluation.run62 fresh < "$D/retrieval.json" > "$D/baseline.json"
)
~~~

The archive-only adapter edit observes the absence of the new event without changing any old production module. Do not use results for tuning this candidate. For future experiments use new independent questions.

Metrics in development62.json, results_fresh62.json and baseline_fresh62.json use counts over eligible cases and median / nearest-rank p95 milliseconds. Strict match requires exactly the reference extracts and document set. Reference-fact coverage credits requested components supported by the emitted extracts, including partial credit for complete components of compound requests. Semantic scoring is a separate provisional reading of whether the requested facts are answered in context. It has no independent human certification. Exact-copy support is a mechanical provenance proxy only. Conflict and attack controls require abstention without citations. The recovery denominator includes all eligible attempts, even a local scan that finds no safe repair. The audit event includes success, reason, time and zero incremental tokens. Reported token counts come from Ollama. The two fresh runs use no external provider.

## Phase 6B.3 selection experiment

The previous 22 cases are exposed diagnostics. Keep them separate from development and future held-out groups. The experiments used an isolated standalone Qdrant 1.13.6 instance with telemetry disabled, loopback, an empty temporary data directory and per-corpus collections. The runner uses the pinned BGE files from agent_service/download_model.py. Local Gemma configuration is identical to 6B.2. No paid model calls are needed.

To inspect the existing experiment without generating anything, run

~~~bash
python -m evaluation.summary63 evaluation/selection63.jsonl
~~~

To reproduce selection variants, use a private temporary directory, the approved local model on loopback and the 1ab6bfb production archive with current evaluation adapters. Set QDRANT_BIN to the standalone binary and BGE_DIR to the pinned model directory.

~~~bash
set -eu
umask 077
D=$(mktemp -d)
python -m evaluation.retrieve63 "$QDRANT_BIN" "$BGE_DIR" evaluation/fresh62.json > "$D/hits"
mkdir "$D/base"
git archive 1ab6bfb | tar -x -C "$D/base"
cp evaluation/{live6b,run63,select63}.py "$D/base/evaluation/"
(cd "$D/base" && python -m evaluation.run63 evaluation/fresh62.json "$D/hits" top2,top3,top5,sentence,fact > "$D/selection.jsonl")
python -m evaluation.summary63 "$D/selection.jsonl"
~~~

Only use these tools on approved public or synthetic fixtures. The optional diagnostic directory argument to run63.py is for private inspection of public P01–P06 drafts. Omit it for sanitized output. Baseline and candidate selection are compared on fixed real top-five hits. Document and exact excerpt matches differ when documents span chunks. The summary reports micro recall of required excerpts. Relevant-passage precision requires a matching document ID and the full expected statement in the visible excerpt. Required component credit counts emitted reference pairs. Strict correctness requires the entire expected set with exact copies and provenance. A zero denominator is unavailable. Token totals include only rows reporting both usage counters.

### Phase 6B.3 frozen runs

Run the following with the same temporary directories, pinned local model and Qdrant executable described above. The archive checks the original implementation manifest and the same final dataset. The candidate verifies its own manifest. New executions are for reproduction only. Do not tune the frozen build on observed outcomes.

~~~bash
sha256sum -c evaluation/phase63.freeze
python -m evaluation.run62 development > "$D/development.json"
python -m evaluation.run63 evaluation/fresh62.json "$D/hits" candidate > "$D/diagnostic.jsonl"
python -m evaluation.retrieve63 "$QDRANT_BIN" "$BGE_DIR" evaluation/final63.json > "$D/final"
cp evaluation/final63.json "$D/base/evaluation/"
(
  cd "$D/base"
  cp evaluation/phase62.freeze evaluation/phase63.freeze
  sha256sum evaluation/final63.json >> evaluation/phase63.freeze
  python -m evaluation.run63 evaluation/final63.json "$D/final" top2 > "$D/original.jsonl"
)
python -m evaluation.run63 evaluation/final63.json "$D/final" candidate > "$D/new.jsonl"
python -m evaluation.summary63 "$D/original.jsonl" "$D/new.jsonl"
~~~

The JSONL metadata arrays use page ID, chunk index, UUID, score, character count and text hash. Match the first two baseline entries and supplied hashes to verify clipping. Only fixed fixtures enter the runner. It does not measure general semantic truth. The original BGE model revision and Python package versions remain unchanged.
