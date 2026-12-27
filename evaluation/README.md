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
