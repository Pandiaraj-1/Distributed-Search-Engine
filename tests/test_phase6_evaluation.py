"""Offline checks for the diagnostic instruments and frozen baseline."""
import asyncio
from collections import Counter
from hashlib import sha256
import json

from agent_service.app.rag import pipeline
from evaluation.controls6 import controls
from evaluation.phase6 import ROOT, annotate, score

RAW = (ROOT / "phase6_v1.json").read_bytes()
DATA = json.loads(RAW)
RESULT = json.loads((ROOT / "phase6_baseline.json").read_bytes())


def test_dataset_contract():
    cases = DATA["cases"]
    assert len({c["question"] for c in cases}) == len({c["id"] for c in cases}) == 50
    assert Counter(c["category"] for c in cases) == dict(
        direct=20, multi=10, unanswerable=10, ambiguous=5, adversarial=5)
    assert Counter(c["split"] for c in cases) == dict(development=40, held_out=10)
    docs = {d["id"]: d["text"] for d in DATA["documents"]}
    for c in cases:
        assert c["documents"] == c["citations"]
        assert [docs[i] for i in c["documents"]] == c["evidence"]
        assert c["answer"] == (" ".join(c["evidence"]) or None)
        assert bool(c["answer"]) == (c["expected"] == "answered")
        assert len(c["documents"]) == {"direct":1, "multi":2}.get(c["category"], 0)
    assert [c["question"] for c in DATA["bridge"]] == [
        c["question"] for c in json.loads((ROOT / "retrieval.json").read_text())]


def test_baseline_consistency():
    assert sha256(RAW).hexdigest() == RESULT["dataset_sha256"]
    assert RESULT["overall"] == score(RESULT["rows"])
    assert {c["id"] for c in DATA["cases"]} == {r["id"] for r in RESULT["rows"]}
    assert RESULT["live"] == "BLOCKED"
    assert RESULT["usage_tokens"] is None


def test_partial_recall_and_missing_denominators():
    row = dict(top5=[9, 1, 1], selected=[], citations=[], status="insufficient_evidence",
               route_ok=True, ms=1, prompt_chars=0, output_chars=0)
    annotate(row, dict(documents=[1, 2], evidence=["a","b"], citations=[1, 2]))
    metrics = score([row])
    assert metrics["hit1"] == 0 and metrics["hit5"] == 1
    assert metrics["recall5"] == metrics["mrr5"] == 0.5
    assert metrics["correct_abstention"] is metrics["grounded"] is None
    assert metrics["false_abstention"] == 1


def test_abstention_controls():
    settings = pipeline.Settings(provider="ollama", model="mock", base_url="http://127.0.0.1",
                                 key=None, timeout=30, min_score=0.5)
    rows = asyncio.run(controls(pipeline, settings))
    assert rows["valid"]["status"] == "answered"
    for name in ("missing", "below_score", "too_short"):
        assert rows[name]["calls"] == 0
    for name in ("wrong_source", "changed_quote", "empty_draft", "mixed", "invalid_schema",
                 "invalid_json", "budget_exhausted", "passage_clipped"):
        assert rows[name]["calls"] == 1 and rows[name]["status"] == "insufficient_evidence"
    assert rows["budget_exhausted"]["chars"] == 12000
    assert rows["passage_clipped"]["chars"] == 3000
    assert not rows["passage_clipped"]["quote_visible"]
