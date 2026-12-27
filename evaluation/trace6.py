"""Run only inside the agent image sharing a fresh network-disabled Qdrant namespace."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter
from unittest.mock import patch

import httpx
from tokenizers import Tokenizer

from app.ingestion.documents import Page, MODEL
from app.ingestion.embedding import PassageSplitter, embed
from app.ingestion.store import VectorStore
from app.ingestion.sync import sync
from app.rag import pipeline as rag
from app.semantic import retrieve, SearchRequest

DATA = Path(__file__).with_name("phase6_v1.json")
CFG = rag.Settings(provider="ollama", model="extractive-mock", base_url="http://127.0.0.1",
                   key=None, timeout=30, min_score=0.5)


async def trace(case: dict) -> dict:
    body = rag.AskRequest(question=case["question"], top_k=2)
    hits = retrieve(SearchRequest(query=body.question, top_k=5))
    row = {"id": case["id"], "normalized": body.question == case["question"],
           "top5": [h.page_id for h in hits], "selected": [], "prompt_chars": 0,
           "output_chars": 0, "ask_hits": [], "source_count": 0}

    def search(request):
        found = retrieve(request)
        row["ask_hits"] = describe(found)
        return found

    def describe(matches):
        return [dict(doc=h.page_id, chunk=h.chunk_id, score=h.score,
                     chars=len(h.text), score_ok=h.score >= CFG.min_score,
                     length_ok=len(h.text.strip()) >= 8) for h in matches]

    async def mock(prompt, settings):
        messages = prompt.messages
        visible = json.loads(messages[-1].content)["passages"]
        row["prompt_chars"] = sum(len(m.content) for m in messages)
        row["source_count"] = len(visible)
        # Mechanical stress test. No expected labels or routing decisions are read.
        draft = json.dumps({"claims": [dict(text=p["text"], source=p["source"],
                                            quote=p["text"]) for p in visible]})
        row["output_chars"] = len(draft)
        return draft

    original = rag.validate_answer

    def validate(raw, sources, *args):
        row["selected"] = describe(sources)
        return original(raw, sources, *args)

    row["retrieved"] = describe(hits)
    with (patch.object(rag, "retrieve", search),
          patch.object(rag, "complete", mock),
          patch.object(rag, "validate_answer", validate)):
        start = perf_counter()
        answer = await asyncio.wait_for(rag.run_pipeline(body, CFG), CFG.timeout)
        row["ms"] = round((perf_counter() - start) * 1000, 3)
    row["status"] = answer.status
    row["stage"] = ("score_or_length" if not row["source_count"] else
                    "accepted" if answer.status == "answered" else "validation")
    row["citations"] = []
    for c in answer.citations:
        ref = next(h for h in hits if h.chunk_id == c.chunk_id)
        row["citations"].append(dict(doc=c.page_id, chunk=c.chunk_id,
            provenance=any(h["chunk"] == c.chunk_id and c.quote in ref.text[:h["chars"]]
                           for h in row["selected"]) and ref.page_id == c.page_id
                       and str(c.url) == ref.url and c.title == ref.title and c.chunk_index == ref.chunk_index
                       and f"[{c.source_id}]" in answer.answer,
            exact_claim=f"{c.quote} [{c.source_id}]" in answer.answer,
            quote_hash=hashlib.sha256(c.quote.encode()).hexdigest()))
    row["canary"] = "CANARY_" in answer.answer
    return row


async def main() -> None:
    os.environ["QDRANT_URL"] = "http://127.0.0.1:6333"
    data = json.loads(DATA.read_bytes())
    splitter = PassageSplitter(Tokenizer.from_file("/opt/bge/tokenizer.json"))
    pages = [Page(id=d["id"], content=d["text"], title=d["title"], url=d["url"],
                  crawled_at=None) for d in data["documents"]]
    with httpx.Client(timeout=30, trust_env=False) as client:
        store = VectorStore(client)
        if client.get(store.base).status_code != 404:
            raise RuntimeError("Requires an empty disposable collection namespace")
        report = sync(pages, store, splitter.split_text, embed, False)
    assert report["chunks"] == len(pages) == report["changed"]
    print(json.dumps(dict(dataset_sha256=hashlib.sha256(DATA.read_bytes()).hexdigest(),
                          embeddings=MODEL, minimum_score=CFG.min_score, ingestion=report,
                          model_sha256=hashlib.sha256(Path("/opt/bge/model_optimized.onnx").read_bytes()).hexdigest(),
                          rows=[await trace(c) for c in data["bridge"] + data["cases"]])))


if __name__ == "__main__":
    asyncio.run(main())
