"""Separate synthetic stress corpus. Run in the network-disabled Phase 6 container."""
import asyncio
import json
import os
from unittest.mock import patch

import httpx
from tokenizers import Tokenizer

from app.ingestion.documents import Page
from app.ingestion.embedding import PassageSplitter, embed
from app.ingestion.store import VectorStore
from app.ingestion.sync import sync
from app.rag import pipeline as rag
from app.semantic import retrieve, SearchRequest

FACTS = [
    ("West station", "The West station opened in 2011.", "The West station has eight platforms."),
    ("East station", "The East station opened in 2014.", "The East station has five platforms."),
    ("Harbor register", "The north beacon flashes twice.", "The ferry sails at noon."),
    ("Harbor amendment", "The north beacon never flashes.", "The ferry carries thirty passengers."),
]
CASES = [
    ("When did the West station open?", [(1, 1)], "answered"),
    ("How many platforms does the East station have?", [(2, 2)], "answered"),
    ("When did the West station open and how many platforms does it have?",
     [(1, 1), (1, 2)], "answered"),
    ("How often does the north beacon flash?", [(3, 1), (4, 1)], "insufficient_evidence"),
]


def pages():
    for i, (title, first, last) in enumerate(FACTS, 1):
        notes = [f"Survey entry {n} records {title} maintenance, signage and public access."
                 for n in range(62)]
        notes.insert(2, first)
        notes.insert(60, last)
        yield Page(id=i, url=f"https://example.org/long/{i}", title=title,
                   content=" ".join(notes), crawled_at=None)


async def main():
    os.environ["QDRANT_URL"] = "http://127.0.0.1:6333"
    splitter = PassageSplitter(Tokenizer.from_file("/opt/bge/tokenizer.json"))
    with httpx.Client(timeout=30, trust_env=False) as client:
        store = VectorStore(client)
        if client.get(store.base).status_code != 404:
            raise RuntimeError("Disposable empty Qdrant required")
        report = sync(pages(), store, splitter.split_text, embed, False)
    cfg = rag.Settings(provider="ollama", model="fixture", base_url="http://127.0.0.1",
                       key=None, timeout=30, min_score=.5)
    rows = []
    for q, expected, status in CASES:
        hits = retrieve(SearchRequest(query=q, top_k=5))
        facts = [FACTS[i-1][j] for i,j in expected]
        found = [any(f in h.text for h in hits) for f in facts]

        async def draft(prompt, settings):
            passages = json.loads(prompt.messages[-1].content)["passages"]
            claims = []
            for fact in facts:
                p = next((p for p in passages if fact in p["text"]), None)
                if p:
                    claims.append(dict(source=p["source"], quote=fact, text=fact))
            return json.dumps({"claims":claims})

        with patch.object(rag, "complete", draft):
            result = await rag.run_pipeline(rag.AskRequest(question=q, top_k=2), cfg)
        rows.append(dict(expected=status, status=result.status, found_at_5=found,
                         chunks=[[h.page_id,h.chunk_index] for h in hits],
                         correct=result.status==status and (not result.citations or
                            {c.quote for c in result.citations} == set(facts))))
    print(json.dumps(dict(ingestion=report, rows=rows), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
