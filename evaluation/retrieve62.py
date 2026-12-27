"""Two isolated real Qdrant retrieval runs on fixed evaluation-only documents."""
import hashlib
import json
import os
from pathlib import Path
import sys

import httpx
from tokenizers import Tokenizer

from app.ingestion.documents import Page
from app.ingestion.embedding import PassageSplitter, embed
from app.ingestion.store import VectorStore
from app.ingestion.sync import sync
from app.semantic import retrieve, SearchRequest


def main():
    os.environ["QDRANT_URL"] = "http://127.0.0.1:6333"
    raw = Path("/fixture/fresh62.json").read_bytes()
    data = json.loads(raw)
    case_rows = {}
    splitter = PassageSplitter(Tokenizer.from_file("/opt/bge/tokenizer.json"))
    # Use separate new collections in the disposable network namespace.
    for group in ("public", "synthetic"):
        pages = [Page(id=d["id"], title=d["title"], content=d["text"],
                      url=d["url"], crawled_at=None)
                 for d in data["documents"] if d["corpus"] == group]
        import app.ingestion.store as storage
        storage.COLLECTION = "fresh62_" + group
        with httpx.Client(timeout=30, trust_env=False) as client:
            store = VectorStore(client)
            if client.get(store.base).status_code != 404:
                raise RuntimeError("Empty isolated collections required")
            report = sync(pages, store, splitter.split_text, embed, False)
            print(report, file=sys.stderr)
        for case in data["cases"]:
            if case["corpus"] != group:
                continue
            def find(k):
                return retrieve(SearchRequest(query=case["question"], top_k=k))
            case_rows[case["id"]] = dict(top5=[h.page_id for h in find(5)],
                                         ask=[h.model_dump(mode="json") for h in find(2)])
    print(json.dumps(dict(digest=hashlib.sha256(raw).hexdigest(), cases=case_rows)))


if __name__ == "__main__":
    main()
