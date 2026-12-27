"""Opt-in local retrieval probe. No model generation or writes."""
import json
import os
from pathlib import Path
from urllib.parse import urldefrag

import httpx

from dotenv import dotenv_values


def main() -> None:
    root = Path(__file__).resolve().parent
    cases = json.loads((root / "retrieval.json").read_text())
    settings = dotenv_values(root.parent / ".env", interpolate=False)
    token = os.getenv("SEARCHX_AI_TOKEN") or settings.get("SEARCHX_AI_TOKEN")
    if not token:
        raise SystemExit("Set SEARCHX_AI_TOKEN before running this local probe.")
    ranks = []
    with httpx.Client(base_url="http://127.0.0.1:8001", timeout=20, trust_env=False,
                      headers={"Authorization": "Bearer " + token}) as client:
        for case in cases:
            response = client.post("/ai/semantic-search", json={"query": case["question"], "top_k": 5})
            hits = response.raise_for_status().json()["results"]
            rank = next((i for i, hit in enumerate(hits, 1)
                         if urldefrag(hit["url"]).url == case["source"]), None)
            ranks.append(rank)
            print(case["id"], rank or "miss")
    print(f"Hit@5 {sum(bool(rank) for rank in ranks)}/{len(cases)}")
    print(f"MRR@5 {sum(1 / rank for rank in ranks if rank) / len(cases):.3f}")


if __name__ == "__main__":
    main()
