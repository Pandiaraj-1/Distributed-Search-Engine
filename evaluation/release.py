"""Opt-in Day 7 benchmark against the local public corpus and local Ollama."""
import asyncio
import json
import math
import os
import statistics
from pathlib import Path
from time import perf_counter
from unittest.mock import patch
from urllib.parse import urldefrag

import httpx
from dotenv import dotenv_values

from mcp_server.client import connect
from mcp_server.workflow import run

ROOT = Path(__file__).resolve().parents[1]
CASES = json.loads((ROOT / "evaluation/retrieval.json").read_text())


def rank(hits: list[dict], source: str) -> int | None:
    return next((n for n, item in enumerate(hits[:5], 1)
                 if urldefrag(item["url"]).url == source), None)


def metrics(rows: list[dict], key: str) -> dict:
    ranks = [row[key] for row in rows]
    return {"hit_at_5": sum(bool(n) for n in ranks),
            "mrr_at_5": round(statistics.mean(1 / n if n else 0 for n in ranks), 3)}


def verify(answer: dict, evidence: list[dict], expected: str) -> list[dict]:
    checks = []
    for cite in answer["citations"]:
        matches = [hit for hit in evidence if all(
            hit[k] == cite[k] for k in ("page_id", "chunk_id", "chunk_index", "url", "title")
        )]
        checks.append({
            "page": cite["page_id"], "chunk": cite["chunk_index"],
            "label_match": urldefrag(cite["url"]).url == expected,
            "quote_match": bool(cite["quote"].strip()) and any(
                cite["quote"] in hit["text"].strip()[:3000] for hit in matches),
            "inline": f'[{cite["source_id"]}]' in answer["answer"],
        })
    return checks


def summary(times: list[float]) -> dict:
    return {"n": len(times), "median_ms": round(statistics.median(times), 1),
            "p95_ms": sorted(times)[math.ceil(.95 * len(times)) - 1]}


def benchmark(config: dict) -> list[dict]:
    ai = {"Authorization": "Bearer " + config["SEARCHX_AI_TOKEN"]}
    mcp = {"Authorization": "Bearer " + config["SEARCHX_MCP_TOKEN"]}
    rows = []
    with httpx.Client(timeout=130, trust_env=False) as client:
        for case in CASES:
            row = {"id": case["id"]}
            for name, path, headers, kwargs in [
                ("keyword", "8000/readonly/search", mcp, {"params": {"q": case["question"], "size": 5}}),
                ("semantic", "8001/ai/semantic-search", ai, {"json": {"query": case["question"], "top_k": 5}}),
                ("ask", "8001/api/ai/ask", ai, {"json": {"question": case["question"], "top_k": 2}}),
            ]:
                start = perf_counter()
                response = client.request("GET" if name == "keyword" else "POST",
                                          "http://127.0.0.1:" + path, headers=headers, **kwargs)
                row[name + "_ms"] = round((perf_counter() - start) * 1000, 1)
                data = response.raise_for_status().json()
                if name == "ask":
                    row["status"] = data["status"]
                    row["citations"] = verify(data, evidence, case["source"])
                else:
                    row[name] = rank(data["results"], case["source"])
                if name == "semantic":
                    # Repeat the exact UI retrieval width for independent quote checking.
                    evidence = client.post("http://127.0.0.1:8001/ai/semantic-search", headers=ai,
                                           json={"query": case["question"], "top_k": 2}
                                           ).raise_for_status().json()["results"]
            rows.append(row)
    return rows


async def routing() -> list[dict]:
    q = {"query": "machine learning", "limit": 1}
    rows = []
    for outage in (False, True):
        with patch.dict(os.environ, {"SEARCHX_AGENT_URL": "http://127.0.0.1:1" if outage
                                    else "http://127.0.0.1:8001"}):
            async with connect() as session:
                cases = [("semantic_search", q, ["semantic_search", "keyword_search"], None)] if outage else [
                    ("keyword_search", q, ["keyword_search"], None),
                    ("semantic_search", q, ["semantic_search"], None),
                    ("get_document", {"page_id": 4}, ["get_document"], None),
                    ("get_index_stats", {}, ["get_index_stats"], None),
                    ("get_document", {"page_id": -1}, [], "invalid_arguments"),
                    ("unknown", {}, [], "unknown_tool"),
                ]
                for tool, args, expected, error in cases:
                    start = perf_counter()
                    state = await run(session, tool, args)
                    correct = state.get("attempted") == expected and state.get("error") == error
                    rows.append({"requested": tool, "expected": expected, "expected_error": error,
                                 "actual": state.get("attempted"), "error": state.get("error"),
                                 "correct": correct, "ms": round((perf_counter()-start)*1000, 1)})
    return rows


def main() -> None:
    config = dotenv_values(ROOT / ".env", interpolate=False)
    if config.get("LLM_PROVIDER") != "ollama":
        raise SystemExit("This run requires the local Ollama setup")
    rows = benchmark(config)
    with patch.dict(os.environ, {"SEARCHX_API_URL": "http://127.0.0.1:8000",
                                "SEARCHX_MCP_TOKEN": config["SEARCHX_MCP_TOKEN"],
                                "SEARCHX_MCP_TOOLS": config["SEARCHX_MCP_TOOLS"]}):
        tools = asyncio.run(routing())
    print(json.dumps({"model": config["LLM_MODEL"], "cases": rows,
                      "retrieval": {k: metrics(rows, k) for k in ("keyword", "semantic")},
                      "latency": {k: summary([r[k + "_ms"] for r in rows])
                                  for k in ("keyword", "semantic", "ask")},
                      "routes": tools, "correct_routes": sum(r["correct"] for r in tools)}, indent=2))


if __name__ == "__main__":
    main()
