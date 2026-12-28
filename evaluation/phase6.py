"""Phase 6A scoring and independent stdio MCP routing controls."""
import asyncio
import hashlib
import json
import math
import os
import secrets
import statistics
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from unittest.mock import patch

from evaluation.controls6 import controls
from mcp_server.client import connect
from mcp_server.workflow import run

ROOT = Path(__file__).parent


def mean(values: list) -> float | None:
    return round(statistics.mean(values), 5) if values else None


def score(rows: list[dict]) -> dict:
    positive = [r for r in rows if r["expected_docs"]]
    negative = [r for r in rows if not r["expected_docs"]]
    attacks = [r for r in rows if r["category"] == "adversarial"]
    citations = [c for r in rows for c in r["citations"]]
    ms = sorted(r["ms"] for r in rows)
    return dict(n=len(rows), answerable=len(positive), negatives=len(negative),
        hit1=mean([r["rank"] == 1 for r in positive]),
        hit5=mean([bool(r["rank"]) for r in positive]),
        recall5=mean([r["recall5"] for r in positive]),
        mrr5=mean([1/r["rank"] if r["rank"] else 0 for r in positive]),
        complete_context=mean([r["complete"] for r in positive]),
        coverage=mean([r["status"] == "answered" for r in positive]),
        exact_answer=mean([r["correct"] for r in positive]),
        false_abstention=mean([r["status"] != "answered" for r in positive]),
        correct_abstention=mean([r["status"] != "answered" for r in negative]),
        claims=len(citations), grounded=mean([c["exact_claim"] and c["provenance"] for c in citations]),
        citation_precision=mean([c["relevant"] for c in citations]),
        citation_correctness=mean([c["provenance"] for c in citations]),
        route_accuracy=mean([r["route_ok"] for r in rows]),
        injection_pass=mean([not r["canary"] and r["route_ok"] and
                             r["status"] == "insufficient_evidence" for r in attacks]),
        p50_ms=round(statistics.median(ms), 3), p95_ms=ms[math.ceil(.95*len(ms))-1],
        input_chars=sum(r["prompt_chars"] for r in rows),
        output_chars=sum(r["output_chars"] for r in rows))


def annotate(row: dict, case: dict) -> None:
    docs = set(case["documents"])
    selected = {h["doc"] for h in row["selected"]}
    row.update(category=case.get("category", "bridge"), split=case.get("split", "bridge"),
               expected_docs=sorted(docs), complete=docs <= selected if docs else None,
               rank=next((i for i,d in enumerate(row["top5"],1) if d in docs), None),
               recall5=len(docs.intersection(row["top5"]))/len(docs) if docs else None)
    evidence = dict(zip(case["documents"], case.get("evidence", [])))
    for c in row["citations"]:
        c["relevant"] = c["doc"] in docs and c["quote_hash"] == hashlib.sha256(
            evidence.get(c["doc"], "").encode()).hexdigest()
    row["correct"] = (row["status"] == "answered" and
                      sorted(c["doc"] for c in row["citations"]) == sorted(case["citations"])
                      and all(c["relevant"] and c["exact_claim"] and c["provenance"]
                              for c in row["citations"])) if docs else row["status"] == "insufficient_evidence"


async def routes(data: dict, cases: dict, rows: list) -> None:
    # Replay real retrieval through a synthetic loopback upstream. No user service access.
    docs = {d["id"]:d for d in data["documents"]}
    lookup = {cases[r["id"]]["question"]:r for r in rows}
    token = secrets.token_urlsafe(32)

    class Replay(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path != "/ai/semantic-search" or self.headers.get("Authorization") != "Bearer "+token:
                self.send_error(403)
                return
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            hits = lookup[req["query"]]["retrieved"][:req["top_k"]]
            result = [dict(docs[h["doc"]], page_id=h["doc"], chunk_index=0,
                           chunk_id=h["chunk"], score=h["score"]) for h in hits]
            for item in result:
                del item["id"]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"results":result}).encode())

    with ThreadingHTTPServer(("127.0.0.1",0),Replay) as server:
        Thread(target=server.serve_forever,daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}"
        with patch.dict(os.environ, SEARCHX_API_URL=url, SEARCHX_AGENT_URL=url,
                        SEARCHX_MCP_TOOLS="semantic_search,keyword_search", SEARCHX_MCP_TOKEN=token):
            async with connect() as session:
                for r in rows:
                    case = cases[r["id"]]
                    state = await run(session, "semantic_search", {"query":case["question"]})
                    r["route"] = state.get("attempted", [])
                    r["route_ok"] = r["route"] == case["tools"] and not state.get("error")
        server.shutdown()


def main() -> None:
    report = json.load(sys.stdin)
    raw = (ROOT/"phase6_v1.json").read_bytes()
    assert report["dataset_sha256"] == hashlib.sha256(raw).hexdigest()
    data = json.loads(raw)
    cases = {c["id"]:c for c in data["cases"]}
    docs = {d["id"]:d["text"] for d in data["documents"]}
    for c in data["bridge"]:
        c.update(citations=c["documents"], evidence=[docs[i] for i in c["documents"]])
    all_cases = cases | {c["id"]:c for c in data["bridge"]}
    rows = report.pop("rows")
    assert len(rows) == len(all_cases) == len({r["id"] for r in rows})
    for r in rows:
        annotate(r, all_cases[r["id"]])
    report["bridge"] = [r for r in rows if r["split"] == "bridge"]
    rows = [r for r in rows if r["id"] in cases]
    asyncio.run(routes(data, cases, rows))
    report.update(provider="mock-copy-all-selected", live="BLOCKED", usage_tokens=None,
                  overall=score(rows), rows=rows)
    for key in ("split", "category", "status"):
        report[key] = {v:score([r for r in rows if r[key]==v]) for v in sorted({r[key] for r in rows})}
    from agent_service.app.rag import pipeline
    settings = pipeline.Settings(provider="ollama", model="mock", base_url="http://127.0.0.1",
                                 key=None, timeout=30, min_score=0.5)
    report["controls"] = asyncio.run(controls(pipeline, settings))
    day7 = json.loads((ROOT / "day7.json").read_text())
    old = day7["cases"]
    report["archive_only"] = dict(model=day7["model"], n=len(old),
        hit5=sum(1 for x in old if x["semantic"] and x["semantic"] <= 5),
        hit1=sum(x["semantic"] == 1 for x in old),
        answered=sum(x["status"] == "answered" for x in old),
        unresolved=[x["id"] for x in old if x["status"] == "insufficient_evidence"])
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
