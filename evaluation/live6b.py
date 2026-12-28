"""Local-only controlled generation on immutable Phase 6A retrieval snapshots."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
from unittest.mock import patch

import httpx

from agent_service.app.rag import pipeline as rag

ROOT = Path(__file__).parent
URL = "http://127.0.0.1:21562"
DIGEST = "a2af6cc3eb7fa8be8504abaf9b04e88f17a119ec3f04a3addf55f92841195f5a"
CFG = rag.Settings(provider="ollama", model="gemma3:4b", base_url=URL, key=None,
                   timeout=30, min_score=0.5)


def local(path: str, body: bytes | None = None) -> dict:
    cmd = ["curl.exe" if os.getenv("WSL_INTEROP") else "curl", "-q", "--noproxy", "*",
           "--fail", "-sS", "--max-time", "30", URL + path]
    if body:
        cmd += ["-H", "Content-Type: application/json", "--data-binary", "@-"]
    return json.loads(subprocess.check_output(cmd, input=body, timeout=32))


async def measure(case: dict, row: dict, docs: dict, replay: dict | None, *,
                  matches: list[rag.Match] | None = None) -> dict:
    hits = matches if matches is not None else [rag.Match(page_id=h["doc"], chunk_id=h["chunk"], score=h["score"],
                      chunk_index=0, crawled_at=None, content_hash="fixture",
                      **{k: docs[h["doc"]][k] for k in ("text","title","url")})
            for h in row["ask_hits"]]
    result = dict(id=case["id"], reasons=[], validation_ms=0, input_tokens=0, output_tokens=0)
    original = rag.validate_answer

    def validate(raw, sources, *args, **kwargs):
        start = time.perf_counter()
        answer = original(raw, sources, *args, **kwargs)
        result["validation_ms"] += round(1000*(time.perf_counter()-start), 4)
        return answer

    async def transport(self, request, **kwargs):
        if str(request.url) != URL + "/api/chat":
            raise ValueError("Nonlocal provider forbidden")
        payload = await request.aread()
        result["prompt_hash"] = hashlib.sha256(payload).hexdigest()
        if replay is None:
            data = await asyncio.to_thread(local, "/api/chat", payload)
            if "message" not in data:
                raise RuntimeError("Local provider returned no message")
            result.update(input_tokens=data.get("prompt_eval_count"), output_tokens=data.get("eval_count"),
                          duration_ns=data.get("total_duration"))
        else:
            assert replay["prompt_hash"] == result["prompt_hash"]
            data = {"message":{"content":replay["draft"]}}
        result["draft"] = data["message"]["content"]
        return httpx.Response(200, json=data, request=request)

    with (patch.object(rag, "retrieve", return_value=hits),
          patch.object(rag, "validate_answer", validate),
          patch.object(httpx.AsyncClient, "send", transport),
          patch.object(rag, "diagnostic", result["reasons"].append, create=True)):
        start = time.perf_counter()
        answer = await asyncio.wait_for(rag.run_pipeline(
            rag.AskRequest(question=case["question"], top_k=2), CFG), timeout=CFG.timeout)
        result["ms"] = round(1000*(time.perf_counter()-start), 3)
    result.update(answer.model_dump(mode="json"))
    return result


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("split", choices=["development", "held_out"])
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    data = (ROOT/"phase6_v1.json").read_bytes()
    frozen = json.loads((ROOT/"phase6_baseline.json").read_bytes())
    assert hashlib.sha256(data).hexdigest() == frozen["dataset_sha256"]
    data = json.loads(data)
    if args.split == "held_out" and (ROOT/"phase6b.freeze").exists():
        for line in (ROOT/"phase6b.freeze").read_text().splitlines():
            digest, filename = line.split()
            if hashlib.sha256((ROOT.parent/filename).read_bytes()).hexdigest() != digest:
                raise RuntimeError("Frozen candidate mismatch")
    docs = {d["id"]:d for d in data["documents"]}
    rows = {r["id"]:r for r in frozen["rows"]}
    replay = {}
    if args.replay:
        replay = {r["id"]:r for r in map(json.loads,args.replay.read_text().splitlines())}
    else:
        assert any(m["name"] == CFG.model and m["digest"] == DIGEST
                   for m in local("/api/tags")["models"])
    for c in data["cases"]:
        if c["split"] == args.split:
            previous = replay[c["id"]] if args.replay else None
            print(json.dumps(await measure(c, rows[c["id"]], docs, previous)), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
