"""Local only. Emit one sanitized measurement per fixed case, never raw drafts."""
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import sys
from unittest.mock import patch

from .live6b import DIGEST, CFG, local, measure, rag


def digest(text):
    return sha256(text.encode()).hexdigest()


async def trial(case, hits, mode):
    shown, events = [], []
    pipeline, verify = rag.run_pipeline, rag.verify_once
    width = int(mode[-1]) if mode.startswith("top") else 2

    async def run(body, settings):
        return await pipeline(body.model_copy(update={"top_k":width}), settings)

    def record(raw, sources, question):
        shown.extend(sources)
        return verify(raw, sources, question)

    def retrieve(req):
        if mode in ("sentence", "fact"):
            from .select63 import select
            return select(req.query, hits, 2, CFG.min_score, mode == "fact")
        return hits[:req.top_k]

    with (patch.object(rag, "run_pipeline", run), patch.object(rag,"verify_once",record),
          patch.object(rag, "recovery_event", lambda *args:events.append(args))):
        pool = retrieve(rag.SearchRequest(query=case["question"],top_k=5 if mode=="candidate" else width))
        result = await measure(case,{}, {},None,matches=pool)
    cites = result["citations"]
    refs = list(zip(case["documents"],case["evidence"]))
    def visible(hits):
        return [any(h.page_id==i and q in h.text for h in hits) for i,q in refs]
    def meta(h):
        return [h.page_id,h.chunk_index,h.chunk_id,round(h.score,5),len(h.text),digest(h.text)]
    def genuine(c):
        return any(c["quote"] in h.text and h.chunk_id==c["chunk_id"] and h.page_id==c["page_id"]
                   and h.chunk_index==c["chunk_index"] and h.title==c["title"] and h.url==c["url"]
                   for h in shown)
    answer = result["answer"]
    copies = [genuine(c) and f'{c["quote"]} [{i}]' in answer and c["source_id"]==i
              for i,c in enumerate(cites,1)]
    actual = [(c["page_id"],c["quote"]) for c in cites]
    row = dict(id=case["id"],category=case["category"],corpus=case["corpus"],mode=mode,
               pool=[meta(h) for h in hits],shown=[meta(h) for h in shown],
               top5=visible(hits),visible=visible(shown),
               relevant=sum(any(i==h.page_id and q in h.text for i,q in refs) for h in shown),
               answered=bool(cites), strict=bool(refs) and sorted(refs)==sorted(actual) and all(copies),
               facts=sum(pair in actual for pair in refs), citations=len(cites),
               relevant_citations=sum(pair in refs for pair in actual), supported=sum(copies),
               provenance=sum(map(genuine,cites)), quotes=[digest(c["quote"]) for c in cites],
               recovery=events, **{k:result[k] for k in ("reasons","input_tokens","output_tokens","ms")})
    if mode=="top2" and case["id"] in {"P01","P02","P03","P04","P05","P06"}:
        try:
            raw = json.loads(result["draft"])
            row["claims"] = [dict(source=c["source"], text_hash=digest(c["text"]),
                                  quote_hash=digest(c["quote"]),
                                  verbatim=1<=c["source"]<=len(shown) and c["quote"] in shown[c["source"]-1].text)
                             for c in raw["claims"]]
        except (KeyError, ValueError, TypeError):
            row["claims"] = None
        if len(sys.argv)>4:
            # Explicit local diagnostic directory for public fixture inspection only.
            (Path(sys.argv[4])/case["id"]).write_text(result["draft"])
    return row


async def main():
    assert any(m["name"]==CFG.model and m["digest"]==DIGEST for m in local("/api/tags")["models"])
    dataset, snapshot, modes = sys.argv[1:4]
    data = json.loads(Path(dataset).read_bytes())
    if data.get("sealed"):
        for line in Path("evaluation/phase63.freeze").read_text().splitlines():
            digest_value, filename = line.split()
            if sha256(Path(filename).read_bytes()).hexdigest() != digest_value:
                raise RuntimeError("Frozen implementation or fixture mismatch")
    rows = json.loads(Path(snapshot).read_bytes())
    for mode in modes.split(","):
        for c in data["cases"]:
            if len(sys.argv)>5 and (mode,c["id"]) in {
                    (r["mode"],r["id"]) for r in map(json.loads,Path(sys.argv[5]).read_text().splitlines())}:
                continue
            hits = [rag.Match(**h) for h in rows[c["id"]]]
            print(json.dumps(await trial(c,hits,mode)),flush=True)


if __name__=="__main__":
    asyncio.run(main())
