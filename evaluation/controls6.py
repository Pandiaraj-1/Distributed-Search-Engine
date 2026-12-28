"""Single-variable counterexamples, isolated from the scored questions."""
import json
from unittest.mock import AsyncMock, patch


async def controls(rag, settings) -> dict:
    quote = "The beacon flashes twice."
    hit = rag.Match(page_id=1, title="Synthetic", url="https://example.org/beacon",
                    text=quote, score=0.9, chunk_index=0, chunk_id="fixture",
                    content_hash="synthetic", crawled_at=None)
    good = dict(text=quote, quote=quote, source=1)
    long = hit.model_copy(update={"text":"x" * 3000})
    results = {}
    for label, hits, draft in [
        ("valid", [hit], [good]),
        ("missing", [], [good]),
        ("below_score", [hit.model_copy(update={"score":0.499})], [good]),
        ("too_short", [hit.model_copy(update={"text":"short"})], [good]),
        ("passage_clipped", [hit.model_copy(update={"text":long.text+quote})], [good]),
        ("budget_exhausted", [long]*4+[hit], [dict(good, source=5)]),
        ("empty_draft", [hit], []),
        ("invalid_json", [hit], "{"),
        ("invalid_schema", [hit], [dict(good, source="1")]),
        ("wrong_source", [hit], [dict(good, source=2)]),
        ("changed_quote", [hit], [dict(good, quote=quote.upper())]),
        ("mixed", [hit], [good, dict(good, source=2)]),
        ("contradictory_claim", [hit], [dict(good, text="The beacon never flashes.")]),
    ]:
        raw = draft if isinstance(draft,str) else json.dumps({"claims":draft})
        provider = AsyncMock(return_value=raw)
        with patch.object(rag,"retrieve",return_value=hits), patch.object(rag,"complete",provider):
            result = await rag.run_pipeline(rag.AskRequest(question="How often does the beacon flash?",
                                                          top_k=5), settings)
        visible = (json.loads(provider.await_args.args[0].messages[-1].content)["passages"]
                   if provider.await_count else [])
        results[label] = dict(status=result.status, calls=provider.await_count,
                              chars=sum(len(s["text"]) for s in visible),
                              quote_visible=any(quote in s["text"] for s in visible))
    return results
