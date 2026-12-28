"""Bounded evidence selection for longer passages. Rank only, never certify claims."""
import math

from ..semantic import Match
from . import coverage, grounding


def choose(question: str, hits: list[Match], limit: int, minimum: float) -> list[Match]:
    eligible = [h for h in hits[:max(5, limit)] if h.score >= minimum]
    if limit >= 5 or not any(len(h.text) > 400 for h in eligible):
        return hits[:limit]
    query = coverage.words(coverage.expand(question))
    parts = coverage.requirements(question)
    groups = [p.anchors | p.attributes for p in parts] or [query]
    candidates = []
    seen = set()
    for hit in eligible:
        for index, sentence in enumerate(grounding.sentences(hit)):
            if (not index and hit.chunk_index) or sentence in seen:
                continue
            if not 8 <= len(sentence) <= 400 or not sentence.endswith("."):
                continue
            seen.add(sentence)
            words = coverage.words(sentence)
            score = len(words & query) / math.sqrt(6 + len(words))
            if score:
                candidates.append((hit, sentence, words, score))
    result = []
    for n in range(limit):
        if not candidates:
            break
        part = groups[n % len(groups)]
        chosen = max(candidates, key=lambda item: (
            len(item[2] & part), item[3], item[0].score))
        candidates.remove(chosen)
        hit, sentence, _, _ = chosen
        result.append(hit.model_copy(update={"text": sentence}))
    return result or hits[:limit]


def check_original(quote: str, chunk_id: str, pool: list[Match]) -> bool:
    # A short prompt must never hide a conflict or introduce a sentence boundary.
    original = next((hit for hit in pool if hit.chunk_id == chunk_id), None)
    return (original is not None and quote in original.text
            and grounding.verify(quote, quote, original, pool) is None)
