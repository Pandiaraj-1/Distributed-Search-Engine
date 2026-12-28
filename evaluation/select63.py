"""Compare whole-question and component-balanced extractive selection."""
import math

from agent_service.app.rag import coverage, grounding


def select(question, hits, limit, minimum, balanced):
    parts = coverage.requirements(question) if balanced else []
    query = coverage.words(coverage.expand(question))
    groups = [p.anchors | p.attributes for p in parts] or [query]
    options = []
    seen = set()
    for hit in hits[:5]:
        if hit.score < minimum:
            continue
        for index, sentence in enumerate(grounding.sentences(hit)):
            if (hit.chunk_index and not index) or sentence in seen:
                continue
            if not 8 <= len(sentence) <= 400 or not sentence.endswith("."):
                continue
            seen.add(sentence)
            words = coverage.words(sentence)
            score = len(words & query) / math.sqrt(6 + len(words))
            if score:
                options.append((hit, sentence, words, score))
    result = []
    while options and len(result) < limit:
        part = groups[len(result) % len(groups)]
        def rank(item):
            hit, _, words, score = item
            overlap = len(words & part) if balanced else 0
            return overlap, score, hit.score
        chosen = max(options, key=rank)
        options.remove(chosen)
        hit, sentence, _, _ = chosen
        result.append(hit.model_copy(update={"text":sentence}))
    return result
