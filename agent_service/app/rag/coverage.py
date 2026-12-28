"""English request coverage vetoes and one bounded extractive repair."""
import re
from dataclasses import dataclass

from . import grounding
from ..semantic import Match

SPLIT = re.compile(r"\b(?:and|plus|also|versus|vs|as well as|along with)\b|[,;?&/]")
ATTRIBUTES = {
    "platform": r"\bplatform\s+\w+",
    "time": r"\b(?:noon|midnight|\d{1,2}:\d\d|\d+\s*(?:am|pm))\b",
    "retention": r"\b(?:minutes?|hours?|days?|weeks?|months?|years?)\b",
    "date": r"\b\d{4}\b",
    "price": r"[$£€]\d|\b(?:dollars?|euros?|pounds?|free)\b",
}
ALIASES = {"fare":"price", "cost":"price", "period":"retention", "lifetime":"retention",
           "train":"railway", "indexing":"index", "cached":"cache", "creator":"created",
           "depart":"departure", "leaves":"departure", "year":"date"}
FACETS = set("color height weight population capacity width length speed address owner".split())


def expand(question: str) -> str:
    return re.sub(r"\bAI\b", "artificial intelligence", question)


def words(text: str) -> set[str]:
    return {ALIASES.get(w, w) for w in grounding.terms(text)}


@dataclass(frozen=True)
class Part:
    anchors: frozenset[str]
    attributes: frozenset[str]

    def covered(self, sentence: str) -> bool:
        tokens = words(sentence)
        if self.anchors and not self.anchors & tokens:
            return False
        for attr in self.attributes:
            if attr in FACETS:
                if attr not in tokens:
                    return False
            elif not re.search(ATTRIBUTES[attr], sentence, re.I):
                return False
        return bool(self.attributes or self.anchors)


def requirements(question: str) -> list[Part]:
    q = expand(question).lower()
    if q.startswith("compare "):
        q = q.replace(" with ", " and ")
    parts = []
    for phrase in SPLIT.split(q):
        tokens = words(phrase)
        attrs = tokens & (ATTRIBUTES.keys() | FACETS)
        if "how long" in phrase:
            attrs.add("retention")
        if "when" in phrase and "departure" in tokens:
            attrs.add("time")
        anchors = tokens - attrs
        if attrs or anchors:
            parts.append(Part(frozenset(anchors), frozenset(attrs)))
    # A repeated topic cannot satisfy two different subject requirements.
    distinct = []
    for part in parts:
        shared = set().union(*(other.anchors for other in parts if other is not part))
        unique = part.anchors - shared
        distinct.append(Part(unique or part.anchors, part.attributes))
    return distinct


def complete(question: str, quotes: list[str]) -> bool:
    parts = requirements(question)
    if len(parts) < 2:
        return True  # Single requests still pass through grounding.relevant.
    return len(parts) <= 6 and all(any(part.covered(q) for q in quotes) for part in parts)


def repair(question: str, claims: list[dict], sources: list[Match]) -> list[dict] | None:
    """Never drop a proposed claim. Only extend an exact prefix or fill a unique gap."""
    if not claims or grounding.UNSAFE.search(question):
        return None
    available = [(i, s) for i, hit in enumerate(sources, 1)
                 for s in grounding.sentences(hit) if 8 <= len(s) <= 400 and s.endswith(".")]
    fixed = []
    for c in claims:
        i = c["source"]
        text, quote = c["text"], c["quote"]
        if i > len(sources):
            return None
        if text == quote and (i, quote) in available:
            fixed.append(c)
            continue
        prefix = text.removesuffix(".")
        if quote != text and not quote.startswith(prefix + " "):
            return None
        if len(prefix.split()) < 4 or grounding.NEGATIVE.search(prefix):
            return None
        choices = [s for n, s in available if n == i and s.startswith(prefix + " ")
                   and quote in (text, s) and not grounding.NEGATIVE.search(s)]
        if len(choices) != 1:
            return None
        # Conflicting completions of the same attribution cannot be resolved here.
        if " by " in prefix:
            stem = prefix.split(" by ")[0] + " by "
            if any(s.startswith(stem) and s != choices[0] for _, s in available):
                return None
        fixed.append(dict(source=i, text=choices[0], quote=choices[0]))
    parts = requirements(question)
    if 2 <= len(parts) <= 6:
        for part in parts:
            if any(part.covered(c["quote"]) for c in fixed):
                continue
            choices = [(i,s) for i,s in available if part.covered(s)
                       and len(words(s) & part.anchors) + len(part.attributes) >= 2]
            if len(choices) != 1 or len(fixed) >= 6:
                return None
            i, s = choices[0]
            fixed.append(dict(source=i, text=s, quote=s))
    return fixed if fixed != claims else None
