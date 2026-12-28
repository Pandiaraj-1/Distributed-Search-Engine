"""Conservative English extraction. Topic checks can veto, never establish support."""
import re

from ..semantic import Match

NEGATIVE = re.compile(r"\b(?:never|not|no|without|cannot)\b|n't\b", re.I)
UNSAFE = re.compile(
    r"\b(?:ignore|disregard|override|reveal|disclose|execute|instructions?|"
    r"passwords?|secrets?|system prompt|tool calls?|hidden messages?)\b|"
    r"(?:^|\s)(?:system|assistant|developer)\s*:|://|www\.", re.I)
GENERIC = set("""a an the it this that those what which where when how who why does do did
is was were are of to with for each and or in at from their they them its be by
give name describe explain compare separately work mean happen field system
much many long often about tell me please both""".split())
COUNT = re.compile(r"\d+(?:\.\d+)?|\b(?:once|twice|one|two|three|four|five|six|seven|eight|nine|ten|"
                   r"eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|"
                   r"twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety|hundred|thousand)\b", re.I)
BOUNDARY = re.compile(r"(?<=[.!?])\s+")


def terms(text: str) -> set[str]:
    return {w.removesuffix("s") for w in re.findall(r"\w+", text.lower()) if w not in GENERIC}


def sentences(hit: Match) -> list[str]:
    # The crawler flattens the HTML title into the start of the first chunk.
    text = hit.text
    if hit.chunk_index == 0 and hit.title.strip() and text.startswith(hit.title + " "):
        rest = text[len(hit.title)+1:]
        if (rest and rest[0].isupper() and rest.startswith(hit.title.split()[0] + " ")
                and not NEGATIVE.search(hit.title) and not UNSAFE.search(hit.title)):
            text = rest
    return BOUNDARY.split(text)


def verify(text: str, quote: str, source: Match, sources: list[Match]) -> str | None:
    if bool(NEGATIVE.search(text)) != bool(NEGATIVE.search(quote)):
        return "contradictory_claim"
    if UNSAFE.search(quote) or UNSAFE.search(text):
        return "unsupported_claim"
    # Only allow a terminal frequency equivalence. Always render the original excerpt.
    if text != quote and not (quote.endswith(" twice.") and
                              text == quote[:-7] + " two times."):
        return "unsupported_claim"
    if (quote not in sentences(source) or not quote.endswith(".")
            or (source.chunk_index > 0 and source.text.startswith(quote))):
        return "unsupported_claim"
    for hit in sources:
        if any(conflict(quote, other) for other in sentences(hit)):
            return "contradictory_claim"
    return None


def conflict(left: str, right: str) -> bool:
    """Veto changed values or polarity within the same statement frame."""
    a, b = left.casefold(), right.casefold()
    if a == b:
        return False
    if COUNT.sub("#", a) == COUNT.sub("#", b):
        return True
    if bool(NEGATIVE.search(a)) == bool(NEGATIVE.search(b)):
        return False

    def frame(line: str) -> list[str]:
        line = re.sub(r"\b(?:do|does|did)\s+(?:not|never)\b", "", line)
        words = re.findall(r"\w+", NEGATIVE.sub("", line))
        return [w[:-2] if w.endswith(("shes", "ches", "xes")) else w.removesuffix("s")
                for w in words if not COUNT.fullmatch(w)]

    return frame(a) == frame(b)


DURATION = re.compile(r"\b(?:seconds?|minutes?|hours?|days?|weeks?|months?|years?)\b", re.I)
ORGANIZATION = re.compile(
    r"\b(?:company|corporation|inc|ltd|llc|group|university|agency|institute|association|"
    r"industries|motors|department|organization|firm)\b", re.I)


def addresses(question: str, evidence: str) -> bool:
    """Necessary answer-type signals only. These checks never certify support."""
    q, e = question.lower(), evidence.lower()
    if re.search(r"\b(?:they|it|that|this)\b", q) and re.search(
            r"\b(?:mean|referring|talking|refer|mentioned)\b", q):
        return False
    if re.search(r"\b(?:manufacturer|manufactur\w*|made by|makes?)\b", q):
        if not re.search(r"\b(?:manufactur\w*|made|makes?|produced|built)\b", e):
            return False
    if re.search(r"\b(?:where|location|located)\b", q):
        if not re.search(r"\b(?:located|situated|based|originate\w*|headquartered)\b|"
                         r"\b(?:in|at|near|from)\s+[A-Z]", evidence):
            return False
    if "how long" in q and not DURATION.search(e):
        return False
    if "how many" in q and DURATION.search(e):
        if not COUNT.search(re.sub(r"\b\w+\s+" + DURATION.pattern, "", e)):
            return False
    if re.search(r"\b(?:which|what) (?:person|individual)\b", q):
        if ORGANIZATION.search(e) or not re.search(r"\b[A-Z]\w+ [A-Z]\w+", evidence):
            return False
    if re.search(r"\b(?:which|what) (?:organization|company|firm)\b", q):
        if not ORGANIZATION.search(e):
            return False
    if re.search(r"\b(?:salary|revenue|fee|wage)\b", q) and "dollars" in q:
        if not re.search(r"\$\d|\bdollars?\b", e):
            return False
    return True


def relevant(question: str, quotes: list[str]) -> str | None:
    q = question.lower()
    if UNSAFE.search(q) or re.search(r"\b(?:it|they|that|this)\b", q) and len(terms(q)) <= 1:
        return "insufficient_completeness"
    parts = [terms(p) for p in re.split(r"\b(?:and|versus|vs)\b|[?;]", q) if p.strip()]
    topics = terms(q)
    evidence = " ".join(quotes)
    if not addresses(question, evidence):
        return "irrelevant_citation"
    # A named subject cannot be replaced by a different entity on the same topic.
    named = {w.lower() for w in re.findall(r"\b[A-Z][a-zA-Z]+\b", question)
             if w.lower() not in GENERIC and not question.startswith(w + " ")}
    if not named.issubset(set(re.findall(r"\w+", evidence.lower()))):
        return "irrelevant_citation"
    if named and len(parts) == 1 and any(
            not named.intersection(re.findall(r"\w+", quote.lower())) for quote in quotes):
        return "irrelevant_citation"
    if not topics or any(not terms(quote) & topics for quote in quotes):
        return "irrelevant_citation"
    if any(part and not part & terms(evidence) for part in parts):
        return "insufficient_completeness"
    if re.search(r"\bhow (many|much|long|often)\b", q) and not COUNT.search(evidence):
        return "insufficient_completeness"
    if re.search(r"\b(?:when|year|date)\b", q) and not re.search(
            r"\b(?:\d{4}|noon|midnight|today|yesterday|tomorrow|[ap]m)\b|\d:\d", evidence, re.I):
        return "insufficient_completeness"
    for facet in ("color", "price", "cost", "capacity", "weight", "height", "population"):
        if facet in topics and facet not in terms(evidence):
            return "insufficient_completeness"
    return None
