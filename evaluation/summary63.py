"""Report counts and denominators. Missing usage counters remain explicit."""
import json
import math
import statistics
import sys
from pathlib import Path


def summary(rows):
    positive = [r for r in rows if r["visible"]]
    negative = [r for r in rows if not r["visible"]]

    def count(key, cases=rows):
        return sum(r[key] for r in cases)

    def ratio(key, cases=positive):
        return [count(key,cases), len(cases)]

    def abstentions(cases):
        return [len(cases)-count("answered",cases), len(cases)]

    shown = [item for r in rows for item in r["shown"]]
    facts = sum(len(r["visible"]) for r in positive)
    tokens = [r for r in rows if r["input_tokens"] is not None and r["output_tokens"] is not None]
    times = sorted(r["ms"] for r in rows)
    recovery = [event for r in rows for event in r["recovery"]]
    return dict(n=len(rows),
                hit5=[sum(any(r["top5"]) for r in positive),len(positive)],
                micro_recall5=[sum(sum(r["top5"]) for r in positive),facts],
                visibility=[sum(sum(r["visible"]) for r in positive), facts],
                reference_precision=[count("relevant"),len(shown)],
                chars=sum(h[4] for h in shown), tokens=[count("input_tokens",tokens),
                count("output_tokens",tokens),len(tokens)],
                latency_ms=[statistics.median(times),times[math.ceil(.95*len(times))-1]],
                coverage=ratio("answered"),strict=ratio("strict"),components=[count("facts"),facts],
                false_abstain=abstentions(positive),correct_abstain=abstentions(negative),
                controls={k:abstentions([r for r in negative if r["category"]==k])
                          for k in sorted({r["category"] for r in negative})},
                citations={k:[count(k),count("citations")] for k in
                           ["provenance","supported","relevant_citations"]},
                recovery=[sum(e[1] for e in recovery),len(recovery)])


if __name__ == "__main__":
    rows = [r for name in sys.argv[1:] for r in map(json.loads,Path(name).read_text().splitlines())]
    assert len({(r["id"],r["mode"]) for r in rows})==len(rows)
    for mode in sorted({r["mode"] for r in rows}):
        print(mode, json.dumps(summary([r for r in rows if r["mode"]==mode])))
