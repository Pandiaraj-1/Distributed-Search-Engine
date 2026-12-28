"""Generalization regressions. No network or external provider."""
import json
from pathlib import Path

import pytest

from test_grounding import run


@pytest.mark.parametrize("q,quote", [
    ("Which company manufactured the reflecting telescope?",
     "The Maple observatory uses a reflecting telescope."),
    ("Which Juniper facility are they talking about?", "The Juniper museum opens at noon."),
    ("Who manufactured the rotor?", "The rotor is a turbine component."),
    ("Where is the library located?", "The library opened in 2010."),
    ("How many robots work at the plant?", "Robots work at the plant for seven hours."),
    ("Which individual founded the laboratory?", "The laboratory was founded by a corporation."),
    ("Which organization built the bridge?", "The bridge was built by a local carpenter."),
    ("Which person designed the device?", "The device was sold in 2021."),
    ("How long was the expedition?", "The expedition included twenty people."),
])
def test_wrong_attribute(q,quote):
    assert not run(q, [quote], [(quote,quote,1)]).citations


@pytest.mark.parametrize("q,quote", [
    ("Which company manufactured the rotor?", "Delta Motors manufactured the rotor."),
    ("Where is the library located?", "The library is located in Bristol."),
    ("How many robots work at the plant?", "The plant employs twelve robots."),
    ("Who founded the laboratory?", "Grace Hill founded the laboratory."),
])
def test_present_attribute(q,quote):
    assert run(q,[quote],[(quote,quote,1)]).citations


@pytest.mark.parametrize("other", [
    "The South station never opens on weekends.",
    "The North station does not sell tickets.",
    "The North station was not built in 1910.",
])
def test_other_negative_fact(other):
    fact = "The North station opens on weekends."
    assert run("Does the North station open on weekends?",
               [fact+" "+other],[(fact,fact,1)]).citations


@pytest.mark.parametrize("other", [
    "The North station never opens on weekends.",
    "The North station does not open on weekends.",
])
def test_same_subject_and_predicate_conflict(other):
    fact = "The North station opens on weekends."
    assert not run("Does the North station open on weekends?", [fact,other],[(fact,fact,1)]).citations


def test_two_documents_independent_attributes():
    facts = ["The library is located in Bristol.", "The mill opened in 2011."]
    q = "Where is the library located and when did the mill open?"
    assert len(run(q, facts, [(v,v,i) for i,v in enumerate(facts,1)]).citations) == 2
    assert not run(q,[facts[1]],[(facts[1],facts[1],1)]).citations


@pytest.mark.parametrize("key", ["P02","P04"])
def test_exposed_false_contradiction(key):
    fixture = json.loads((Path(__file__).parents[1]/"evaluation/fresh62.json").read_text())
    case = next(c for c in fixture["cases"] if c["id"]==key)
    text = next(d["text"] for d in fixture["documents"] if d["id"]==case["documents"][0])
    quote = case["evidence"][0]
    assert run(case["question"],[text[:3000]],[(quote,quote,1)]).citations


def test_pool_selection_budget_and_threshold():
    from agent_service.app.rag.selection import choose
    from test_completeness import hits
    pad = "Ordinary inspection record. " * 25
    pool = hits([pad, pad, pad+"The mill opened in 2011.",
                 pad+"The library is located in Bristol.", pad, pad+"The mill opened in 2018."])
    q = "Where is the library located and when did the mill open?"
    result = choose(q, pool, 2, .5)
    assert {h.page_id for h in result} == {3,4}
    assert all(8 <= len(h.text) <= 400 for h in result)
    pool[2].score = .49
    assert all(h.page_id not in {3,6} for h in choose(q,pool,2,.5))


def test_conflict_outside_prompt_remains_a_veto():
    from agent_service.app.rag.selection import check_original
    from test_completeness import hits
    quote = "The ferry carries twelve passengers."
    pool = hits([quote, "The ferry carries eighteen passengers."])
    assert not check_original(quote, "1", pool)
    assert not check_original(quote, "unknown", pool)
