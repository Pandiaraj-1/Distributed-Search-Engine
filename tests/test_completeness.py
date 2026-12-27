"""B12/B13. All excerpts are synthetic."""
import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest

from agent_service.app.rag import pipeline as rag
from test_grounding import CFG, run

TRAIN = "The Cedar railway departs from platform seven at noon."
ARCHIVE = "The Cedar archive keeps paper maps for forty years."
QUESTION = "Give the train platform and the archive retention period in Cedar."
PYTHON = "Python was created by Guido van Rossum and uses indentation to delimit blocks."


def hits(texts):
    return [rag.Match(page_id=i, title="Fixture", url=f"https://example.org/{i}",
                      text=text, score=.91, chunk_index=0, chunk_id=str(i),
                      content_hash=str(i), crawled_at=None) for i,text in enumerate(texts,1)]


def test_recorded_multi10_first_pass():
    raw = json.dumps({"claims":[dict(source=1, text=TRAIN, quote=TRAIN)]})
    assert not rag.validate_answer(raw, hits([TRAIN, ARCHIVE]), QUESTION).citations


@pytest.mark.parametrize("q", [
    "Give the train platform, departure time and ticket price in Cedar.",
    "Give the platform and the fare for the Cedar railway.",
    "Cedar railway: platform, price, departure time?",
    "What platform does the Cedar railway use? What is its price?",
    "Give the departure time plus the fare for the Cedar railway.",
])
def test_partial_same_subject(q):
    assert not run(q, [TRAIN], [(TRAIN, TRAIN, 1)]).citations


def test_complete_single_sentence():
    q = "Give the platform and departure time of the Cedar railway."
    assert run(q, [TRAIN], [(TRAIN,TRAIN,1)]).citations


def test_separate_evidence():
    assert len(run(QUESTION, [TRAIN, ARCHIVE], [(TRAIN,TRAIN,1),(ARCHIVE,ARCHIVE,2)]).citations) == 2


def test_three_parts():
    q = "Give the platform, departure time and archive retention period in Cedar."
    assert len(run(q, [TRAIN, ARCHIVE], [(TRAIN,TRAIN,1),(ARCHIVE,ARCHIVE,2)]).citations) == 2


@pytest.mark.parametrize("q,source,text,quote", [
    ("Which platform serves the Cedar train?", TRAIN, TRAIN.split(" at noon")[0], TRAIN),
    ("Who created Python?", PYTHON, "Python was created by Guido van Rossum.",
     "Python was created by Guido van Rossum."),
])
def test_restore_full_sentence(q,source,text,quote):
    result = run(q,[source],[(text,quote,1)])
    assert result.citations and result.citations[0].quote == source


def test_no_recovery_from_conflict():
    assert not run("Who created Python?",[PYTHON, PYTHON.replace("Guido van Rossum", "Alice")],
                   [("Python was created by Guido van Rossum.", "Python was created by Guido van Rossum.",1)]).citations


def test_no_invented_fact():
    assert not run("Which platform serves the Cedar train?",[TRAIN],
                   [("The Cedar railway departs from platform nine.",TRAIN,1)]).citations


def test_only_one_repair_and_no_new_provider_call():
    draft = json.dumps({"claims":[dict(source=1, text=TRAIN, quote=TRAIN)]})
    provider = AsyncMock(return_value=draft)
    with (patch.object(rag, "retrieve", return_value=hits([TRAIN,ARCHIVE])) as retrieval,
          patch.object(rag, "complete", provider),
          patch.object(rag, "recovery_event") as event):
        result = asyncio.run(rag.run_pipeline(rag.AskRequest(question=QUESTION), CFG))
    assert [c.quote for c in result.citations] == [TRAIN,ARCHIVE]
    retrieval.assert_called_once()
    provider.assert_awaited_once()
    event.assert_called_once()
    assert event.call_args.args[:2] == ("insufficient_completeness", True)


def test_ambiguous_request_and_competing_repairs():
    assert not run("What is it?",[TRAIN],[(TRAIN, TRAIN, 1)]).citations
    conflicting = ARCHIVE.replace("forty", "twenty")
    assert not run(QUESTION,[TRAIN,ARCHIVE,conflicting],[(TRAIN, TRAIN, 1)]).citations


def test_repair_must_pass_validation():
    bad = {"source":1, "text":"The Cedar railway never departs.", "quote":TRAIN}
    with (patch.object(rag.coverage, "repair", return_value=[bad]) as fix,
          patch.object(rag, "recovery_event") as event):
        assert not run(QUESTION,[TRAIN,ARCHIVE],[(TRAIN,TRAIN,1)]).citations
    fix.assert_called_once()
    event.assert_called_once()
    assert not event.call_args.args[1]


def test_deadline_no_retry():
    async def slow(*args):
        await asyncio.sleep(2)
    with (patch.object(rag, "retrieve", return_value=hits([TRAIN])),
          patch.object(rag, "complete", AsyncMock(side_effect=slow)) as provider,
          patch.object(rag.coverage, "repair") as repair, pytest.raises(TimeoutError)):
        asyncio.run(rag.run_pipeline(rag.AskRequest(question=QUESTION),
                                     CFG.model_copy(update={"timeout":.04})))
    provider.assert_awaited_once()
    repair.assert_not_called()


def test_same_attribute_different_subjects():
    quote = "The North station uses platform seven."
    assert not run("Give the North station platform and South station platform.",
                   [quote], [(quote, quote, 1)]).citations


def test_wrong_value_not_recovered():
    wrong = "The Cedar archive keeps paper maps for twenty years."
    assert not run(QUESTION,[TRAIN,ARCHIVE],[(TRAIN,TRAIN,1),(wrong,ARCHIVE,2)]).citations
