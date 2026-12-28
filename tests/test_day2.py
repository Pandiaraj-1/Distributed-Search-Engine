from unittest.mock import Mock, patch

import httpx
import pytest
from fastapi.testclient import TestClient
from tokenizers import Tokenizer, models, pre_tokenizers

from agent_service.app.ingestion.documents import Page, read_pages
from agent_service.app.ingestion.embedding import PassageSplitter
from agent_service.app.ingestion.store import VectorStore
from agent_service.app.ingestion.sync import sync
from agent_service.app.main import app


def page(number=1, text="one two"):
    return Page(id=number, title="Example", url=f"https://example.org/{number}",
                content=text, crawled_at=None)


class MemoryStore:
    def __init__(self):
        self.points = {}

    def prepare(self, dry_run):
        return True

    def fingerprints(self):
        return [(key, (p["payload"]["fingerprint"], p["payload"]["content_hash"]))
                for key, p in self.points.items()]

    def replace_payload(self, point_id, payload):
        self.points[point_id]["payload"] = payload

    def upsert(self, points):
        self.points.update({p["id"]: p for p in points})

    def delete_stale(self, ids):
        for key in ids:
            del self.points[key]


def run(store, pages, dry=False, encode=None):
    return sync(pages, store, str.split, encode or (lambda texts: [[1.0] for _ in texts]), dry)


def test_token_windows_keep_original_text():
    tokenizer = Tokenizer(models.WordLevel({"unknown": 0}, unk_token="unknown"))
    tokenizer.pre_tokenizer = pre_tokenizers.WhitespaceSplit()
    splitter = PassageSplitter(tokenizer, size=3, overlap=1)
    assert splitter.split_text("One  two THREE four five") == ["One  two THREE", "THREE four five"]
    assert splitter.split_text("") == []


def test_idempotence_and_metadata():
    store = MemoryStore()
    assert run(store, [page()], dry=True)["changed"] == 2
    assert not store.points
    run(store, [page()])
    original = store.points.copy()
    encoder = Mock(side_effect=AssertionError("must not re-embed"))
    assert run(store, [page()], encode=encoder)["unchanged"] == 2
    assert store.points == original and len(original) == 2
    for key, point in original.items():
        payload = point["payload"]
        assert payload["chunk_id"] == key
        assert payload["url"] == page().url and payload["title"] == "Example"
        assert payload["chunk_index"] in (0, 1)


def test_replacement_and_missing_sources():
    store = MemoryStore()
    run(store, [page(), page(2), page(3)])
    report = run(store, [page(text="new"), page(2, None)])
    assert report["skipped"] == 1 and report["stale"] == 5
    assert len(store.points) == 1
    assert next(iter(store.points.values()))["payload"]["text"] == "new"


def test_incomplete_input_prevents_cleanup():
    store = MemoryStore()
    run(store, [page(), page(2)])
    with pytest.raises(ValueError, match="Incomplete"):
        run(store, read_pages([page().model_dump_json()]))
    with pytest.raises(ValueError, match="No usable"):
        run(store, [page(text=" ")])
    assert len(store.points) == 4


def test_retry_after_interrupted_batch():
    store = MemoryStore()
    run(store, [page(2)])
    pages = [page(text="word " * 17)]
    encoder = Mock(side_effect=[[[1.0]] * 16, RuntimeError("interrupted")])
    with pytest.raises(RuntimeError):
        run(store, pages, encode=encoder)
    assert len(store.points) == 18
    result = run(store, pages)
    assert result["unchanged"] == 16 and result["changed"] == 1
    assert len(store.points) == 17


def test_collection_dimension_guard():
    vectors = {"size": 123, "distance": "Cosine"}
    response = {"result": {"config": {"params": {"vectors": vectors}}}}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=response))
    with httpx.Client(transport=transport) as client, pytest.raises(ValueError):
        VectorStore(client).prepare(False)


@pytest.mark.parametrize("body", [{"query": " "}, {"query": "x", "top_k": 21},
                                  {"query": "x", "top_k": 0}, {"query": "x" * 513}])
def test_query_validation(body, ai_headers):
    assert TestClient(app, headers=ai_headers).post("/ai/semantic-search", json=body).status_code == 422


@patch("agent_service.app.semantic.query_vector", return_value=[1.0])
@patch.object(VectorStore, "search")
def test_semantic_response_and_outage(search, embed, ai_headers):
    store = MemoryStore()
    run(store, [page()])
    payload = next(iter(store.points.values()))["payload"]
    search.return_value = [{**payload, "score": 0.9}]
    client = TestClient(app, headers=ai_headers)
    body = {"query": " example ", "top_k": 1}
    response = client.post("/ai/semantic-search", json=body)
    assert response.status_code == 200
    embed.assert_called_once_with("example")
    search.assert_called_once_with([1.0], 1)
    hit = response.json()["results"][0]
    assert hit["score"] == 0.9 and hit["chunk_id"] == payload["chunk_id"]
    search.side_effect = httpx.ConnectError("private details")
    response = client.post("/ai/semantic-search", json=body)
    assert response.status_code == 503 and "private details" not in response.text


def test_search_collapses_duplicate_passages():
    store = MemoryStore()
    run(store, [page(), page(2)])
    first, second, duplicate, _ = store.points.values()
    hits = [{"payload": point["payload"], "score": score}
            for point, score in [(first, 0.95), (duplicate, 0.9), (second, 0.8)]]
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"result": {"points": hits}})
    )
    with httpx.Client(transport=transport) as client:
        results = VectorStore(client).search([1.0], 2)
    assert [r["score"] for r in results] == [0.95, 0.8]

def test_metadata_update_preserves_vectors():
    store = MemoryStore()
    run(store, [page()])
    revised = page().model_copy(update={"title": "New title"})
    encoder = Mock(side_effect=AssertionError("metadata-only changes must not embed"))
    assert run(store, [revised], dry=True, encode=encoder)["metadata_only"] == 2
    assert all(p["payload"]["title"] == "Example" for p in store.points.values())
    assert run(store, [revised], encode=encoder)["metadata_only"] == 2
    assert all(p["payload"]["title"] == "New title" for p in store.points.values())
    assert run(store, [revised], encode=encoder)["unchanged"] == 2
    encoder.assert_not_called()
