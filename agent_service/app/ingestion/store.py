import os
from collections.abc import Iterator
from typing import Any

import httpx

from .documents import COLLECTION, DIMENSION, Passage


class VectorStore:
    def __init__(self, client: httpx.Client):
        self.client = client
        host = os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/")
        self.base = f"{host}/collections/{COLLECTION}"

    def request(self, method: str, path: str, **body: Any) -> Any:
        response = self.client.request(method, self.base + path, json=body or None)
        return response.raise_for_status().json()["result"]

    def prepare(self, dry_run: bool) -> bool:
        response = self.client.get(self.base)
        if response.status_code == 404:
            if dry_run:
                return False
            self.request("PUT", "", vectors={"size": DIMENSION, "distance": "Cosine"})
            return True
        config = response.raise_for_status().json()["result"]["config"]
        vectors = config["params"]["vectors"]
        if vectors.get("size") != DIMENSION or vectors.get("distance") != "Cosine":
            raise ValueError("Incompatible Qdrant collection")
        return True

    def fingerprints(self) -> Iterator[tuple[str, tuple[str, str | None]]]:
        offset = None
        while True:
            result = self.request("POST", "/points/scroll", limit=256, offset=offset,
                                  with_payload=["fingerprint", "content_hash"], with_vector=False)
            for point in result["points"]:
                if "fingerprint" in point["payload"]:
                    payload = point["payload"]
                    yield point["id"], (payload["fingerprint"], payload.get("content_hash"))
            offset = result["next_page_offset"]
            if offset is None:
                return

    def upsert(self, points: list[dict]) -> None:
        self.request("PUT", "/points?wait=true", points=points)

    def replace_payload(self, point_id: str, payload: dict) -> None:
        self.request("PUT", "/points/payload?wait=true", points=[point_id], payload=payload)

    def delete_stale(self, ids: list[str]) -> None:
        self.request("POST", "/points/delete?wait=true", points=ids)

    def search(self, vector: list[float], limit: int) -> list[dict]:
        result = self.request("POST", "/points/query", query=vector, limit=limit * 4,
                              with_payload=True, with_vector=False)
        # Fragment URLs often produce identical text. Keep the best hit per passage.
        unique = {}
        for hit in result["points"]:
            passage = Passage.model_validate(hit["payload"])
            unique.setdefault(passage.content_hash, dict(passage.model_dump(), score=hit["score"]))
            if len(unique) == limit:
                break
        return list(unique.values())
