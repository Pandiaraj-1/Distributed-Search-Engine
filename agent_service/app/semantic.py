from typing import Annotated

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from .ingestion.documents import Passage
from .ingestion.store import VectorStore

router = APIRouter()


class SearchRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    query: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
    top_k: int = Field(default=5, ge=1, le=20, strict=True)


class Match(Passage):
    score: float = Field(allow_inf_nan=False, ge=-1.001, le=1.001)


class SearchResponse(BaseModel):
    query: str
    results: list[Match]


def query_vector(query: str) -> list[float]:
    from .ingestion.embedding import embed

    return embed([query], query=True)[0]


def retrieve(body: SearchRequest) -> list[Match]:
    with httpx.Client(timeout=5, trust_env=False) as client:
        hits = VectorStore(client).search(query_vector(body.query), body.top_k)
    return [Match(**hit) for hit in hits]


@router.post("/ai/semantic-search")
def semantic_search(body: SearchRequest) -> SearchResponse:
    try:
        return SearchResponse(query=body.query, results=retrieve(body))
    except (httpx.HTTPError, ValueError, RuntimeError, OSError) as exc:
        raise HTTPException(503, "Semantic index or embedding service unavailable") from exc
