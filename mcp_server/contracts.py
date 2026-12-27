from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, StringConstraints, field_validator

PageID = Annotated[int, Field(strict=True, ge=1, le=2147483647)]


class NoArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Query(NoArgs):
    query: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
    limit: int = Field(5, ge=1, le=10)


class Lookup(NoArgs):
    page_id: PageID


class Source(BaseModel):
    page_id: PageID
    url: HttpUrl
    title: str = Field(max_length=2048)

    @field_validator("url")
    @classmethod
    def plain_url(cls, value: HttpUrl) -> HttpUrl:
        if value.username or value.password:
            raise ValueError("Invalid URL")
        return value


class Document(Source):
    content: str = Field(min_length=1, max_length=10000)


class Hit(Source):
    score: float = Field(allow_inf_nan=False)


class Passage(Hit):
    chunk_id: str = Field(min_length=1, max_length=128)
    chunk_index: int = Field(ge=0)
    text: str = Field(max_length=10000)


class KeywordResults(BaseModel):
    results: list[Hit] = Field(max_length=10)


class SemanticResults(BaseModel):
    results: list[Passage] = Field(max_length=10)


class Stats(BaseModel):
    total_pages: int
    total_links: int
    indexed_documents: int
    index_name: str = Field(max_length=128)


TOOLS = {
    "keyword_search": (Query, KeywordResults, "Rank indexed pages by keyword and PageRank."),
    "semantic_search": (Query, SemanticResults, "Find similar indexed passages using Qdrant."),
    "get_document": (Lookup, Document, "Read one indexed public page by its numeric ID."),
    "get_index_stats": (NoArgs, Stats, "Read aggregate page, link and indexed document counts."),
}
