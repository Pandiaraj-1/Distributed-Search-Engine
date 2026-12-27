from collections.abc import Iterable, Iterator
from datetime import datetime
from hashlib import sha256
from uuid import NAMESPACE_URL, uuid5

from pydantic import BaseModel, Field, HttpUrl, TypeAdapter, field_validator

MODEL = "BAAI/bge-small-en-v1.5"
DIMENSION = 384
COLLECTION = "searchx_bge_small_en_v1_5_v1"
URL = TypeAdapter(HttpUrl)


class Page(BaseModel):
    id: int
    url: str | None
    title: str | None
    content: str | None
    crawled_at: datetime | None


class Passage(BaseModel):
    page_id: int = Field(gt=0)
    url: str
    title: str = Field(max_length=2048)
    crawled_at: datetime | None
    chunk_index: int = Field(ge=0)
    chunk_id: str = Field(min_length=1, max_length=128)
    text: str = Field(max_length=10000)
    content_hash: str = Field(max_length=128)

    @field_validator("url")
    @classmethod
    def public_link(cls, value: str) -> str:
        url = URL.validate_python(value)
        if url.username or url.password:
            raise ValueError("Credential-bearing source URL")
        return value


def read_pages(lines: Iterable[str]) -> Iterator[Page]:
    previous = None
    for line in lines:
        if line.strip() == "END_OF_SNAPSHOT":
            return
        page = Page.model_validate_json(line)
        if previous is not None and page.id <= previous:
            raise ValueError("Expected unique pages ordered by ID")
        previous = page.id
        yield page
    raise ValueError("Incomplete PostgreSQL snapshot")


def passages(page: Page, chunks: list[str]) -> Iterator[Passage]:
    for index, text in enumerate(chunks):
        key = f"{COLLECTION}/{page.id}/{index}"
        yield Passage(
            page_id=page.id, title=page.title or "Untitled", url=page.url or "",
            crawled_at=page.crawled_at, text=text, chunk_index=index,
            chunk_id=str(uuid5(NAMESPACE_URL, key)),
            content_hash=sha256(text.encode()).hexdigest(),
        )
