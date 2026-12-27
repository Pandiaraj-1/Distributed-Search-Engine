import asyncio
import os
from typing import Literal
from urllib.error import URLError
from urllib.request import urlopen

from fastapi import FastAPI, Response, Depends
from fastapi.security import HTTPBearer
from searchx_security import install
from pydantic import BaseModel, HttpUrl

from .rag.pipeline import router as rag_router
from .semantic import router

app = FastAPI(title="SearchX Agent", dependencies=[Depends(HTTPBearer(auto_error=False))])
install(app, agent=True)
app.include_router(router)
app.include_router(rag_router)
qdrant_url = HttpUrl(os.getenv("QDRANT_URL", "http://qdrant:6333"))


class Health(BaseModel):
    status: Literal["ok", "unavailable"]
    qdrant_ready: bool


def qdrant_ready() -> bool:
    try:
        with urlopen(f"{str(qdrant_url).rstrip('/')}/readyz", timeout=2) as result:
            return result.status == 200
    except (URLError, OSError):
        return False


@app.get("/ai/health")
async def health(response: Response) -> Health:
    # A socket timeout alone cannot bound name resolution during a container outage.
    try:
        ready = await asyncio.wait_for(asyncio.to_thread(qdrant_ready), timeout=2.5)
    except asyncio.TimeoutError:
        ready = False
    if not ready:
        response.status_code = 503
        return Health(status="unavailable", qdrant_ready=False)
    return Health(status="ok", qdrant_ready=True)
