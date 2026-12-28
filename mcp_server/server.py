"""Official Python MCP SDK server. Standard output belongs to the protocol."""
import asyncio
import os
import json
import sys
import time
from collections import deque
from uuid import uuid4

import httpx
from mcp import types
from mcp.server import Server
from mcp.server.stdio import stdio_server
from pydantic import BaseModel, ValidationError

from .contracts import TOOLS, Document, KeywordResults, Lookup, Query, SemanticResults, Stats

server = Server("searchx")
SEARCH = os.getenv("SEARCHX_API_URL", "http://127.0.0.1:8000").rstrip("/")
AGENT = os.getenv("SEARCHX_AGENT_URL", "http://127.0.0.1:8001").rstrip("/")


# The trusted stdio launcher grants a fixed set for this server process.
GRANTS = frozenset(os.getenv("SEARCHX_MCP_TOOLS", "").split(",")) & TOOLS.keys()
TOKEN = os.getenv("SEARCHX_MCP_TOKEN", "")
CALLS = deque()


@server.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(name=name, description=description, inputSchema=args.model_json_schema(),
                   outputSchema=result.model_json_schema(),
                   annotations=types.ToolAnnotations(readOnlyHint=True, destructiveHint=False,
                                                     idempotentHint=True, openWorldHint=False))
        for name, (args, result, description) in TOOLS.items() if name in GRANTS and len(TOKEN) >= 32
    ]


async def fetch(name: str, args: BaseModel) -> BaseModel:
    headers = {"Authorization": f"Bearer {TOKEN}"}
    async with httpx.AsyncClient(timeout=8, trust_env=False, headers=headers) as client:
        if name == "keyword_search" and isinstance(args, Query):
            response = await client.get(f"{SEARCH}/readonly/search",
                                        params={"q": args.query, "size": args.limit})
            return KeywordResults.model_validate(response.raise_for_status().json())
        if name == "semantic_search" and isinstance(args, Query):
            response = await client.post(f"{AGENT}/ai/semantic-search",
                                         json={"query": args.query, "top_k": args.limit})
            return SemanticResults.model_validate(response.raise_for_status().json())
        if name == "get_document" and isinstance(args, Lookup):
            response = await client.get(f"{SEARCH}/readonly/documents/{args.page_id}")
            doc = Document.model_validate(response.raise_for_status().json())
            if doc.page_id != args.page_id:
                raise ValueError("Mismatched document")
            return doc
        if name == "get_index_stats":
            response = await client.get(f"{SEARCH}/readonly/stats")
            data = response.raise_for_status().json()
            return Stats(total_pages=data["database"]["total_pages"],
                         total_links=data["database"]["total_links"],
                         indexed_documents=data["search_engine"]["indexed_documents"],
                         index_name=data["search_engine"]["index_name"])
        raise ValueError("Unsupported tool")


def failure(code: str) -> types.CallToolResult:
    return types.CallToolResult(isError=True, content=[types.TextContent(type="text", text=code)])


@server.call_tool(validate_input=False)
async def call_tool(name: str, arguments: dict) -> dict | types.CallToolResult:
    rid = uuid4().hex
    started = time.monotonic()
    while CALLS and CALLS[0] <= started - 60:
        CALLS.popleft()
    if len(CALLS) >= 60:
        result = failure("rate_limited")
    else:
        CALLS.append(started)
        result = await dispatch(name, arguments)
    code = result.content[0].text if isinstance(result, types.CallToolResult) else "ok"
    print(json.dumps({"event": "mcp", "request_id": rid, "tool": name if name in TOOLS else "unknown",
                      "code": code, "ms": round((time.monotonic()-started)*1000)}), file=sys.stderr)
    return result


async def dispatch(name: str, arguments: dict) -> dict | types.CallToolResult:
    # Strict Pydantic validation also rejects coercions and unknown fields.
    if name not in TOOLS:
        return failure("unknown_tool")
    if name not in GRANTS or len(TOKEN) < 32:
        return failure("forbidden")
    try:
        args = TOOLS[name][0].model_validate(arguments)
    except ValidationError:
        return failure("invalid_arguments")
    try:
        value = await asyncio.wait_for(fetch(name, args), timeout=9)
        if isinstance(args, Query) and len(value.results) > args.limit:
            return failure("invalid_result")
        return value.model_dump(mode="json")
    except (httpx.TimeoutException, asyncio.TimeoutError):
        return failure("timeout")
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in (401, 403):
            return failure("forbidden")
        if exc.response.status_code == 429:
            return failure("rate_limited")
        if exc.response.status_code in (408, 504):
            return failure("timeout")
        if exc.response.status_code == 404 and name == "get_document":
            return failure("not_found")
        return failure("unavailable")
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return failure("unavailable")


async def main() -> None:
    async with stdio_server() as (reader, writer):
        await server.run(reader, writer, server.create_initialization_options())


if __name__ == "__main__":
    asyncio.run(main())
