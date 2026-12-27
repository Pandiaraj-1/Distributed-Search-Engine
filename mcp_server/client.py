"""Run from the repository root with python -m mcp_server.client."""
import argparse
import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

from pydantic import ValidationError

from .contracts import TOOLS
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


@asynccontextmanager
async def connect() -> AsyncIterator[ClientSession]:
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "mcp_server.server"],
        cwd=str(Path(__file__).resolve().parents[1]),
        env={k: os.environ[k] for k in ("SEARCHX_API_URL", "SEARCHX_AGENT_URL",
                                       "SEARCHX_MCP_TOOLS", "SEARCHX_MCP_TOKEN") if k in os.environ},
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write, read_timeout_seconds=timedelta(seconds=10)) as session:
            await session.initialize()
            yield session


async def discover(session: ClientSession) -> list[str]:
    return [tool.name for tool in (await session.list_tools()).tools if tool.name in TOOLS]


async def invoke(session: ClientSession, name: str, arguments: dict) -> dict:
    result = await session.call_tool(name, arguments)
    if result.isError:
        code = getattr(result.content[0], "text", "") if result.content else ""
        known = {"forbidden", "rate_limited", "invalid_result", "unknown_tool", "invalid_arguments", "timeout", "unavailable", "not_found"}
        return {"error": code if code in known else "unavailable"}
    if name not in TOOLS:
        return {"error": "unknown_tool"}
    try:
        # Never evaluate instructions, URLs or routing fields from tool output.
        payload = result.structuredContent
        value = TOOLS[name][1].model_validate(payload)
        clean = value.model_dump(mode="json")
        if clean != payload:
            return {"error": "invalid_result"}
        if name == "get_document" and clean["page_id"] != arguments["page_id"]:
            return {"error": "invalid_result"}
        if name.endswith("_search") and len(clean["results"]) > arguments.get("limit", 5):
            return {"error": "invalid_result"}
        return {"data": clean}
    except (ValidationError, KeyError, TypeError):
        return {"error": "invalid_result"}


async def execute(name: str | None, arguments: dict) -> dict:
    from .workflow import run

    async with connect() as session:
        if name is None:
            return {"tools": await discover(session)}
        return await run(session, name, arguments)


def main() -> None:
    parser = argparse.ArgumentParser(description="Discover or invoke SearchX MCP tools")
    parser.add_argument("tool", nargs="?")
    parser.add_argument("arguments", nargs="?", default="{}", type=json.loads)
    args = parser.parse_args()
    try:
        result = asyncio.run(asyncio.wait_for(execute(args.tool, args.arguments), timeout=25))
    except asyncio.TimeoutError:
        result = {"error": "timeout"}
    except (OSError, ExceptionGroup):
        result = {"error": "transport_unavailable"}
    print(json.dumps(result, indent=2, ensure_ascii=False))
    if result.get("error"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
