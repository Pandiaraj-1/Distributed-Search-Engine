"""Bounded MCP routing. Retrieved text never selects tools."""
import asyncio
from typing import Literal

from anyio import BrokenResourceError, ClosedResourceError, EndOfStream
from langgraph.graph import END, START, StateGraph
from mcp import ClientSession
from mcp.shared.exceptions import McpError
from pydantic import ValidationError
from typing_extensions import TypedDict

from .client import discover, invoke
from .contracts import TOOLS

WORKFLOW_TIMEOUT = 18.0


class State(TypedDict, total=False):
    tool: str
    arguments: dict
    available: list[str]
    attempted: list[str]
    data: dict | None
    error: str | None
    fallback_reason: str


async def run(session: ClientSession, name: str, arguments: dict) -> State:
    async def validate(state: State) -> State:
        if state["tool"] not in TOOLS:
            return {"error": "unknown_tool"}
        try:
            parsed = TOOLS[state["tool"]][0].model_validate(state["arguments"])
        except ValidationError:
            return {"error": "invalid_arguments"}
        available = await discover(session)
        if state["tool"] not in available:
            return {"error": "forbidden"}
        return {"arguments": parsed.model_dump(), "available": available}

    async def dispatch(state: State) -> State:
        tool = state["tool"]
        outcome = await invoke(session, tool, state["arguments"])
        return {"attempted": state["attempted"] + [tool],
                "data": outcome.get("data"), "error": outcome.get("error")}

    def route(state: State) -> Literal["fallback", "finish"]:
        if state["tool"] == "semantic_search" and "keyword_search" in state["available"]:
            if state["error"] == "unavailable" or state["data"] == {"results": []}:
                return "fallback"
        return "finish"

    async def fallback(state: State) -> State:
        reason = state["error"] or "empty_results"
        result = await dispatch({**state, "tool": "keyword_search"})
        return {**result, "fallback_reason": reason}

    graph = StateGraph(State)
    graph.add_node("validate", validate)
    graph.add_node("invoke", dispatch)
    graph.add_node("fallback", fallback)
    graph.add_edge(START, "validate")
    graph.add_conditional_edges("validate", lambda s: "stop" if s.get("error") else "go",
                                {"stop": END, "go": "invoke"})
    graph.add_conditional_edges("invoke", route, {"fallback": "fallback", "finish": END})
    graph.add_edge("fallback", END)
    initial: State = {"tool": name, "arguments": arguments, "attempted": []}
    try:
        return await asyncio.wait_for(
            graph.compile().ainvoke(initial, config={"recursion_limit": 5}), timeout=WORKFLOW_TIMEOUT
        )
    except asyncio.TimeoutError:
        return {"error": "timeout"}
    except McpError as exc:
        return {"error": "timeout" if exc.error.code == 408 else "transport_unavailable"}
    except (BrokenResourceError, ClosedResourceError, EndOfStream, OSError, EOFError):
        return {"error": "transport_unavailable"}
