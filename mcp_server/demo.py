"""Live smoke test using one initialized stdio MCP session."""
import asyncio

from .client import connect, discover
from .workflow import run


async def demo() -> None:
    async with connect() as session:
        names = await discover(session)
        print("tools/list", names)
        assert set(names) == {"keyword_search", "semantic_search", "get_document", "get_index_stats"}
        for name, args in [
            ("keyword_search", {"query": "python", "limit": 1}),
            ("semantic_search", {"query": "How do computers learn from examples?", "limit": 1}),
            ("get_index_stats", {}),
        ]:
            result = await run(session, name, args)
            assert result.get("attempted") == [name] and not result.get("error"), result.get("error")
            data = result["data"]
            if name == "get_index_stats":
                print("tools/call", name, data)
                continue
            hit = data["results"][0]
            print("tools/call", name, hit["page_id"], hit["title"])
            if name == "semantic_search":
                doc = await run(session, "get_document", {"page_id": hit["page_id"]})
                assert not doc.get("error"), doc.get("error")
                assert hit["url"] == doc["data"]["url"]
                print("tools/call get_document", doc["data"]["page_id"],
                      len(doc["data"]["content"]), "characters")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(demo(), timeout=60))
