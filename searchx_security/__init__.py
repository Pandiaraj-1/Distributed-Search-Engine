"""HTTP boundaries shared by the legacy API and the isolated AI service."""
import asyncio
import json
import logging
import os
import secrets
import time
from collections import deque
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

LOG = logging.getLogger("searchx.audit")
LOG.setLevel(logging.INFO)
LOG.propagate = False
if not LOG.handlers:
    LOG.addHandler(logging.StreamHandler())
for name in ("httpx", "httpcore", "elastic_transport"):
    logging.getLogger(name).setLevel(logging.ERROR)
ERRORS = {
    400: "bad_request", 401: "unauthorized", 403: "forbidden", 404: "not_found",
    405: "method_not_allowed", 408: "request_timeout", 413: "request_too_large",
    415: "unsupported_media_type", 422: "invalid_arguments", 429: "rate_limited",
    500: "internal_error", 503: "unavailable", 504: "timeout",
}


def error(status: int, request_id: str) -> JSONResponse:
    headers = {401: {"WWW-Authenticate": "Bearer"}, 429: {"Retry-After": "60"}}
    return JSONResponse({"error": {"code": ERRORS.get(status, "request_failed"),
                                   "request_id": request_id}},
                        status_code=status, headers=headers.get(status))


def authorized(request: Request, roles: tuple[str, ...]) -> int:
    values = request.headers.getlist("authorization")
    if len(values) != 1:
        return 401
    scheme, _, token = values[0].partition(" ")
    if not token.isprintable() or " " in token or scheme.lower() != "bearer" or not token.isascii() or len(token) < 32:
        return 401
    for role in ("MCP", "AI"):
        expected = os.getenv(f"SEARCHX_{role}_TOKEN", "")
        if expected.isascii() and secrets.compare_digest(token, expected):
            return 0 if role in roles else 403
    return 401


def install(app: FastAPI, *, agent: bool) -> None:
    origins = [o.strip() for o in os.getenv(
        "SEARCHX_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000"
    ).split(",") if o.strip() and "*" not in o]
    app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["GET", "POST"],
                       allow_headers=["Authorization", "Content-Type"], expose_headers=["X-Request-ID"])

    async def invalid(request: Request, exc: Exception) -> JSONResponse:
        status = exc.status_code if isinstance(exc, HTTPException) else 422
        return error(status, request.state.request_id)

    app.add_exception_handler(HTTPException, invalid)
    app.add_exception_handler(RequestValidationError, invalid)
    app.add_middleware(Boundary, agent=agent, origins=origins)


class Boundary:
    """One finite queue per traffic class per process. No client-controlled keys."""

    def __init__(self, app, agent: bool, origins: list[str]):
        self.app, self.agent, self.origins = app, agent, origins
        self.windows = {}
        self.active = 0

    def admit(self, group: str, limit: int) -> bool:
        now = time.monotonic()
        queue = self.windows.setdefault(group, deque())
        while queue and queue[0] <= now - 60:
            queue.popleft()
        if len(queue) >= limit:
            return False
        queue.append(now)
        return True

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        request = Request(scope, receive)
        rid = request.state.request_id = uuid4().hex
        started = time.monotonic()
        status = 0
        path = scope["path"]
        protected = (self.agent and path not in ("/docs", "/openapi.json", "/redoc")) or path.startswith("/readonly/")
        origin = request.headers.get("origin")

        async def respond(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                headers = message["headers"]
                headers.append((b"x-request-id", rid.encode()))
                if protected or (not self.agent and path in ("/search", "/autocomplete", "/stats", "/health/live", "/health/ready")):
                    headers.append((b"cache-control", b"no-store"))
                if origin in self.origins and not any(k == b"access-control-allow-origin" for k, _ in headers):
                    headers.extend([(b"access-control-allow-origin", origin.encode()),
                                    (b"vary", b"Origin"), (b"access-control-expose-headers", b"X-Request-ID")])
            await send(message)

        async def reject(code):
            await error(code, rid)(scope, receive, respond)

        async def handle():
            if origin and origin not in self.origins:
                return await reject(403)
            if request.method == "OPTIONS":
                headers = request.headers.get("access-control-request-headers", "").lower()
                allowed = {"accept", "accept-language", "content-language", "content-type", "authorization"}
                if headers and any(h.strip() not in allowed for h in headers.split(",")):
                    return await reject(403)
                if request.headers.get("access-control-request-method", "GET") not in ("GET", "POST"):
                    return await reject(403)
                return await self.app(scope, receive, respond)
            if protected:
                roles = ("MCP",) if not self.agent else ("AI",)
                if path == "/ai/semantic-search":
                    roles = ("AI", "MCP")
                denial = authorized(request, roles)
                if denial:
                    return await reject(denial if self.admit("denied", 120) else 429)
                if scope["query_string"] and self.agent:
                    return await reject(422)
            health = path == "/ai/health" if self.agent else path in ("/health/live", "/health/ready")
            group = "health" if health else "ai" if self.agent else "search"
            if not self.admit(group, {"health": 60, "ai": 60, "search": 600}[group]):
                return await reject(429)
            if self.active >= (8 if self.agent else 32) and not health:
                return await reject(429)
            if len(scope["query_string"]) > 4096:
                return await reject(413)
            if len(request.query_params.multi_items()) != len(request.query_params):
                return await reject(422)
            if request.method == "POST" and self.agent:
                media = request.headers.get("content-type", "").split(";")[0].strip()
                if media.lower() != "application/json":
                    return await reject(415)
            data = bytearray()
            while True:
                message = await asyncio.wait_for(receive(), timeout=5)
                if message["type"] == "http.disconnect":
                    return
                if len(data) + len(message.get("body", b"")) > 16384:
                    return await reject(413)
                data.extend(message.get("body", b""))
                if not message.get("more_body", False):
                    break
            if data and request.method == "POST" and self.agent:
                try:
                    json.loads(data, object_pairs_hook=unique_fields)
                except (ValueError, RecursionError):
                    return await reject(422)
            if self.active >= (8 if self.agent else 32) and not health:
                return await reject(429)
            delivered = False

            async def replay():
                nonlocal delivered
                if delivered:
                    return await receive()
                delivered = True
                return {"type": "http.request", "body": bytes(data), "more_body": False}

            self.active += 1
            try:
                await self.app(scope, replay, respond)
            finally:
                self.active -= 1

        try:
            budget = 125 if path == "/api/ai/ask" else 15
            await asyncio.wait_for(handle(), timeout=budget)
        except asyncio.TimeoutError:
            if not status:
                await reject(504)
        except Exception:
            if not status:
                await reject(500)
        finally:
            route = getattr(scope.get("route"), "path", "unmatched")
            LOG.info(json.dumps({"event": "http", "request_id": rid, "route": route,
                                 "status": status, "ms": round((time.monotonic()-started)*1000)}))


def unique_fields(pairs: list[tuple]) -> dict:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON fields")
    return fields
