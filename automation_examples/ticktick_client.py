"""Curator's MCP call path with an injectable HTTP client and four allowed tools."""

import asyncio
import json
import uuid

import httpx

from .sync_support import Failure

READ_TOOLS = {"filter_tasks", "get_task_by_id"}
WRITE_TOOLS = {"create_task", "update_task"}


class TickTick:
    def __init__(self, http: httpx.AsyncClient):
        self.http = http
        self.session = None
        self.ready = False
        self.lock = asyncio.Lock()

    async def _rpc(self, method, params=None, mutation=False, notify=False):
        identifier = uuid.uuid4().hex
        body = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not notify:
            body["id"] = identifier
        headers = {"MCP-Protocol-Version": "2025-03-26"}
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        try:
            response = await self.http.post("/", json=body, headers=headers)
        except httpx.HTTPError:
            raise Failure("ticktick", "network", ambiguous=mutation) from None
        if response.status_code >= 400:
            code = {401: "reauthorize", 403: "forbidden", 429: "rate_limit"}.get(
                response.status_code, "http_" + str(response.status_code)
            )
            raise Failure("ticktick", code, ambiguous=mutation and response.status_code >= 500)
        if len(response.content) > 8 * 1024 * 1024:
            raise Failure("ticktick", "response_too_large", ambiguous=mutation)
        if response.headers.get("Mcp-Session-Id"):
            self.session = response.headers["Mcp-Session-Id"]
        if notify:
            return {}
        try:
            if "text/event-stream" in response.headers.get("content-type", ""):
                candidates, lines = [], []
                for line in response.text.replace("\r\n", "\n").split("\n") + [""]:
                    if line.startswith("data:"):
                        lines.append(line[5:].lstrip())
                    elif not line and lines:
                        candidates.append(json.loads("\n".join(lines)))
                        lines = []
                answer = next(
                    (v for v in candidates if isinstance(v, dict) and v.get("id") == identifier), {}
                )
            else:
                answer = response.json()
            if (
                not isinstance(answer, dict)
                or answer.get("id") != identifier
                or "result" not in answer
                or "error" in answer
            ):
                raise ValueError
            return answer["result"]
        except (ValueError, TypeError):
            raise Failure("ticktick", "mcp_error", ambiguous=mutation) from None

    async def connect(self):
        if self.ready:
            return
        await self._rpc(
            "initialize",
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "curator-sync-example", "version": "1"},
            },
        )
        await self._rpc("notifications/initialized", notify=True)
        self.ready = True

    async def call(self, name, arguments=None):
        if name not in READ_TOOLS | WRITE_TOOLS:
            raise Failure("policy", "ticktick_tool_denied")
        async with self.lock:
            await self.connect()
            mutation = name in WRITE_TOOLS
            result = await self._rpc(
                "tools/call", {"name": name, "arguments": arguments or {}}, mutation=mutation
            )
            if not isinstance(result, dict) or result.get("isError"):
                raise Failure("ticktick", "tool_error", ambiguous=mutation)
            if "structuredContent" in result:
                return result["structuredContent"]
            try:
                texts = [
                    v.get("text", "") for v in result.get("content", []) if v.get("type") == "text"
                ]
                return json.loads("\n".join(texts))
            except (ValueError, TypeError, AttributeError):
                raise Failure("ticktick", "unstructured_result", ambiguous=mutation) from None
