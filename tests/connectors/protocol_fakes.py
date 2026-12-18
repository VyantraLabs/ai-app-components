"""In-process fakes of remote protocol servers, shaped like the documented messages."""
from __future__ import annotations

import json
from typing import Any

import httpx

SEARCH_TOOL = {
    "name": "searchDocs",
    "description": "Search the documents",
    "inputSchema": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]},
}
ACTION_TOOL = {
    "name": "tickets/create",
    "description": "Create a ticket",
    "inputSchema": {"type": "object", "properties": {"title": {"type": "string"}}, "required": ["title"]},
}
CONTENT = [
    {"type": "text", "text": "first hit"},
    {"type": "resource", "resource": {"uri": "file:///a.txt", "text": "embedded text"}},
    {"type": "resource", "resource": {"uri": "file:///a.bin", "blob": "AAAA"}},
    {"type": "image", "data": "AAAA", "mimeType": "image/png"},
    {"type": "resource_link", "uri": "https://mcp.example.com/f/1", "name": "report.pdf",
     "mimeType": "application/pdf", "size": 12},
    {"type": "resource_link", "uri": "file:///b.txt", "name": "b.txt"},
]


class Chunked(httpx.AsyncByteStream):
    def __init__(self, data: bytes, size: int = 7):
        self.data, self.size = data, size

    async def __aiter__(self):
        for i in range(0, len(self.data), self.size):
            yield self.data[i:i + self.size]


class McpServer:
    """Streamable HTTP, revision 2026-07-28: tools/call and a paged tools/list."""

    def __init__(self, *, sse: bool = False, newline: str = "\n", result: dict[str, Any] | None = None,
                 pages: list[list[dict[str, Any]]] | None = None):
        self.sse, self.newline = sse, newline
        self.result = result if result is not None else {
            "resultType": "complete", "content": CONTENT, "structuredContent": {"total": 1},
        }
        self.pages = pages or [[SEARCH_TOOL], [ACTION_TOOL]]
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = json.loads(request.content)
        if body["method"] == "tools/list":
            i = int(body["params"].get("cursor") or ("1" if "cursor" in body["params"] else "0"))
            result: dict[str, Any] = {"resultType": "complete", "tools": self.pages[i]}
            if i + 1 < len(self.pages):
                result["nextCursor"] = "" if i == 0 else str(i + 1)  # "" is a valid cursor
        else:
            result = self.result
        return self.reply({"jsonrpc": "2.0", "id": body["id"], "result": result})

    def reply(self, message: dict[str, Any], status: int = 200) -> httpx.Response:
        if not self.sse:
            return httpx.Response(status, json=message)
        note = {"jsonrpc": "2.0", "method": "notifications/progress", "params": {"progress": 1}}
        ask = {"jsonrpc": "2.0", "id": message["id"], "method": "ping"}
        text = json.dumps(message, indent=1)  # several data lines
        lines = [": keep-alive", "event: message", f"data: {json.dumps(note)}", "", f"data: {json.dumps(ask)}", "",
                 *(f"data: {part}" for part in text.split("\n")), "", "data: not json", ""]
        data = "".join(line + self.newline for line in lines).encode()
        return httpx.Response(status, headers={"content-type": "text/event-stream"}, stream=Chunked(data))


A2A_TASK = {
    "id": "task-1", "contextId": "ctx-1", "status": {"state": "TASK_STATE_COMPLETED"},
    "artifacts": [
        {"artifactId": "a1", "name": "answer", "parts": [{"text": "first hit"}, {"data": {"total": 1}}]},
        {"artifactId": "a2", "parts": [{"text": "second hit"}]},
    ],
}


class A2aServer:
    """A2A 1.0 JSON-RPC binding: blocking SendMessage."""

    def __init__(self, result: dict[str, Any] | None = None):
        self.result = result if result is not None else {"task": A2A_TASK}
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = json.loads(request.content)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": self.result})
