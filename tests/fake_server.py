"""A fake Stream Deck MCP server, modelled on responses recorded from Stream Deck 8.0."""

from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web

ACTION_XBOX: dict[str, Any] = {
    "col": 0,
    "controller": "Keypad",
    "current_state": 0,
    "description": "Einen Tastenbefehl ausführen",
    "id": "11111111-2222-4333-8444-555555555555",
    "plugin_id": "com.elgato.streamdeck.system.hotkey",
    "row": 0,
    "state_count": 1,
    "supported_controllers": ["Encoder", "Keypad"],
    "title": "Ctrl+Alt+8",
    "type_name": "Hotkey",
    "user_description": "Switch the main monitor's input to the Xbox.",
    "uuid": "com.elgato.streamdeck.system.hotkey",
}
ACTION_PC: dict[str, Any] = {
    **ACTION_XBOX,
    "col": 1,
    "id": "66666666-7777-4888-9999-aaaaaaaaaaaa",
    "title": "Ctrl+Alt+F8",
    "user_description": "Switch the main monitor's input to the PC.",
}
DEVICES: list[dict[str, Any]] = [
    {
        "brightness": 80,
        "button_layout": {"columns": 5, "orientation": 0, "rows": 3},
        "capabilities": {
            "brightness": True,
            "rotation": True,
            "screensaver": "still",
            "sleep": True,
        },
        "id": "@(1)[4057/96/EXAMPLE00001]",
        "name": "Stream Deck",
        "profile_count": 1,
        "sleep_timeout_minutes": -1,
        "type": "Stream Deck",
    },
    {
        "button_layout": {"columns": 8, "orientation": 0, "rows": 4},
        "capabilities": {"brightness": False, "rotation": False, "screensaver": "none"},
        "id": "0f0e33aa-0000-4000-8000-000000000001",
        "name": "MCP Deck",
        "profile_count": 1,
        "type": "AI Stream Deck",
    },
]


@dataclass
class FakeStreamDeck:
    """State and behaviour of the fake server; tests poke at it directly."""

    actions: list[dict[str, Any]] = field(default_factory=lambda: [ACTION_XBOX, ACTION_PC])
    sessions: set[str] = field(default_factory=set)
    generations: set[str] = field(default_factory=set)
    executed: list[str] = field(default_factory=list)
    subscriptions: dict[str, set[str]] = field(default_factory=dict)
    received: list[dict[str, Any]] = field(default_factory=list)
    replies: list[dict[str, Any]] = field(default_factory=list)
    json_mode: bool = False
    page_size: int | None = None
    initialize_count: int = 0
    streams: dict[str, asyncio.Queue[dict[str, Any] | None]] = field(default_factory=dict)
    stream_status: int = 200
    fail_status: int | None = None
    omit_session_header: bool = False
    raw_post_response: tuple[int, str, str] | None = None
    expire_after_generation: bool = False

    def app(self) -> web.Application:
        app = web.Application()
        app.router.add_post("/mcp", self.handle_post)
        app.router.add_get("/mcp", self.handle_get)
        app.router.add_delete("/mcp", self.handle_delete)
        return app

    # -- helpers for tests -------------------------------------------------

    def expire_sessions(self) -> None:
        self.sessions.clear()

    def expire_generations(self) -> None:
        self.generations.clear()

    async def push(self, message: dict[str, Any]) -> None:
        for queue in self.streams.values():
            await queue.put(message)

    async def end_streams(self) -> None:
        for queue in self.streams.values():
            await queue.put(None)

    # -- HTTP handlers -----------------------------------------------------

    def _reply(self, payload: dict[str, Any], session_id: str | None = None) -> web.Response:
        headers = {"MCP-Protocol-Version": "2025-06-18"}
        if session_id and not self.omit_session_header:
            headers["Mcp-Session-Id"] = session_id
        if self.json_mode:
            return web.json_response(payload, headers=headers)
        body = f": connected\n\nevent: message\ndata: {json.dumps(payload)}\n\n\n"
        return web.Response(text=body, content_type="text/event-stream", headers=headers)

    async def handle_post(self, request: web.Request) -> web.Response:
        if self.fail_status is not None:
            return web.Response(status=self.fail_status, text="boom")
        if self.raw_post_response is not None:
            status, content_type, text = self.raw_post_response
            return web.Response(status=status, content_type=content_type, text=text)
        message = await request.json()
        self.received.append(message)
        method = message.get("method")
        msg_id = message.get("id")
        session_id = request.headers.get("Mcp-Session-Id")

        if method is None:  # a reply from the client to one of our requests
            self.replies.append(message)
            return web.Response(status=202)

        if method == "initialize":
            self.initialize_count += 1
            new_session = str(uuid.uuid4())
            self.sessions.add(new_session)
            return self._reply(
                {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {"resources": {"subscribe": True, "listChanged": True}},
                        "serverInfo": {"name": "Elgato Stream Deck", "version": "8.0.0.24582"},
                        "instructions": "Controls the Elgato Stream Deck desktop application.",
                    },
                },
                new_session,
            )

        if session_id is None:
            return web.json_response(
                {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {"code": -32002, "message": "Server not initialized"},
                },
                status=400,
            )
        if session_id not in self.sessions:
            return web.json_response(
                {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32001, "message": "Session not found"},
                },
                status=404,
            )
        if msg_id is None:
            return web.Response(status=202)

        result = self._dispatch(method, message.get("params") or {}, session_id)
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": msg_id}
        if "error" in result:
            payload["error"] = result["error"]
        else:
            payload["result"] = result
        return self._reply(payload, session_id)

    def _dispatch(self, method: str, params: dict[str, Any], session_id: str) -> dict[str, Any]:
        if method == "tools/call":
            return self._call_tool(params["name"], params.get("arguments") or {})
        if method == "resources/list":
            resources = [
                {
                    "uri": f"executable-actions://{a['id']}",
                    "name": a["type_name"],
                    "title": a["title"],
                    "description": a["user_description"],
                    "mimeType": "application/json",
                }
                for a in self.actions
            ]
            if self.page_size is None:
                return {"resources": resources}
            start = int(params.get("cursor") or 0)
            page = resources[start : start + self.page_size]
            result: dict[str, Any] = {"resources": page}
            if start + self.page_size < len(resources):
                result["nextCursor"] = str(start + self.page_size)
            return result
        if method == "resources/read":
            uri = params["uri"]
            for action in self.actions:
                if uri == f"executable-actions://{action['id']}":
                    return {
                        "contents": [
                            {"uri": uri, "mimeType": "application/json", "text": json.dumps(action)}
                        ]
                    }
            return {
                "error": {"code": -32002, "message": "Resource not found", "data": {"uri": uri}}
            }
        if method == "resources/subscribe":
            self.subscriptions.setdefault(session_id, set()).add(params["uri"])
            return {}
        if method == "resources/unsubscribe":
            self.subscriptions.setdefault(session_id, set()).discard(params["uri"])
            return {}
        return {"error": {"code": -32601, "message": f"Method not found: {method}"}}

    def _call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        def text(value: str, *, error: bool = False) -> dict[str, Any]:
            result: dict[str, Any] = {"content": [{"type": "text", "text": value}]}
            if error:
                result["isError"] = True
            return result

        def structured(value: dict[str, Any]) -> dict[str, Any]:
            return {
                "content": [{"type": "text", "text": json.dumps(value)}],
                "structuredContent": value,
            }

        if name == "generation_start":
            generation = str(uuid.uuid4())
            self.generations.add(generation)
            if self.expire_after_generation:
                self.expire_sessions()
            return structured({"generation_id": generation})
        known = {
            "action_list_executable",
            "action_execute",
            "device_list",
            "plain_text",
            "list_value",
        }
        if name not in known:
            return {"error": {"code": -32602, "message": f"Unknown tool: {name}"}}
        if args.get("generation_id") not in self.generations:
            return text(
                f"error: unknown_generation_id\n{json.dumps(args.get('generation_id'))} is not valid.",
                error=True,
            )
        if name == "action_list_executable":
            return structured({"actions": self.actions})
        if name == "device_list":
            return structured({"devices": DEVICES})
        if name == "plain_text":
            return text("just text")
        if name == "list_value":
            return text("[1, 2]")
        action_id = args.get("id")
        if not any(a["id"] == action_id for a in self.actions):
            return text("Action not found", error=True)
        self.executed.append(str(action_id))
        return structured({"status": "ok"})

    async def handle_get(self, request: web.Request) -> web.StreamResponse:
        session_id = request.headers.get("Mcp-Session-Id")
        if session_id not in self.sessions:
            return web.json_response(
                {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32001, "message": "Session not found"},
                },
                status=404,
            )
        if self.stream_status != 200:
            return web.Response(status=self.stream_status)
        assert session_id is not None
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self.streams[session_id] = queue
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        await response.write(b": connected\n\n")
        try:
            while (message := await queue.get()) is not None:
                await response.write(f"event: message\ndata: {json.dumps(message)}\n\n".encode())
        finally:
            self.streams.pop(session_id, None)
        return response

    async def handle_delete(self, request: web.Request) -> web.Response:
        self.sessions.discard(request.headers.get("Mcp-Session-Id", ""))
        return web.Response(status=200)
