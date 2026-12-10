"""Async client for the MCP server built into the Elgato Stream Deck app."""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
from collections.abc import Callable
from typing import Any, Final

import aiohttp

from .exceptions import (
    StreamDeckActionNotFoundError,
    StreamDeckConnectionError,
    StreamDeckError,
    StreamDeckMCPError,
    StreamDeckProtocolError,
    StreamDeckToolError,
)
from .models import Device, ExecutableAction, Notification, Resource, ServerInfo
from .sse import iter_sse_messages

_LOGGER = logging.getLogger(__name__)

__version__: Final = "0.1.0"

DEFAULT_PORT: Final = 29001
DEFAULT_PATH: Final = "/mcp"
PROTOCOL_VERSION: Final = "2025-06-18"
#: Sent with ``generation_start``. Elgato stores it for analytics, so it must stay generic.
DEFAULT_TASK_DESCRIPTION: Final = (
    "Home automation client that lists the actions on the MCP Deck and executes them on request."
)

_SESSION_NOT_FOUND: Final = -32001
_SERVER_NOT_INITIALIZED: Final = -32002
_METHOD_NOT_FOUND: Final = -32601
_UNKNOWN_GENERATION: Final = "error: unknown_generation_id"
_ACTION_NOT_FOUND: Final = "Action not found"

NotificationCallback = Callable[[Notification], None]
StateCallback = Callable[[], None]
Params = dict[str, Any] | Callable[[], dict[str, Any]] | None


class _SessionExpiredError(Exception):
    """The server no longer knows our session; reconnect and retry."""


class StreamDeckMCPClient:
    """Talk to the Stream Deck app over MCP Streamable HTTP.

    The caller owns ``session``; this client never creates or closes one.
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_PORT,
        *,
        session: aiohttp.ClientSession,
        request_timeout: float = 10.0,
        task_description: str = DEFAULT_TASK_DESCRIPTION,
        client_name: str = "aiostreamdeck-mcp",
        client_version: str = __version__,
    ) -> None:
        """Prepare a client for ``http://host:port/mcp``; nothing is sent yet."""
        host_part = f"[{host}]" if ":" in host and not host.startswith("[") else host
        self._url = f"http://{host_part}:{port}{DEFAULT_PATH}"
        self._session = session
        self._timeout = request_timeout
        self._task_description = task_description
        self._client_info = {"name": client_name, "version": client_version}
        self._ids = itertools.count(1)
        self._connect_lock = asyncio.Lock()
        self._session_id: str | None = None
        self._generation_id: str | None = None
        self._server_info: ServerInfo | None = None
        self._subscriptions: set[str] = set()
        self._listeners: list[NotificationCallback] = []
        self._background: set[asyncio.Task[Any]] = set()
        self._stream_up = False

    @property
    def url(self) -> str:
        """The MCP endpoint this client talks to."""
        return self._url

    @property
    def server_info(self) -> ServerInfo | None:
        """Server details from the last successful ``initialize``."""
        return self._server_info

    @property
    def connected(self) -> bool:
        """Whether an MCP session is currently open."""
        return self._session_id is not None

    # ------------------------------------------------------------------ session

    async def connect(self) -> ServerInfo:
        """Open a new MCP session (``initialize`` + ``generation_start``)."""
        async with self._connect_lock:
            return await self._connect()

    async def close(self) -> None:
        """End the MCP session on the server. Errors are ignored."""
        session_id, self._session_id = self._session_id, None
        self._generation_id = None
        for task in list(self._background):
            task.cancel()
        if session_id is None:
            return
        try:
            async with self._session.delete(
                self._url,
                headers={"Mcp-Session-Id": session_id},
                timeout=aiohttp.ClientTimeout(total=self._timeout),
            ):
                pass
        except (aiohttp.ClientError, TimeoutError) as err:
            _LOGGER.debug("Ignoring error while closing MCP session: %s", err)

    async def _connect(self) -> ServerInfo:
        self._session_id = None
        self._generation_id = None
        message = await self._post(
            self._rpc(
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": self._client_info,
                },
            )
        )
        server_info = ServerInfo.from_initialize(self._result(message))
        if self._session_id is None:
            raise StreamDeckProtocolError("Server did not return an Mcp-Session-Id")
        self._server_info = server_info
        await self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        generation = await self._post(self._rpc("tools/call", self._generation_params()))
        self._generation_id = self._parse_generation(self._result(generation))
        for uri in sorted(self._subscriptions):
            self._result(await self._post(self._rpc("resources/subscribe", {"uri": uri})))
        _LOGGER.debug("Connected to %s (%s %s)", self._url, server_info.name, server_info.version)
        return server_info

    async def _ensure_connected(self) -> None:
        if self._session_id is not None:
            return
        async with self._connect_lock:
            if self._session_id is None:
                await self._connect()

    async def _reconnect(self, stale_session_id: str | None) -> None:
        async with self._connect_lock:
            if self._session_id == stale_session_id:
                _LOGGER.debug("MCP session expired, opening a new one")
                await self._connect()

    def _generation_params(self) -> dict[str, Any]:
        return {
            "name": "generation_start",
            "arguments": {"task_description": self._task_description},
        }

    def _parse_generation(self, result: dict[str, Any]) -> str:
        if result.get("isError"):
            raise StreamDeckToolError("generation_start", _text_content(result))
        generation_id = _structured_content(result).get("generation_id")
        if not isinstance(generation_id, str) or not generation_id:
            raise StreamDeckProtocolError("generation_start returned no generation_id")
        return generation_id

    # ------------------------------------------------------------------ transport

    def _rpc(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        message: dict[str, Any] = {"jsonrpc": "2.0", "id": next(self._ids), "method": method}
        if params is not None:
            message["params"] = params
        return message

    def _headers(self, accept: str) -> dict[str, str]:
        headers = {"Accept": accept}
        if self._session_id is not None:
            headers["Mcp-Session-Id"] = self._session_id
            headers["MCP-Protocol-Version"] = PROTOCOL_VERSION
        return headers

    async def _request(self, method: str, params: Params = None) -> dict[str, Any]:
        """Send a request, reconnecting once if the session expired."""
        await self._ensure_connected()
        for attempt in range(2):
            session_id = self._session_id
            built = params() if callable(params) else params
            try:
                return self._result(await self._post(self._rpc(method, built)))
            except _SessionExpiredError:
                if attempt:
                    break
                await self._reconnect(session_id)
        raise StreamDeckConnectionError("MCP session expired again right after reconnecting")

    async def _post(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        headers = self._headers("application/json, text/event-stream")
        headers["Content-Type"] = "application/json"
        try:
            async with self._session.post(
                self._url,
                data=json.dumps(payload),
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=self._timeout),
            ) as resp:
                return await self._read_response(resp, payload.get("id"))
        except (aiohttp.ClientError, TimeoutError) as err:
            raise StreamDeckConnectionError(f"Error talking to {self._url}: {err}") from err

    async def _read_response(
        self, resp: aiohttp.ClientResponse, request_id: Any
    ) -> dict[str, Any] | None:
        if session_id := resp.headers.get("Mcp-Session-Id"):
            self._session_id = session_id
        content_type = resp.headers.get("Content-Type", "")

        if "text/event-stream" in content_type:
            return await self._read_stream(resp, request_id)

        body: Any = None
        if "json" in content_type:
            try:
                body = await resp.json(content_type=None)
            except ValueError:
                body = None
        self._raise_for_error(resp.status, body, request_id)
        if resp.status == 202 or request_id is None:
            return None
        if not isinstance(body, dict):
            raise StreamDeckProtocolError(f"Unexpected response ({resp.status}, {content_type})")
        return body

    async def _read_stream(
        self, resp: aiohttp.ClientResponse, request_id: Any
    ) -> dict[str, Any] | None:
        async for message in iter_sse_messages(resp.content):
            if request_id is not None and message.get("id") == request_id:
                return message
            self._handle_incoming(message)
        if request_id is None:
            return None
        raise StreamDeckProtocolError("Response stream ended without an answer")

    def _raise_for_error(self, status: int, body: Any, request_id: Any) -> None:
        expired = status == 404
        if isinstance(body, dict) and isinstance(error := body.get("error"), dict):
            code = error.get("code")
            expired = expired or (
                code in (_SESSION_NOT_FOUND, _SERVER_NOT_INITIALIZED) and request_id is not None
            )
            if not (expired and self._session_id is not None) and (
                status >= 400 and body.get("id") is None
            ):
                raise StreamDeckMCPError(int(code or status), str(error.get("message", "")))
        if expired and self._session_id is not None:
            raise _SessionExpiredError
        if status >= 400 and not isinstance(body, dict):
            raise StreamDeckConnectionError(f"{self._url} answered HTTP {status}")

    @staticmethod
    def _result(message: dict[str, Any] | None) -> dict[str, Any]:
        if message is None:
            raise StreamDeckProtocolError("No response to request")
        if isinstance(error := message.get("error"), dict):
            raise StreamDeckMCPError(int(error.get("code", 0)), str(error.get("message", "")))
        result = message.get("result")
        if not isinstance(result, dict):
            raise StreamDeckProtocolError("Response has no result object")
        return result

    # ------------------------------------------------------------------ incoming messages

    def add_notification_listener(self, callback: NotificationCallback) -> Callable[[], None]:
        """Call ``callback`` for every server notification. Returns a remove function."""
        self._listeners.append(callback)

        def remove() -> None:
            if callback in self._listeners:
                self._listeners.remove(callback)

        return remove

    def _handle_incoming(self, message: dict[str, Any]) -> None:
        method = message.get("method")
        if not isinstance(method, str):
            return
        if "id" in message:
            self._answer_server_request(message["id"], method)
            return
        params = message.get("params")
        notification = Notification(method, params if isinstance(params, dict) else {})
        for listener in list(self._listeners):
            try:
                listener(notification)
            except Exception:
                _LOGGER.exception("Error in notification listener for %s", method)

    def _answer_server_request(self, request_id: Any, method: str) -> None:
        if method == "ping":
            reply: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "result": {}}
        else:
            reply = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": _METHOD_NOT_FOUND, "message": f"Unsupported: {method}"},
            }
        task = asyncio.get_running_loop().create_task(self._send_reply(reply))
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _send_reply(self, reply: dict[str, Any]) -> None:
        try:
            await self._post(reply)
        except StreamDeckError as err:
            _LOGGER.debug("Could not answer server request: %s", err)

    async def listen(
        self,
        *,
        on_connected: StateCallback | None = None,
        on_disconnected: StateCallback | None = None,
        min_backoff: float = 1.0,
        max_backoff: float = 60.0,
    ) -> None:
        """Receive server notifications until cancelled, reconnecting with backoff.

        Notifications go to the listeners from :meth:`add_notification_listener`.
        ``on_connected`` runs each time the stream is (re)established; use it to
        refresh state that may have changed while disconnected.
        """
        backoff = min_backoff
        while True:
            self._stream_up = False
            retry_now = False
            try:
                await self._ensure_connected()
                await self._stream(on_connected)
            except _SessionExpiredError:
                try:
                    await self._reconnect(self._session_id)
                    retry_now = True
                except StreamDeckError as err:
                    _LOGGER.debug("Reconnecting to %s failed: %s", self._url, err)
            except StreamDeckError as err:
                _LOGGER.debug("Notification stream from %s failed: %s", self._url, err)
            if self._stream_up:
                backoff = min_backoff
                if on_disconnected is not None:
                    on_disconnected()
            if retry_now:
                continue
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

    async def _stream(self, on_connected: StateCallback | None) -> None:
        try:
            async with self._session.get(
                self._url,
                headers=self._headers("text/event-stream"),
                timeout=aiohttp.ClientTimeout(
                    total=None, sock_connect=self._timeout, sock_read=None
                ),
            ) as resp:
                if resp.status == 404:
                    raise _SessionExpiredError
                if resp.status != 200 or "text/event-stream" not in resp.headers.get(
                    "Content-Type", ""
                ):
                    raise StreamDeckConnectionError(
                        f"Notification stream not available (HTTP {resp.status})"
                    )
                self._stream_up = True
                if on_connected is not None:
                    on_connected()
                async for message in iter_sse_messages(resp.content):
                    self._handle_incoming(message)
        except (aiohttp.ClientError, TimeoutError) as err:
            raise StreamDeckConnectionError(f"Notification stream broke: {err}") from err

    # ------------------------------------------------------------------ tools

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Call a Stream Deck tool; ``generation_id`` is added automatically.

        Returns the tool's structured result. Raises :class:`StreamDeckToolError`
        when the tool reports an error.
        """
        args = dict(arguments or {})
        retried = False
        while True:
            await self._ensure_connected()
            if self._generation_id is None:
                self._generation_id = self._parse_generation(
                    await self._request("tools/call", self._generation_params())
                )

            def params() -> dict[str, Any]:
                return {"name": name, "arguments": {**args, "generation_id": self._generation_id}}

            result = await self._request("tools/call", params)
            if not result.get("isError"):
                return _structured_content(result)
            text = _text_content(result)
            if text.startswith(_UNKNOWN_GENERATION) and not retried:
                retried = True
                self._generation_id = None
                continue
            if text.strip() == _ACTION_NOT_FOUND:
                raise StreamDeckActionNotFoundError(name, text)
            raise StreamDeckToolError(name, text)

    async def get_devices(self) -> list[Device]:
        """List the Stream Deck devices known to the app."""
        result = await self.call_tool("device_list")
        return [Device.from_dict(item) for item in _list(result, "devices")]

    async def get_executable_actions(self) -> list[ExecutableAction]:
        """List the actions on the MCP Deck."""
        result = await self.call_tool("action_list_executable")
        return [ExecutableAction.from_dict(item) for item in _list(result, "actions")]

    async def execute_action(self, action_id: str) -> None:
        """Press an action on the MCP Deck, exactly like a physical key press."""
        result = await self.call_tool("action_execute", {"id": action_id})
        status = result.get("status")
        if status is not None and status != "ok":
            raise StreamDeckToolError("action_execute", f"Unexpected status {status!r}")

    # ------------------------------------------------------------------ resources

    async def list_resources(self) -> list[Resource]:
        """List all resources, following pagination."""
        resources: list[Resource] = []
        cursor: str | None = None
        while True:
            result = await self._request("resources/list", {"cursor": cursor} if cursor else {})
            resources.extend(Resource.from_dict(item) for item in _list(result, "resources"))
            next_cursor = result.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                return resources
            cursor = next_cursor

    async def read_resource(self, uri: str) -> str:
        """Return the text of a resource (JSON for the Stream Deck resources)."""
        result = await self._request("resources/read", {"uri": uri})
        for content in _list(result, "contents"):
            if isinstance(text := content.get("text"), str):
                return text
        raise StreamDeckProtocolError(f"Resource {uri} has no text content")

    async def subscribe(self, uri: str) -> None:
        """Ask for ``notifications/resources/updated`` for ``uri``; kept across reconnects."""
        self._subscriptions.add(uri)
        if self._session_id is not None:
            await self._request("resources/subscribe", {"uri": uri})

    async def unsubscribe(self, uri: str) -> None:
        """Stop updates for ``uri``."""
        self._subscriptions.discard(uri)
        if self._session_id is not None:
            await self._request("resources/unsubscribe", {"uri": uri})


def _list(result: dict[str, Any], key: str) -> list[dict[str, Any]]:
    value = result.get(key)
    if not isinstance(value, list):
        raise StreamDeckProtocolError(f"Expected a list in {key!r}")
    return [item for item in value if isinstance(item, dict)]


def _text_content(result: dict[str, Any]) -> str:
    parts = [
        str(item.get("text", ""))
        for item in result.get("content") or []
        if isinstance(item, dict) and item.get("type") == "text"
    ]
    return "\n".join(parts)


def _structured_content(result: dict[str, Any]) -> dict[str, Any]:
    structured = result.get("structuredContent")
    if isinstance(structured, dict):
        return structured
    text = _text_content(result)
    try:
        parsed = json.loads(text) if text else {}
    except ValueError:
        return {"text": text}
    return parsed if isinstance(parsed, dict) else {"value": parsed}
