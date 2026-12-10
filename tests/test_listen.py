"""Tests for the notification stream."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable

import aiohttp
import pytest

from aiostreamdeck_mcp import (
    NOTIFICATION_RESOURCES_LIST_CHANGED,
    NOTIFICATION_RESOURCES_UPDATED,
    Notification,
    StreamDeckMCPClient,
)

from .fake_server import FakeStreamDeck


async def _wait_for(condition: Callable[[], bool], timeout: float = 3.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


@contextlib.asynccontextmanager
async def _listening(client: StreamDeckMCPClient, **kwargs: object):  # type: ignore[no-untyped-def]
    task = asyncio.create_task(client.listen(min_backoff=0.01, max_backoff=0.05, **kwargs))  # type: ignore[arg-type]
    try:
        yield task
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_notifications_are_delivered(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    received: list[Notification] = []
    remove = client.add_notification_listener(received.append)
    connected: list[bool] = []
    async with _listening(client, on_connected=lambda: connected.append(True)):
        await _wait_for(lambda: bool(fake.streams))
        assert connected == [True]
        await fake.push({"jsonrpc": "2.0", "method": NOTIFICATION_RESOURCES_LIST_CHANGED})
        await fake.push(
            {
                "jsonrpc": "2.0",
                "method": NOTIFICATION_RESOURCES_UPDATED,
                "params": {"uri": "canvas-device://current"},
            }
        )
        await fake.push({"jsonrpc": "2.0", "method": "notifications/odd", "params": [1]})
        await fake.push({"jsonrpc": "2.0", "id": 99, "result": {}})  # stray response: ignored
        await _wait_for(lambda: len(received) == 3)
    assert received[0].method == NOTIFICATION_RESOURCES_LIST_CHANGED
    assert received[0].uri is None
    assert received[1].uri == "canvas-device://current"
    assert received[2].params == {}
    remove()
    remove()  # removing twice is harmless
    assert client._listeners == []


async def test_reconnects_after_stream_ends(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    events: list[str] = []
    async with _listening(
        client,
        on_connected=lambda: events.append("up"),
        on_disconnected=lambda: events.append("down"),
    ):
        await _wait_for(lambda: events == ["up"])
        await fake.end_streams()
        await _wait_for(lambda: events == ["up", "down", "up"])


async def test_reconnects_after_session_expired(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    events: list[str] = []
    async with _listening(client, on_connected=lambda: events.append("up")):
        await _wait_for(lambda: events == ["up"])
        fake.expire_sessions()
        await fake.end_streams()
        await _wait_for(lambda: events == ["up", "up"])
    assert fake.initialize_count == 2


async def test_retries_while_unreachable(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.fail_status = 503
    events: list[str] = []
    async with _listening(client, on_connected=lambda: events.append("up")):
        await asyncio.sleep(0.1)
        assert events == []
        fake.fail_status = None
        await _wait_for(lambda: events == ["up"])


async def test_stream_not_available(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.stream_status = 405
    async with _listening(client):
        await _wait_for(lambda: fake.initialize_count >= 1)
        await asyncio.sleep(0.1)
    assert fake.streams == {}


async def test_reconnect_failure_is_retried(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    events: list[str] = []
    async with _listening(client, on_connected=lambda: events.append("up")):
        await _wait_for(lambda: events == ["up"])
        fake.expire_sessions()
        fake.fail_status = 500
        await fake.end_streams()
        await asyncio.sleep(0.1)
        fake.fail_status = None
        await _wait_for(lambda: events == ["up", "up"])


async def test_stream_connection_error(http: aiohttp.ClientSession) -> None:
    mcp = StreamDeckMCPClient("127.0.0.1", 9, session=http, request_timeout=0.5)
    mcp._session_id = "pretend"
    with pytest.raises(Exception, match="Notification stream broke"):
        await mcp._stream(None)


async def test_server_ping_is_answered(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    async with _listening(client):
        await _wait_for(lambda: bool(fake.streams))
        await fake.push({"jsonrpc": "2.0", "id": "p1", "method": "ping"})
        await fake.push({"jsonrpc": "2.0", "id": "p2", "method": "sampling/createMessage"})
        await _wait_for(lambda: len(fake.replies) == 2)
    by_id = {reply["id"]: reply for reply in fake.replies}
    assert by_id["p1"]["result"] == {}
    assert by_id["p2"]["error"]["code"] == -32601


async def test_reply_failure_is_ignored(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    async with _listening(client):
        await _wait_for(lambda: bool(fake.streams))
        fake.fail_status = 500
        await fake.push({"jsonrpc": "2.0", "id": "p1", "method": "ping"})
        await _wait_for(lambda: "Could not answer server request" in caplog.text)


async def test_listener_errors_are_logged(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, caplog: pytest.LogCaptureFixture
) -> None:
    received: list[Notification] = []

    def broken(_: Notification) -> None:
        raise RuntimeError("listener bug")

    client.add_notification_listener(broken)
    client.add_notification_listener(received.append)
    async with _listening(client):
        await _wait_for(lambda: bool(fake.streams))
        await fake.push({"jsonrpc": "2.0", "method": NOTIFICATION_RESOURCES_LIST_CHANGED})
        await _wait_for(lambda: len(received) == 1)
    assert "listener bug" in caplog.text


async def test_notification_inside_response_stream(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: list[Notification] = []
    client.add_notification_listener(received.append)
    await client.connect()
    original_reply = fake._reply

    def with_progress(payload: dict[str, object], session_id: str | None = None) -> object:
        response = original_reply(payload, session_id)
        progress = (
            'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}\n\n'
        )
        response.text = progress + (response.text or "")
        return response

    monkeypatch.setattr(fake, "_reply", with_progress)
    await client.get_devices()
    assert [n.method for n in received] == ["notifications/progress"]


async def test_close_cancels_pending_replies(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    await client.connect()
    client._answer_server_request("x", "ping")
    assert client._background
    await client.close()
    await asyncio.sleep(0)
    assert not client._background
