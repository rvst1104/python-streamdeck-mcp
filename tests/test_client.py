"""Tests for StreamDeckMCPClient request/response handling."""

from __future__ import annotations

import socket

import aiohttp
import pytest

from aiostreamdeck_mcp import (
    StreamDeckActionNotFoundError,
    StreamDeckConnectionError,
    StreamDeckMCPClient,
    StreamDeckMCPError,
    StreamDeckProtocolError,
    StreamDeckToolError,
)

from .fake_server import ACTION_PC, ACTION_XBOX, FakeStreamDeck


async def test_connect_reports_server_info(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    assert not client.connected
    info = await client.connect()
    assert client.connected
    assert info.name == "Elgato Stream Deck"
    assert info.version == "8.0.0.24582"
    assert info.protocol_version == "2025-06-18"
    assert client.server_info == info
    assert fake.initialize_count == 1
    assert len(fake.generations) == 1
    sent = fake.received[-1]
    assert sent["params"]["name"] == "generation_start"
    assert "Home automation" in sent["params"]["arguments"]["task_description"]


async def test_url_formats_ipv6(http: aiohttp.ClientSession) -> None:
    assert StreamDeckMCPClient("::1", session=http).url == "http://[::1]:29001/mcp"
    assert StreamDeckMCPClient("pc.lan", 1234, session=http).url == "http://pc.lan:1234/mcp"


async def test_get_executable_actions(client: StreamDeckMCPClient) -> None:
    actions = await client.get_executable_actions()
    assert [a.id for a in actions] == [ACTION_XBOX["id"], ACTION_PC["id"]]
    xbox = actions[0]
    assert xbox.title == "Ctrl+Alt+8"
    assert xbox.type_name == "Hotkey"
    assert xbox.col == 0
    assert xbox.row == 0
    assert xbox.is_executable
    assert xbox.resource_uri == f"executable-actions://{ACTION_XBOX['id']}"


async def test_get_devices(client: StreamDeckMCPClient) -> None:
    devices = await client.get_devices()
    deck, mcp_deck = devices
    assert deck.brightness == 80
    assert deck.columns == 5
    assert not deck.is_mcp_deck
    assert mcp_deck.is_mcp_deck
    assert mcp_deck.brightness is None


async def test_execute_action(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    await client.execute_action(ACTION_PC["id"])
    assert fake.executed == [ACTION_PC["id"]]


async def test_execute_unknown_action(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    with pytest.raises(StreamDeckActionNotFoundError) as err:
        await client.execute_action("missing")
    assert err.value.tool == "action_execute"
    assert fake.executed == []


async def test_unknown_tool_raises_mcp_error(client: StreamDeckMCPClient) -> None:
    with pytest.raises(StreamDeckMCPError) as err:
        await client.call_tool("does_not_exist")
    assert err.value.code == -32602


async def test_text_results(client: StreamDeckMCPClient) -> None:
    assert await client.call_tool("plain_text") == {"text": "just text"}
    assert await client.call_tool("list_value") == {"value": [1, 2]}


async def test_expired_generation_is_renewed(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    await client.connect()
    fake.expire_generations()
    await client.execute_action(ACTION_XBOX["id"])
    assert fake.executed == [ACTION_XBOX["id"]]
    assert len(fake.generations) == 1
    assert fake.initialize_count == 1


async def test_generation_rejected_twice(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    await client.connect()
    original = fake._call_tool

    def never_valid(name: str, args: dict[str, object]) -> dict[str, object]:
        if name != "generation_start":
            fake.generations.clear()
        return original(name, args)

    monkeypatch.setattr(fake, "_call_tool", never_valid)
    with pytest.raises(StreamDeckToolError, match="unknown_generation_id"):
        await client.get_devices()


async def test_expired_session_reconnects_and_resubscribes(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    await client.subscribe("canvas-device://current")
    await client.connect()
    first_session = next(iter(fake.subscriptions))
    fake.expire_sessions()
    actions = await client.get_executable_actions()
    assert len(actions) == 2
    assert fake.initialize_count == 2
    new_sessions = set(fake.subscriptions) - {first_session}
    assert len(new_sessions) == 1
    assert fake.subscriptions[new_sessions.pop()] == {"canvas-device://current"}


async def test_session_expires_again_after_reconnect(
    client: StreamDeckMCPClient, fake: FakeStreamDeck
) -> None:
    await client.connect()
    fake.expire_sessions()
    # The reconnect succeeds, but the server forgets the new session right away.
    fake.expire_after_generation = True
    with pytest.raises(StreamDeckConnectionError, match="expired again"):
        await client.get_devices()


async def test_json_responses(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.json_mode = True
    actions = await client.get_executable_actions()
    assert len(actions) == 2
    await client.execute_action(ACTION_XBOX["id"])
    assert fake.executed == [ACTION_XBOX["id"]]


async def test_resources(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.page_size = 1
    resources = await client.list_resources()
    assert [r.title for r in resources] == ["Ctrl+Alt+8", "Ctrl+Alt+F8"]
    assert resources[0].mime_type == "application/json"
    text = await client.read_resource(resources[0].uri)
    assert ACTION_XBOX["id"] in text
    with pytest.raises(StreamDeckMCPError, match="Resource not found"):
        await client.read_resource("executable-actions://missing")


async def test_subscribe_and_unsubscribe(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    await client.subscribe("a://1")  # not connected yet: remembered only
    assert fake.subscriptions == {}
    await client.connect()
    session = next(iter(fake.subscriptions))
    await client.subscribe("a://2")
    assert fake.subscriptions[session] == {"a://1", "a://2"}
    await client.unsubscribe("a://1")
    assert fake.subscriptions[session] == {"a://2"}
    await client.close()
    await client.unsubscribe("a://2")  # not connected: no request
    assert fake.subscriptions[session] == {"a://2"}


async def test_close_deletes_session(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    await client.close()  # nothing to close yet
    await client.connect()
    assert len(fake.sessions) == 1
    await client.close()
    assert fake.sessions == set()
    assert not client.connected


async def test_close_ignores_errors(http: aiohttp.ClientSession) -> None:
    mcp = StreamDeckMCPClient("127.0.0.1", _free_port(), session=http, request_timeout=1)
    mcp._session_id = "stale"
    await mcp.close()
    assert not mcp.connected


async def test_connection_refused(http: aiohttp.ClientSession) -> None:
    mcp = StreamDeckMCPClient("127.0.0.1", _free_port(), session=http, request_timeout=1)
    with pytest.raises(StreamDeckConnectionError):
        await mcp.connect()


async def test_http_error_status(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.fail_status = 500
    with pytest.raises(StreamDeckConnectionError, match="HTTP 500"):
        await client.connect()


async def test_missing_session_header(client: StreamDeckMCPClient, fake: FakeStreamDeck) -> None:
    fake.omit_session_header = True
    with pytest.raises(StreamDeckProtocolError, match="Mcp-Session-Id"):
        await client.connect()


async def test_server_not_initialized_without_session(
    client: StreamDeckMCPClient,
) -> None:
    # Bypass connect(): a request without a session id gets a -32002 error back.
    with pytest.raises(StreamDeckMCPError) as err:
        client._result(await client._post(client._rpc("tools/list")))
    assert err.value.code == -32002


@pytest.mark.parametrize(
    ("status", "content_type", "text", "error"),
    [
        (200, "text/event-stream", ": connected\n\n", StreamDeckProtocolError),
        (200, "text/plain", "hello", StreamDeckProtocolError),
        (200, "application/json", "not json", StreamDeckProtocolError),
        (200, "application/json", '{"jsonrpc":"2.0","id":1,"result":[]}', StreamDeckProtocolError),
        (
            400,
            "application/json",
            '{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"bad"}}',
            StreamDeckMCPError,
        ),
    ],
)
async def test_odd_responses(
    client: StreamDeckMCPClient,
    fake: FakeStreamDeck,
    status: int,
    content_type: str,
    text: str,
    error: type[Exception],
) -> None:
    fake.raw_post_response = (status, content_type, text)
    with pytest.raises(error):
        await client.connect()


async def test_result_without_response() -> None:
    with pytest.raises(StreamDeckProtocolError):
        StreamDeckMCPClient._result(None)


async def test_execute_unexpected_status(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fake,
        "_call_tool",
        lambda name, args: (
            {"structuredContent": {"generation_id": "g"}, "content": []}
            if name == "generation_start"
            else {"structuredContent": {"status": "queued"}, "content": []}
        ),
    )
    with pytest.raises(StreamDeckToolError, match="queued"):
        await client.execute_action("x")


async def test_generation_start_errors(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fake,
        "_call_tool",
        lambda name, args: {"isError": True, "content": [{"type": "text", "text": "nope"}]},
    )
    with pytest.raises(StreamDeckToolError, match="nope"):
        await client.connect()
    monkeypatch.setattr(fake, "_call_tool", lambda name, args: {"structuredContent": {}})
    with pytest.raises(StreamDeckProtocolError, match="generation_id"):
        await client.connect()


async def test_bad_list_payload(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    await client.connect()
    original = fake._call_tool

    def broken(name: str, args: dict[str, object]) -> dict[str, object]:
        if name == "action_list_executable":
            return {"structuredContent": {"actions": "nope"}}
        return original(name, args)

    monkeypatch.setattr(fake, "_call_tool", broken)
    with pytest.raises(StreamDeckProtocolError, match="actions"):
        await client.get_executable_actions()


async def test_resource_without_text(
    client: StreamDeckMCPClient, fake: FakeStreamDeck, monkeypatch: pytest.MonkeyPatch
) -> None:
    await client.connect()
    original = fake._dispatch

    def no_text(method: str, params: dict[str, object], session_id: str) -> dict[str, object]:
        if method == "resources/read":
            return {"contents": [{"uri": "x", "blob": "AAAA"}]}
        return original(method, params, session_id)

    monkeypatch.setattr(fake, "_dispatch", no_text)
    with pytest.raises(StreamDeckProtocolError, match="no text"):
        await client.read_resource("x")


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port
