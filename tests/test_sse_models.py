"""Tests for the SSE parser and the data models."""

from __future__ import annotations

from collections.abc import AsyncIterator

from aiostreamdeck_mcp import Device, ExecutableAction, Resource, ServerInfo
from aiostreamdeck_mcp.sse import iter_sse_messages


async def _lines(*chunks: str) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk.encode()


async def _collect(*chunks: str) -> list[dict[str, object]]:
    return [message async for message in iter_sse_messages(_lines(*chunks))]


async def test_sse_parses_events() -> None:
    messages = await _collect(
        ": connected\n",
        "\n",
        "event: message\n",
        'data: {"id": 1,\n',
        'data: "result": {}}\n',
        "\r\n",
        "id: 7\n",
        "data: not json\n",
        "\n",
        "data: [1, 2]\n",
        "\n",
        'data:{"id":2}\n',
    )
    assert messages == [{"id": 1, "result": {}}, {"id": 2}]


async def test_sse_empty_and_trailing_garbage() -> None:
    assert await _collect() == []
    assert await _collect("data: nope") == []


def test_executable_action_defaults() -> None:
    action = ExecutableAction.from_dict(
        {"id": "a", "title": " \n", "col": True, "row": None, "controller": "Encoder"}
    )
    assert action.title == ""
    assert action.col is None
    assert action.row is None
    assert action.state_count == 1
    assert action.current_state == 0
    assert not action.is_executable


def test_device_and_resource_defaults() -> None:
    device = Device.from_dict({"id": "d"})
    assert device.columns is None
    assert device.capabilities == {}
    resource = Resource.from_dict({"uri": "x://y"})
    assert resource.title == ""
    info = ServerInfo.from_initialize({})
    assert info.name == ""
    assert info.capabilities == {}
