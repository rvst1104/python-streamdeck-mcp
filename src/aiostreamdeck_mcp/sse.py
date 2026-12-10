"""Minimal Server-Sent Events parser for MCP Streamable HTTP responses."""

from __future__ import annotations

import json
from collections.abc import AsyncIterable, AsyncIterator
from typing import Any


async def iter_sse_messages(lines: AsyncIterable[bytes]) -> AsyncIterator[dict[str, Any]]:
    """Yield the JSON-RPC messages carried in ``data:`` fields of an SSE stream.

    Comment lines (``: connected``), ``event:``/``id:``/``retry:`` fields and events whose
    data is not a JSON object are skipped.
    """
    data_lines: list[str] = []
    async for raw in lines:
        line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
        if not line:
            if data_lines:
                message = _parse("\n".join(data_lines))
                data_lines = []
                if message is not None:
                    yield message
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if field == "data":
            data_lines.append(value.removeprefix(" "))
    if data_lines:
        message = _parse("\n".join(data_lines))
        if message is not None:
            yield message


def _parse(data: str) -> dict[str, Any] | None:
    try:
        message = json.loads(data)
    except ValueError:
        return None
    return message if isinstance(message, dict) else None
