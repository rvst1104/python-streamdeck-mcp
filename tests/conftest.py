"""Fixtures for aiostreamdeck-mcp tests."""

from __future__ import annotations

from collections.abc import AsyncIterator

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from aiostreamdeck_mcp import StreamDeckMCPClient

from .fake_server import FakeStreamDeck


@pytest.fixture
def fake() -> FakeStreamDeck:
    return FakeStreamDeck()


@pytest.fixture
async def server(fake: FakeStreamDeck) -> AsyncIterator[TestServer]:
    test_server = TestServer(fake.app())
    await test_server.start_server()
    yield test_server
    await test_server.close()


@pytest.fixture
async def http() -> AsyncIterator[aiohttp.ClientSession]:
    async with aiohttp.ClientSession() as session:
        yield session


@pytest.fixture
async def client(
    server: TestServer, http: aiohttp.ClientSession
) -> AsyncIterator[StreamDeckMCPClient]:
    assert server.port is not None
    mcp = StreamDeckMCPClient("127.0.0.1", server.port, session=http, request_timeout=5)
    yield mcp
    await mcp.close()
