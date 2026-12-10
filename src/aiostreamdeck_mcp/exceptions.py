"""Exceptions raised by aiostreamdeck-mcp."""

from __future__ import annotations


class StreamDeckError(Exception):
    """Base class for all errors raised by this library."""


class StreamDeckConnectionError(StreamDeckError):
    """The Stream Deck app could not be reached or the connection broke."""


class StreamDeckProtocolError(StreamDeckError):
    """The server answered with something this client does not understand."""


class StreamDeckMCPError(StreamDeckError):
    """The server returned a JSON-RPC error."""

    def __init__(self, code: int, message: str) -> None:
        """Store the JSON-RPC error code and message."""
        super().__init__(f"{message} (code {code})")
        self.code = code
        self.message = message


class StreamDeckToolError(StreamDeckError):
    """A tool call ran but reported an error (``isError`` in the result)."""

    def __init__(self, tool: str, message: str) -> None:
        """Store the tool name and the error text the server returned."""
        super().__init__(f"{tool}: {message}")
        self.tool = tool
        self.message = message


class StreamDeckActionNotFoundError(StreamDeckToolError):
    """The action id is not (or no longer) on the MCP Deck."""
