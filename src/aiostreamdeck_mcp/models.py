"""Data models returned by the Stream Deck MCP server."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

EXECUTABLE_ACTION_URI_PREFIX = "executable-actions://"


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


@dataclass(frozen=True, slots=True)
class ServerInfo:
    """What the server reported during ``initialize``."""

    name: str
    version: str
    protocol_version: str
    instructions: str = ""
    capabilities: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_initialize(cls, result: dict[str, Any]) -> ServerInfo:
        """Build from the ``result`` of an ``initialize`` response."""
        info = result.get("serverInfo") or {}
        return cls(
            name=str(info.get("name", "")),
            version=str(info.get("version", "")),
            protocol_version=str(result.get("protocolVersion", "")),
            instructions=str(result.get("instructions", "")),
            capabilities=dict(result.get("capabilities") or {}),
        )


@dataclass(frozen=True, slots=True)
class ExecutableAction:
    """An action placed on the MCP Deck that can be pressed remotely."""

    id: str
    title: str
    type_name: str
    description: str
    user_description: str
    plugin_id: str
    uuid: str
    controller: str
    col: int | None
    row: int | None
    state_count: int
    current_state: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExecutableAction:
        """Build from one entry of ``action_list_executable``."""
        return cls(
            id=str(data["id"]),
            title=str(data.get("title") or "").strip(),
            type_name=str(data.get("type_name") or ""),
            description=str(data.get("description") or ""),
            user_description=str(data.get("user_description") or ""),
            plugin_id=str(data.get("plugin_id") or ""),
            uuid=str(data.get("uuid") or ""),
            controller=str(data.get("controller") or "Keypad"),
            col=_int_or_none(data.get("col")),
            row=_int_or_none(data.get("row")),
            state_count=_int_or_none(data.get("state_count")) or 1,
            current_state=_int_or_none(data.get("current_state")) or 0,
        )

    @property
    def resource_uri(self) -> str:
        """URI of the resource that describes this action."""
        return f"{EXECUTABLE_ACTION_URI_PREFIX}{self.id}"

    @property
    def is_executable(self) -> bool:
        """Only keypad actions can be pressed through ``action_execute``."""
        return self.controller == "Keypad"


@dataclass(frozen=True, slots=True)
class Device:
    """A Stream Deck device (physical, virtual or the MCP Deck)."""

    id: str
    name: str
    type: str
    columns: int | None
    rows: int | None
    brightness: int | None
    sleep_timeout_minutes: int | None
    capabilities: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Device:
        """Build from one entry of ``device_list``."""
        layout = data.get("button_layout") or {}
        return cls(
            id=str(data["id"]),
            name=str(data.get("name") or ""),
            type=str(data.get("type") or ""),
            columns=_int_or_none(layout.get("columns")),
            rows=_int_or_none(layout.get("rows")),
            brightness=_int_or_none(data.get("brightness")),
            sleep_timeout_minutes=_int_or_none(data.get("sleep_timeout_minutes")),
            capabilities=dict(data.get("capabilities") or {}),
        )

    @property
    def is_mcp_deck(self) -> bool:
        """Whether this is the virtual MCP Deck whose actions can be executed."""
        return self.type == "AI Stream Deck"


@dataclass(frozen=True, slots=True)
class Resource:
    """A resource listed by ``resources/list``."""

    uri: str
    name: str
    title: str
    description: str
    mime_type: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Resource:
        """Build from one entry of ``resources/list``."""
        return cls(
            uri=str(data["uri"]),
            name=str(data.get("name") or ""),
            title=str(data.get("title") or ""),
            description=str(data.get("description") or ""),
            mime_type=str(data.get("mimeType") or ""),
        )


@dataclass(frozen=True, slots=True)
class Notification:
    """A server notification, e.g. ``notifications/resources/list_changed``."""

    method: str
    params: dict[str, Any] = field(default_factory=dict)

    @property
    def uri(self) -> str | None:
        """The resource URI for ``notifications/resources/updated``."""
        uri = self.params.get("uri")
        return uri if isinstance(uri, str) else None
