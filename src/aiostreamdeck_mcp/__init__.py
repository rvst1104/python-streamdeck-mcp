"""Async client for the MCP server built into the Elgato Stream Deck app (8.0+).

Not affiliated with or endorsed by Elgato / Corsair.
"""

from .client import (
    DEFAULT_PORT,
    DEFAULT_TASK_DESCRIPTION,
    PROTOCOL_VERSION,
    StreamDeckMCPClient,
    __version__,
)
from .exceptions import (
    StreamDeckActionNotFoundError,
    StreamDeckConnectionError,
    StreamDeckError,
    StreamDeckMCPError,
    StreamDeckProtocolError,
    StreamDeckToolError,
)
from .models import Device, ExecutableAction, Notification, Resource, ServerInfo

NOTIFICATION_RESOURCES_LIST_CHANGED = "notifications/resources/list_changed"
NOTIFICATION_RESOURCES_UPDATED = "notifications/resources/updated"
NOTIFICATION_TOOLS_LIST_CHANGED = "notifications/tools/list_changed"

__all__ = [
    "DEFAULT_PORT",
    "DEFAULT_TASK_DESCRIPTION",
    "NOTIFICATION_RESOURCES_LIST_CHANGED",
    "NOTIFICATION_RESOURCES_UPDATED",
    "NOTIFICATION_TOOLS_LIST_CHANGED",
    "PROTOCOL_VERSION",
    "Device",
    "ExecutableAction",
    "Notification",
    "Resource",
    "ServerInfo",
    "StreamDeckActionNotFoundError",
    "StreamDeckConnectionError",
    "StreamDeckError",
    "StreamDeckMCPClient",
    "StreamDeckMCPError",
    "StreamDeckProtocolError",
    "StreamDeckToolError",
    "__version__",
]
