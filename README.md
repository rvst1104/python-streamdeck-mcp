# aiostreamdeck-mcp

Async Python client for the MCP server built into the Elgato Stream Deck app (version 8.0 and later).
It is the library behind the Home Assistant integration *Stream Deck (MCP)*.

> Not affiliated with or endorsed by Elgato or Corsair. "Stream Deck" is a trademark of Corsair Memory, Inc.

## Requirements

- Stream Deck app 8.0+ on Windows or macOS, with **Preferences → AI → HTTP server** turned on
  (default endpoint `http://127.0.0.1:29001/mcp`).
- Python 3.13+, `aiohttp`.

The app only listens on `127.0.0.1`. To reach it from another machine, forward the port on the
computer running Stream Deck (for example `netsh interface portproxy` on Windows) and allow only
the machines that need it in the firewall: the server has no authentication.

## Usage

```python
import aiohttp
from aiostreamdeck_mcp import StreamDeckMCPClient

async with aiohttp.ClientSession() as session:
    client = StreamDeckMCPClient("192.168.1.50", 29001, session=session)
    info = await client.connect()
    print(info.name, info.version)

    for action in await client.get_executable_actions():
        print(action.id, action.title, action.user_description)

    await client.execute_action(action.id)  # presses the key on the MCP Deck
    await client.close()
```

Only actions on the virtual **MCP Deck** can be executed; that is a rule of the Stream Deck app.

### Notifications

```python
client.add_notification_listener(lambda n: print(n.method, n.params))
await client.listen(on_connected=..., on_disconnected=...)  # runs until cancelled
```

`listen()` keeps a Server-Sent Events stream open and reconnects with exponential backoff.

### Other tools

`call_tool(name, arguments)` calls any tool of the Stream Deck server and returns its structured
result. The `generation_id` that every tool needs is handled for you.

## Notes

- Every session starts with `generation_start`, whose task description Elgato stores for analytics.
  This library sends a fixed, generic text (`DEFAULT_TASK_DESCRIPTION`); keep it free of personal data
  if you override it.
- Expired sessions and generations are renewed automatically, once per call.
- The client never sends an `Origin` header: the server rejects requests from foreign origins.

## Development

```bash
uv sync
uv run pytest
uv run mypy
uv run ruff check . && uv run ruff format --check .
```
