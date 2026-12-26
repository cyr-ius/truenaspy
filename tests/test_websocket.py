"""The listener must survive cancelled calls and unexpected messages."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import json
from typing import Any
from unittest.mock import MagicMock

import aiohttp
import pytest

from truenaspy import TruenasWebsocket


class FakeConnection:
    """WebSocket connection fed by the test."""

    closed = False

    def __init__(self) -> None:
        """Initialize the connection."""
        self.sent: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.incoming: asyncio.Queue[str] = asyncio.Queue()

    async def send_json(self, message: dict[str, Any]) -> None:
        """Record a sent message."""
        self.sent.put_nowait(message)

    async def __aiter__(self) -> AsyncIterator[aiohttp.WSMessage]:
        """Yield the messages of the server."""
        while True:
            data = await self.incoming.get()
            yield aiohttp.WSMessage(aiohttp.WSMsgType.TEXT, data, None)


@pytest.mark.parametrize(
    "unexpected",
    [
        None,
        "5",
        '{"method": "x", "params": [1]}',
        '{"method": "x", "params": {"collection": []}}',
    ],
)
async def test_listener_survives(unexpected: str | None) -> None:
    """A late response (None) or an unexpected message does not stop the listener."""
    websocket = TruenasWebsocket("truenas.local", session=MagicMock())
    connection = FakeConnection()
    websocket.ws = connection  # type: ignore[assignment]
    listener = asyncio.create_task(websocket._async_listen())

    if unexpected is None:
        cancelled = asyncio.create_task(websocket.async_call("system.info"))
        request = await connection.sent.get()
        # The response arrives in the same loop iteration as the cancellation.
        cancelled.cancel()
        unexpected = json.dumps({"id": request["id"], "result": "late"})
        connection.incoming.put_nowait(unexpected)
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        assert websocket._pendings == {}
    else:
        connection.incoming.put_nowait(unexpected)

    call = asyncio.create_task(websocket.async_call("core.ping", timeout=1))
    request = await connection.sent.get()
    connection.incoming.put_nowait(json.dumps({"id": request["id"], "result": "pong"}))
    assert await call == "pong"

    assert not listener.done()
    listener.cancel()
