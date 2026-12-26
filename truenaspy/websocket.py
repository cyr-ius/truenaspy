"""Class for websocket."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
import json
import logging
import socket
import ssl
from types import TracebackType
from typing import Any, Self
import uuid

import aiohttp
from aiohttp import ClientSession, ClientWebSocketResponse

from .const import (
    DEFAULT_CALL_TIMEOUT,
    ENDPOINT,
    JSON_RPC_VERSION,
    LOGIN_SUCCESS,
    WS_PING_INTERVAL,
    WS_PORT,
    WSS_PORT,
)
from .exceptions import (
    AuthenticationFailed,
    ExecutionFailed,
    TimeoutExceededError,
    WebsocketError,
)
from .helper import REDACTED, is_sensitive_method, redact

logger = logging.getLogger(__name__)


class TruenasWebsocket:
    """Websocket class."""

    def __init__(
        self,
        host: str,
        port: int | None = None,
        use_tls: bool = True,
        verify_ssl: bool = True,
        session: ClientSession | None = None,
    ) -> None:
        """Initialize the websocket."""

        self.ws: ClientWebSocketResponse | None = None

        self._host = host
        self._scheme = "wss" if use_tls else "ws"
        self._port = WSS_PORT if use_tls else WS_PORT
        self._port = port if port is not None else self._port
        self._verify_ssl = verify_ssl
        self._session: ClientSession = session or ClientSession()
        self._session_owner = session is None
        self._listener_task: asyncio.Task[Any] | None = None
        self._login_status: str | None = None

        # Store futures waiting for websocket responses
        self._pendings: dict[str, asyncio.Future[Any]] = {}
        # Ids of pending calls whose result is a credential (never logged)
        self._sensitive_ids: set[str] = set()

        # Store event callbacks
        self._event_callbacks: dict[
            str, list[Callable[[Any], Coroutine[Any, Any, None]]]
        ] = {}

    @property
    def is_connected(self) -> bool:
        """Return if we are connected to the WebSocket."""
        return self.ws is not None and not self.ws.closed

    @property
    def is_logged(self) -> bool:
        """Return if we are logged in."""
        return self._login_status == LOGIN_SUCCESS

    async def _create_ssl_context(self, verify_ssl: bool) -> ssl.SSLContext:
        """Create SSL context for the websocket connection."""
        context = await asyncio.to_thread(ssl.create_default_context)
        if verify_ssl is False:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        return context

    async def async_connect(self, username: str, password: str) -> asyncio.Task[Any]:
        """Connect to the websocket.

        Args:
            username: TrueNAS username
            password: TrueNAS password

        Returns:
            Listener task that processes incoming messages

        Raises:
            WebsocketError: If connection fails
            AuthenticationFailed: If login fails
        """

        # SSL context
        ssl_context = (
            await self._create_ssl_context(self._verify_ssl)
            if self._scheme == "wss"
            else False
        )

        uri = f"{self._scheme}://{self._host}:{self._port}{ENDPOINT}"
        try:
            self.ws = await self._session.ws_connect(
                uri, ssl=ssl_context, heartbeat=WS_PING_INTERVAL, autoping=True
            )
        except (aiohttp.ClientError, socket.gaierror) as error:
            logger.error("Failed to connect to websocket: %s", error)
            if self._session_owner and self._session:
                await self._session.close()
            raise WebsocketError(error) from error
        else:
            logger.debug("Connected to websocket")

            # Listen for events
            self._listener_task = asyncio.create_task(
                self._async_listen(), name="truenaspy_ws_listen"
            )

            # Login
            await self._async_handle_login(username, password)

            return self._listener_task

    async def _async_listen(self) -> None:
        """Listen for events on the WebSocket."""

        if not self.ws:
            raise WebsocketError("WebSocket not connected")

        try:
            async for msg in self.ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await self._async_handle_message(msg.data)
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    logger.info("WebSocket connection closed by server")
                    break
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    logger.error("WebSocket error: %s", msg.data)
                    break
        except asyncio.CancelledError:
            logger.debug("Listener task cancelled")
            raise
        except (aiohttp.ClientError, json.JSONDecodeError) as e:
            logger.exception("Error in WebSocket listener")
            raise WebsocketError(f"WebSocket error: {e}") from e
        finally:
            for future in self._pendings.values():
                if not future.done():
                    future.set_exception(WebsocketError("WebSocket connection closed"))
            self._pendings.clear()

    async def _async_handle_message(self, data: Any) -> None:
        """Handle incoming messages from the WebSocket."""

        message = json.loads(data)
        if not isinstance(message, dict):
            logger.warning("Ignored unexpected message: not a JSON object")
            return

        if "id" in message:
            msg_id = str(message["id"])
            future = self._pendings.pop(msg_id, None)
            if logger.isEnabledFor(logging.DEBUG):
                # The method of a late response (timeout, cancellation) is no
                # longer known: its result may be a credential.
                hide_result = future is None or msg_id in self._sensitive_ids
                logged = redact(message)
                if hide_result and "result" in message:
                    logged["result"] = REDACTED
                logger.debug("Received message: %s", logged)
            self._sensitive_ids.discard(msg_id)
            # The caller may have been cancelled before the response arrived
            if future and not future.done():
                if "result" in message:
                    future.set_result(message["result"])
                elif "error" in message:
                    future.set_exception(ExecutionFailed(message["error"]))
                else:
                    logger.warning(
                        "Response without result or error: %s", redact(message)
                    )
        elif "method" in message and "params" in message:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("Received message: %s", redact(message))
            await self._async_handle_event(message.get("params"))

    async def _async_handle_event(self, params: Any) -> None:
        """Handle incoming events from the WebSocket."""
        if not isinstance(params, dict):
            logger.warning("Ignored unexpected event: params is not a JSON object")
            return

        event_type = params.get("collection", "")
        if not isinstance(event_type, str):
            logger.warning("Ignored unexpected event: collection is not a string")
            return

        # Get callbacks for specific event or wildcard
        callbacks = self._event_callbacks.get(event_type, [])
        if not callbacks and "*" in self._event_callbacks:
            callbacks = self._event_callbacks["*"]

        for callback in callbacks:
            task = asyncio.create_task(callback(params))
            task.add_done_callback(self._log_task_exception)

    def _log_task_exception(self, task: asyncio.Task[Any]) -> None:
        """Log exceptions from event callback tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Unhandled exception in event callback")

    async def async_call(
        self,
        method: str,
        params: Any | None = None,
        timeout: float = DEFAULT_CALL_TIMEOUT,
    ) -> Any:
        """Send a message to the WebSocket with timeout."""

        if not self.is_connected:
            raise WebsocketError("WebSocket not connected")

        if params is None:
            params = []

        if not isinstance(params, list):
            params = [params]

        msg_id = str(uuid.uuid4())
        message = {
            "jsonrpc": JSON_RPC_VERSION,
            "id": msg_id,
            "method": method,
            "params": params,
        }

        future = asyncio.get_running_loop().create_future()
        self._pendings[msg_id] = future

        try:
            assert self.ws is not None
            sensitive = is_sensitive_method(method)
            if sensitive:
                self._sensitive_ids.add(msg_id)
            await self.ws.send_json(message)
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "Sent message: %s",
                    {**message, "params": REDACTED} if sensitive else redact(message),
                )
            return await asyncio.wait_for(future, timeout)
        except TimeoutError:
            raise TimeoutExceededError(f"Timeout on websocket: {method}")
        finally:
            # Also runs when the caller is cancelled
            self._pendings.pop(msg_id, None)
            self._sensitive_ids.discard(msg_id)
            if not future.done():
                future.cancel()

    async def _async_handle_login(self, username: str, password: str) -> None:
        """Login to the WebSocket."""

        payload = {
            "mechanism": "PASSWORD_PLAIN",
            "username": username,
            "password": password,
        }

        try:
            response = await self.async_call(method="auth.login_ex", params=payload)
            self._login_status = response.get("response_type")
            if not self.is_logged:
                raise AuthenticationFailed("Login failed")
        except TimeoutExceededError as error:
            self._login_status = None
            raise AuthenticationFailed(f"Login timeout ({error})") from error
        except ExecutionFailed as error:
            self._login_status = None
            raise AuthenticationFailed(f"Login failed ({error})") from error

    async def async_ping(self) -> None:
        """Send ping."""

        await self.async_call(method="core.ping")

    async def async_subscribe(
        self, event: str, callback: Callable[[Any], Coroutine[Any, Any, None]]
    ) -> None:
        """Subscribe to a TrueNAS event and register a callback."""

        # Send the subscribe message first — register locally only on success
        await self.async_call("core.subscribe", [event])

        if event not in self._event_callbacks:
            self._event_callbacks[event] = []
        self._event_callbacks[event].append(callback)
        logger.debug("Subscribed to event: %s", event)

    async def async_subscribe_once(
        self, event: str, callback: Callable[[Any], Coroutine[Any, Any, None]]
    ) -> None:
        """Subscribe to a TrueNAS event, trigger callback once, then auto-unsubscribe."""

        async def one_time_callback(params: Any) -> None:
            """One-time callback for event subscription."""
            try:
                await callback(params)
            finally:
                if (
                    event in self._event_callbacks
                    and one_time_callback in self._event_callbacks[event]
                ):
                    self._event_callbacks[event].remove(one_time_callback)
                    if not self._event_callbacks[event]:
                        del self._event_callbacks[event]
                        await self.async_call("core.unsubscribe", [event])

        await self.async_subscribe(event, one_time_callback)

    async def async_unsubscribe(self, event: str) -> None:
        """Unsubscribe from a events."""
        # Unsubscribe from all events
        if event == "*":
            self._event_callbacks.clear()
            await self.async_call("core.unsubscribe", ["*"])
            logger.debug("Unsubscribed from all events")
        elif event in self._event_callbacks:
            del self._event_callbacks[event]
            await self.async_call("core.unsubscribe", [event])
            logger.debug("Unsubscribed from event: %s", event)
        else:
            logger.debug("Event %s not found in subscriptions", event)

    async def async_close(self) -> None:
        """Close the WebSocket connection."""

        if self._listener_task and not self._listener_task.done():
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass

        self._listener_task = None

        # Cancel all pending futures
        for future in self._pendings.values():
            if not future.done():
                future.cancel()

        self._pendings.clear()
        self._sensitive_ids.clear()

        # Close Websocket
        if self.ws and not self.ws.closed:
            await self.ws.close()
        self.ws = None
        self._login_status = None

        # Close session
        if self._session and self._session_owner:
            await self._session.close()

    async def __aenter__(self) -> Self:
        """Enter the runtime context related to this object."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        """Exit the runtime context related to this object."""
        await self.async_close()
        if exc_type is not None:
            logger.error(
                "Exception in WebSocket context",
                exc_info=(exc_type, exc_val, exc_tb),
            )
        else:
            logger.debug("Exited WebSocket context")
