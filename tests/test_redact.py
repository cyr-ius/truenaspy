"""Secrets must never be written to the debug log."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from truenaspy import TimeoutExceededError, TruenasWebsocket
from truenaspy.helper import REDACTED, is_sensitive_method, redact

LOGGER = "truenaspy.websocket"


def test_redact_masks_nested_sensitive_keys() -> None:
    """Sensitive keys are masked at any depth, other values are kept."""
    data = {
        "id": 1,
        "path": "/mnt/tank",
        "encryption_password": "enc",
        "credentials": {"provider": {"secret_access_key": "s3"}},
        "tasks": [{"ssh_credentials": {"attributes": {"private_key": "pk"}}}],
    }

    redacted = redact(data)

    assert redacted == {
        "id": 1,
        "path": "/mnt/tank",
        "encryption_password": REDACTED,
        "credentials": REDACTED,
        "tasks": [{"ssh_credentials": REDACTED}],
    }
    # The original payload is not modified.
    assert data["encryption_password"] == "enc"


@pytest.mark.parametrize(
    ("key", "masked"),
    [
        ("old_password", True),
        ("api_key", True),
        ("otp_token", True),
        ("passphrase", True),
        ("pass", True),
        ("secret_access_key", True),
        ("bindpw", True),
        ("unixhash", True),
        ("privatekey", True),
        ("service_account_credentials", True),
        ("access_key_id", False),
        ("name", False),
        ("passthrough", False),
    ],
)
def test_redact_key_names(key: str, masked: bool) -> None:
    """Credential names used by TrueNAS are masked, ordinary names are kept."""
    assert redact({"provider": {key: "value"}}) == {
        "provider": {key: REDACTED if masked else "value"}
    }


def test_is_sensitive_method() -> None:
    """Authentication and API key methods are sensitive as a whole."""
    assert is_sensitive_method("auth.login_ex")
    assert is_sensitive_method("auth.generate_token")
    assert is_sensitive_method("api_key.create")
    assert not is_sensitive_method("system.info")
    assert not is_sensitive_method(None)


def _connected_websocket() -> tuple[TruenasWebsocket, list[dict[str, Any]]]:
    """Return a websocket with a fake connection recording sent messages."""
    websocket = TruenasWebsocket("truenas.local", session=MagicMock())
    sent: list[dict[str, Any]] = []
    ws = MagicMock()
    ws.closed = False
    ws.send_json = AsyncMock(side_effect=sent.append)
    websocket.ws = ws
    return websocket, sent


async def test_login_password_and_token_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """auth.* params and results never appear in the debug log."""
    websocket, sent = _connected_websocket()

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        login = asyncio.create_task(
            websocket._async_handle_login("admin", "s3cr3t-p4ss")
        )
        await asyncio.sleep(0)
        await websocket._async_handle_message(
            json.dumps({"id": sent[0]["id"], "result": {"response_type": "SUCCESS"}})
        )
        await login

        token_call = asyncio.create_task(websocket.async_call("auth.generate_token"))
        await asyncio.sleep(0)
        await websocket._async_handle_message(
            json.dumps({"id": sent[1]["id"], "result": "generated-token-value"})
        )
        assert await token_call == "generated-token-value"

    assert websocket.is_logged
    # The password was really sent to TrueNAS...
    assert sent[0]["params"][0]["password"] == "s3cr3t-p4ss"
    # ...but never logged.
    assert "Sent message" in caplog.text
    assert "s3cr3t-p4ss" not in caplog.text
    assert "generated-token-value" not in caplog.text
    assert websocket._sensitive_ids == set()


async def test_late_token_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    """A credential received after the timeout of its call is masked."""
    websocket, sent = _connected_websocket()

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        with pytest.raises(TimeoutExceededError):
            await websocket.async_call("auth.generate_token", timeout=0)
        await websocket._async_handle_message(
            json.dumps({"id": sent[0]["id"], "result": "late-token-value"})
        )

    assert "Received message" in caplog.text
    assert "late-token-value" not in caplog.text


async def test_received_task_credentials_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Credentials embedded in query results and events are masked."""
    websocket, sent = _connected_websocket()

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        call = asyncio.create_task(websocket.async_call("cloudsync.query"))
        await asyncio.sleep(0)
        result = [{"id": 1, "credentials": {"provider": {"secret": "cloud-key"}}}]
        await websocket._async_handle_message(
            json.dumps({"id": sent[0]["id"], "result": result})
        )
        # The caller still receives the full data.
        assert await call == result

        await websocket._async_handle_message(
            json.dumps(
                {
                    "method": "collection_update",
                    "params": {
                        "collection": "replication.query",
                        "fields": {"ssh_credentials": {"private_key": "ssh-key"}},
                    },
                }
            )
        )

    assert "Received message" in caplog.text
    assert "cloud-key" not in caplog.text
    assert "ssh-key" not in caplog.text
