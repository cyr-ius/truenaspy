"""API parser for JSON APIs."""

from __future__ import annotations

from datetime import UTC, datetime
from functools import reduce
from typing import Any


class ExtendedDict(dict[Any, Any]):
    """Extend dictionary class."""

    def getr(self, keys: str, default: Any = None) -> Any:
        """Get recursive attribute."""
        reduce_value: Any = reduce(
            lambda d, key: d.get(key, default) if isinstance(d, dict) else default,
            keys.split("."),
            self,
        )
        if isinstance(reduce_value, dict):
            return ExtendedDict(reduce_value)
        return reduce_value


def utc_from_timestamp(timestamp: float) -> Any:
    """Return a UTC time from a timestamp."""
    return datetime.fromtimestamp(timestamp, tz=UTC)


def b2gib(b: int) -> float | None:
    """Convert byte to gigabyte."""
    if isinstance(b, int):
        return round(b / 1073741824, 2)


def as_local(value: datetime) -> datetime:
    """Convert a UTC datetime object to local time zone."""
    local_timezone = datetime.now().astimezone().tzinfo
    if value.tzinfo == local_timezone:
        return value
    return value.astimezone(local_timezone)


def systemstats_process(
    fill_dict: dict[str, Any],
    arr: list[str],
    graph: dict[str, Any],
    mode: str | None = None,
) -> None:
    """Fill dictionary from stats."""
    if "aggregations" in graph:
        for item in graph["legend"]:
            if item in arr:
                value: float = graph["aggregations"]["mean"].get(item, 0)
                if mode == "memory":
                    fill_dict[f"memory_{item}"] = round(value, 2)
                elif mode == "cpu":
                    fill_dict[f"cpu_{item}"] = round(value, 2)
                elif mode == "rx-tx":
                    fill_dict[item] = round(value / 1024, 2)
                elif mode is not None:
                    fill_dict[f"{mode}_{item}"] = round(value, 2)
                else:
                    fill_dict[item] = round(value, 2)


REDACTED = "**REDACTED**"

# Keys whose values must never reach the logs (credentials sent by the client
# or embedded by TrueNAS in task payloads: cloud sync, replication, rsync...).
SENSITIVE_KEYS = frozenset({"key", "pass", "attributes", "encryption_salt"})
# Parts of names: password, secret_access_key, service_account_credentials...
SENSITIVE_KEY_PARTS = (
    "password",
    "passphrase",
    "passwd",
    "pwd",
    "secret",
    "token",
    "credentials",
    "apikey",
    "privatekey",
)
# Ends of names: api_key, private_key, bindpw, unixhash...
SENSITIVE_KEY_SUFFIXES = ("_key", "pw", "hash")

# Methods whose parameters and results are credentials as a whole
# (auth.login_ex, auth.generate_token, api_key.create...).
SENSITIVE_METHOD_PREFIXES = ("auth.", "api_key.")


def is_sensitive_key(key: Any) -> bool:
    """Return True when the value of a key must be masked."""
    if not isinstance(key, str):
        return False
    name = key.lower()
    return (
        name in SENSITIVE_KEYS
        or name.endswith(SENSITIVE_KEY_SUFFIXES)
        or any(part in name for part in SENSITIVE_KEY_PARTS)
    )


def redact(data: Any) -> Any:
    """Return a copy of data with the values of sensitive keys masked."""
    if isinstance(data, dict):
        return {
            key: REDACTED if is_sensitive_key(key) else redact(value)
            for key, value in data.items()
        }
    if isinstance(data, list):
        return [redact(item) for item in data]
    return data


def is_sensitive_method(method: str | None) -> bool:
    """Return True when the whole payload of a method is a credential."""
    return isinstance(method, str) and method.startswith(SENSITIVE_METHOD_PREFIXES)
