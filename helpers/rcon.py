# helpers/rcon.py
# Shared RCON helpers: console listeners, reusable command sockets and a
# lightweight connection adapter for bot-level consumers.

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
from typing import Callable, List, Optional

log = logging.getLogger("helpers.rcon")

# Do not infer WebRCON support from the hosting brand. This project has a
# configured WebSocket endpoint that the log listener can connect to, and
# that same endpoint must remain available to the command sender. Older builds
# incorrectly disabled all RCON actions merely because the provider was
# Nitrado Rust Console Edition.
RCON_PROVIDER = os.getenv("RUST_CONSOLE_PROVIDER", "auto").strip().lower()
NITRADO_RCE_MESSAGE = "RCON is disabled by configuration."


def is_nitrado_rce_mode() -> bool:
    """Compatibility shim: never block RCON based only on provider name."""
    return RCON_PROVIDER in {"disabled", "off", "none"}


_console_listeners: List[Callable] = []

# A persistent listener socket can also carry command requests. This avoids
# opening a new WebSocket for every command and reuses the exact URL/path that
# the listener has already proven can upgrade successfully.
_command_sockets: dict[tuple[str, int, str], dict] = {}


def _socket_key(host: str, port: int, password: str) -> tuple[str, int, str]:
    return str(host).strip(), int(port), str(password or "")


def register_console_listener(callback: Callable) -> None:
    if callback not in _console_listeners:
        _console_listeners.append(callback)


def unregister_console_listener(callback: Callable) -> None:
    try:
        _console_listeners.remove(callback)
    except ValueError:
        pass


async def emit_console_message(guild_id, server_id, message: str) -> None:
    for cb in list(_console_listeners):
        try:
            result = cb(str(guild_id), str(server_id), message)
            if asyncio.iscoroutine(result):
                await result
        except Exception as exc:
            log.error("[rcon] Console listener error: %s", exc)


def register_command_socket(host: str, port: int, password: str, ws, url: str) -> None:
    """Publish a connected listener socket for command reuse."""
    key = _socket_key(host, port, password)
    previous = _command_sockets.get(key)
    _command_sockets[key] = {
        "ws": ws,
        "url": str(url),
        "pending": {},
        "send_lock": asyncio.Lock(),
    }
    if previous and previous.get("ws") is not ws:
        for future in previous.get("pending", {}).values():
            if not future.done():
                future.set_exception(ConnectionError("RCON listener socket was replaced"))


def get_known_rcon_url(host: str, port: int, password: str) -> Optional[str]:
    entry = _command_sockets.get(_socket_key(host, port, password))
    return str(entry.get("url")) if entry and entry.get("url") else None


def unregister_command_socket(host: str, port: int, password: str, ws) -> None:
    key = _socket_key(host, port, password)
    entry = _command_sockets.get(key)
    if not entry or entry.get("ws") is not ws:
        return
    _command_sockets.pop(key, None)
    for future in entry.get("pending", {}).values():
        if not future.done():
            future.set_exception(ConnectionError("RCON listener socket disconnected"))


async def dispatch_command_response(host: str, port: int, password: str, raw) -> None:
    """Resolve a command future when the listener receives its matching reply."""
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return
    if not isinstance(data, dict):
        return
    identifier = data.get("Identifier")
    if identifier is None:
        return
    entry = _command_sockets.get(_socket_key(host, port, password))
    if not entry:
        return
    future = entry.get("pending", {}).pop(identifier, None)
    if future is None:
        # Some WebRCON implementations normalize identifiers to strings.
        future = entry.get("pending", {}).pop(str(identifier), None)
    if future and not future.done():
        future.set_result(data)


async def send_via_listener_socket(
    host: str,
    port: int,
    password: str,
    command: str,
    timeout: float = 8.0,
) -> tuple[bool, str]:
    """Send over an already-connected listener socket; bool says if used."""
    entry = _command_sockets.get(_socket_key(host, port, password))
    if not entry:
        return False, ""
    ws = entry.get("ws")
    if ws is None or getattr(ws, "closed", False):
        unregister_command_socket(host, port, password, ws)
        return False, ""

    identifier = random.randint(10000, 2_000_000_000)
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    pending = entry["pending"]
    pending[identifier] = future
    try:
        async with entry["send_lock"]:
            await ws.send(json.dumps({"Identifier": identifier, "Message": command, "Name": "WebRcon"}))
        data = await asyncio.wait_for(future, timeout=max(0.25, float(timeout)))
        return True, str(data.get("Message", ""))
    except asyncio.TimeoutError:
        pending.pop(identifier, None)
        raise TimeoutError(f"RCON command timed out waiting for reply to {command!r}")
    except Exception:
        pending.pop(identifier, None)
        raise


class RconConnection:
    """Connection-shaped adapter backed by the shared WebRCON command sender."""

    def __init__(self, host: str, port: int, password: str = ""):
        self.host = str(host or "").strip()
        self.port = int(port or 0)
        self.password = str(password or "")

    @property
    def is_connected(self) -> bool:
        # True means configured and eligible; the actual socket may reconnect
        # through the listener or one-shot sender on the next command.
        return bool(self.host and self.port and not is_nitrado_rce_mode())

    async def send_command(self, command: str, timeout: float = 10.0):
        if is_nitrado_rce_mode():
            raise RuntimeError(NITRADO_RCE_MESSAGE)
        from cogs.game_servers import send_rcon_command
        return await send_rcon_command(
            self.host, self.port, self.password, command, timeout=timeout
        )


# Backwards-compatible private name for code that may still import it.
_RconConnection = RconConnection


def create_rcon_connection(host: str, port: int, password: str = "") -> Optional[RconConnection]:
    if not host or not port or is_nitrado_rce_mode():
        return None
    return RconConnection(host, int(port), password)


async def get_rcon_connection(guild_id, server_id) -> Optional[RconConnection]:
    """Look up a registered server's RCON credentials and return an adapter."""
    import aiosqlite
    from db import DB_PATH

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE guild_id=? AND server_id=? LIMIT 1",
            (int(guild_id), str(server_id)),
        )
        row = await cur.fetchone()

    if not row or not row["rcon_host"] or not row["rcon_port"]:
        return None
    return create_rcon_connection(
        row["rcon_host"], int(row["rcon_port"]), row["rcon_password"] or ""
    )
