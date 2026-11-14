# helpers/rcon.py
# Console-listener registry + thin RCON send wrapper.
#
# IMPORTANT: this module does NOT open its own RCON/WebSocket connections.
# On Nitrado Rust Console Edition there is no external RCON feed, so live
# console listeners and RCON-driven event automation are unavailable. On other
# providers, commands are delegated to cogs/game_servers.py.
#
# Public API:
#   register_console_listener(callback)                         -- subscribe
#   emit_console_message(guild_id, server_id, message)           -- publish (called by logs.py)
#   get_rcon_connection(guild_id, server_id)                     -- optional convenience wrapper

from __future__ import annotations

import asyncio
import logging
import os
from typing import Awaitable, Callable, List, Optional

log = logging.getLogger("helpers.rcon")

# Rust Console Edition on Nitrado does not expose external WebRCON. Keep this
# default explicit for this project; set RUST_CONSOLE_PROVIDER=other_rcon only
# when the server host actually supplies a compatible WebRCON endpoint.
RCON_PROVIDER = os.getenv("RUST_CONSOLE_PROVIDER", "nitrado_rce").strip().lower()
NITRADO_RCE_MESSAGE = (
    "Nitrado Rust Console Edition does not provide external RCON/WebSocket "
    "command access. This bot cannot execute in-game commands or receive live "
    "console events from that server. Use Nitrado's Live Console manually. "
    "For a different host that explicitly supports WebRCON, set "
    "RUST_CONSOLE_PROVIDER=other_rcon."
)


def is_nitrado_rce_mode() -> bool:
    return RCON_PROVIDER in {"nitrado", "nitrado_rce", "rce"}

_console_listeners: List[Callable] = []


def register_console_listener(callback: Callable) -> None:
    """Register a callback that receives (guild_id, server_id, message) on RCON console output."""
    _console_listeners.append(callback)


async def emit_console_message(guild_id, server_id, message: str) -> None:
    """
    Call this whenever a raw console line arrives from a supported RCON feed.
    Nitrado Rust Console Edition does not provide such an external feed.
    """
    for cb in list(_console_listeners):
        try:
            result = cb(str(guild_id), str(server_id), message)
            if asyncio.iscoroutine(result):
                await result
        except Exception as e:
            log.error("[rcon] Console listener error: %s", e)


class _RconConnection:
    """
    Lightweight adapter exposing `.is_connected` / `.send_command()` on top of
    the existing one-shot RCON sender in cogs.game_servers, for callers that
    want a connection-shaped object instead of raw host/port/password.
    """

    def __init__(self, host: str, port: int, password: str):
        self.host = host
        self.port = port
        self.password = password

    @property
    def is_connected(self) -> bool:
        return bool(self.host and self.port and not is_nitrado_rce_mode())

    async def send_command(self, command: str, timeout: float = 10.0):
        if is_nitrado_rce_mode():
            raise RuntimeError(NITRADO_RCE_MESSAGE)
        from cogs.game_servers import send_rcon_command as _gs_rcon
        return await _gs_rcon(self.host, int(self.port), self.password, command, timeout=timeout)


async def get_rcon_connection(guild_id, server_id) -> Optional[_RconConnection]:
    """
    Returns an RCON connection object for the given guild/server (looked up
    from the game_servers table), or None if the server isn't registered.
    """
    import aiosqlite
    from db import DB_PATH

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE guild_id=? AND server_id=?",
            (int(guild_id), str(server_id)),
        )
        row = await cur.fetchone()

    if not row or not row["rcon_host"] or not row["rcon_port"]:
        return None

    return _RconConnection(row["rcon_host"], int(row["rcon_port"]), row["rcon_password"] or "")
