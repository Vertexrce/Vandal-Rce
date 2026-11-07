# helpers/rcon.py
# Console-listener registry + thin RCON send wrapper.
#
# IMPORTANT: this module does NOT open its own RCON/WebSocket connections.
# Sending commands is already handled by cogs/game_servers.py
# (send_rcon_command), and console *output* is already streamed by
# cogs/logs.py's persistent per-server WebSocket listener. Rather than open a
# second competing connection to the same game server, logs.py forwards every
# raw console line it receives into emit_console_message() below, which then
# fans it out to whatever registers via register_console_listener() (e.g.
# koth.py / nuketown.py's coordinate + death-event parsers).
#
# Public API:
#   register_console_listener(callback)                         -- subscribe
#   emit_console_message(guild_id, server_id, message)           -- publish (called by logs.py)
#   get_rcon_connection(guild_id, server_id)                     -- optional convenience wrapper

from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable, List, Optional

log = logging.getLogger("helpers.rcon")

_console_listeners: List[Callable] = []


def register_console_listener(callback: Callable) -> None:
    """Register a callback that receives (guild_id, server_id, message) on RCON console output."""
    _console_listeners.append(callback)


async def emit_console_message(guild_id, server_id, message: str) -> None:
    """
    Call this whenever a raw console line arrives from a real RCON connection.
    cogs/logs.py's persistent listener calls this for every line it reads, so
    all registered listeners see the same live feed instead of each cog
    opening its own competing connection to the game server.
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
        return bool(self.host and self.port)

    async def send_command(self, command: str, timeout: float = 10.0):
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
