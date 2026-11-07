# helpers/whos_online.py
# Real implementation backed by the built-in Rust "playerlist" RCON command,
# sent through the same one-shot RCON sender already used everywhere else
# (cogs.game_servers.send_rcon_command) — no separate connection is opened.
#
# "playerlist" returns a JSON array of objects, one per connected client, e.g.
#   [{"SteamID": "...", "DisplayName": "PlayerName", "Ping": 42,
#     "ConnectedSeconds": 930, "Health": 100.0, "Address": "1.2.3.4:1234"}, ...]
#
# Sleeping players are still "connected" in vanilla Rust, so plain
# "playerlist" can't distinguish awake vs. asleep on its own. Some server
# panels/plugins enrich each row with a boolean sleeping flag under one of a
# few common names. We defensively check for those; if none of your server's
# responses include such a field, is_sleeping will simply stay False for
# everyone (i.e. sleeping-elimination silently no-ops rather than
# misbehaving) — tell us the exact field/command your panel uses and we'll
# wire it up precisely.

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

import aiosqlite
from db import DB_PATH

log = logging.getLogger("helpers.whos_online")

_SLEEP_FIELD_CANDIDATES = ("IsSleeping", "Sleeping", "isSleeping", "sleeping", "IsSleeper", "Sleeper")


async def _get_server_creds(guild_id, server_id) -> Optional[Dict[str, Any]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE guild_id=? AND server_id=?",
            (int(guild_id), str(server_id)),
        )
        row = await cur.fetchone()
    if not row or not row["rcon_host"] or not row["rcon_port"]:
        return None
    return {
        "rcon_host": row["rcon_host"],
        "rcon_port": row["rcon_port"],
        "rcon_password": row["rcon_password"] or "",
    }


def _parse_playerlist(raw: Any) -> List[Dict[str, Any]]:
    """Normalize a raw playerlist RCON response into a list of dicts."""
    if raw is None:
        return []
    if isinstance(raw, list):
        data = raw
    elif isinstance(raw, dict):
        # Some panels wrap the array, e.g. {"Message": "[...]"} or {"players": [...]}
        if isinstance(raw.get("players"), list):
            data = raw["players"]
        elif isinstance(raw.get("Message"), str):
            try:
                data = json.loads(raw["Message"])
            except Exception:
                return []
        else:
            return []
    elif isinstance(raw, str):
        try:
            data = json.loads(raw)
        except Exception:
            return []
    else:
        return []

    if not isinstance(data, list):
        return []
    return [row for row in data if isinstance(row, dict)]


def _entry_name(entry: Dict[str, Any]) -> str:
    return str(entry.get("DisplayName") or entry.get("displayName") or entry.get("Name") or entry.get("name") or "").strip()


def _entry_is_sleeping(entry: Dict[str, Any]) -> bool:
    for field in _SLEEP_FIELD_CANDIDATES:
        if field in entry:
            return bool(entry[field])
    return False


async def _fetch_playerlist(guild_id, server_id, timeout_ms: int = 8000) -> Dict[str, Any]:
    creds = await _get_server_creds(guild_id, server_id)
    if not creds:
        return {"success": False, "error": "Server not found or missing RCON credentials", "entries": []}

    try:
        from cogs.game_servers import send_rcon_command as _gs_rcon
        raw = await _gs_rcon(
            creds["rcon_host"],
            int(creds["rcon_port"]),
            creds["rcon_password"],
            "playerlist",
            timeout=max(1.0, timeout_ms / 1000),
        )
    except Exception as e:
        log.error("[whos_online] playerlist RCON call failed for %s/%s: %s", guild_id, server_id, e)
        return {"success": False, "error": str(e), "entries": []}

    return {"success": True, "error": None, "entries": _parse_playerlist(raw)}


async def get_online_players(guild_id: str, server_id: str, timeout_ms: int = 8000) -> dict:
    """
    Get list of online players.
    Returns: {'success': bool, 'players': list[str], 'error': str or None}
    """
    result = await _fetch_playerlist(guild_id, server_id, timeout_ms)
    if not result["success"]:
        return {"success": False, "players": [], "error": result["error"]}
    players = [_entry_name(e) for e in result["entries"] if _entry_name(e)]
    return {"success": True, "players": players, "error": None}


async def get_sleeping_players(guild_id: str, server_id: str, timeout_ms: int = 8000) -> dict:
    """
    Get list of players currently connected but flagged as sleeping by the
    server panel/plugin (see module docstring for caveats).
    Returns: {'success': bool, 'players': list[str], 'error': str or None}
    """
    result = await _fetch_playerlist(guild_id, server_id, timeout_ms)
    if not result["success"]:
        return {"success": False, "players": [], "error": result["error"]}
    players = [_entry_name(e) for e in result["entries"] if _entry_name(e) and _entry_is_sleeping(e)]
    return {"success": True, "players": players, "error": None}


async def is_player_online(guild_id: str, server_id: str, gamertag: str, timeout_ms: int = 8000) -> dict:
    """
    Check if a player is online on a server.
    Returns: {'success': bool, 'isOnline': bool, 'error': str or None, 'totalPlayers': int}
    """
    result = await _fetch_playerlist(guild_id, server_id, timeout_ms)
    if not result["success"]:
        return {"success": False, "isOnline": False, "error": result["error"], "totalPlayers": 0}
    names = {_entry_name(e).lower() for e in result["entries"] if _entry_name(e)}
    is_online = gamertag.strip().lower() in names
    return {"success": True, "isOnline": is_online, "error": None, "totalPlayers": len(result["entries"])}
