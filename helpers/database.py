# helpers/database.py
# Guild data store — persists per-guild JSON blobs (servers list, nuketownEvents, etc.)
# backed by the settings table in DB_PATH.
#
# Public API:
#   get_guild_data(guild_id, fresh=False, include_linked=False) -> dict
#   set_guild_data(guild_id, data, _unused=None) -> None

from __future__ import annotations

import json
import logging
from typing import Any, Dict, Optional

import aiosqlite
from db import DB_PATH, ensure_db_dirs

log = logging.getLogger("helpers.database")

_GUILD_DATA_KEY = "guild_data_v1"

# Simple in-process cache: {guild_id_str: dict}
# Bypassed when fresh=True.
_cache: Dict[str, dict] = {}


async def _ensure_settings_table() -> None:
    """Make sure the settings table exists (db.py owns the schema; this is a safety net)."""
    ensure_db_dirs()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                guild_id INTEGER NOT NULL,
                key      TEXT    NOT NULL,
                value    TEXT    NOT NULL,
                PRIMARY KEY (guild_id, key)
            )
            """
        )
        await db.commit()


async def _sync_game_servers(guild_id_int: int, guild_data: dict) -> bool:
    """
    Pull all rows from game_servers for this guild and merge them into
    guild_data['servers'].  Servers are matched by server_id / serverId.

    Returns True if anything was added or updated (caller may want to persist).
    """
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                """
                SELECT server_id, name, rcon_host, rcon_port, rcon_password, region
                FROM   game_servers
                WHERE  guild_id = ?
                """,
                (guild_id_int,),
            )
            rows = await cur.fetchall()
    except Exception as exc:
        # game_servers table may not exist yet — not a fatal error
        log.warning("[database] _sync_game_servers(%s): %s", guild_id_int, exc)
        return False

    if not rows:
        return False

    servers: list = guild_data.setdefault("servers", [])
    # Build a quick lookup by serverId
    index_by_id = {s.get("serverId"): i for i, s in enumerate(servers)}

    changed = False
    for row in rows:
        sid = row["server_id"]
        patch = {
            "serverId":     sid,
            "serverName":   row["name"],
            "rcon_host":    row["rcon_host"],
            "rcon_port":    row["rcon_port"],
            "rcon_password": row["rcon_password"],
            "region":       row["region"],
        }
        if sid in index_by_id:
            # Update RCON creds in case they changed
            existing = servers[index_by_id[sid]]
            for k, v in patch.items():
                if existing.get(k) != v:
                    existing[k] = v
                    changed = True
        else:
            servers.append(patch)
            index_by_id[sid] = len(servers) - 1
            changed = True

    return changed


async def get_guild_data(
    guild_id: Any,
    fresh: bool = False,
    include_linked: bool = False,
) -> dict:
    """
    Return the stored guild data dict for *guild_id*.

    Always returns a dict (never None).  The 'servers' list is automatically
    synced from the game_servers table so nuketown can find servers that were
    added via /game-server add without a separate migration step.

    Parameters
    ----------
    guild_id      : guild ID (int or str)
    fresh         : if True, bypass the in-process cache and read from DB
    include_linked: reserved for future use (ignored)
    """
    gid = str(guild_id)
    gid_int = int(gid)

    if not fresh and gid in _cache:
        return _cache[gid]

    # ── 1. Load persisted blob ──────────────────────────────────────────────
    guild_data: dict = {"servers": []}
    try:
        await _ensure_settings_table()
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                "SELECT value FROM settings WHERE guild_id=? AND key=?",
                (gid_int, _GUILD_DATA_KEY),
            )
            row = await cur.fetchone()
    except Exception as exc:
        log.error("[database] get_guild_data(%s) DB error: %s", gid, exc)
        row = None

    if row:
        try:
            guild_data = json.loads(row[0])
            if not isinstance(guild_data, dict):
                guild_data = {"servers": []}
        except (json.JSONDecodeError, TypeError) as exc:
            log.error("[database] get_guild_data(%s) JSON parse error: %s", gid, exc)
            guild_data = {"servers": []}

    # ── 2. Sync servers from game_servers table ─────────────────────────────
    await _sync_game_servers(gid_int, guild_data)

    _cache[gid] = guild_data
    return guild_data


async def set_guild_data(guild_id: Any, data: dict, _unused: Any = None) -> None:
    """
    Persist *data* as the guild data blob for *guild_id*.
    Also updates the in-process cache.

    The optional third positional argument (_unused) is accepted for
    compatibility with callers that pass a boolean flag.
    """
    gid = str(guild_id)

    try:
        serialized = json.dumps(data, ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        log.error("[database] set_guild_data(%s) serialization error: %s", gid, exc)
        raise

    try:
        await _ensure_settings_table()
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO settings (guild_id, key, value) VALUES (?, ?, ?)
                ON CONFLICT(guild_id, key) DO UPDATE SET value = excluded.value
                """,
                (int(gid), _GUILD_DATA_KEY, serialized),
            )
            await db.commit()
            await db.execute("PRAGMA wal_checkpoint(PASSIVE)")
    except Exception as exc:
        log.error("[database] set_guild_data(%s) DB error: %s", gid, exc)
        raise

    _cache[gid] = data
