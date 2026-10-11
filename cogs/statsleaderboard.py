"""
Rust Console Edition player statistics and leaderboard cog.

This cog is designed to run alongside cogs/killfeed.py:

* Kills and deaths are read from killfeed_gamertag_stats, which is the table
  already maintained by the persistent Kill Feed cog.
* Playtime is tracked here from Rust WebRCON connection events and persisted
  in stats_playtime_sessions.
* A `players` command is sent when each listener connects so players already
  online are not missed after a bot restart.

Commands:

    /stats leaderboard server [sort] [limit]
    /stats live server channel [sort] [limit]
    /stats live-stop server
    /stats player server player
    /stats me server

The playtime figure is based on observed connected/disconnected events. If the
server does not emit connection events through WebRCON, kills/deaths still
work and playtime remains unchanged until an event is observed.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import time
import unicodedata
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks

from db import DB_PATH


log = logging.getLogger("stats_leaderboard")
THEME_COLOR = 0xC0C0C0
MAX_LEADERBOARD_PLAYERS = 10
PLAYER_POLL_INTERVAL = 5
# A player must be observed again within this window to keep accumulating
# playtime.  This prevents a missing disconnect event from running a session
# indefinitely after the player leaves.
ONLINE_STALE_SECONDS = 12
STAT_COLORS = {
    "kills": 0xC0C0C0,
    "deaths": 0xC0C0C0,
    "playtime": 0xC0C0C0,
}

_NPC_NAMES = {
    "scientist",
    "heavyscientist",
    "scientistpeacekeeper",
    "scientistjunkpile",
    "scarecrow",
    "murderer",
    "banditguard",
    "tunneldweller",
    "underwaterdweller",
    "militarytunneldweller",
    "polarbear",
    "wolf",
    "bear",
    "boar",
    "stag",
    "chicken",
    "horse",
    "shark",
    "simpleshark",
    "zombie",
    "frankensteinmonster",
    "frankensteinpet",
    "patrolhelicopter",
    "bradleyapc",
    "attackhelicopter",
    "npc",
    "npcplayerenemy",
    "npcplayerpeacekeeper",
}
_NPC_RE = re.compile(
    r"^(?:npc[_\s]?)?(?:scientist|heavyscientist|scarecrow|murderer|"
    r"banditguard|tunneldweller|underwaterdweller|militarytunneldweller|"
    r"polarbear|wolf|bear|boar|stag|chicken|horse|shark|zombie|"
    r"frankensteinmonster|frankensteinpet|patrolhelicopter|bradleyapc|"
    r"attackhelicopter)[_\s\d]*$",
    re.IGNORECASE,
)


def _name_key(value: Any) -> str:
    normalized = unicodedata.normalize("NFKC", str(value or ""))
    normalized = normalized.replace("\u200b", "").replace("\ufeff", "")
    normalized = re.sub(r"^\s*\[[^\]\r\n]{1,24}\]\s*", "", normalized)
    return "".join(char.casefold() for char in normalized if char.isalnum())


def _clean_player_name(value: Any) -> str:
    name = str(value or "").strip().strip("\"'")
    name = re.sub(r"^\s*\[[^\]\r\n]{1,24}\]\s*", "", name)
    name = re.sub(r"\s+", " ", name).strip()
    if not name or len(name) > 64:
        return ""
    if name.casefold() in {
        "server",
        "console",
        "rcon",
        "player",
        "players",
        "unknown",
        "none",
    }:
        return ""
    return name


def _is_npc(name: str) -> bool:
    lowered = _name_key(name)
    # Rust Console can report helicopter/scientist entities with names such
    # as `ch47scientists.entity (entity)`.  Those do not match the simple
    # exact-name list, so also reject the entity/NPC naming patterns.
    return (
        lowered in _NPC_NAMES
        or bool(_NPC_RE.match(name.strip()))
        or lowered.endswith("entity")
        or lowered.startswith(("npc", "ch47"))
        or any(
            marker in lowered
            for marker in (
                "scientist",
                "scarecrow",
                "murderer",
                "banditguard",
                "tunneldweller",
                "underwaterdweller",
                "militarytunneldweller",
                "patrolhelicopter",
                "bradleyapc",
                "attackhelicopter",
                "frankensteinmonster",
                "frankensteinpet",
            )
        )
    )


def _format_duration(seconds: int | float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours}h {minutes}m {secs}s"


def _format_kd(kills: int, deaths: int) -> str:
    if deaths:
        return f"{kills / deaths:.2f}"
    return f"{float(kills):.2f}"


async def _fetchall(query: str, params: tuple[Any, ...] = ()) -> list[Any]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(query, params)
        return await cursor.fetchall()


async def _fetchone(query: str, params: tuple[Any, ...] = ()) -> Any:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(query, params)
        return await cursor.fetchone()


async def _init_stats_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS stats_playtime_sessions (
                guild_id          INTEGER NOT NULL,
                server_id         TEXT    NOT NULL,
                gamertag          TEXT    NOT NULL,
                playtime_seconds  INTEGER NOT NULL DEFAULT 0,
                online_since_ms   INTEGER,
                last_seen_ms      INTEGER NOT NULL DEFAULT 0,
                updated_at_ms     INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, gamertag COLLATE NOCASE)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS stats_verified_players (
                guild_id     INTEGER NOT NULL,
                server_id    TEXT    NOT NULL,
                gamertag     TEXT    NOT NULL,
                verified_at  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, gamertag COLLATE NOCASE)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS stats_live_boards (
                guild_id    INTEGER NOT NULL,
                server_id   TEXT    NOT NULL,
                channel_id  INTEGER NOT NULL,
                message_id  INTEGER NOT NULL,
                sort        TEXT NOT NULL DEFAULT 'kills',
                row_limit   INTEGER NOT NULL DEFAULT 10,
                enabled     INTEGER NOT NULL DEFAULT 1,
                updated_at  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id)
            )
            """
        )
        # Older installs may have the playtime table without the heartbeat
        # column.  Keep those databases usable and seed the last detection
        # from the best timestamp already available.
        try:
            await db.execute(
                "ALTER TABLE stats_playtime_sessions "
                "ADD COLUMN last_seen_ms INTEGER NOT NULL DEFAULT 0"
            )
        except Exception:
            pass
        await db.execute(
            """
            UPDATE stats_playtime_sessions
               SET last_seen_ms=CASE
                   WHEN last_seen_ms > 0 THEN last_seen_ms
                   WHEN online_since_ms IS NOT NULL THEN online_since_ms
                   ELSE updated_at_ms
               END
             WHERE last_seen_ms=0
            """
        )
        await db.commit()


async def _server_autocomplete(
    inter: discord.Interaction,
    current: str,
) -> list[app_commands.Choice[str]]:
    if not inter.guild:
        return []
    try:
        rows = await _fetchall(
            """
            SELECT name FROM game_servers
             WHERE guild_id=? AND name LIKE ?
             ORDER BY name
             LIMIT 25
            """,
            (inter.guild.id, f"%{current}%"),
        )
    except Exception:
        return []
    return [
        app_commands.Choice(name=str(row["name"]), value=str(row["name"]))
        for row in rows
    ]


class StatsLeaderboardCog(commands.Cog):
    """Track Rust player playtime and display combined combat leaderboards."""

    stats = app_commands.Group(
        name="stats",
        description="Rust player statistics and leaderboards",
    )

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._listeners: dict[tuple[int, str], asyncio.Task] = {}
        self._stop_events: dict[tuple[int, str], asyncio.Event] = {}
        self._session_lock = asyncio.Lock()
        self._recent_activity: dict[str, float] = {}

    async def cog_load(self) -> None:
        await _init_stats_db()
        await self._refresh_listeners()
        self._refresh_loop.start()
        self._flush_loop.start()
        self._live_loop.start()

    async def cog_unload(self) -> None:
        self._refresh_loop.cancel()
        self._flush_loop.cancel()
        self._live_loop.cancel()
        await self._flush_open_sessions()
        for event in self._stop_events.values():
            event.set()
        for task in self._listeners.values():
            task.cancel()
        self._listeners.clear()
        self._stop_events.clear()

    @tasks.loop(seconds=60)
    async def _refresh_loop(self) -> None:
        await self._refresh_listeners()

    @_refresh_loop.before_loop
    async def _before_refresh_loop(self) -> None:
        await self.bot.wait_until_ready()

    @tasks.loop(seconds=5)
    async def _flush_loop(self) -> None:
        await self._flush_open_sessions()

    @_flush_loop.before_loop
    async def _before_flush_loop(self) -> None:
        await self.bot.wait_until_ready()

    @tasks.loop(seconds=1)
    async def _live_loop(self) -> None:
        await self._update_live_boards()

    @_live_loop.before_loop
    async def _before_live_loop(self) -> None:
        await self.bot.wait_until_ready()

    async def _refresh_listeners(self) -> None:
        try:
            rows = await _fetchall(
                """
                SELECT guild_id, server_id, rcon_host, rcon_port, rcon_password
                  FROM game_servers
                """
            )
        except Exception:
            log.exception("Could not query game_servers for stats listeners")
            return

        current = {(int(row["guild_id"]), str(row["server_id"])) for row in rows}
        for key in list(self._listeners):
            if key not in current:
                self._stop_events[key].set()
                self._listeners[key].cancel()
                self._listeners.pop(key, None)
                self._stop_events.pop(key, None)

        for row in rows:
            key = (int(row["guild_id"]), str(row["server_id"]))
            task = self._listeners.get(key)
            if task and not task.done():
                continue
            try:
                host = str(row["rcon_host"] or "")
                port = int(row["rcon_port"])
                password = str(row["rcon_password"] or "")
            except (TypeError, ValueError):
                continue
            if not host or not password:
                continue
            stop_event = asyncio.Event()
            self._stop_events[key] = stop_event
            self._listeners[key] = asyncio.create_task(
                self._server_listener(
                    int(row["guild_id"]),
                    str(row["server_id"]),
                    host,
                    port,
                    password,
                    stop_event,
                )
            )

    async def _server_listener(
        self,
        guild_id: int,
        server_id: str,
        host: str,
        port: int,
        password: str,
        stop_event: asyncio.Event,
    ) -> None:
        try:
            import websockets
        except ImportError:
            log.error("websockets is not installed; stats playtime is disabled")
            return

        escaped_password = password.replace("/", "%2F")
        urls = (
            f"ws://{host}:{port}/{escaped_password}",
            f"ws://{host}:{port}",
            f"ws://{host}:{port}/?password={escaped_password}",
            f"ws://{host}:{port}/ws/{escaped_password}",
            f"ws://{host}:{port}/ws",
        )

        while not stop_event.is_set():
            connected = False
            for url in urls:
                if stop_event.is_set():
                    return
                try:
                    async with websockets.connect(
                        url,
                        open_timeout=10,
                        close_timeout=4,
                        ping_interval=20,
                        ping_timeout=10,
                    ) as websocket:
                        connected = True
                        log.info(
                            "Stats listener connected: guild=%s server=%s",
                            guild_id,
                            server_id,
                        )
                        pending_player_requests: dict[int, str] = {}
                        previous_players: dict[str, str] | None = None

                        async def request_players(command: str = "players") -> None:
                            if pending_player_requests:
                                return
                            request_id = random.randint(10000, 99999)
                            pending_player_requests[request_id] = command
                            await websocket.send(
                                json.dumps(
                                    {
                                        "Identifier": request_id,
                                        "Message": command,
                                        "Name": "StatsLeaderboard",
                                    }
                                )
                            )

                        async def poll_players() -> None:
                            while not stop_event.is_set():
                                try:
                                    await asyncio.wait_for(
                                        stop_event.wait(),
                                        timeout=PLAYER_POLL_INTERVAL,
                                    )
                                except asyncio.TimeoutError:
                                    await request_players()
                                else:
                                    return

                        await request_players()
                        poll_task = asyncio.create_task(poll_players())
                        try:
                            async for raw in websocket:
                                if stop_event.is_set():
                                    return
                                try:
                                    payload = json.loads(raw)
                                except (TypeError, ValueError):
                                    payload = {}

                                identifier = (
                                    payload.get("Identifier")
                                    if isinstance(payload, dict)
                                    else None
                                )
                                try:
                                    identifier = int(identifier)
                                except (TypeError, ValueError):
                                    pass
                                if identifier in pending_player_requests:
                                    command = pending_player_requests.pop(identifier)
                                    parsed_players = self._parse_players_response(
                                        payload.get("Message")
                                    )
                                    if not parsed_players:
                                        fallback = {
                                            "players": "playerlist",
                                            "playerlist": "users",
                                        }.get(command)
                                        if fallback:
                                            await request_players(fallback)
                                            continue
                                    current_players: dict[str, str] = {}
                                    for player in parsed_players:
                                        current_players[_name_key(player)] = player

                                    if previous_players is None:
                                        changed = [
                                            ("start", player)
                                            for player in current_players.values()
                                        ]
                                    else:
                                        changed = [
                                            ("start", current_players[key])
                                            for key in current_players.keys()
                                            if key not in previous_players
                                        ] + [
                                            ("stop", previous_players[key])
                                            for key in previous_players.keys()
                                            if key not in current_players
                                        ]
                                    for action, player in changed:
                                        await self._record_activity(
                                            guild_id,
                                            server_id,
                                            action,
                                            player,
                                        )
                                    # Refresh the online heartbeat for every
                                    # player in the current snapshot.  This
                                    # keeps playtime tied to recent detection,
                                    # even when Rust emits no disconnect event.
                                    for player in current_players.values():
                                        await self._record_activity(
                                            guild_id,
                                            server_id,
                                            "heartbeat",
                                            player,
                                        )
                                    previous_players = current_players
                                    continue

                                message = (
                                    payload.get("Message")
                                    if isinstance(payload, dict)
                                    else raw
                                )
                                for action, player in self._parse_activity(
                                    payload, message
                                ):
                                    await self._record_activity(
                                        guild_id,
                                        server_id,
                                        action,
                                        player,
                                    )
                        finally:
                            poll_task.cancel()
                            try:
                                await poll_task
                            except asyncio.CancelledError:
                                pass
                    if connected:
                        break
                except asyncio.CancelledError:
                    return
                except Exception as exc:
                    log.debug(
                        "Stats listener failed for %s/%s: %s",
                        guild_id,
                        server_id,
                        exc,
                    )

            if stop_event.is_set():
                return
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=10 if connected else 30,
                )
            except asyncio.TimeoutError:
                pass

    @staticmethod
    def _parse_players_response(value: Any) -> list[str]:
        """Parse the common Rust `players` response format."""
        found: list[str] = []

        def add(candidate: Any) -> None:
            name = _clean_player_name(candidate)
            if (
                name
                and not name.isdigit()
                and _name_key(name) not in {_name_key(item) for item in found}
                and not _is_npc(name)
            ):
                found.append(name)

        def walk(item: Any) -> None:
            if isinstance(item, dict):
                for key in (
                    "Username",
                    "username",
                    "PlayerName",
                    "playerName",
                    "DisplayName",
                    "displayName",
                    "name",
                ):
                    candidate = item.get(key)
                    if isinstance(candidate, str):
                        add(candidate)
                for child in item.values():
                    if isinstance(child, (dict, list, tuple)):
                        walk(child)
            elif isinstance(item, (list, tuple)):
                for child in item:
                    walk(child)

        if isinstance(value, str):
            try:
                decoded = json.loads(value)
            except (TypeError, ValueError):
                decoded = None
            if isinstance(decoded, (dict, list, tuple)):
                walk(decoded)

        walk(value)
        text = str(value or "")
        patterns = (
            r'\b\d{8,}\s+"([^"]+)"',
            r'(?m)^\s*\d{8,}\s+(.+?)\s+\S+:\d{1,5}(?:\s|$)',
            r'(?m)^\s*"([^"]+)"\s+\S+:\d{1,5}(?:\s|$)',
            # Rust's normal `players` response is a pipe-delimited table:
            # SteamID | Name | Ping | Snap | Update | Posi | Dist
            r"(?m)^\s*\d{8,}\s*\|\s*([^|\r\n]+?)\s*\|",
        )
        for pattern in patterns:
            for match in re.finditer(pattern, text):
                add(match.group(1))
        return found

    @classmethod
    def _parse_activity(
        cls,
        payload: Any,
        message: Any,
    ) -> list[tuple[str, str]]:
        """Extract connected/disconnected events from JSON or plain RCON text."""
        events: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()

        def add(action: str, name: Any) -> None:
            cleaned = _clean_player_name(name)
            if cleaned and (action, _name_key(cleaned)) not in seen:
                seen.add((action, _name_key(cleaned)))
                events.append((action, cleaned))

        def walk(value: Any) -> None:
            if isinstance(value, dict):
                event_type = str(
                    value.get("Type")
                    or value.get("type")
                    or value.get("event")
                    or value.get("eventType")
                    or ""
                ).casefold()
                candidate = (
                    value.get("Username")
                    or value.get("username")
                    or value.get("PlayerName")
                    or value.get("playerName")
                    or value.get("player_name")
                    or value.get("player")
                    or value.get("name")
                )
                if isinstance(candidate, dict):
                    candidate = (
                        candidate.get("name")
                        or candidate.get("username")
                        or candidate.get("displayName")
                    )
                if any(word in event_type for word in ("connect", "join", "enter")):
                    add("start", candidate)
                elif any(word in event_type for word in ("disconnect", "leave", "quit")):
                    add("stop", candidate)
                for child in value.values():
                    if isinstance(child, (dict, list, tuple)):
                        walk(child)
            elif isinstance(value, (list, tuple)):
                for child in value:
                    walk(child)

        walk(payload)
        text = str(message or "")
        plain_patterns = (
            (
                "start",
                r"(?:^|/)\d{8,}/([^/\r\n]+?)\s+joined\b",
            ),
            (
                "stop",
                r"(?:^|/)\d{8,}/([^/\r\n]+?)\s+disconnect(?:ed|ing)?\b",
            ),
            (
                "start",
                r"^\s*([^:\r\n]+?)\s+(?:has\s+)?connected\b",
            ),
            (
                "stop",
                r"^\s*([^:\r\n]+?)\s+(?:has\s+)?(?:left|disconnected|disconnecting)\b",
            ),
        )
        for action, pattern in plain_patterns:
            for match in re.finditer(pattern, text, re.IGNORECASE | re.MULTILINE):
                add(action, match.group(1))
        return events

    async def _canonical_name(
        self,
        guild_id: int,
        server_id: str,
        player: str,
    ) -> str:
        row = await _fetchone(
            """
            SELECT gamer_tag
              FROM player_links
             WHERE guild_id=? AND server_id=?
               AND LOWER(TRIM(gamer_tag))=LOWER(TRIM(?))
             LIMIT 1
            """,
            (guild_id, server_id, player),
        )
        return str(row["gamer_tag"]).strip() if row else player.strip()

    async def _record_activity(
        self,
        guild_id: int,
        server_id: str,
        action: str,
        player: str,
    ) -> None:
        canonical = await self._canonical_name(guild_id, server_id, player)
        if not canonical or _is_npc(canonical):
            return

        dedup_key = f"{guild_id}:{server_id}:{action}:{_name_key(canonical)}"
        now_monotonic = time.monotonic()
        if now_monotonic - self._recent_activity.get(dedup_key, 0) < 3:
            return
        self._recent_activity[dedup_key] = now_monotonic

        now_ms = int(time.time() * 1000)
        async with self._session_lock:
            async with aiosqlite.connect(DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                await db.execute(
                    """
                    INSERT OR IGNORE INTO stats_verified_players
                        (guild_id, server_id, gamertag, verified_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (guild_id, server_id, canonical, now_ms),
                )
                cursor = await db.execute(
                    """
                    SELECT online_since_ms, playtime_seconds
                      FROM stats_playtime_sessions
                     WHERE guild_id=? AND server_id=?
                       AND LOWER(gamertag)=LOWER(?)
                     LIMIT 1
                    """,
                    (guild_id, server_id, canonical),
                )
                row = await cursor.fetchone()

                if action in {"start", "heartbeat"}:
                    if row is None:
                        await db.execute(
                            """
                            INSERT INTO stats_playtime_sessions
                                (guild_id, server_id, gamertag,
                                 playtime_seconds, online_since_ms,
                                 last_seen_ms, updated_at_ms)
                            VALUES (?, ?, ?, 0, ?, ?, ?)
                            """,
                            (guild_id, server_id, canonical, now_ms, now_ms, now_ms),
                        )
                    elif row["online_since_ms"] is None:
                        await db.execute(
                            """
                            UPDATE stats_playtime_sessions
                               SET online_since_ms=?, last_seen_ms=?, updated_at_ms=?
                             WHERE guild_id=? AND server_id=?
                               AND LOWER(gamertag)=LOWER(?)
                            """,
                            (
                                now_ms,
                                now_ms,
                                now_ms,
                                guild_id,
                                server_id,
                                canonical,
                            ),
                        )
                    else:
                        await db.execute(
                            """
                            UPDATE stats_playtime_sessions
                               SET last_seen_ms=?, updated_at_ms=?
                             WHERE guild_id=? AND server_id=?
                               AND LOWER(gamertag)=LOWER(?)
                            """,
                            (now_ms, now_ms, guild_id, server_id, canonical),
                        )
                else:
                    if row and row["online_since_ms"] is not None:
                        elapsed = max(
                            0,
                            (now_ms - int(row["online_since_ms"])) // 1000,
                        )
                        await db.execute(
                            """
                            UPDATE stats_playtime_sessions
                               SET playtime_seconds=playtime_seconds+?,
                                   online_since_ms=NULL,
                                   last_seen_ms=?, updated_at_ms=?
                             WHERE guild_id=? AND server_id=?
                               AND LOWER(gamertag)=LOWER(?)
                            """,
                            (
                                elapsed,
                                now_ms,
                                now_ms,
                                guild_id,
                                server_id,
                                canonical,
                            ),
                        )
                await db.commit()

    async def _flush_open_sessions(self) -> None:
        now_ms = int(time.time() * 1000)
        stale_ms = ONLINE_STALE_SECONDS * 1000
        async with self._session_lock:
            async with aiosqlite.connect(DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                cursor = await db.execute(
                    """
                    SELECT guild_id, server_id, gamertag,
                           online_since_ms, last_seen_ms
                      FROM stats_playtime_sessions
                     WHERE online_since_ms IS NOT NULL
                    """
                )
                rows = await cursor.fetchall()
                for row in rows:
                    last_seen_ms = int(row["last_seen_ms"] or 0)
                    stale = (
                        last_seen_ms <= 0
                        or now_ms - last_seen_ms > stale_ms
                    )
                    end_ms = last_seen_ms if stale else now_ms
                    elapsed = max(
                        0,
                        (end_ms - int(row["online_since_ms"])) // 1000,
                    )
                    if elapsed <= 0 and not stale:
                        continue
                    await db.execute(
                        """
                        UPDATE stats_playtime_sessions
                           SET playtime_seconds=playtime_seconds+?,
                               online_since_ms=?, last_seen_ms=?, updated_at_ms=?
                         WHERE guild_id=? AND server_id=? AND gamertag=?
                        """,
                        (
                            elapsed,
                            None if stale else now_ms,
                            last_seen_ms,
                            now_ms,
                            row["guild_id"],
                            row["server_id"],
                            row["gamertag"],
                        ),
                    )
                await db.commit()

    async def _server(self, guild_id: int, name: str) -> Any:
        return await _fetchone(
            """
            SELECT server_id, name
              FROM game_servers
             WHERE guild_id=? AND LOWER(name)=LOWER(?)
             LIMIT 1
            """,
            (guild_id, name.strip()),
        )

    async def _combined_rows(
        self,
        guild_id: int,
        server_id: str,
    ) -> list[dict[str, Any]]:
        """Combine killfeed combat rows with this cog's playtime rows."""
        combined: dict[str, dict[str, Any]] = {}
        try:
            kill_rows = await _fetchall(
                """
                SELECT gamertag, kills, deaths
                  FROM killfeed_gamertag_stats
                 WHERE guild_id=? AND server_id=?
                """,
                (guild_id, server_id),
            )
        except Exception:
            kill_rows = []
        try:
            play_rows = await _fetchall(
                """
                SELECT gamertag, playtime_seconds, online_since_ms
                       , last_seen_ms
                  FROM stats_playtime_sessions
                 WHERE guild_id=? AND server_id=?
                """,
                (guild_id, server_id),
            )
        except Exception:
            play_rows = []
        try:
            verified_rows = await _fetchall(
                """
                SELECT gamertag
                  FROM stats_verified_players
                 WHERE guild_id=? AND server_id=?
                """,
                (guild_id, server_id),
            )
        except Exception:
            verified_rows = []
        try:
            linked_rows = await _fetchall(
                """
                SELECT gamer_tag
                  FROM player_links
                 WHERE guild_id=? AND server_id=?
                """,
                (guild_id, server_id),
            )
        except Exception:
            linked_rows = []

        verified_keys = {
            _name_key(row["gamertag"])
            for row in verified_rows
            if row["gamertag"] and not _is_npc(str(row["gamertag"]))
        }
        verified_keys.update(
            _name_key(row["gamer_tag"])
            for row in linked_rows
            if row["gamer_tag"] and not _is_npc(str(row["gamer_tag"]))
        )

        for row in kill_rows:
            name = _clean_player_name(row["gamertag"])
            if not name or _is_npc(name) or _name_key(name) not in verified_keys:
                continue
            key = _name_key(name)
            item = combined.setdefault(
                key,
                {
                    "gamertag": name,
                    "kills": 0,
                    "deaths": 0,
                    "playtime_seconds": 0,
                },
            )
            item["kills"] += int(row["kills"] or 0)
            item["deaths"] += int(row["deaths"] or 0)

        now_ms = int(time.time() * 1000)
        for row in play_rows:
            name = _clean_player_name(row["gamertag"])
            if not name or _is_npc(name) or _name_key(name) not in verified_keys:
                continue
            key = _name_key(name)
            item = combined.setdefault(
                key,
                {
                    "gamertag": name,
                    "kills": 0,
                    "deaths": 0,
                    "playtime_seconds": 0,
                },
            )
            seconds = int(row["playtime_seconds"] or 0)
            if (
                row["online_since_ms"] is not None
                and row["last_seen_ms"] is not None
                and now_ms - int(row["last_seen_ms"]) <= ONLINE_STALE_SECONDS * 1000
            ):
                seconds += max(0, (now_ms - int(row["online_since_ms"])) // 1000)
            item["playtime_seconds"] += seconds

        return list(combined.values())

    @staticmethod
    def _sort_rows(
        rows: list[dict[str, Any]],
        category: str,
    ) -> tuple[list[dict[str, Any]], str]:
        if category == "playtime":
            rows.sort(
                key=lambda row: (
                    row["playtime_seconds"],
                    row["kills"],
                    -row["deaths"],
                ),
                reverse=True,
            )
            return rows, "Playtime"
        if category == "deaths":
            rows.sort(
                key=lambda row: (
                    row["deaths"],
                    row["kills"],
                    row["playtime_seconds"],
                ),
                reverse=True,
            )
            return rows, "Deaths"
        if category == "kd":
            rows.sort(
                key=lambda row: (
                    row["kills"] / row["deaths"]
                    if row["deaths"]
                    else float(row["kills"]),
                    row["kills"],
                ),
                reverse=True,
            )
            return rows, "K/D"
        rows.sort(
            key=lambda row: (
                row["kills"],
                -row["deaths"],
                row["playtime_seconds"],
            ),
            reverse=True,
        )
        return rows, "Kills"

    @staticmethod
    def _leaderboard_embeds(
        server_name: str,
        rows: list[dict[str, Any]],
        row_limit: int,
        first_category: str = "kills",
        live: bool = False,
    ) -> list[discord.Embed]:
        """Build three separate panels: kills, deaths, and playtime."""
        panels = (
            (
                "kills",
                "🏆 Kills Leaders",
                "Most player kills",
                "kills",
                lambda row: f"**{row['kills']}** kills",
                True,
            ),
            (
                "deaths",
                "💀 Deaths Leaders",
                "Most player deaths",
                "deaths",
                lambda row: f"**{row['deaths']}** deaths",
                False,
            ),
            (
                "playtime",
                "⏱️ Playtime Leaders",
                "Most time spent online",
                "playtime",
                lambda row: f"**{_format_duration(row['playtime_seconds'])}**",
                False,
            ),
        )
        if first_category in {panel[0] for panel in panels}:
            panels = tuple(
                sorted(
                    panels,
                    key=lambda panel: 0 if panel[0] == first_category else 1,
                )
            )
        embeds: list[discord.Embed] = []
        for category, heading, subtitle, color_key, value_builder, show_kd in panels:
            ordered, _ = StatsLeaderboardCog._sort_rows(list(rows), category)
            description = (
                "Live ranking • updated every **1 second**."
                if live
                else "Current player ranking."
            )
            embed = discord.Embed(
                title=f"{heading} · {server_name}",
                description=description,
                color=STAT_COLORS[color_key],
                timestamp=datetime.now(timezone.utc),
            )
            embed.add_field(
                name="Leaderboard",
                value=f"Top **{row_limit}** player slots • {subtitle}",
                inline=False,
            )
            for index in range(1, row_limit + 1):
                if index > len(ordered):
                    embed.add_field(
                        name=f"`{index:02d}`  ⏳ Waiting for player",
                        value="This leaderboard slot is open.",
                        inline=False,
                    )
                    continue
                row = ordered[index - 1]
                medal = {1: "🥇", 2: "🥈", 3: "🥉"}.get(index, f"`{index:>2}.`")
                extra = (
                    f"  •  K/D **{_format_kd(row['kills'], row['deaths'])}**"
                    if show_kd
                    else ""
                )
                embed.add_field(
                    name=f"{medal}  {row['gamertag']}",
                    value=f"{value_builder(row)}{extra}",
                    inline=False,
                )
            embed.set_footer(
                text="Player-only stats • Kills/deaths from Kill Feed • Playtime from RCON"
            )
            embeds.append(embed)
        return embeds

    async def _update_live_boards(self) -> None:
        try:
            boards = await _fetchall(
                """
                SELECT guild_id, server_id, channel_id, message_id, sort, row_limit
                  FROM stats_live_boards
                 WHERE enabled=1
                """
            )
        except Exception:
            log.exception("Could not load live stats boards")
            return

        for board in boards:
            try:
                guild = self.bot.get_guild(int(board["guild_id"]))
                channel = (
                    guild.get_channel(int(board["channel_id"])) if guild else None
                )
                if not isinstance(channel, discord.TextChannel):
                    continue
                message = await channel.fetch_message(int(board["message_id"]))
                selected = await _fetchone(
                    """
                    SELECT name FROM game_servers
                     WHERE guild_id=? AND server_id=?
                     LIMIT 1
                    """,
                    (int(board["guild_id"]), str(board["server_id"])),
                )
                if not selected:
                    continue
                rows = await self._combined_rows(
                    int(board["guild_id"]),
                    str(board["server_id"]),
                )
                embeds = self._leaderboard_embeds(
                    str(selected["name"]),
                    rows,
                    max(1, min(MAX_LEADERBOARD_PLAYERS, int(board["row_limit"] or 10))),
                    first_category=str(board["sort"] or "kills"),
                    live=True,
                )
                await message.edit(embeds=embeds)
                await self._touch_live_board(
                    int(board["guild_id"]),
                    str(board["server_id"]),
                )
            except discord.NotFound:
                # The message was deleted manually. Remove the stale board
                # configuration so the updater does not retry forever.
                await self._delete_live_board(
                    int(board["guild_id"]),
                    str(board["server_id"]),
                )
            except discord.Forbidden:
                log.warning(
                    "No permission to update live stats board in channel %s",
                    board["channel_id"],
                )
            except Exception:
                log.exception(
                    "Could not update live stats board for %s/%s",
                    board["guild_id"],
                    board["server_id"],
                )

    async def _touch_live_board(self, guild_id: int, server_id: str) -> None:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                UPDATE stats_live_boards SET updated_at=?
                 WHERE guild_id=? AND server_id=?
                """,
                (int(time.time()), guild_id, server_id),
            )
            await db.commit()

    async def _delete_live_board(self, guild_id: int, server_id: str) -> None:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "DELETE FROM stats_live_boards WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            await db.commit()

    @stats.command(
        name="live",
        description="Live stats leaderboard with kills, deaths, and playtime",
    )
    @app_commands.default_permissions(manage_guild=True)
    @app_commands.describe(
        server="Game server",
        channel="Channel where the live leaderboard message should stay",
        sort="Which panel should be first (all three panels are sent)",
        limit="Number of players to show (1-10)",
    )
    @app_commands.choices(
        sort=[
            app_commands.Choice(name="Kills", value="kills"),
            app_commands.Choice(name="Deaths", value="deaths"),
            app_commands.Choice(name="Playtime", value="playtime"),
        ]
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def live(
        self,
        inter: discord.Interaction,
        server: str,
        channel: discord.TextChannel,
        sort: app_commands.Choice[str] | None = None,
        limit: app_commands.Range[int, 1, 10] = 10,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                "Use this command inside a Discord server.",
                ephemeral=True,
            )
        await inter.response.defer(ephemeral=True)
        selected = await self._server(inter.guild.id, server)
        if not selected:
            return await inter.followup.send(
                f'Server **"{server}"** was not found.',
                ephemeral=True,
            )

        server_id = str(selected["server_id"])
        rows = await self._combined_rows(inter.guild.id, server_id)
        embeds = self._leaderboard_embeds(
            str(selected["name"]),
            rows,
            int(limit),
            first_category=(sort.value if sort else "kills"),
            live=True,
        )

        existing = await _fetchone(
            """
            SELECT channel_id, message_id
              FROM stats_live_boards
             WHERE guild_id=? AND server_id=?
             LIMIT 1
            """,
            (inter.guild.id, server_id),
        )
        message: discord.Message | None = None
        if existing and int(existing["channel_id"]) == channel.id:
            try:
                message = await channel.fetch_message(int(existing["message_id"]))
                await message.edit(embeds=embeds)
            except discord.NotFound:
                message = None
            except discord.Forbidden:
                return await inter.followup.send(
                    f"I cannot edit messages in {channel.mention}.",
                    ephemeral=True,
                )

        if message is None:
            try:
                message = await channel.send(embeds=embeds)
            except discord.Forbidden:
                return await inter.followup.send(
                    f"I need permission to send and edit messages in {channel.mention}.",
                    ephemeral=True,
                )

        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO stats_live_boards
                    (guild_id, server_id, channel_id, message_id,
                     sort, row_limit, enabled, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(guild_id, server_id) DO UPDATE SET
                    channel_id=excluded.channel_id,
                    message_id=excluded.message_id,
                    sort=excluded.sort,
                    row_limit=excluded.row_limit,
                    enabled=1,
                    updated_at=excluded.updated_at
                """,
                (
                    inter.guild.id,
                    server_id,
                    channel.id,
                    message.id,
                    (sort.value if sort else "kills"),
                    int(limit),
                    int(time.time()),
                ),
            )
            await db.commit()

        await inter.followup.send(
            f"Live **{selected['name']}** leaderboard is updating every **1 second** "
            f"in {channel.mention}.",
            ephemeral=True,
        )

    @stats.command(
        name="live-stop",
        description="Stop and remove a server's live stats leaderboard",
    )
    @app_commands.default_permissions(manage_guild=True)
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def live_stop(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                "Use this command inside a Discord server.",
                ephemeral=True,
            )
        await inter.response.defer(ephemeral=True)
        selected = await self._server(inter.guild.id, server)
        if not selected:
            return await inter.followup.send(
                f'Server **"{server}"** was not found.',
                ephemeral=True,
            )
        server_id = str(selected["server_id"])
        board = await _fetchone(
            """
            SELECT channel_id, message_id
              FROM stats_live_boards
             WHERE guild_id=? AND server_id=?
             LIMIT 1
            """,
            (inter.guild.id, server_id),
        )
        if not board:
            return await inter.followup.send(
                f"No live leaderboard is configured for **{selected['name']}**.",
                ephemeral=True,
            )

        channel = inter.guild.get_channel(int(board["channel_id"]))
        if isinstance(channel, discord.TextChannel):
            try:
                message = await channel.fetch_message(int(board["message_id"]))
                await message.delete()
            except (discord.NotFound, discord.Forbidden):
                pass
        await self._delete_live_board(inter.guild.id, server_id)
        await inter.followup.send(
            f"Stopped the live **{selected['name']}** leaderboard.",
            ephemeral=True,
        )

async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(StatsLeaderboardCog(bot))
