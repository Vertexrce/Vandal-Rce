# cogs/zorp.py — Zorp offline protection system

from __future__ import annotations

import asyncio
import json
import re
import time
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from config import THEME_COLOR

COMMAND_NAME = "zorp"
SIZE_LABELS  = {"small": "Small", "medium": "Medium", "large": "Large"}
SIZE_RADIUS  = {"small": 30,      "medium": 60,        "large": 100}


# ── Zone plugin command builders ──────────────────────────────────────────────
# Plugin: zones.createcustomzone / zones.editcustomzone / zones.deletecustomzone

def _zone_radius(size: str) -> int:
    return SIZE_RADIUS.get(size.lower(), 30)


async def _zone_create_green(bot, srv, clan_name: str, x: float, y: float, z: float, size: str):
    """Create a new green (inactive) zone for a clan."""
    radius = _zone_radius(size)
    h, p, pw = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    await _rcon_send(bot, h, p, pw,
        f'zones.createcustomzone "{clan_name}" "{x:.2f},{y:.2f},{z:.2f}" 360 sphere "{radius}" "1" "1" "0" "1" "1"')
    await _rcon_send(bot, h, p, pw,
        f'zones.editcustomzone "{clan_name}" color "(0,255,0)"')
    await _rcon_send(bot, h, p, pw,
        f'zones.editcustomzone "{clan_name}" entermessage "<color=yellow>[ZORP]</color> This is an ORP Zone for: {clan_name}"')
    # Ensure PvP is never blocked in a green zone
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" nopvp false')


async def _zone_set_yellow(bot, srv, clan_name: str):
    """Mark a zone yellow while its activation countdown is running."""
    h, p, pw = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    await _rcon_send(
        bot, h, p, pw,
        f'zones.editcustomzone "{clan_name}" color "(255,255,0)"',
    )


async def _zone_enable_red(bot, srv, clan_name: str, x: float, y: float, z: float, size: str):
    """Delete then recreate zone as red (active — full offline protection)."""
    radius = _zone_radius(size)
    h, p, pw = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    await _rcon_send(bot, h, p, pw, f'zones.deletecustomzone "{clan_name}"')
    await _rcon_send(bot, h, p, pw,
        f'zones.createcustomzone "{clan_name}" "{x:.2f},{y:.2f},{z:.2f}" 360 sphere "{radius}" "1" "1" "0" "1" "1"')
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" color "(255,0,0)"')
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" radiationdamage 999')
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" allowbuildingdamage 0')
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" allowbuilding 0')
    # PvP must remain enabled — radiation handles deterrence, not nopvp
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" nopvp false')


async def _zone_disable_green(bot, srv, clan_name: str, x: float, y: float, z: float, size: str):
    """Delete then recreate zone as green (inactive — clan is online)."""
    radius = _zone_radius(size)
    h, p, pw = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    await _rcon_send(bot, h, p, pw, f'zones.deletecustomzone "{clan_name}"')
    await _rcon_send(bot, h, p, pw,
        f'zones.createcustomzone "{clan_name}" "{x:.2f},{y:.2f},{z:.2f}" 360 sphere "{radius}" "1" "1" "0" "1" "1"')
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" color "(0,255,0)"')
    # Ensure PvP is never blocked in a green zone either
    await _rcon_send(bot, h, p, pw, f'zones.editcustomzone "{clan_name}" nopvp false')


async def _zone_delete(bot, srv, clan_name: str):
    """Remove a zone entirely."""
    h, p, pw = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    await _rcon_send(bot, h, p, pw, f'zones.deletecustomzone "{clan_name}"')


# ──────────────────────────────────── RCON ────────────────────────────────────

async def _rcon(host: str, port: int, password: str, command: str, timeout: float = 8.0) -> str:
    """
    Send one command via Rust WebSocket RCON and return the response string.

    Tries multiple URL formats to handle Nitrado and other hosts that differ
    in how the password is passed. Skips server-pushed log frames (Identifier -1).
    """
    try:
        import websockets
    except ImportError:
        return "RCON_ERROR: websockets package not installed"

    pw_esc = password.replace("/", "%2F")
    candidates = [
        f"ws://{host}:{port}/{pw_esc}",
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/?password={pw_esc}",
        f"ws://{host}:{port}/ws/{pw_esc}",
        f"ws://{host}:{port}/ws",
    ]

    last_err = "RCON_ERROR: Could not connect to server"
    for url in candidates:
        try:
            async with websockets.connect(url, open_timeout=8, close_timeout=3, ping_interval=None) as ws:
                await ws.send(json.dumps({
                    "Identifier": 1,
                    "Message":    command,
                    "Name":       "ZorpBot",
                }))
                loop     = asyncio.get_running_loop()
                deadline = loop.time() + timeout
                while loop.time() < deadline:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        break
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=min(remaining, 2.0))
                    except asyncio.TimeoutError:
                        break
                    parsed = json.loads(raw)
                    if parsed.get("Identifier") == 1:
                        return parsed.get("Message", "")
            return ""
        except Exception as exc:
            last_err = f"RCON_ERROR: {exc}"
            continue

    return last_err


def _parse_xyz(text: str) -> Optional[tuple[float, float, float]]:
    """
    Extract the first three floats from any Rust position string.

    Handles all common formats:
      • JSON dict   {"x":-876.16,"y":1.49,"z":1428.03}
      • Comma CSV   -876.16,1.49,1428.03
      • Space CSV   -876.16 1.49 1428.03
      • Parentheses (-876.16, 1.49, 1428.03)
      • Labelled    (X=-876.16, Y=1.49, Z=1428.03)
    """
    nums = re.findall(r"-?\d+\.?\d*", text)
    if len(nums) >= 3:
        try:
            return (float(nums[0]), float(nums[1]), float(nums[2]))
        except ValueError:
            pass
    return None


def _names_match(a: str, b: str) -> bool:
    """
    Flexible gamertag comparison.
    Matches if either name contains the other (handles clan tags, platform
    suffixes like ' [Xbox]', extra whitespace, etc).
    """
    a = a.strip().lower()
    b = b.strip().lower()
    # Strip anything inside square brackets (e.g. "[Xbox]", "[PS5]", "[CLAN]")
    a_clean = re.sub(r"\[.*?\]", "", a).strip()
    b_clean = re.sub(r"\[.*?\]", "", b).strip()
    return (
        a == b
        or a_clean == b_clean
        or a_clean in b_clean
        or b_clean in a_clean
    )


async def _rcon_send(bot, host: str, port: int, pwd: str, command: str, timeout: float = 8.0) -> str:
    """
    Send one RCON command. Uses bot.rcon.send_command if available (same
    persistent connection that /take uses), otherwise opens a direct WebSocket.
    Returns the response string, or "RCON_ERROR: …" on failure.
    """
    rcon = getattr(bot, "rcon", None) if bot else None
    if rcon and getattr(rcon, "is_connected", False):
        try:
            result = await rcon.send_command(command, timeout=timeout)
            return result if isinstance(result, str) else ""
        except Exception:
            pass  # fall through to direct WebSocket

    return await _rcon(host, port, pwd, command, timeout=timeout)


async def _get_player_pos(srv, display_name: str, bot=None) -> Optional[tuple[float, float, float]]:
    """
    Fetch the player's current in-game position via RCON.

    Strategy (in order):
      1. Direct name-based commands (fast path) — we already have the gamertag
         from the DB so go straight to it.  printpos is confirmed working on
         RCE/Nitrado; teleportpos on vanilla Rust.  Each gets a 5-second budget
         so a dead command doesn't stall the outer 45-second window.
      2. playerlist JSON     — standard Rust/RCE response (includes Position)
      3. global.players      — RCE semicolon-separated table
      4. users + per-player getpos — last resort

    Uses flexible name matching so clan tags and platform suffixes are ignored.
    """
    host = srv["rcon_host"]
    port = srv["rcon_port"]
    pwd  = srv["rcon_password"]

    # Shorter per-command timeout: 5 s each so slow/dead commands don't eat
    # the entire outer 45-second budget before we've tried all approaches.
    _t = 5.0

    # ── 1. Direct name-based commands (fast path) ─────────────────────────────
    # printpos is the most reliable on RCE; try it before the list commands
    # so we return immediately when the gamertag matches exactly.
    for cmd in (
        f"printpos {display_name}",
        f"teleportpos {display_name}",
        f"getpos {display_name}",
        f"o.pos {display_name}",
        f"location {display_name}",
        f"pos {display_name}",
    ):
        raw = await _rcon_send(bot, host, port, pwd, cmd, timeout=_t)
        if raw and not raw.startswith("RCON_ERROR"):
            result = _parse_xyz(raw)
            if result:
                return result

    # ── 2. playerlist JSON ────────────────────────────────────────────────────
    raw = await _rcon_send(bot, host, port, pwd, "playerlist", timeout=_t)
    if raw and not raw.startswith("RCON_ERROR"):
        try:
            players = json.loads(raw)
            for p in players:
                if _names_match(p.get("DisplayName", ""), display_name):
                    pos = p.get("Position")
                    if isinstance(pos, dict):
                        return (float(pos["x"]), float(pos["y"]), float(pos["z"]))
                    if isinstance(pos, str) and pos:
                        result = _parse_xyz(pos)
                        if result:
                            return result
        except Exception:
            pass

    # ── 3. global.players — RCE semicolon-separated table ─────────────────────
    # id ;name ;ping ;snap ;updt ;posi ;dist ;
    raw = await _rcon_send(bot, host, port, pwd, "global.players", timeout=_t)
    if raw and not raw.startswith("RCON_ERROR"):
        for line in raw.splitlines():
            parts = [p.strip() for p in line.split(";")]
            if len(parts) >= 6 and _names_match(parts[1], display_name):
                posi = parts[5]
                if posi:
                    result = _parse_xyz(posi)
                    if result:
                        return result

    # ── 4. users — slot-format list (RCE compatible) ──────────────────────────
    raw = await _rcon_send(bot, host, port, pwd, "users", timeout=_t)
    if raw and not raw.startswith("RCON_ERROR"):
        clean = raw.replace("\\n", "\n").replace('\\"', '"')
        found_online = False
        for line in clean.splitlines():
            m = re.search(r'"([^"]+)"', line)
            if m and _names_match(m.group(1), display_name):
                found_online = True
                break
        if found_online:
            for cmd in (
                f"o.pos {display_name}",
                f"getpos {display_name}",
                f"teleportpos {display_name}",
                f"pos {display_name}",
            ):
                raw2 = await _rcon_send(bot, host, port, pwd, cmd, timeout=_t)
                if raw2 and not raw2.startswith("RCON_ERROR"):
                    result = _parse_xyz(raw2)
                    if result:
                        return result

    return None


# ───────────────────────────────────── DB ─────────────────────────────────────

def _server_key(row: aiosqlite.Row) -> str:
    """Return the installed game server identifier across schema versions."""
    keys = set(row.keys())
    if "server_id" in keys:
        return str(row["server_id"])
    if "id" in keys:
        return str(row["id"])
    raise RuntimeError("game_servers row has neither an id nor server_id column")


async def _game_server_key_column() -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("PRAGMA table_info(game_servers)")
        columns = {row[1] for row in await cur.fetchall()}
    if "server_id" in columns:
        return "server_id"
    if "id" in columns:
        return "id"
    raise RuntimeError("game_servers has neither an id nor server_id column")


async def _init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS zorp_zones (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                clan_name  TEXT    NOT NULL,
                owner_id   INTEGER NOT NULL,
                x          REAL    NOT NULL DEFAULT 0,
                y          REAL    NOT NULL DEFAULT 0,
                z          REAL    NOT NULL DEFAULT 0,
                size       TEXT    NOT NULL DEFAULT 'medium',
                active     INTEGER NOT NULL DEFAULT 1,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                UNIQUE(guild_id, server_id, clan_name)
            )
        """)
        await db.commit()


async def _fone(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        return await (await db.execute(q, p)).fetchone()


async def _fall(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        return await (await db.execute(q, p)).fetchall()


async def _exec(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(q, p)
        await db.commit()


async def _get_srv(guild_id: int, name: str):
    return await _fone(
        "SELECT * FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?)",
        (guild_id, name),
    )


async def _get_channels(guild_id: int, server_id: str):
    return await _fone(
        "SELECT * FROM server_channels WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )


async def _get_user_clan(guild_id: int, server_id: str, user_id: int):
    return await _fone(
        """SELECT c.name, c.clantag, c.owner_id FROM clans c
           JOIN clan_members cm ON cm.clan_id = c.id
           WHERE c.guild_id=? AND c.server_id=? AND cm.user_id=?""",
        (guild_id, server_id, user_id),
    )


async def _get_linked_gamertag(guild_id: int, server_id: str, user_id: int) -> Optional[str]:
    """Look up the player's linked gamertag for the given server."""
    # Support the legacy player_links table, which has no server_id.  This is
    # important because older deployments can retain that table even after
    # the newer cogs have been deployed.
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("PRAGMA table_info(player_links)")
        columns = {row[1] for row in await cur.fetchall()}
    if "server_id" in columns:
        row = await _fone(
            "SELECT gamer_tag FROM player_links "
            "WHERE guild_id=? AND (server_id=? OR server_id='' OR server_id IS NULL) "
            "AND discord_id=? LIMIT 1",
            (guild_id, server_id, user_id),
        )
    else:
        row = await _fone(
            "SELECT gamer_tag FROM player_links "
            "WHERE guild_id=? AND discord_id=? LIMIT 1",
            (guild_id, user_id),
        )
    return row["gamer_tag"] if row else None


async def _get_clan_gamertags(guild_id: int, server_id: str, clan_name: str) -> list[str]:
    """Return all linked gamertags for every member of a clan on this server."""
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("PRAGMA table_info(player_links)")
        link_columns = {row[1] for row in await cur.fetchall()}
    server_join = (
        "AND (pl.server_id = c.server_id OR pl.server_id='' OR pl.server_id IS NULL)"
        if "server_id" in link_columns else ""
    )
    rows = await _fall(
        f"""SELECT pl.gamer_tag
            FROM clan_members cm
            JOIN clans c ON c.id = cm.clan_id
            JOIN player_links pl
              ON pl.guild_id = c.guild_id
             {server_join}
             AND pl.discord_id = cm.user_id
            WHERE c.guild_id=? AND c.server_id=? AND LOWER(c.name)=LOWER(?)""",
        (guild_id, server_id, clan_name),
    )
    return [r["gamer_tag"] for r in rows if r["gamer_tag"]]


async def _get_online_members(srv, gamertags: list[str], bot=None) -> list[str]:
    """
    Returns the subset of *gamertags* that are currently online on the server.
    Uses playerlist (JSON) then global.players (RCE semicolon table).
    Falls back to printpos per-tag if neither list source includes the player.
    """
    if not gamertags:
        return []

    host, port, pwd = srv["rcon_host"], srv["rcon_port"], srv["rcon_password"]
    online: list[str] = []
    found_via_list: set[str] = set()

    for cmd in ("playerlist", "global.players"):
        raw = await _rcon_send(bot, host, port, pwd, cmd)
        if not raw or raw.startswith("RCON_ERROR"):
            continue
        raw_lower = raw.lower()
        for tag in gamertags:
            # Use word-boundary matching to avoid false positives where one
            # gamertag is a substring of another (e.g. "Bob" matching "Bobby")
            if tag and tag not in online and re.search(
                r"(?<![A-Za-z0-9_])" + re.escape(tag.lower()) + r"(?![A-Za-z0-9_])",
                raw_lower,
            ):
                online.append(tag)
                found_via_list.add(tag.lower())

    # For any tag not resolved by list commands, try printpos — returns coords if online
    for tag in gamertags:
        if tag and tag.lower() not in found_via_list:
            resp = await _rcon_send(bot, host, port, pwd, f"printpos {tag}")
            if resp and not resp.startswith("RCON_ERROR") and _parse_xyz(resp):
                online.append(tag)

    return online


async def _get_zone(guild_id: int, server_id: str, clan_name: str):
    return await _fone(
        "SELECT * FROM zorp_zones WHERE guild_id=? AND server_id=? AND LOWER(clan_name)=LOWER(?)",
        (guild_id, server_id, clan_name),
    )


async def _get_srv_by_id(server_id: str):
    """Look up a game_servers row by its server_id (used in background tasks)."""
    key_column = await _game_server_key_column()
    return await _fone(
        f"SELECT * FROM game_servers WHERE {key_column}=? LIMIT 1",
        (server_id,),
    )


# ── DM helpers ─────────────────────────────────────────────────────────────────

async def _get_clan_member_ids(guild_id: int, server_id: str, clan_name: str) -> list[int]:
    """Return all Discord user IDs for every member of a clan on this server."""
    rows = await _fall(
        """SELECT cm.user_id
           FROM clan_members cm
           JOIN clans c ON c.id = cm.clan_id
           WHERE c.guild_id=? AND c.server_id=? AND LOWER(c.name)=LOWER(?)""",
        (guild_id, server_id, clan_name),
    )
    return [r["user_id"] for r in rows]


async def _dm_clan(bot, guild_id: int, server_id: str, clan_name: str, embed: discord.Embed):
    """Send a DM embed to every Discord member of the clan. Silently skips failures."""
    if not bot:
        return
    user_ids = await _get_clan_member_ids(guild_id, server_id, clan_name)
    for uid in user_ids:
        try:
            user = bot.get_user(uid) or await bot.fetch_user(uid)
            if user:
                await user.send(embed=embed)
        except Exception:
            pass


# ── Zone monitor (background task) ────────────────────────────────────────────

_zone_monitors: dict[str, asyncio.Task] = {}
_zone_pending:  dict[str, asyncio.Task] = {}   # countdown → red tasks

ACTIVATION_DELAY   = 80    # 80 seconds countdown before going red immediately
POLL_INTERVAL      = 60    # seconds between online checks after zone goes red
MAX_WAIT_AFTER     = 7200  # (kept for monitor; not used in activation path)


async def _zone_activate_after_delay(bot, guild_id: int, server_id: str, clan_name: str):
    """
    Waits ACTIVATION_DELAY seconds then turns the zone red immediately,
    regardless of whether clan members are still online.

    Behaviour:
    - Toggle ON works even while members are still online — the zone goes
      red after 80 seconds no matter what.
    - If the zone is manually disabled during the countdown, the task
      cancels itself cleanly (asyncio.CancelledError propagates from sleep).
    """
    await asyncio.sleep(ACTIVATION_DELAY)

    key = f"{guild_id}_{server_id}_{clan_name.lower()}"
    _zone_pending.pop(key, None)  # remove self from pending dict

    try:
        zone = await _get_zone(guild_id, server_id, clan_name)
        if not zone or not zone["active"]:
            return  # disabled during countdown — do nothing

        srv = await _get_srv_by_id(server_id)
        if not srv:
            return

        # ── Go red immediately regardless of who is online ────────────────
        await _zone_enable_red(bot, srv, clan_name,
                               zone["x"], zone["y"], zone["z"], zone["size"])

        # DM whole clan that protection is now live
        dm_on = discord.Embed(
            title="🔴 ZORP Protection Active",
            description=(
                f"ZORP protection for **{clan_name}** "
                f"is now **active**.\n\n"
                f"Your base is protected — building damage is **off** (no raiding). "
                f"PvP is still **on** inside the zone. Use `/zorp toggle` to disable.\n\n"
                f"**Server:** {srv['name']}\n"
                f"**Size:** {SIZE_LABELS.get(zone['size'], zone['size'])}"
            ),
            color=0xE74C3C,
        )
        dm_on.set_footer(text="ZORP — Offline Protection")
        dm_on.timestamp = discord.utils.utcnow()
        await _dm_clan(bot, guild_id, server_id, clan_name, dm_on)

    except asyncio.CancelledError:
        pass
    except Exception:
        pass


def _start_zone_pending(bot, guild_id: int, server_id: str, clan_name: str):
    """Start the 80-second countdown before activating a zone."""
    key = f"{guild_id}_{server_id}_{clan_name.lower()}"
    old = _zone_pending.get(key)
    if old and not old.done():
        old.cancel()
    task = asyncio.create_task(
        _zone_activate_after_delay(bot, guild_id, server_id, clan_name)
    )
    _zone_pending[key] = task


def _stop_zone_pending(guild_id: int, server_id: str, clan_name: str):
    """Cancel a pending countdown (e.g. user toggled back off)."""
    key = f"{guild_id}_{server_id}_{clan_name.lower()}"
    task = _zone_pending.pop(key, None)
    if task and not task.done():
        task.cancel()


async def _zone_monitor_loop(bot, guild_id: int, server_id: str, clan_name: str):
    """
    Runs while a zone is actively protected (red).
    Polls RCON every 30 s. If any clan member comes online:
      • sets the zone back to green
      • DMs the whole clan
      • logs to the zone_logs channel
    """
    while True:
        await asyncio.sleep(30)
        try:
            zone = await _get_zone(guild_id, server_id, clan_name)
            if not zone or not zone["active"]:
                break  # zone was disabled manually — stop watching

            srv = await _get_srv_by_id(server_id)
            if not srv:
                break

            gamertags = await _get_clan_gamertags(guild_id, server_id, clan_name)
            online    = await _get_online_members(srv, gamertags, bot)
            if not online:
                continue  # all still offline — keep watching

            # ── Member came online: disable protection ─────────────────────
            now = int(time.time())
            await _exec(
                "UPDATE zorp_zones SET active=0, updated_at=? WHERE id=?",
                (now, zone["id"]),
            )
            await _zone_disable_green(bot, srv, clan_name,
                                      zone["x"], zone["y"], zone["z"], zone["size"])

            names_list = ", ".join(online)

            # Log to server channel
            channels = await _get_channels(guild_id, server_id)
            guild_obj = bot.get_guild(guild_id) if bot else None
            if guild_obj:
                await _log(
                    guild_obj, channels,
                    "🟢 ZORP Auto-Disabled",
                    f"**Clan:** {clan_name}\n**Server:** {srv['name']}\n"
                    f"**Trigger:** {names_list} came online",
                    color=0x2ECC71,
                )

            # DM every clan member
            dm_embed = discord.Embed(
                title="🟢 ZORP Protection Disabled",
                description=(
                    f"**{names_list}** came online — offline protection for "
                    f"**{clan_name}** has been automatically **disabled**.\n\n"
                    f"Your base is no longer protected. Use `/zorp toggle` to "
                    f"re-enable when everyone goes offline again."
                ),
                color=0x2ECC71,
            )
            dm_embed.set_footer(text=srv["name"])
            dm_embed.timestamp = discord.utils.utcnow()
            await _dm_clan(bot, guild_id, server_id, clan_name, dm_embed)
            break  # protection is off — stop the loop

        except asyncio.CancelledError:
            break
        except Exception:
            continue  # keep running through transient RCON errors


def _start_zone_monitor(bot, guild_id: int, server_id: str, clan_name: str):
    """Start (or restart) the background online-check loop for a zone."""
    key = f"{guild_id}_{server_id}_{clan_name.lower()}"
    old = _zone_monitors.get(key)
    if old and not old.done():
        old.cancel()
    task = asyncio.create_task(_zone_monitor_loop(bot, guild_id, server_id, clan_name))
    _zone_monitors[key] = task


def _stop_zone_monitor(guild_id: int, server_id: str, clan_name: str):
    """Cancel the background loop for a zone (called on manual disable)."""
    key = f"{guild_id}_{server_id}_{clan_name.lower()}"
    task = _zone_monitors.pop(key, None)
    if task and not task.done():
        task.cancel()


# ─────────────────────────────── Embed helpers ────────────────────────────────

def _err_embed(title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc or None, color=THEME_COLOR)
    e.timestamp = discord.utils.utcnow()
    return e


def _ok_embed(title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc or None, color=0x2ECC71)
    e.timestamp = discord.utils.utcnow()
    return e


async def _log(guild: discord.Guild, channels_row, title: str, desc: str, color: int = THEME_COLOR):
    """Post a log embed to zone_logs_channel."""
    if not channels_row or not channels_row["zone_logs_channel"]:
        return
    ch = guild.get_channel(int(channels_row["zone_logs_channel"]))
    if ch is None:
        try:
            ch = await guild.fetch_channel(int(channels_row["zone_logs_channel"]))
        except Exception:
            return
    try:
        e = discord.Embed(title=title, description=desc, color=color)
        e.timestamp = discord.utils.utcnow()
        await ch.send(embed=e)
    except Exception:
        pass


# ──────────────────────────── Standalone autocomplete ─────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
                (inter.guild_id, f"%{current}%"),
            )
            rows = await cur.fetchall()
        return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]
    except Exception:
        return []


# ──────────────────────────── Accept / Deny view ──────────────────────────────

class ZorpRequestView(discord.ui.View):
    def __init__(
        self, group: "ZorpGroup", srv, channels,
        clan_name: str, size: str,
        x: float, y: float, z: float,
        requester_id: int,
    ):
        super().__init__(timeout=None)
        self.group        = group
        self.srv          = srv
        self.channels     = channels
        self.clan_name    = clan_name
        self.size         = size
        self.x            = x
        self.y            = y
        self.z            = z
        self.requester_id = requester_id

    def _is_staff(self, inter: discord.Interaction) -> bool:
        m = inter.user
        return isinstance(m, discord.Member) and (
            m.guild_permissions.administrator or m.guild_permissions.manage_guild
        )

    async def _update_embed(self, inter: discord.Interaction, accepted: bool):
        for item in self.children:
            item.disabled = True
        orig  = inter.message.embeds[0]
        color = 0x2ECC71 if accepted else 0xE74C3C
        label = (
            f"✅ Accepted by {inter.user.mention}"
            if accepted else
            f"❌ Denied by {inter.user.mention}"
        )
        e_new = discord.Embed(title=orig.title, description=orig.description, color=color)
        for f in orig.fields:
            e_new.add_field(name=f.name, value=f.value, inline=f.inline)
        e_new.add_field(name="Status", value=label, inline=False)
        if orig.footer.text:
            e_new.set_footer(text=orig.footer.text)
        e_new.timestamp = discord.utils.utcnow()
        await inter.message.edit(embed=e_new, view=self)

    @discord.ui.button(label="Accept", style=discord.ButtonStyle.success, emoji="✅")
    async def accept_btn(self, inter: discord.Interaction, button: discord.ui.Button):
        if not self._is_staff(inter):
            return await inter.response.send_message("Staff only.", ephemeral=True)

        await inter.response.defer()
        await self._update_embed(inter, accepted=True)

        guild_id  = inter.guild.id
        server_id = _server_key(self.srv)
        now       = int(time.time())

        await _exec(
            """INSERT INTO zorp_zones
               (guild_id, server_id, clan_name, owner_id, x, y, z, size, active, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,0,?,?)
               ON CONFLICT(guild_id, server_id, clan_name) DO UPDATE SET
                   x=excluded.x, y=excluded.y, z=excluded.z,
                   size=excluded.size, active=0, updated_at=excluded.updated_at""",
            (guild_id, server_id, self.clan_name, self.requester_id,
             self.x, self.y, self.z, self.size, now, now),
        )

        bot = getattr(self.group, "bot", None)
        await _zone_create_green(bot, self.srv, self.clan_name, self.x, self.y, self.z, self.size)

        await _log(
            inter.guild, self.channels,
            "✅ ZORP Zone Accepted",
            f"**Clan:** {self.clan_name}\n**Server:** {self.srv['name']}\n"
            f"**Size:** {SIZE_LABELS.get(self.size, self.size)}\n"
            f"**Coords:** X `{self.x:.2f}` | Y `{self.y:.2f}` | Z `{self.z:.2f}`\n"
            f"**Accepted by:** {inter.user.mention}",
            color=0x2ECC71,
        )

        await inter.followup.send(embed=_ok_embed(
            "✅ Zone Accepted",
            f"Offline protection for **{self.clan_name}** is now active.",
        ), ephemeral=True)
        self.stop()

    @discord.ui.button(label="Deny", style=discord.ButtonStyle.danger, emoji="❌")
    async def deny_btn(self, inter: discord.Interaction, button: discord.ui.Button):
        if not self._is_staff(inter):
            return await inter.response.send_message("Staff only.", ephemeral=True)

        await inter.response.defer()
        await self._update_embed(inter, accepted=False)

        await _log(
            inter.guild, self.channels,
            "❌ ZORP Zone Denied",
            f"**Clan:** {self.clan_name}\n**Server:** {self.srv['name']}\n"
            f"**Denied by:** {inter.user.mention}",
            color=0xE74C3C,
        )

        await inter.followup.send(embed=_err_embed(
            "❌ Zone Denied",
            f"The request for **{self.clan_name}** has been denied.",
        ), ephemeral=True)
        self.stop()


# ──────────────────────────── Fetch Coordinates view ─────────────────────────

class FetchCoordsView(discord.ui.View):
    """
    Shown publicly after /zorp get. Only the requester can click the button.
    Fetches coordinates automatically via RCON (printpos confirmed on RCE/Nitrado).
    """

    def __init__(
        self, group: "ZorpGroup", srv, channels,
        clan_name: str, size: str, gamertag: str,
        requester_id: int,
    ):
        super().__init__(timeout=300)
        self.group        = group
        self.srv          = srv
        self.channels     = channels
        self.clan_name    = clan_name
        self.size         = size
        self.gamertag     = gamertag
        self.requester_id = requester_id  # only this user can click the button

    def _base_embed(self, description: str) -> discord.Embed:
        e = discord.Embed(
            title="ZORP — Get Offline Protection",
            description=description,
            color=THEME_COLOR,
        )
        e.add_field(name="Server",    value=self.srv["name"],                                   inline=True)
        e.add_field(name="Base Size", value=SIZE_LABELS.get(self.size, self.size.capitalize()),  inline=True)
        e.add_field(name="Clan",      value=self.clan_name,                                     inline=True)
        e.timestamp = discord.utils.utcnow()
        return e

    def _set_footer(self, embed: discord.Embed, guild: discord.Guild):
        if guild and guild.icon:
            embed.set_footer(
                text=f"ZORP — Get Offline Protection — {self.srv['name']}",
                icon_url=guild.icon.url,
            )

    @discord.ui.button(label="📍 Fetch Coordinates", style=discord.ButtonStyle.primary)
    async def fetch_btn(self, inter: discord.Interaction, button: discord.ui.Button):
        # Only the person who ran /zorp get can trigger this
        if inter.user.id != self.requester_id:
            return await inter.response.send_message(
                "❌ Only the person who requested ZORP protection can click this button.",
                ephemeral=True,
            )

        button.disabled = True
        button.label    = "Detecting…"
        detecting = self._base_embed("📍 Detecting your position in-game via RCON…")
        self._set_footer(detecting, inter.guild)
        await inter.response.edit_message(embed=detecting, view=self)

        bot     = getattr(self.group, "bot", None)
        pos     = None
        err_msg = (
            "Could not auto-detect your position via RCON.\n\n"
            "Make sure you are **online and standing at your base centre**, then try again."
        )
        try:
            pos = await asyncio.wait_for(
                _get_player_pos(self.srv, self.gamertag, bot=bot),
                timeout=45.0,
            )
        except asyncio.TimeoutError:
            err_msg = (
                "Position lookup timed out.\n\n"
                "Make sure you are **online and standing at your base centre**, then try again.\n"
                "If this keeps happening, ask an admin to run `/zorp debug` to check which RCON commands your server supports."
            )
        except Exception as exc:
            err_msg = (
                f"RCON error: {exc}\n\n"
                "Make sure you are online and the server RCON is reachable, then try again."
            )

        if not pos:
            button.disabled = False
            button.label    = "📍 Fetch Coordinates"
            retry = self._base_embed(f"❌ {err_msg}")
            retry.color = THEME_COLOR
            self._set_footer(retry, inter.guild)
            await inter.edit_original_response(embed=retry, view=self)
            return

        x, y, z = pos
        for item in self.children:
            item.disabled = True
        done = self._base_embed("✅ Position detected! Submitting request…")
        done.add_field(
            name="Detected Coordinates",
            value=f"X `{x:.2f}` | Y `{y:.2f}` | Z `{z:.2f}`",
            inline=False,
        )
        done.color = 0x2ECC71
        self._set_footer(done, inter.guild)
        await inter.edit_original_response(embed=done, view=self)

        await self.group._post_orp_request(inter, self.srv, self.channels,
                                           self.clan_name, self.size, x, y, z)
        self.stop()


# ─────────────────────────────── Zorp Group ───────────────────────────────────

class ZorpGroup(app_commands.Group, name=COMMAND_NAME, description="Manage offline protection zones."):

    def __init__(self, bot=None, **kwargs):
        super().__init__(**kwargs)
        self.bot = bot  # set by ZorpCog so FetchCoordsView can use the persistent RCON connection

    # ── Internal helpers ──────────────────────────────────────────────────────

    async def _post_orp_request(
        self, inter: discord.Interaction, srv, channels,
        clan_name: str, size: str, x: float, y: float, z: float,
    ):
        """Auto-accept ZORP requests — no staff approval step required."""
        guild_id  = inter.guild.id
        server_id = _server_key(srv)
        now       = int(time.time())
        bot       = getattr(self, "bot", None)

        await _exec(
            """INSERT INTO zorp_zones
               (guild_id, server_id, clan_name, owner_id, x, y, z, size, active, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,0,?,?)
               ON CONFLICT(guild_id, server_id, clan_name) DO UPDATE SET
                   x=excluded.x, y=excluded.y, z=excluded.z,
                   size=excluded.size, active=0, updated_at=excluded.updated_at""",
            (guild_id, server_id, clan_name, inter.user.id,
             x, y, z, size, now, now),
        )

        await _zone_create_green(bot, srv, clan_name, x, y, z, size)

        # Notify every member of the clan by DM that offline protection was created.
        team_dm = discord.Embed(
            title="ZORP - Offline Protection Created",
            description=(
                f"Your offline protection request for **{clan_name}** on "
                f"**{srv['name']}** has been automatically approved!\n\n"
                "🟢 **Current State:** Green (OFF)\n"
                "Use `/zorp toggle` to turn it on when you go offline."
            ),
            color=0x2ECC71,
        )
        team_dm.set_image(
            url="https://images-ext-1.discordapp.net/external/R97xrqIxb6BnlRPtyXlMNfivcmDKi18kzWvS1JFbcts/https/i.imgur.com/Ldc7r85.png"
        )
        team_dm.set_footer(
            text=f"ZORP - Get Offline Protection - {srv['name']}"
        )
        team_dm.timestamp = discord.utils.utcnow()
        await _dm_clan(bot, guild_id, server_id, clan_name, team_dm)

        await _log(
            inter.guild, channels,
            "✅ ZORP Zone Auto-Accepted",
            f"**Clan:** {clan_name}\n**Server:** {srv['name']}\n"
            f"**Size:** {SIZE_LABELS.get(size, size)}\n"
            f"**Coords:** X `{x:.2f}` | Y `{y:.2f}` | Z `{z:.2f}`\n"
            f"**Requested by:** {inter.user.mention}",
            color=0x2ECC71,
        )

        await inter.followup.send(embed=_ok_embed(
            "✅ Zone Registered",
            f"Offline protection for **{clan_name}** has been automatically set up.\n"
            f"Use `/zorp toggle` to activate it when your team logs off.",
        ), ephemeral=True)

    # ── /zorp get ─────────────────────────────────────────────────────────────

    @app_commands.command(name="get", description="Request offline protection for your clan's base.")
    @app_commands.describe(server="The game server", size="Your base size")
    @app_commands.choices(size=[
        app_commands.Choice(name="Small",  value="small"),
        app_commands.Choice(name="Medium", value="medium"),
        app_commands.Choice(name="Large",  value="large"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    async def get_protection(self, inter: discord.Interaction, server: str, size: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed("❌ Server Not Found", f'No server named **"{server}"** found.'),
                ephemeral=True,
            )

        guild_id  = inter.guild.id
        server_id = _server_key(srv)
        channels  = await _get_channels(guild_id, server_id)

        if not channels or not channels["orp_channel"]:
            return await inter.response.send_message(
                embed=_err_embed("❌ Not Configured",
                    "ORP channel not set up. Ask an admin to run `/setupchannels`."),
                ephemeral=True,
            )

        # Must be in a clan
        clan = await _get_user_clan(guild_id, server_id, inter.user.id)
        if not clan:
            return await inter.response.send_message(
                embed=_err_embed("❌ No Clan",
                    "You must be in a clan on this server to request offline protection."),
                ephemeral=True,
            )
        clan_name = clan["name"]

        # Must be linked (gamertag is used for RCON position lookup)
        gamertag = await _get_linked_gamertag(guild_id, server_id, inter.user.id)
        if not gamertag:
            return await inter.response.send_message(
                embed=_err_embed("❌ Not Linked",
                    "You must link your in-game name with `/link` before using ZORP."),
                ephemeral=True,
            )

        size_label = SIZE_LABELS.get(size, size.capitalize())

        e = discord.Embed(
            title="ZORP — Get Offline Protection",
            description=(
                f"{inter.user.mention} is requesting offline protection for **{clan_name}**.\n\n"
                "Click the button below to detect your current in-game position via RCON.\n"
                "**Stand at your base center first!**"
            ),
            color=THEME_COLOR,
        )
        e.add_field(name="Server",    value=srv["name"], inline=True)
        e.add_field(name="Base Size", value=size_label,  inline=True)
        e.add_field(name="Clan",      value=clan_name,   inline=True)
        if inter.guild.icon:
            e.set_footer(
                text=f"ZORP — Get Offline Protection — {srv['name']}",
                icon_url=inter.guild.icon.url,
            )
        e.timestamp = discord.utils.utcnow()

        # Public response — everyone can see it; only the requester can click the button
        view = FetchCoordsView(
            self, srv, channels,
            clan_name=clan_name, size=size, gamertag=gamertag,
            requester_id=inter.user.id,
        )
        await inter.response.send_message(embed=e, view=view, ephemeral=False)

    # ── /zorp toggle ──────────────────────────────────────────────────────────

    @app_commands.command(name="toggle", description="Toggle offline protection on or off for your clan.")
    @app_commands.describe(server="The game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def toggle_protection(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=False)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found", f'No server named **"{server}"** found.'),
                ephemeral=True,
            )

        guild_id  = inter.guild.id
        server_id = _server_key(srv)
        channels  = await _get_channels(guild_id, server_id)

        clan = await _get_user_clan(guild_id, server_id, inter.user.id)
        if not clan:
            return await inter.followup.send(
                embed=_err_embed("❌ No Clan",
                    "You are not in a registered clan on this server."),
                ephemeral=True,
            )

        zone = await _get_zone(guild_id, server_id, clan["name"])
        if not zone:
            return await inter.followup.send(
                embed=_err_embed("❌ No Zone",
                    f"**{clan['name']}** has no offline protection zone. "
                    "Use `/zorp get` to request one first."),
                ephemeral=True,
            )

        new_active = 0 if zone["active"] else 1
        bot        = getattr(self, "bot", None)

        now = int(time.time())
        await _exec(
            "UPDATE zorp_zones SET active=?, updated_at=? WHERE id=?",
            (new_active, now, zone["id"]),
        )

        if new_active:
            # ── Enable path ───────────────────────────────────────────────────
            # Start the 80-second countdown. Zone goes red immediately after,
            # regardless of whether clan members are still online.
            # Yellow is the in-game visual state while the countdown is running.
            try:
                await _zone_set_yellow(bot, srv, clan["name"])
            except Exception as exc:
                # The countdown should still start if the cosmetic color update
                # fails; the activation task will recreate the zone red.
                log.warning("[zorp] Could not set countdown color for %s: %s", clan["name"], exc)

            await _log(
                inter.guild, channels,
                "⏳ ZORP Countdown Started",
                f"**Clan:** {clan['name']}\n**Server:** {srv['name']}\n"
                f"**Status:** ⏳ Activating in 80 seconds\n**By:** {inter.user.mention}",
                color=0xFFA500,
            )

            e = discord.Embed(
                title="⏳ ZORP Protection Activating",
                description=(
                    f"Offline protection for **{clan['name']}** will go **active in 80 seconds**.\n\n"
                    f"**Coords:** X `{zone['x']:.2f}` | Y `{zone['y']:.2f}` | Z `{zone['z']:.2f}`\n"
                    f"**Size:** {SIZE_LABELS.get(zone['size'], zone['size'])}\n\n"
                    f"The zone activates automatically after 80 seconds regardless of online status."
                ),
                color=0xFFA500,
            )
            e.set_footer(text=srv["name"])
            e.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=e)

            # DM whole clan about the countdown
            dm_pending = discord.Embed(
                title="⏳ ZORP Protection Activating",
                description=(
                    f"**{inter.user.display_name}** started the ZORP countdown for **{clan['name']}**.\n\n"
                    f"Protection will activate in **80 seconds** regardless of online status.\n\n"
                    f"**Server:** {srv['name']}\n"
                    f"**Size:** {SIZE_LABELS.get(zone['size'], zone['size'])}"
                ),
                color=0xFFA500,
            )
            dm_pending.set_footer(text="ZORP — Offline Protection")
            dm_pending.timestamp = discord.utils.utcnow()
            await _dm_clan(bot, guild_id, server_id, clan["name"], dm_pending)

            # Start the 80-second background countdown
            _start_zone_pending(bot, guild_id, server_id, clan["name"])

        else:
            # ── Disable path: cancel any pending countdown + go green ──────────
            _stop_zone_pending(guild_id, server_id, clan["name"])
            _stop_zone_monitor(guild_id, server_id, clan["name"])
            await _zone_disable_green(bot, srv, clan["name"], zone["x"], zone["y"], zone["z"], zone["size"])

            await _log(
                inter.guild, channels,
                "🟢 ZORP Zone Disabled",
                f"**Clan:** {clan['name']}\n**Server:** {srv['name']}\n"
                f"**Status:** 🟢 Inactive\n**By:** {inter.user.mention}",
                color=0x2ECC71,
            )

            e = discord.Embed(
                title="🟢 ZORP Protection Disabled",
                description=(
                    f"Offline protection for **{clan['name']}** is now **inactive**.\n\n"
                    f"**Coords:** X `{zone['x']:.2f}` | Y `{zone['y']:.2f}` | Z `{zone['z']:.2f}`\n"
                    f"**Size:** {SIZE_LABELS.get(zone['size'], zone['size'])}"
                ),
                color=0x2ECC71,
            )
            e.set_footer(text=srv["name"])
            e.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=e)

            # DM whole clan that protection is now off
            dm_off = discord.Embed(
                title="🟢 ZORP Protection Disabled",
                description=(
                    f"**{inter.user.display_name}** manually disabled ZORP protection for **{clan['name']}**.\n\n"
                    f"Your base is **no longer protected**. Use `/zorp toggle` to re-enable."
                ),
                color=0x2ECC71,
            )
            dm_off.set_footer(text=srv["name"])
            dm_off.timestamp = discord.utils.utcnow()
            await _dm_clan(bot, guild_id, server_id, clan["name"], dm_off)

    # ── /zorp force ───────────────────────────────────────────────────────────

    @app_commands.command(name="force", description="Force edit a clan's offline protection zone. (Admin only)")
    @app_commands.describe(
        server="The game server",
        clanname="The clan name",
        changesize="Change the zone size",
        changestatus="Enable or disable the zone",
    )
    @app_commands.choices(
        changesize=[
            app_commands.Choice(name="Small",        value="small"),
            app_commands.Choice(name="Medium",       value="medium"),
            app_commands.Choice(name="Large",        value="large"),
        ],
        changestatus=[
            app_commands.Choice(name="On (active)",   value="on"),
            app_commands.Choice(name="Off (inactive)", value="off"),
        ],
    )
    @app_commands.default_permissions(administrator=True)
    @app_commands.autocomplete(server=_server_autocomplete)
    async def force_edit(
        self, inter: discord.Interaction, server: str, clanname: str,
        changesize: Optional[str] = None, changestatus: Optional[str] = None,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found"), ephemeral=True,
            )

        guild_id  = inter.guild.id
        server_id = _server_key(srv)
        channels  = await _get_channels(guild_id, server_id)

        zone = await _get_zone(guild_id, server_id, clanname)
        if not zone:
            return await inter.followup.send(
                embed=_err_embed("❌ Zone Not Found", f'No zone found for **"{clanname}"**.'),
                ephemeral=True,
            )

        if not changesize and not changestatus:
            return await inter.followup.send(
                embed=_err_embed("❌ Nothing to Change",
                    "Provide changesize and/or changestatus."),
                ephemeral=True,
            )

        now     = int(time.time())
        sets    = ["updated_at=?"]
        params  = [now]
        if changesize:
            sets.append("size=?");      params.append(changesize)
        if changestatus:
            new_active = 1 if changestatus == "on" else 0
            sets.append("active=?");    params.append(new_active)
        params.append(zone["id"])
        await _exec(f"UPDATE zorp_zones SET {', '.join(sets)} WHERE id=?", tuple(params))

        bot = getattr(self, "bot", None)
        # Re-fetch zone to get latest coords/size after the DB update
        updated_zone = await _get_zone(guild_id, server_id, clanname)
        if updated_zone:
            final_active = updated_zone["active"]
            if final_active:
                await _zone_enable_red(bot, srv, clanname,
                    updated_zone["x"], updated_zone["y"], updated_zone["z"], updated_zone["size"])
            else:
                await _zone_disable_green(bot, srv, clanname,
                    updated_zone["x"], updated_zone["y"], updated_zone["z"], updated_zone["size"])

        log_lines = [f"**Clan:** {clanname}", f"**Server:** {srv['name']}"]
        if changesize:
            log_lines.append(f"**New Size:** {SIZE_LABELS.get(changesize, changesize)}")
        if changestatus:
            log_lines.append(f"**New Status:** {'🟢 Active' if changestatus == 'on' else '🔴 Inactive'}")
        log_lines.append(f"**By:** {inter.user.mention}")

        await _log(inter.guild, channels, "🔧 ZORP Force Edit", "\n".join(log_lines))
        await inter.followup.send(
            embed=_ok_embed("✅ Zone Updated", f"Zone for **{clanname}** has been updated."),
            ephemeral=True,
        )

    # ── /zorp remove ──────────────────────────────────────────────────────────

    @app_commands.command(name="remove", description="Remove offline protection zones. (Admin only)")
    @app_commands.describe(
        server="The game server",
        clanname="Clan whose zone to remove",
        allzones="Remove ALL zones on this server",
    )
    @app_commands.default_permissions(administrator=True)
    @app_commands.autocomplete(server=_server_autocomplete)
    async def remove_zones(
        self, inter: discord.Interaction, server: str,
        clanname: Optional[str] = None, allzones: bool = False,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found"), ephemeral=True,
            )

        guild_id  = inter.guild.id
        server_id = _server_key(srv)
        channels  = await _get_channels(guild_id, server_id)

        bot = getattr(self, "bot", None)

        if allzones:
            zones = await _fall(
                "SELECT * FROM zorp_zones WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            for z in zones:
                await _zone_delete(bot, srv, z["clan_name"])
            await _exec(
                "DELETE FROM zorp_zones WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            await _log(inter.guild, channels,
                "🗑️ All Zones Removed",
                f"All zones removed from **{srv['name']}** by {inter.user.mention}.",
                color=0xE74C3C,
            )
            return await inter.followup.send(
                embed=_ok_embed("✅ All Zones Removed",
                    f"Removed **{len(zones)}** zone(s) from **{server}**."),
                ephemeral=True,
            )

        if not clanname:
            return await inter.followup.send(
                embed=_err_embed("❌ No Clan Provided",
                    "Provide a clan name or set `allzones=True`."),
                ephemeral=True,
            )

        zone = await _get_zone(guild_id, server_id, clanname)
        if not zone:
            return await inter.followup.send(
                embed=_err_embed("❌ Zone Not Found", f'No zone for **"{clanname}"**.'),
                ephemeral=True,
            )

        await _zone_delete(bot, srv, clanname)
        await _exec("DELETE FROM zorp_zones WHERE id=?", (zone["id"],))

        await _log(inter.guild, channels,
            "🗑️ Zone Removed",
            f"**Clan:** {clanname}\n**Server:** {srv['name']}\n**By:** {inter.user.mention}",
            color=0xE74C3C,
        )
        await inter.followup.send(
            embed=_ok_embed("✅ Zone Removed",
                f"Offline protection for **{clanname}** has been removed."),
            ephemeral=True,
        )

    # ── /zorp debug ───────────────────────────────────────────────────────────

    @app_commands.command(name="debug", description="Dump raw RCON responses to diagnose position detection. (Admin only)")
    @app_commands.describe(server="The game server")
    @app_commands.default_permissions(administrator=True)
    @app_commands.autocomplete(server=_server_autocomplete)
    async def debug_rcon(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found", f'No server named **"{server}"** found.'),
                ephemeral=True,
            )

        bot  = getattr(self, "bot", None)
        host = srv["rcon_host"]
        port = srv["rcon_port"]
        pwd  = srv["rcon_password"]

        # Find the calling user's linked gamertag
        gamertag = await _get_linked_gamertag(inter.guild.id, _server_key(srv), inter.user.id)

        # Generic commands first
        generic_cmds = ["playerlist", "global.players", "users", "players", "status"]
        # Position commands that use the player's gamertag
        pos_cmds = []
        if gamertag:
            pos_cmds = [
                f"teleportpos {gamertag}",
                f"playerinfo {gamertag}",
                f"getpos {gamertag}",
                f"printpos {gamertag}",
                f"o.pos {gamertag}",
                f"spectate {gamertag}",
                f"location {gamertag}",
                f"pos {gamertag}",
            ]

        results = []
        for cmd in generic_cmds + pos_cmds:
            try:
                raw = await asyncio.wait_for(
                    _rcon_send(bot, host, port, pwd, cmd),
                    timeout=8.0,
                )
            except asyncio.TimeoutError:
                raw = "TIMEOUT"
            except Exception as exc:
                raw = f"ERROR: {exc}"

            preview = (raw or "(empty response)")[:400]
            results.append(f"**`{cmd}`**\n```\n{preview}\n```")

        results.insert(0,
            f"**Linked gamertag for you:** `{gamertag or 'NOT LINKED — run /link first'}`\n"
            f"**Server:** `{host}:{port}`\n\n"
        )

        output = "\n".join(results)
        # Split into chunks if needed (Discord 2000 char limit)
        chunks = [output[i:i+1900] for i in range(0, len(output), 1900)]
        for i, chunk in enumerate(chunks):
            embed = discord.Embed(
                title=f"🔧 ZORP RCON Debug — {server} ({i+1}/{len(chunks)})",
                description=chunk,
                color=0xFFA500,
            )
            embed.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=embed, ephemeral=True)

    # ── /zorp view ────────────────────────────────────────────────────────────

    @app_commands.command(name="view", description="View all offline protection zones for a server.")
    @app_commands.describe(server="The game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def view_zones(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=False)

        srv = await _get_srv(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found", f'No server named **"{server}"** found.'),
                ephemeral=True,
            )

        zones = await _fall(
            "SELECT * FROM zorp_zones WHERE guild_id=? AND server_id=? ORDER BY clan_name",
            (inter.guild.id, _server_key(srv)),
        )

        if not zones:
            return await inter.followup.send(
                embed=_err_embed("📋 No Zones", f"No protection zones exist on **{server}**."),
            )

        e = discord.Embed(title=f"🛡️ Offline Protection Zones — {server}", color=THEME_COLOR)
        lines = []
        for z in zones:
            status = "🟢" if z["active"] else "🔴"
            lines.append(
                f"{status} **{z['clan_name']}** — {SIZE_LABELS.get(z['size'], z['size'])} "
                f"| X `{z['x']:.1f}` Y `{z['y']:.1f}` Z `{z['z']:.1f}`"
            )
        e.description = "\n".join(lines[:25])
        e.set_footer(text=f"{len(zones)} zone(s) total")
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)


# ──────────────────────────────────── Cog ─────────────────────────────────────

class ZorpCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        # Pass bot to ZorpGroup so all commands and views can use the
        # persistent RCON connection (bot.rcon) for position lookups.
        group = ZorpGroup(bot=bot)
        bot.tree.add_command(group)

    async def cog_load(self):
        await _init_db()

    async def cog_unload(self):
        self.bot.tree.remove_command(COMMAND_NAME)


async def setup(bot: commands.Bot):
    await bot.add_cog(ZorpCog(bot))
