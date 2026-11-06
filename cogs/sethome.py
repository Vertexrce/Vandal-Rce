# cogs/sethome.py  — SELF-CONTAINED (no external cog imports required)
#
# Slash commands provided:
#   /sethome          — player sets their clan's post-victory teleport home
#                       (button label changes to "Change Home" if a home already exists)
#   /wipehome         — staff wipes a clan's home (or own clan leader wipes own home)
#   /tphome           — player teleports themselves to their clan's home (no event needed)
#   /setdefaultserver — admin sets the guild's default server for autocomplete
#
# Command groups:
#   /home config      — staff: configure enabled, cooldown, standstill, logchannel per server
#   /home view        — view all clan homes on a server, or a specific clan's home
#
# DB tables managed here:
#   koth_clan_homes    — clan home coordinates
#   guild_settings     — default server preference
#   home_config        — per-server home-tp settings (enabled, cooldown, standstill, log_channel_id)
#   home_tp_cooldowns  — per-user cooldown tracking
#
# KEY FIX: send_rcon_command timeout passed as KEYWORD arg (timeout=X),
# per-command timeout 5 s (fast-fail), outer timeout 60 s.
# All /sethome and /tphome responses are ephemeral so only the user sees them.

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from typing import Dict, List, Optional, Tuple

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from cogs.game_servers import send_rcon_command


log = logging.getLogger("sethome")

RAZE_COLOR      = 0x9932cc
LOG_COLOR       = 0x9932cc   # blurple for log embeds
_PER_CMD_TIMEOUT = 5.0       # fast-fail per RCON call
_OUTER_TIMEOUT   = 60.0      # generous outer budget for position-fetch
_TP_CMD_TIMEOUT  = 8.0       # slightly longer for teleport commands

# Home-config defaults
_DEFAULT_ENABLED   = True
_DEFAULT_COOLDOWN  = 300     # 5 minutes
_DEFAULT_STANDSTILL = 0      # disabled (0 = no standstill check)
_DEFAULT_LOGCHAN   = ""

# Standstill movement tolerance (blocks)
_STANDSTILL_MAX_DRIFT = 5.0


# ─── Embed helpers ─────────────────────────────────────────────────────────────

def error_embed(title: str, description: str = "") -> discord.Embed:
    return discord.Embed(title=f"❌  {title}", description=description or None, color=0xFF4444)


def success_embed(title: str, description: str = "") -> discord.Embed:
    return discord.Embed(title=f"✅  {title}", description=description or None, color=0x00FF7F)


def raze_embed(title: str, description: str = "") -> discord.Embed:
    return discord.Embed(title=title, description=description or None, color=RAZE_COLOR)


# ─── State manager (coord requests) ────────────────────────────────────────────

class _StateManager:
    def __init__(self) -> None:
        self._coord_requests: Dict[str, Dict[str, "asyncio.Future[Dict[str, float]]"]] = {}

    def register_coord_request(
        self, server_id: str, gamertag: str, fut: "asyncio.Future[Dict[str, float]]"
    ) -> None:
        self._coord_requests.setdefault(server_id, {})[gamertag.lower()] = fut

    def resolve_coordinate_request(
        self, server_id: str, gamertag: str, coords: Dict[str, float]
    ) -> bool:
        reqs = self._coord_requests.get(server_id, {})
        fut = reqs.pop(gamertag.lower(), None)
        if fut and not fut.done():
            fut.set_result(coords)
            return True
        return False

    def clear_coord_request(self, server_id: str, gamertag: str) -> None:
        reqs = self._coord_requests.get(server_id, {})
        fut = reqs.pop(gamertag.lower(), None)
        if fut and not fut.done():
            fut.cancel()


sh_state = _StateManager()


# ─── DB helpers ────────────────────────────────────────────────────────────────

async def ensure_sethome_tables(db_path: str) -> None:
    async with aiosqlite.connect(db_path) as db:
        # Existing tables
        await db.execute("""
            CREATE TABLE IF NOT EXISTS koth_clan_homes (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                clan_name  TEXT    NOT NULL,
                x          REAL,
                y          REAL,
                z          REAL,
                set_by     TEXT,
                set_at     INTEGER,
                PRIMARY KEY (guild_id, server_id, clan_name)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS guild_settings (
                guild_id  INTEGER NOT NULL,
                key       TEXT    NOT NULL,
                value     TEXT    NOT NULL DEFAULT '',
                PRIMARY KEY (guild_id, key)
            )
        """)

        # Home teleport config (per server)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS home_config (
                guild_id       INTEGER NOT NULL,
                server_id      TEXT    NOT NULL,
                enabled        INTEGER NOT NULL DEFAULT 1,
                cooldown       INTEGER NOT NULL DEFAULT 300,
                standstill     INTEGER NOT NULL DEFAULT 0,
                log_channel_id TEXT    NOT NULL DEFAULT '',
                PRIMARY KEY (guild_id, server_id)
            )
        """)

        # Per-user cooldown tracking
        await db.execute("""
            CREATE TABLE IF NOT EXISTS home_tp_cooldowns (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                user_id    INTEGER NOT NULL,
                last_tp_at INTEGER NOT NULL,
                PRIMARY KEY (guild_id, server_id, user_id)
            )
        """)

        await db.commit()

        # Migrate: add co_leaders column to clans if absent
        try:
            await db.execute("ALTER TABLE clans ADD COLUMN co_leaders TEXT NOT NULL DEFAULT ''")
            await db.commit()
        except Exception:
            pass


# ── clan homes ─────────────────────────────────────────────────────────────────

async def get_server_row(db_path: str, guild_id: int, server_name: str):
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
            (guild_id, server_name),
        )
        return await cur.fetchone()


async def get_clan_home(
    db_path: str, guild_id: int, server_id: str, clan_name: str
) -> Optional[Dict]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT x, y, z, set_by, set_at FROM koth_clan_homes"
            " WHERE guild_id=? AND server_id=? AND clan_name=? LIMIT 1",
            (guild_id, server_id, clan_name),
        )
        row = await cur.fetchone()
    return dict(row) if row else None


async def get_all_clan_homes(
    db_path: str, guild_id: int, server_id: str
) -> List[Dict]:
    """Return all clan homes for a server, ordered by clan name."""
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT clan_name, x, y, z, set_by, set_at FROM koth_clan_homes"
            " WHERE guild_id=? AND server_id=? ORDER BY clan_name ASC",
            (guild_id, server_id),
        )
        rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def set_clan_home(
    db_path: str, guild_id: int, server_id: str,
    clan_name: str, x: float, y: float, z: float, set_by: str
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO koth_clan_homes
                   (guild_id, server_id, clan_name, x, y, z, set_by, set_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(guild_id, server_id, clan_name) DO UPDATE SET
                   x=excluded.x, y=excluded.y, z=excluded.z,
                   set_by=excluded.set_by, set_at=excluded.set_at""",
            (guild_id, server_id, clan_name, x, y, z, set_by, int(time.time())),
        )
        await db.commit()


async def delete_clan_home(db_path: str, guild_id: int, server_id: str, clan_name: str) -> bool:
    async with aiosqlite.connect(db_path) as db:
        cur = await db.execute(
            "DELETE FROM koth_clan_homes WHERE guild_id=? AND server_id=? AND clan_name=?",
            (guild_id, server_id, clan_name),
        )
        await db.commit()
        return cur.rowcount > 0


async def delete_all_clan_homes(db_path: str, guild_id: int, server_id: str) -> int:
    """Delete every clan home on a server. Returns the number of rows deleted."""
    async with aiosqlite.connect(db_path) as db:
        cur = await db.execute(
            "DELETE FROM koth_clan_homes WHERE guild_id=? AND server_id=?",
            (guild_id, server_id),
        )
        await db.commit()
        return cur.rowcount


# ── guild settings ──────────────────────────────────────────────────────────────

async def get_guild_setting(db_path: str, guild_id: int, key: str) -> Optional[str]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT value FROM guild_settings WHERE guild_id=? AND key=? LIMIT 1",
            (guild_id, key),
        )
        row = await cur.fetchone()
    return row["value"] if row else None


async def set_guild_setting(db_path: str, guild_id: int, key: str, value: str) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO guild_settings (guild_id, key, value) VALUES (?, ?, ?)
               ON CONFLICT(guild_id, key) DO UPDATE SET value=excluded.value""",
            (guild_id, key, value),
        )
        await db.commit()


# ── home config ─────────────────────────────────────────────────────────────────

async def get_home_config(db_path: str, guild_id: int, server_id: str) -> Dict:
    """Return the home config dict for a server, with defaults filled in."""
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT enabled, cooldown, standstill, log_channel_id FROM home_config"
            " WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, server_id),
        )
        row = await cur.fetchone()
    if row:
        return {
            "enabled":        bool(row["enabled"]),
            "cooldown":       int(row["cooldown"]),
            "standstill":     int(row["standstill"]),
            "log_channel_id": row["log_channel_id"] or "",
        }
    return {
        "enabled":        _DEFAULT_ENABLED,
        "cooldown":       _DEFAULT_COOLDOWN,
        "standstill":     _DEFAULT_STANDSTILL,
        "log_channel_id": _DEFAULT_LOGCHAN,
    }


async def save_home_config(
    db_path: str, guild_id: int, server_id: str,
    enabled: bool, cooldown: int, standstill: int, log_channel_id: str
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO home_config (guild_id, server_id, enabled, cooldown, standstill, log_channel_id)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(guild_id, server_id) DO UPDATE SET
                   enabled=excluded.enabled, cooldown=excluded.cooldown,
                   standstill=excluded.standstill, log_channel_id=excluded.log_channel_id""",
            (guild_id, server_id, int(enabled), cooldown, standstill, log_channel_id),
        )
        await db.commit()


# ── cooldown tracking ───────────────────────────────────────────────────────────

async def get_last_tp_time(db_path: str, guild_id: int, server_id: str, user_id: int) -> Optional[int]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT last_tp_at FROM home_tp_cooldowns WHERE guild_id=? AND server_id=? AND user_id=? LIMIT 1",
            (guild_id, server_id, user_id),
        )
        row = await cur.fetchone()
    return int(row["last_tp_at"]) if row else None


async def record_tp_time(db_path: str, guild_id: int, server_id: str, user_id: int) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO home_tp_cooldowns (guild_id, server_id, user_id, last_tp_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(guild_id, server_id, user_id) DO UPDATE SET last_tp_at=excluded.last_tp_at""",
            (guild_id, server_id, user_id, int(time.time())),
        )
        await db.commit()


# ─── Permission helpers ─────────────────────────────────────────────────────────

async def _is_staff(db_path: str, inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT value FROM settings WHERE guild_id=? AND key='staff_role_id' LIMIT 1",
            (inter.guild.id,),
        )
        row = await cur.fetchone()
    if not row:
        return False
    try:
        rid = int(row["value"])
    except Exception:
        return False
    return any(r.id == rid for r in inter.user.roles)


# ─── Coordinate helpers ─────────────────────────────────────────────────────────

def _parse_xyz(text: str) -> "Optional[Tuple[float, float, float]]":
    if not text:
        return None
    nums = re.findall(r"-?\d+\.?\d*", text)
    if len(nums) >= 3:
        try:
            return (float(nums[0]), float(nums[1]), float(nums[2]))
        except ValueError:
            pass
    return None


def _names_match(a: str, b: str) -> bool:
    a = a.strip().lower()
    b = b.strip().lower()
    a_clean = re.sub(r"\[.*?\]", "", a).strip()
    b_clean = re.sub(r"\[.*?\]", "", b).strip()
    return (
        a == b
        or a_clean == b_clean
        or a_clean in b_clean
        or b_clean in a_clean
    )


def _distance(a: Dict[str, float], b: Dict[str, float]) -> float:
    return math.sqrt(
        (a["x"] - b["x"]) ** 2 +
        (a["y"] - b["y"]) ** 2 +
        (a["z"] - b["z"]) ** 2
    )


async def _rcon_raw(row, cmd: str) -> Optional[str]:
    try:
        resp = await asyncio.wait_for(
            send_rcon_command(
                str(row["rcon_host"]),
                int(row["rcon_port"]),
                str(row["rcon_password"]),
                cmd,
                timeout=_PER_CMD_TIMEOUT,
            ),
            timeout=_PER_CMD_TIMEOUT,
        )
        return str(resp) if resp else None
    except Exception as exc:
        log.debug("[sethome] rcon %r error: %s", cmd, exc)
        return None


async def get_player_position(
    guild_id: int, server_name: str, gamertag: str
) -> Dict[str, float]:
    """
    Fetch player position. Strategy order mirrors koth.py get_position_direct.
    Raises RuntimeError with user-friendly message if all strategies fail.
    """
    row = await get_server_row(DB_PATH, guild_id, server_name)
    if not row:
        raise RuntimeError(f"Server **{server_name}** not found in database.")

    name = gamertag.replace('"', "").strip()

    async def _rcon(cmd: str) -> Optional[str]:
        return await _rcon_raw(row, cmd)

    # 1. global.printpos — retried 6x
    for _ in range(6):
        raw = await _rcon(f'global.printpos "{name}"')
        if raw:
            if "stand" in raw.lower() and "still" in raw.lower():
                await asyncio.sleep(1.0)
                continue
            vec = _parse_xyz(raw)
            if vec:
                log.debug("[sethome] global.printpos hit for %s: %s", name, vec)
                return {"x": vec[0], "y": vec[1], "z": vec[2]}
        await asyncio.sleep(0.5)

    # 2. playerlist JSON
    raw = await _rcon("playerlist")
    if raw:
        try:
            players = json.loads(raw)
            for p in players:
                if _names_match(p.get("DisplayName", ""), name):
                    pos = p.get("Position")
                    if isinstance(pos, dict):
                        return {"x": float(pos["x"]), "y": float(pos["y"]), "z": float(pos["z"])}
                    if isinstance(pos, str) and pos:
                        vec = _parse_xyz(pos)
                        if vec:
                            return {"x": vec[0], "y": vec[1], "z": vec[2]}
        except Exception:
            pass

    # 3. global.players — semicolon table
    raw = await _rcon("global.players")
    if raw:
        for line in raw.splitlines():
            parts = [p.strip() for p in line.split(";")]
            if len(parts) >= 6 and _names_match(parts[1], name):
                vec = _parse_xyz(parts[5])
                if vec:
                    return {"x": vec[0], "y": vec[1], "z": vec[2]}

    # 4. users + plugin position commands
    raw = await _rcon("users")
    if raw:
        clean = raw.replace("\\n", "\n").replace('\\"', '"')
        found_online = any(
            _names_match(m.group(1), name)
            for line in clean.splitlines()
            for m in [re.search(r'"([^"]+)"', line)]
            if m
        )
        if found_online:
            for cmd in (f"o.pos {name}", f"getpos {name}", f"teleportpos {name}", f"pos {name}"):
                raw2 = await _rcon(cmd)
                if raw2:
                    vec = _parse_xyz(raw2)
                    if vec:
                        return {"x": vec[0], "y": vec[1], "z": vec[2]}

    # 5. Additional plugin fallbacks
    for cmd in (
        f"printpos {name}", f"getpos {name}", f"o.pos {name}",
        f"teleportpos {name}", f"location {name}", f"pos {name}",
    ):
        raw = await _rcon(cmd)
        if raw:
            vec = _parse_xyz(raw)
            if vec:
                return {"x": vec[0], "y": vec[1], "z": vec[2]}

    raise RuntimeError(
        f"Could not get position for **{gamertag}**.\n"
        "Make sure you are **online in-game** and **standing still**, then try again."
    )


async def _teleport_player(row, gamertag: str, x: float, y: float, z: float) -> bool:
    """Teleport a player to coordinates via RCON. Returns True if any command succeeded.
    Command format mirrors MazeRconHelper: teleportpos x,y,z "name"
    """
    name = gamertag.replace('"', "").strip()
    for cmd in (
        f'teleportpos {x},{y},{z} "{name}"',
        f'teleport {x},{y},{z} "{name}"',
        f'tp {x},{y},{z} "{name}"',
    ):
        try:
            resp = await asyncio.wait_for(
                send_rcon_command(
                    str(row["rcon_host"]),
                    int(row["rcon_port"]),
                    str(row["rcon_password"]),
                    cmd,
                    timeout=_TP_CMD_TIMEOUT,
                ),
                timeout=_TP_CMD_TIMEOUT,
            )
            if resp is not None:
                log.debug("[sethome] teleport %r succeeded for %s", cmd, name)
                return True
        except Exception as exc:
            log.debug("[sethome] teleport %r error for %s: %s", cmd, name, exc)
    return False


# ─── Gamertag / clan helpers ────────────────────────────────────────────────────

async def _get_gamertag(guild_id: int, user_id: int) -> Optional[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT gamer_tag FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
            (guild_id, user_id),
        )
        row = await cur.fetchone()
    if row:
        return row["gamer_tag"]
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT account_name FROM linked_accounts WHERE discord_user_id=? LIMIT 1",
                (user_id,),
            )
            row = await cur.fetchone()
        if row:
            return row["account_name"]
    except Exception:
        pass
    return None


async def _get_clan(guild_id: int, user_id: int) -> Optional[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            """
            SELECT c.name FROM clans c
            JOIN clan_members cm ON cm.clan_id = c.id
            WHERE c.guild_id = ? AND cm.user_id = ?
            LIMIT 1
            """,
            (guild_id, user_id),
        )
        row = await cur.fetchone()
    return row["name"] if row else None


async def _get_clan_leader_id(guild_id: int, clan_name: str) -> Optional[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT owner_id FROM clans WHERE guild_id=? AND name=? LIMIT 1",
            (guild_id, clan_name),
        )
        row = await cur.fetchone()
    if not row:
        return None
    try:
        return int(row["owner_id"])
    except Exception:
        return None


# ─── Autocompletes ──────────────────────────────────────────────────────────────

async def _ac_server(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    if not inter.guild:
        return []
    try:
        default = (
            await get_guild_setting(DB_PATH, inter.guild.id, "default_server")
            if not current
            else None
        )
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ?"
                " ORDER BY name LIMIT 25",
                (inter.guild.id, f"%{current}%"),
            )
            rows = await cur.fetchall()
        choices = [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]
        if default and not current:
            choices.sort(key=lambda c: (0 if c.value == default else 1, c.name))
        return choices
    except Exception:
        return []


async def _ac_clan_name(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    if not inter.guild:
        return []
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT name FROM clans WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
                (inter.guild.id, f"%{current}%"),
            )
            rows = await cur.fetchall()
        return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]
    except Exception:
        return []


async def _ac_clan_with_home(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    """Autocomplete for clans that actually have a home set (for /home view clan picker)."""
    if not inter.guild:
        return []
    try:
        # Get server from the already-filled server option if possible
        server_val = None
        if inter.namespace:
            server_val = getattr(inter.namespace, "server", None)

        if server_val:
            server_row = await get_server_row(DB_PATH, inter.guild.id, server_val)
            if server_row:
                server_id = str(server_row["server_id"])
                async with aiosqlite.connect(DB_PATH) as db:
                    db.row_factory = aiosqlite.Row
                    cur = await db.execute(
                        "SELECT clan_name FROM koth_clan_homes"
                        " WHERE guild_id=? AND server_id=? AND clan_name LIKE ?"
                        " ORDER BY clan_name LIMIT 25",
                        (inter.guild.id, server_id, f"%{current}%"),
                    )
                    rows = await cur.fetchall()
                return [app_commands.Choice(name=r["clan_name"], value=r["clan_name"]) for r in rows]

        # Fallback: all clans
        return await _ac_clan_name(inter, current)
    except Exception:
        return []


# ─── Log helper ─────────────────────────────────────────────────────────────────

async def _post_tp_log(
    guild: discord.Guild,
    log_channel_id: str,
    user: discord.Member,
    gamertag: str,
    clan: str,
    server_name: str,
    coords: Dict[str, float],
    action: str = "Teleported Home",
) -> None:
    """Post a log embed to the configured log channel."""
    if not log_channel_id:
        return
    try:
        channel = guild.get_channel(int(log_channel_id))
        if not channel or not isinstance(channel, discord.TextChannel):
            return
        e = discord.Embed(
            title=f"🏠 {action}",
            color=LOG_COLOR,
            timestamp=discord.utils.utcnow(),
        )
        e.add_field(name="Player",      value=f"{user.mention} (`{user}`)", inline=True)
        e.add_field(name="Gamertag",    value=gamertag,                     inline=True)
        e.add_field(name="Clan",        value=clan,                         inline=True)
        e.add_field(name="Server",      value=server_name,                  inline=True)
        e.add_field(
            name="Destination",
            value=f"X: `{coords['x']:.2f}`  Y: `{coords['y']:.2f}`  Z: `{coords['z']:.2f}`",
            inline=False,
        )
        e.set_footer(text=f"User ID: {user.id}")
        await channel.send(embed=e)
    except Exception as exc:
        log.warning("[sethome] Failed to post tp log: %s", exc)


# ─── UI Views ───────────────────────────────────────────────────────────────────

class SetHomeConfirmView(discord.ui.View):
    """Confirm view for /sethome. Button label changes to 'Change Home' when a home already exists."""

    def __init__(self, has_existing: bool = False) -> None:
        super().__init__(timeout=120)
        self.confirmed = False
        label = "Change Home" if has_existing else "Set Home"
        style = discord.ButtonStyle.danger if has_existing else discord.ButtonStyle.primary
        # Dynamically set button label
        self._confirm_button = discord.ui.Button(label=label, style=style, custom_id="confirm_sethome")
        self._cancel_button  = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary, custom_id="cancel_sethome")
        self._confirm_button.callback = self._confirm_cb
        self._cancel_button.callback  = self._cancel_cb
        self.add_item(self._confirm_button)
        self.add_item(self._cancel_button)

    async def _confirm_cb(self, interaction: discord.Interaction) -> None:
        self.confirmed = True
        self.stop()
        await interaction.response.defer()

    async def _cancel_cb(self, interaction: discord.Interaction) -> None:
        self.stop()
        await interaction.response.defer()


class WipeHomeConfirmView(discord.ui.View):
    def __init__(self) -> None:
        super().__init__(timeout=60)
        self.confirmed = False

    @discord.ui.button(label="Wipe Home", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.confirmed = True
        self.stop()
        await interaction.response.defer()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.stop()
        await interaction.response.defer()


class TpHomeConfirmView(discord.ui.View):
    """Shown by /tphome — user must press 'Teleport Home' to initiate the countdown."""

    def __init__(self) -> None:
        super().__init__(timeout=120)
        self.confirmed = False

    @discord.ui.button(label="🏠 Teleport Home", style=discord.ButtonStyle.primary)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.confirmed = True
        self.stop()
        await interaction.response.defer()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.stop()
        await interaction.response.defer()


class HomeViewPaginator(discord.ui.View):
    """Paginated embed showing all clan homes on a server (10 per page)."""

    _PAGE_SIZE = 10

    def __init__(self, homes: List[Dict], server_name: str, guild: discord.Guild) -> None:
        super().__init__(timeout=120)
        self.homes       = homes
        self.server_name = server_name
        self.guild       = guild
        self.page        = 0
        self.total_pages = max(1, math.ceil(len(homes) / self._PAGE_SIZE))
        self._update_buttons()

    def _update_buttons(self) -> None:
        self.prev_btn.disabled = self.page == 0
        self.next_btn.disabled = self.page >= self.total_pages - 1

    def build_embed(self) -> discord.Embed:
        start = self.page * self._PAGE_SIZE
        chunk = self.homes[start: start + self._PAGE_SIZE]
        e = discord.Embed(
            title=f"🏠 Clan Homes — {self.server_name}",
            color=RAZE_COLOR,
        )
        if not self.homes:
            e.description = "No clan homes have been set on this server yet."
            return e

        lines = []
        for h in chunk:
            set_ts = f" • <t:{h['set_at']}:R>" if h.get("set_at") else ""
            lines.append(
                f"**{h['clan_name']}** — "
                f"`{h['x']:.1f}, {h['y']:.1f}, {h['z']:.1f}`"
                f"{set_ts}"
            )
        e.description = "\n".join(lines)
        e.set_footer(text=f"Page {self.page + 1}/{self.total_pages} • {len(self.homes)} clan(s)")
        return e

    @discord.ui.button(label="◀ Prev", style=discord.ButtonStyle.secondary)
    async def prev_btn(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.page = max(0, self.page - 1)
        self._update_buttons()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    @discord.ui.button(label="Next ▶", style=discord.ButtonStyle.secondary)
    async def next_btn(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        self.page = min(self.total_pages - 1, self.page + 1)
        self._update_buttons()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)


# ─── Cog ───────────────────────────────────────────────────────────────────────

class SetHomeCog(commands.Cog):
    """
    /sethome          — set your clan's post-victory (and manual) teleport home
    /tphome           — teleport to your clan's home
    /wipehome         — staff/leader: wipe a clan's home entry
    /setdefaultserver — admin: set the default server
    /home config      — staff: configure home-tp per server
    /home view        — view clan homes on a server
    """

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    # ── /home group ────────────────────────────────────────────────────────────

    home_group = app_commands.Group(name="home", description="Home teleport management")

    # ── /home config ──────────────────────────────────────────────────────────

    @home_group.command(name="config", description="Configure the home teleport system for a server")
    @app_commands.describe(
        server    = "Server to configure",
        enabled   = "Enable or disable the home teleport system",
        cooldown  = "Cooldown in seconds between teleports (60-3600)",
        standstill= "Seconds player must stand still before teleporting (10-60)",
        logchannel= "Channel to log home teleport activities",
    )
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_home_config(
        self,
        inter: discord.Interaction,
        server:     str,
        enabled:    Optional[bool]                               = None,
        cooldown:   Optional[app_commands.Range[int, 60, 3600]]  = None,
        standstill: Optional[app_commands.Range[int, 10, 60]]    = None,
        logchannel: Optional[discord.TextChannel]                = None,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                embed=error_embed("Guild Only", "Use this command inside a server."), ephemeral=True
            )

        if not await _is_staff(DB_PATH, inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Staff permission required."), ephemeral=True
            )

        await inter.response.defer(ephemeral=True)

        row = await get_server_row(DB_PATH, inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        server_id  = str(row["server_id"])
        cfg        = await get_home_config(DB_PATH, inter.guild.id, server_id)

        # Merge provided values onto current config
        new_enabled    = enabled    if enabled    is not None else cfg["enabled"]
        new_cooldown   = cooldown   if cooldown   is not None else cfg["cooldown"]
        new_standstill = standstill if standstill is not None else cfg["standstill"]
        new_logchan    = str(logchannel.id) if logchannel is not None else cfg["log_channel_id"]

        await save_home_config(DB_PATH, inter.guild.id, server_id,
                               new_enabled, new_cooldown, new_standstill, new_logchan)

        log.info(
            "[HomeConfig] Guild %d server %s → enabled=%s cooldown=%ds standstill=%ds logchan=%s — set by %s",
            inter.guild.id, server, new_enabled, new_cooldown, new_standstill, new_logchan, inter.user
        )

        lc_mention = f"<#{new_logchan}>" if new_logchan else "*(not set)*"
        standstill_txt = f"{new_standstill}s" if new_standstill > 0 else "Disabled"

        e = discord.Embed(title="⚙️ Home Config Updated", color=RAZE_COLOR)
        e.add_field(name="Server",     value=server,                                    inline=True)
        e.add_field(name="Enabled",    value="✅ Yes" if new_enabled else "❌ No",       inline=True)
        e.add_field(name="Cooldown",   value=f"{new_cooldown}s ({new_cooldown//60}m)",  inline=True)
        e.add_field(name="Standstill", value=standstill_txt,                            inline=True)
        e.add_field(name="Log Channel",value=lc_mention,                                inline=True)
        e.set_footer(text=f"Changed by {inter.user}")
        await inter.followup.send(embed=e, ephemeral=True)

    # ── /home view ────────────────────────────────────────────────────────────

    @home_group.command(name="view", description="View clan homes on a server")
    @app_commands.describe(
        server = "Server to look up homes on",
        clan   = "Leave blank to see all clans, or pick a specific clan",
    )
    @app_commands.autocomplete(server=_ac_server, clan=_ac_clan_with_home)
    async def cmd_home_view(
        self,
        inter:  discord.Interaction,
        server: str,
        clan:   Optional[str] = None,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                embed=error_embed("Guild Only"), ephemeral=True
            )

        await inter.response.defer(ephemeral=True)

        row = await get_server_row(DB_PATH, inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        server_id = str(row["server_id"])

        if clan:
            # ── Single clan view ──────────────────────────────────────────
            home = await get_clan_home(DB_PATH, inter.guild.id, server_id, clan)
            if not home:
                return await inter.followup.send(
                    embed=error_embed("No Home", f"**{clan}** has no home set on **{server}**."),
                    ephemeral=True,
                )
            set_ts = f"<t:{home['set_at']}:f>" if home.get("set_at") else "Unknown"
            e = discord.Embed(title=f"🏠 {clan} Home — {server}", color=RAZE_COLOR)
            e.add_field(
                name="Coordinates",
                value=f"X: `{home['x']:.2f}`  Y: `{home['y']:.2f}`  Z: `{home['z']:.2f}`",
                inline=False,
            )
            e.add_field(name="Set By",  value=home["set_by"] or "Unknown", inline=True)
            e.add_field(name="Set At",  value=set_ts,                       inline=True)
            await inter.followup.send(embed=e, ephemeral=True)
        else:
            # ── All clans paginated view ──────────────────────────────────
            homes = await get_all_clan_homes(DB_PATH, inter.guild.id, server_id)
            view  = HomeViewPaginator(homes, server, inter.guild)
            await inter.followup.send(embed=view.build_embed(), view=view, ephemeral=True)

    # ── /sethome ───────────────────────────────────────────────────────────────

    @app_commands.command(
        name="sethome",
        description="Set your clan's post-victory teleport home",
    )
    @app_commands.describe(server="Server to set your clan home on")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_sethome(self, inter: discord.Interaction, server: str) -> None:
        if not inter.response.is_done():
            try:
                await inter.response.defer(ephemeral=True)
            except Exception as e:
                log.warning("[SetHome] defer() failed: %s", e)

        try:
            await self._do_sethome(inter, server)
        except Exception as exc:
            log.error("[SetHome] Unhandled error: %s", exc, exc_info=True)
            for send in (
                lambda: inter.followup.send(
                    embed=error_embed("Unexpected Error", str(exc)), ephemeral=True
                ),
                lambda: inter.followup.send(f"❌ Unexpected error: {exc}", ephemeral=True),
            ):
                try:
                    await send()
                    break
                except Exception:
                    pass

    async def _do_sethome(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.followup.send(
                embed=error_embed("Guild Only", "Use this command inside a server."), ephemeral=True
            )

        try:
            row = await get_server_row(DB_PATH, inter.guild.id, server)
        except Exception:
            row = None
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        try:
            gamertag = await _get_gamertag(inter.guild.id, inter.user.id)
        except Exception:
            gamertag = None
        if not gamertag:
            return await inter.followup.send(
                embed=error_embed("Not Linked", "Link your gamertag with `/link` first."), ephemeral=True
            )

        try:
            clan = await _get_clan(inter.guild.id, inter.user.id)
        except Exception:
            clan = None
        if not clan:
            return await inter.followup.send(
                embed=error_embed("No Clan", "You must be in a clan to use this command."), ephemeral=True
            )

        server_id = str(row["server_id"])

        try:
            existing = await get_clan_home(DB_PATH, inter.guild.id, server_id, clan)
        except Exception:
            existing = None

        # ── Build initial prompt embed ────────────────────────────────────────
        action_word = "change" if existing else "set"
        e = discord.Embed(
            title="Change Home" if existing else "Set Home",
            color=RAZE_COLOR,
        )
        desc = (
            f"Click the button below to **{action_word}** your current position as home for your clan.\n"
            "Read the guide below thoroughly.\n\n"
            "```\n"
            "1. All of your clan will teleport to that\n"
            "   particular coordinate if you win an event.\n"
            "2. Any abuse will result in a punishment.\n"
            "3. Make sure you set your home as your base —\n"
            "   admins will not be responsible if you\n"
            "   teleport elsewhere.\n"
            "```"
        )
        if existing:
            desc += (
                f"\n\n✅ **Current home:** X: {existing['x']:.2f}  Y: {existing['y']:.2f}  Z: {existing['z']:.2f}\n"
                f"Set by: {existing['set_by']}"
            )
        e.description = desc
        e.add_field(name="Your Clan", value=clan,     inline=True)
        e.add_field(name="Server",    value=server,   inline=True)
        e.set_footer(text="Make sure you are at your base before clicking!")

        view = SetHomeConfirmView(has_existing=bool(existing))
        msg  = await inter.followup.send(embed=e, view=view, ephemeral=True)
        await view.wait()

        if not view.confirmed:
            cancelled = discord.Embed(title="Cancelled", description="Set home cancelled.", color=0x888888)
            await msg.edit(embed=cancelled, view=None)
            return

        loading = discord.Embed(title="Getting Your Position…", color=RAZE_COLOR)
        loading.description = "Fetching your position from the server. **Stay still!**\nThis may take up to 30 seconds."
        await msg.edit(embed=loading, view=None)

        try:
            coords = await asyncio.wait_for(
                get_player_position(inter.guild.id, server, gamertag),
                timeout=_OUTER_TIMEOUT,
            )
        except asyncio.TimeoutError:
            await msg.edit(embed=error_embed(
                "Position Timeout",
                "Could not get your position within 60 seconds.\n"
                "Make sure you are **online in-game** and **standing still**, then try again."
            ))
            return
        except Exception as exc:
            await msg.edit(embed=error_embed("Position Error", str(exc)))
            return

        await set_clan_home(
            DB_PATH, inter.guild.id, server_id, clan,
            coords["x"], coords["y"], coords["z"], gamertag,
        )

        action_past = "Updated" if existing else "Set"
        result = discord.Embed(title=f"✅ Home {action_past}!", color=0x00FFFF)
        result.description = (
            "Your clan's teleport destination has been saved. "
            "All members will land here after winning an event, and you can use `/tphome` anytime."
        )
        result.add_field(name="Your Clan",   value=clan,   inline=True)
        result.add_field(name="Server",       value=server, inline=True)
        result.add_field(
            name="Coordinates",
            value=f"X: {coords['x']:.2f}  Y: {coords['y']:.2f}  Z: {coords['z']:.2f}",
            inline=False,
        )
        await msg.edit(embed=result)
        log.info(
            "[SetHome] %s %s home for clan '%s' on server '%s' → (%.2f, %.2f, %.2f)",
            gamertag, action_past.lower(), clan, server, coords["x"], coords["y"], coords["z"]
        )

    # ── /tphome ────────────────────────────────────────────────────────────────

    @app_commands.command(
        name="tphome",
        description="Teleport to your clan's home",
    )
    @app_commands.describe(server="Server to teleport home on")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_tphome(self, inter: discord.Interaction, server: str) -> None:
        if not inter.response.is_done():
            try:
                await inter.response.defer(ephemeral=True)
            except Exception as e:
                log.warning("[TpHome] defer() failed: %s", e)

        try:
            await self._do_tphome(inter, server)
        except Exception as exc:
            log.error("[TpHome] Unhandled error: %s", exc, exc_info=True)
            try:
                await inter.followup.send(
                    embed=error_embed("Unexpected Error", str(exc)), ephemeral=True
                )
            except Exception:
                pass

    async def _do_tphome(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild or not isinstance(inter.user, discord.Member):
            return await inter.followup.send(
                embed=error_embed("Guild Only", "Use this command inside a server."), ephemeral=True
            )

        # ── Resolve server ────────────────────────────────────────────────────
        try:
            row = await get_server_row(DB_PATH, inter.guild.id, server)
        except Exception:
            row = None
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        server_id = str(row["server_id"])

        # ── Check home config ─────────────────────────────────────────────────
        cfg = await get_home_config(DB_PATH, inter.guild.id, server_id)

        if not cfg["enabled"]:
            return await inter.followup.send(
                embed=error_embed(
                    "Home Teleport Disabled",
                    "The home teleport system is currently disabled on this server.\n"
                    "Contact staff if you believe this is an error.",
                ),
                ephemeral=True,
            )

        # ── Gamertag & clan ───────────────────────────────────────────────────
        try:
            gamertag = await _get_gamertag(inter.guild.id, inter.user.id)
        except Exception:
            gamertag = None
        if not gamertag:
            return await inter.followup.send(
                embed=error_embed("Not Linked", "Link your gamertag with `/link` first."), ephemeral=True
            )

        try:
            clan = await _get_clan(inter.guild.id, inter.user.id)
        except Exception:
            clan = None
        if not clan:
            return await inter.followup.send(
                embed=error_embed("No Clan", "You must be in a clan to use this command."), ephemeral=True
            )

        # ── Check if home exists ──────────────────────────────────────────────
        home = await get_clan_home(DB_PATH, inter.guild.id, server_id, clan)
        if not home:
            return await inter.followup.send(
                embed=error_embed(
                    "No Home Set",
                    f"**{clan}** doesn't have a home on **{server}** yet.\n"
                    "A clan leader can use `/sethome` to set one.",
                ),
                ephemeral=True,
            )

        coords       = {"x": home["x"], "y": home["y"], "z": home["z"]}
        cooldown_secs    = cfg["cooldown"]
        standstill_secs  = cfg["standstill"]

        # ── Cooldown check ────────────────────────────────────────────────────
        if cooldown_secs > 0:
            last_tp = await get_last_tp_time(DB_PATH, inter.guild.id, server_id, inter.user.id)
            if last_tp is not None:
                elapsed   = int(time.time()) - last_tp
                remaining = cooldown_secs - elapsed
                if remaining > 0:
                    mins, secs = divmod(remaining, 60)
                    time_str = f"{mins}m {secs}s" if mins else f"{secs}s"
                    return await inter.followup.send(
                        embed=error_embed(
                            "Cooldown Active",
                            f"You can teleport home again in **{time_str}**.",
                        ),
                        ephemeral=True,
                    )

        # ── Step 1: Show confirm button ───────────────────────────────────────
        countdown_secs = max(standstill_secs, 15) if standstill_secs > 0 else 15

        dest_str = f"`{coords['x']:.1f}, {coords['y']:.1f}, {coords['z']:.1f}`"
        confirm_embed = discord.Embed(
            title="🏠 Teleport Home",
            description=(
                f"You are about to teleport to **{clan}**'s home on **{server}**.\n\n"
                f"**Destination:** {dest_str}\n\n"
                f"Press **Teleport Home** to begin a **{countdown_secs}s** countdown."
                + ("\n⚠️ You must **stand still** — moving will cancel the teleport." if standstill_secs > 0 else "")
            ),
            color=RAZE_COLOR,
        )
        confirm_embed.set_footer(text="This prompt expires in 2 minutes.")

        view = TpHomeConfirmView()
        msg  = await inter.followup.send(embed=confirm_embed, view=view, ephemeral=True)
        await view.wait()

        if not view.confirmed:
            await msg.edit(
                embed=discord.Embed(title="Cancelled", description="Teleport home cancelled.", color=0x888888),
                view=None,
            )
            return

        # ── Step 2: Capture initial position (for standstill check) ───────────
        pos_before: Optional[Dict[str, float]] = None
        if standstill_secs > 0:
            try:
                pos_before = await asyncio.wait_for(
                    get_player_position(inter.guild.id, server, gamertag),
                    timeout=_OUTER_TIMEOUT,
                )
            except Exception as exc:
                await msg.edit(embed=error_embed("Position Error", str(exc)), view=None)
                return

        # ── Step 3: Countdown ─────────────────────────────────────────────────
        def _make_bar(remaining: int) -> str:
            filled = max(1, round(remaining / countdown_secs * 5)) if remaining > 0 else 0
            ratio  = remaining / countdown_secs
            if ratio > 0.6:
                block = "🟩"
            elif ratio > 0.3:
                block = "🟨"
            else:
                block = "🟥"
            return block * filled + "⬛" * (5 - filled)

        def _countdown_embed(remaining: int) -> discord.Embed:
            e = discord.Embed(title="🏠 Teleporting Home…", color=RAZE_COLOR)
            bar = _make_bar(remaining)
            e.description = (
                f"Teleporting to **{clan}**'s home in **{remaining}s**…\n"
                f"{bar}\n"
                + ("⚠️ **Stand still! Moving will cancel the teleport.**" if standstill_secs > 0 else "")
            )
            e.add_field(name="Destination", value=dest_str, inline=False)
            return e

        remaining = countdown_secs
        await msg.edit(embed=_countdown_embed(remaining), view=None)

        while remaining > 0:
            await asyncio.sleep(1)
            remaining -= 1
            await msg.edit(embed=_countdown_embed(remaining))

        # ── Step 4: Standstill check ──────────────────────────────────────────
        if standstill_secs > 0 and pos_before is not None:
            try:
                pos_after = await asyncio.wait_for(
                    get_player_position(inter.guild.id, server, gamertag),
                    timeout=_OUTER_TIMEOUT,
                )
                drift = _distance(pos_before, pos_after)
                if drift > _STANDSTILL_MAX_DRIFT:
                    log.info(
                        "[TpHome] Standstill FAILED for %s (%s) on %s — drift %.1f blocks",
                        gamertag, clan, server, drift,
                    )
                    await msg.edit(embed=error_embed(
                        "You Moved!",
                        f"You moved **{drift:.1f} blocks** during the countdown.\n"
                        "Stand completely still and try `/tphome` again.",
                    ))
                    return
            except Exception as exc:
                await msg.edit(embed=error_embed("Position Error", str(exc)))
                return

        # ── Step 5: Execute teleport ──────────────────────────────────────────
        await msg.edit(embed=discord.Embed(
            title="🏠 Teleporting…",
            description=f"Sending you to **{clan}**'s home on **{server}**…",
            color=RAZE_COLOR,
        ))

        tp_ok = await _teleport_player(row, gamertag, coords["x"], coords["y"], coords["z"])

        if not tp_ok:
            await msg.edit(embed=error_embed(
                "Teleport Failed",
                "Could not teleport you. Make sure you are **online in-game** and try again.",
            ))
            log.warning("[TpHome] Teleport FAILED for %s (%s) on %s", gamertag, clan, server)
            return

        # ── Step 6: Record cooldown & show success ────────────────────────────
        await record_tp_time(DB_PATH, inter.guild.id, server_id, inter.user.id)

        result = discord.Embed(title="✅ Teleported Home!", color=0x00FFFF)
        result.description = f"You've been teleported to **{clan}**'s home on **{server}**."
        result.add_field(name="Coordinates", value=dest_str, inline=False)
        if cooldown_secs > 0:
            mins, secs = divmod(cooldown_secs, 60)
            cd_str = f"{mins}m {secs}s" if mins else f"{secs}s"
            result.set_footer(text=f"Next teleport available in {cd_str}")
        await msg.edit(embed=result)

        log.info(
            "[TpHome] %s (%s) teleported home on %s → (%.2f, %.2f, %.2f)",
            gamertag, clan, server, coords["x"], coords["y"], coords["z"],
        )

        # ── Step 7: Log to channel ────────────────────────────────────────────
        await _post_tp_log(
            inter.guild,
            cfg["log_channel_id"],
            inter.user,
            gamertag,
            clan,
            server,
            coords,
        )

    # ── /wipehome ──────────────────────────────────────────────────────────────

    @app_commands.command(
        name="wipehome",
        description="Wipe a clan's home, or leave clan blank to wipe ALL homes on the server (staff only)",
    )
    @app_commands.describe(
        server="Server the home(s) are set on",
        clan="Clan whose home to wipe — leave blank to wipe every clan's home on this server",
    )
    @app_commands.autocomplete(server=_ac_server, clan=_ac_clan_name)
    async def cmd_wipehome(
        self, inter: discord.Interaction, server: str, clan: Optional[str] = None
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                embed=error_embed("Guild Only", "Use this command inside a server."), ephemeral=True
            )

        await inter.response.defer(ephemeral=True)

        is_staff = await _is_staff(DB_PATH, inter)

        # ── Wipe ALL homes (no clan specified) — staff only ───────────────────
        if clan is None:
            if not is_staff:
                return await inter.followup.send(
                    embed=error_embed(
                        "Permission Denied",
                        "Only **staff** can wipe all clan homes at once.",
                    ),
                    ephemeral=True,
                )

            try:
                row = await get_server_row(DB_PATH, inter.guild.id, server)
            except Exception:
                row = None
            if not row:
                return await inter.followup.send(
                    embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
                )

            server_id = str(row["server_id"])
            all_homes = await get_all_clan_homes(DB_PATH, inter.guild.id, server_id)

            if not all_homes:
                return await inter.followup.send(
                    embed=error_embed("No Homes Set", f"There are no clan homes saved on **{server}**."),
                    ephemeral=True,
                )

            clan_list = "\n".join(f"• **{h['clan_name']}**" for h in all_homes[:20])
            if len(all_homes) > 20:
                clan_list += f"\n*… and {len(all_homes) - 20} more*"

            e = discord.Embed(title="⚠️  Wipe ALL Homes", color=0xFF4444)
            e.description = (
                f"You are about to **permanently delete every clan home** on **{server}**.\n\n"
                f"**{len(all_homes)} clan home(s) will be removed:**\n{clan_list}\n\n"
                "This cannot be undone. Every clan will need to `/sethome` again before joining events."
            )

            view = WipeHomeConfirmView()
            msg  = await inter.followup.send(embed=e, view=view, ephemeral=True)
            await view.wait()

            if not view.confirmed:
                await msg.edit(
                    embed=discord.Embed(title="Cancelled", description="Wipe cancelled.", color=0x888888),
                    view=None,
                )
                return

            count = await delete_all_clan_homes(DB_PATH, inter.guild.id, server_id)
            result = success_embed(
                "All Homes Wiped",
                f"**{count}** clan home(s) on **{server}** have been cleared.\n"
                "Every clan will need to `/sethome` again before joining events.",
            )
            log.info(
                "[WipeHome] %s (%d) wiped ALL homes on server '%s' (%d removed)",
                inter.user, inter.user.id, server, count,
            )
            await msg.edit(embed=result, view=None)
            return

        # ── Wipe a single clan's home ─────────────────────────────────────────
        if not is_staff:
            leader_id = await _get_clan_leader_id(inter.guild.id, clan)
            if leader_id != inter.user.id:
                return await inter.followup.send(
                    embed=error_embed(
                        "Permission Denied",
                        "You must be **staff** or the **clan leader** of that clan to wipe its home.",
                    ),
                    ephemeral=True,
                )

        try:
            row = await get_server_row(DB_PATH, inter.guild.id, server)
        except Exception:
            row = None
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        server_id = str(row["server_id"])
        existing  = await get_clan_home(DB_PATH, inter.guild.id, server_id, clan)
        if not existing:
            return await inter.followup.send(
                embed=error_embed("No Home Set", f"**{clan}** has no home saved on **{server}**."),
                ephemeral=True,
            )

        e = discord.Embed(title="⚠️  Wipe Home", color=0x00FFFF)
        e.description = (
            f"You are about to **permanently delete** the home for **{clan}** on **{server}**.\n\n"
            f"Current home: X: `{existing['x']:.2f}`  Y: `{existing['y']:.2f}`  Z: `{existing['z']:.2f}`\n"
            f"Set by: **{existing['set_by']}**\n\n"
            "This cannot be undone. The clan will need to `/sethome` again before joining events."
        )

        view = WipeHomeConfirmView()
        msg  = await inter.followup.send(embed=e, view=view, ephemeral=True)
        await view.wait()

        if not view.confirmed:
            await msg.edit(
                embed=discord.Embed(title="Cancelled", description="Wipe home cancelled.", color=0x888888),
                view=None,
            )
            return

        deleted = await delete_clan_home(DB_PATH, inter.guild.id, server_id, clan)
        if deleted:
            result = success_embed(
                "Home Wiped",
                f"**{clan}**'s home on **{server}** has been cleared.\n"
                "They will need to `/sethome` again before joining events.",
            )
            log.info(
                "[WipeHome] %s (%d) wiped home for clan '%s' on server '%s'",
                inter.user, inter.user.id, clan, server,
            )
        else:
            result = error_embed("Already Gone", "The home was already removed (possibly by another admin).")

        await msg.edit(embed=result, view=None)

    # ── /setdefaultserver ──────────────────────────────────────────────────────

    @app_commands.command(
        name="setdefaultserver",
        description="Set the default server for all event commands",
    )
    @app_commands.describe(server="Server to make the default")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_setdefaultserver(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message(
                embed=error_embed("Guild Only"), ephemeral=True
            )
        if not isinstance(inter.user, discord.Member) or not inter.user.guild_permissions.administrator:
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator permission required."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)

        try:
            row = await get_server_row(DB_PATH, inter.guild.id, server)
        except Exception:
            row = None
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No server named **{server}**."), ephemeral=True
            )

        await set_guild_setting(DB_PATH, inter.guild.id, "default_server", server)
        await inter.followup.send(
            embed=success_embed(
                "Default Server Set",
                f"All commands will now pre-select **{server}** in autocomplete.",
            ),
            ephemeral=True,
        )
        log.info("[SetDefaultServer] Guild %d default → %s", inter.guild.id, server)


async def setup(bot: commands.Bot) -> None:
    await ensure_sethome_tables(DB_PATH)
    await bot.add_cog(SetHomeCog(bot))
