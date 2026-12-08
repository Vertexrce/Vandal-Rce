# cogs/tp.py
# Custom TP — Ascend Bot
#
# Players use compass direction quick-chats to teleport to admin-preset locations.
# Each direction can hold MULTIPLE TP locations — the bot picks one at random
# when a player triggers it, to prevent spawn camping.
#
# Direction quick-chat triggers:
#   N  = d11_quick_chat_location_slot_0
#   NE = d11_quick_chat_location_slot_1
#   E  = d11_quick_chat_location_slot_2
#   SE = d11_quick_chat_location_slot_3
#   S  = d11_quick_chat_location_slot_4
#   SW = d11_quick_chat_location_slot_5
#   W  = d11_quick_chat_location_slot_6
#   NW = d11_quick_chat_location_slot_7
#
# /tp set    server direction    — admin: add a TP location (multiple allowed per direction)
# /tp delete server direction    — admin: remove one or all locations for a direction
# /tp list   server              — admin: list all TPs with variant counts
# /tp setcooldown seconds        — admin: TP cooldown between uses per player
# /tp setcombatlock seconds      — admin: how long after taking damage the player is blocked (0 = off)

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import re
import sqlite3
import time
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

log = logging.getLogger("AscendTP")

try:
    from db import DB_PATH  # type: ignore
except ImportError:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bot_data.db")


# ── Constants ─────────────────────────────────────────────────────────────────

COMMAND_SPACING      = 0.04
RCON_RECONNECT_DELAY = 30.0
MAX_TP_LOCATIONS_PER_DIRECTION = 10
COOLDOWN_DEFAULT     = 60    # seconds — per-player TP cooldown
COMBAT_LOCK_DEFAULT  = 60    # seconds — blocked after taking damage
TP_COUNTDOWN_SECS    = 5     # seconds of warning before the teleport fires

# Correct Rust RCON teleport format: global.teleportpos (x,y,z) "PlayerName"
# Coordinates use 2 decimal places inside parentheses; player name comes AFTER.
TP_CMD = 'global.teleportpos ({x:.2f},{y:.2f},{z:.2f}) "{player}"'

# ── Direction maps ────────────────────────────────────────────────────────────

DIRECTIONS: dict[str, str] = {
    "N":  "d11_quick_chat_location_slot_0",
    "NE": "d11_quick_chat_location_slot_1",
    "E":  "d11_quick_chat_location_slot_2",
    "SE": "d11_quick_chat_location_slot_3",
    "S":  "d11_quick_chat_location_slot_4",
    "SW": "d11_quick_chat_location_slot_5",
    "W":  "d11_quick_chat_location_slot_6",
    "NW": "d11_quick_chat_location_slot_7",
}

DIRECTION_LABELS: dict[str, str] = {
    "N":  "North",
    "NE": "North East",
    "E":  "East",
    "SE": "South East",
    "S":  "South",
    "SW": "South West",
    "W":  "West",
    "NW": "North West",
}

_DIR_ORDER = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]
_TRIGGER_TO_DIR: dict[str, str] = {v.lower(): k for k, v in DIRECTIONS.items()}

EMBED_OK   = 0x57F287
EMBED_ERR  = 0xED4245
EMBED_INFO = 0x5865F2

# ── In-memory state ───────────────────────────────────────────────────────────

# {server_id: {player_lower: expiry_unix_float}}
_cooldowns:    dict[str, dict[str, float]] = {}
_combat_locks: dict[str, dict[str, float]] = {}

# Track pending TPs so we don't double-fire while the countdown is running
# {server_id: {player_lower}}
_pending_tps: dict[str, set[str]] = {}

# ── Damage detection patterns ─────────────────────────────────────────────────

# Matches messages like "PlayerName received 50.2 damage from ..."
_DMG_VICTIM_RE = re.compile(
    r"^(?:\[[\d/]*?\])?\s*(.+?)\s+received\s+[\d.]+\s+damage",
    re.IGNORECASE,
)
# Catches any message containing these phrases (used with the Username field)
_DMG_MSG_RE = re.compile(
    r"received\s+[\d.]+\s+damage|was\s+hit\s+for|took\s+[\d.]+\s+damage",
    re.IGNORECASE,
)
# Type field indicators from plugins/oxide hooks
_DMG_TYPE_RE = re.compile(r"hurt|damage|wound", re.IGNORECASE)


# ── Thread-pool runner ────────────────────────────────────────────────────────

async def _run(fn, *args):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, fn, *args)


# ── Admin check ───────────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


# ── game_servers DB helpers ───────────────────────────────────────────────────

def _gs_get_by_name(guild_id: int, name: str) -> Optional[dict]:
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT server_id, name, rcon_host, rcon_port, rcon_password "
            "FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?)",
            (guild_id, name),
        ).fetchone()
        con.close()
        return dict(row) if row else None
    except Exception:
        return None


def _gs_list_names(guild_id: int, current: str = "") -> list[str]:
    try:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute(
            "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
            (guild_id, f"%{current}%"),
        ).fetchall()
        con.close()
        return [r[0] for r in rows]
    except Exception:
        return []


def _gs_list_all() -> list[dict]:
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT server_id, rcon_host, rcon_port, rcon_password FROM game_servers"
        ).fetchall()
        con.close()
        return [dict(r) for r in rows]
    except Exception:
        return []


def _gs_get_by_id(server_id: str) -> Optional[dict]:
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT server_id, guild_id, name, rcon_host, rcon_port, rcon_password "
            "FROM game_servers WHERE server_id=?",
            (server_id,),
        ).fetchone()
        con.close()
        return dict(row) if row else None
    except Exception:
        return None


def _gs_get_guild_id(server_id: str) -> Optional[int]:
    try:
        con = sqlite3.connect(DB_PATH)
        row = con.execute(
            "SELECT guild_id FROM game_servers WHERE server_id=?", (server_id,)
        ).fetchone()
        con.close()
        return int(row[0]) if row else None
    except Exception:
        return None


# ── Linked account lookup ─────────────────────────────────────────────────────

def _get_linked_ign_sync(discord_id: int) -> Optional[str]:
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        for table in ("linked_accounts", "player_links", "user_links", "accounts"):
            for id_col in ("discord_id", "discord_user_id", "user_id"):
                try:
                    row = con.execute(
                        f"SELECT * FROM {table} WHERE {id_col}=?", (discord_id,)
                    ).fetchone()
                    if row:
                        d = dict(row)
                        for name_col in ("game_name", "rust_name", "steam_name", "ign",
                                         "username", "name", "steam_username", "gamer_tag"):
                            val = d.get(name_col)
                            if val:
                                con.close()
                                return str(val)
                except Exception:
                    continue
        con.close()
    except Exception:
        pass
    return None


# ── RCON — self-contained WebSocket sender ────────────────────────────────────

async def _rcon_ws_send(host: str, port: int, pw: str, cmd: str, timeout: float = 12.0) -> str:
    try:
        import websockets as _ws
    except ImportError:
        log.error("[TP] websockets not installed — RCON commands will not work")
        return ""

    pw_esc = pw.replace("/", "%2F")
    candidates = [
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/{pw_esc}",
        f"ws://{host}:{port}/?password={pw_esc}",
        f"ws://{host}:{port}/ws",
        f"ws://{host}:{port}/ws/{pw_esc}",
    ]
    for url in candidates:
        try:
            async with asyncio.timeout(timeout):
                async with _ws.connect(
                    url, open_timeout=8, close_timeout=4, ping_interval=None
                ) as ws:
                    await ws.send(json.dumps({"Identifier": 1, "Message": cmd, "Name": "WebRcon"}))
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        return str(json.loads(raw).get("Message", ""))
                    except (asyncio.TimeoutError, Exception):
                        return ""
        except Exception:
            continue
    log.warning("[TP] All RCON candidates failed for %s:%s cmd=%r", host, port, cmd)
    return ""


async def _rcon_srv(srv: dict, cmd: str) -> str:
    return await _rcon_ws_send(
        str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"]), cmd
    )


async def _say(srv: dict, msg: str) -> None:
    await _rcon_srv(srv, f"say {msg}")


# ── Coord parsing ─────────────────────────────────────────────────────────────

def _extract_coords(raw: str) -> Optional[dict]:
    m = re.search(
        r"\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)",
        raw or "",
    )
    return {"x": float(m.group(1)), "y": float(m.group(2)), "z": float(m.group(3))} if m else None


# ── TP DB helpers ─────────────────────────────────────────────────────────────

def _db_init() -> None:
    con = sqlite3.connect(DB_PATH)

    # ── Detect and migrate old schema (PRIMARY KEY was server_id+direction) ───
    existing_cols: list[str] = []
    try:
        existing_cols = [r[1] for r in con.execute("PRAGMA table_info(tp_points)").fetchall()]
    except Exception:
        pass

    needs_migration = bool(existing_cols) and "id" not in existing_cols

    if needs_migration:
        # Create new table, copy data, replace old
        con.execute("""
            CREATE TABLE IF NOT EXISTS tp_points_v2 (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                label     TEXT,
                x         REAL NOT NULL,
                y         REAL NOT NULL,
                z         REAL NOT NULL
            )
        """)
        if "label" in existing_cols:
            con.execute(
                "INSERT INTO tp_points_v2 (server_id, direction, label, x, y, z)"
                " SELECT server_id, direction, label, x, y, z FROM tp_points"
            )
        else:
            con.execute(
                "INSERT INTO tp_points_v2 (server_id, direction, x, y, z)"
                " SELECT server_id, direction, x, y, z FROM tp_points"
            )
        con.execute("DROP TABLE tp_points")
        con.execute("ALTER TABLE tp_points_v2 RENAME TO tp_points")
    else:
        con.execute("""
            CREATE TABLE IF NOT EXISTS tp_points (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                label     TEXT,
                x         REAL NOT NULL,
                y         REAL NOT NULL,
                z         REAL NOT NULL
            )
        """)

    # Add per-location selection weight to existing databases.
    try:
        con.execute("ALTER TABLE tp_points ADD COLUMN weight INTEGER NOT NULL DEFAULT 1")
    except sqlite3.OperationalError:
        pass  # Column already exists.

    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_tp_server_dir ON tp_points (server_id, direction)"
    )

    con.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            guild_id INTEGER NOT NULL,
            key      TEXT NOT NULL,
            value    TEXT NOT NULL,
            PRIMARY KEY (guild_id, key)
        )
    """)
    con.commit()
    con.close()


def _add_tp_sync(server_id: str, direction: str, label: str, x: float, y: float, z: float) -> int:
    """Insert a new TP variant, enforcing the per-direction location limit."""
    con = sqlite3.connect(DB_PATH)
    count = con.execute("SELECT COUNT(*) FROM tp_points WHERE server_id=? AND direction=?", (server_id, direction.upper())).fetchone()[0]
    if count >= MAX_TP_LOCATIONS_PER_DIRECTION:
        con.close()
        raise ValueError(f"A maximum of {MAX_TP_LOCATIONS_PER_DIRECTION} locations is allowed for each direction.")
    cur = con.execute(
        "INSERT INTO tp_points (server_id, direction, label, x, y, z) VALUES (?, ?, ?, ?, ?, ?)",
        (server_id, direction.upper(), label, x, y, z),
    )
    row_id = cur.lastrowid
    con.commit()
    con.close()
    return row_id  # type: ignore[return-value]


def _get_tps_for_direction_sync(server_id: str, direction: str) -> list[dict]:
    """All variants for a given server+direction."""
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    rows = con.execute(
        "SELECT * FROM tp_points WHERE server_id=? AND direction=? ORDER BY id",
        (server_id, direction.upper()),
    ).fetchall()
    con.close()
    return [dict(r) for r in rows]


def _get_all_tps_sync(server_id: str) -> list[dict]:
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    rows = con.execute(
        "SELECT * FROM tp_points WHERE server_id=? ORDER BY direction, id",
        (server_id,),
    ).fetchall()
    con.close()
    return [dict(r) for r in rows]


def _set_tp_weight_sync(tp_id: int, weight: int) -> bool:
    con = sqlite3.connect(DB_PATH)
    cur = con.execute("UPDATE tp_points SET weight=? WHERE id=?", (weight, tp_id))
    con.commit()
    con.close()
    return cur.rowcount > 0


def _delete_tp_by_id_sync(tp_id: int) -> bool:
    con = sqlite3.connect(DB_PATH)
    cur = con.execute("DELETE FROM tp_points WHERE id=?", (tp_id,))
    con.commit()
    con.close()
    return cur.rowcount > 0


def _delete_all_tps_for_direction_sync(server_id: str, direction: str) -> int:
    con = sqlite3.connect(DB_PATH)
    cur = con.execute(
        "DELETE FROM tp_points WHERE server_id=? AND direction=?",
        (server_id, direction.upper()),
    )
    count = cur.rowcount
    con.commit()
    con.close()
    return count


# ── Settings DB helpers ───────────────────────────────────────────────────────

def _get_setting_sync(guild_id: int, key: str, default: int) -> int:
    try:
        con = sqlite3.connect(DB_PATH)
        row = con.execute(
            "SELECT value FROM settings WHERE guild_id=? AND key=?", (guild_id, key)
        ).fetchone()
        con.close()
        return int(row[0]) if row else default
    except Exception:
        return default


def _set_setting_sync(guild_id: int, key: str, value: int) -> None:
    con = sqlite3.connect(DB_PATH)
    con.execute(
        "INSERT INTO settings (guild_id, key, value) VALUES (?, ?, ?)"
        " ON CONFLICT(guild_id, key) DO UPDATE SET value=excluded.value",
        (guild_id, key, str(value)),
    )
    con.commit()
    con.close()


# ── TP label helper ───────────────────────────────────────────────────────────

def _tp_display_label(tp: dict) -> str:
    return tp.get("label") or DIRECTION_LABELS.get(tp["direction"], tp["direction"])


async def _log_tp_event(bot: commands.Bot, srv: dict, player: str, direction: str, destination: str, status: str, details: str = "") -> None:
    """Send a teleport result to this guild's separately configured TP log channel."""
    try:
        guild_id = int(srv.get("guild_id") or 0)
        channel_id = await _run(_get_setting_sync, guild_id, "tp_log_channel", 0)
        if not channel_id:
            return
        guild = bot.get_guild(guild_id)
        channel = guild.get_channel(channel_id) if guild else None
        if channel is None and guild:
            try:
                channel = await guild.fetch_channel(channel_id)
            except Exception:
                return
        if channel is None or not hasattr(channel, "send"):
            return
        color = EMBED_OK if status.lower() == "success" else EMBED_ERR
        embed = discord.Embed(title=f"TP {status.title()}", color=color, timestamp=discord.utils.utcnow())
        embed.add_field(name="Player", value=player[:100], inline=True)
        embed.add_field(name="Server", value=str(srv.get("name") or srv.get("server_name") or srv.get("server_id") or "Unknown"), inline=True)
        embed.add_field(name="Direction", value=direction, inline=True)
        embed.add_field(name="Destination", value=destination[:100], inline=True)
        if details:
            embed.add_field(name="Details", value=details[:900], inline=False)
        await channel.send(embed=embed)
    except Exception:
        log.exception("[TP] Could not write TP log")


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_ac(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    names = await _run(_gs_list_names, inter.guild.id, current)
    return [app_commands.Choice(name=n, value=n) for n in names]


async def _direction_ac(inter: discord.Interaction, current: str):
    return [
        app_commands.Choice(name=f"{s} — {DIRECTION_LABELS[s]}", value=s)
        for s in _DIR_ORDER
        if current.upper() in s or current.lower() in DIRECTION_LABELS[s].lower()
    ][:25]


# ── UI — /tp set: modals for adding a TP location ────────────────────────────

class GetNameOnlyModal(discord.ui.Modal, title="Add TP Location"):
    """
    Shown when the admin is already linked — IGN is known, only ask for the
    location name.  The position is captured automatically from their linked IGN.
    """

    tp_label = discord.ui.TextInput(
        label="TP Location Name",
        placeholder='e.g. "Shopfront A", "Airfield North", "Cave Entrance"',
        min_length=1,
        max_length=40,
    )

    def __init__(self, srv: dict, server_name: str, direction: str, ign: str) -> None:
        super().__init__()
        self._srv         = srv
        self._server_name = server_name
        self._direction   = direction
        self._ign         = ign  # pre-populated from their linked account

    async def on_submit(self, inter: discord.Interaction) -> None:
        player = self._ign
        label  = self.tp_label.value.strip()

        if not label:
            return await inter.response.send_message("❌ Location name cannot be blank.", ephemeral=True)

        await inter.response.defer(ephemeral=True)

        raw    = await _rcon_srv(self._srv, f'printpos "{player}"')
        coords = _extract_coords(raw)
        dir_label = DIRECTION_LABELS.get(self._direction, self._direction)

        if not coords:
            return await inter.followup.send(
                f"❌ Could not fetch position for **{player}**.\n"
                f"Make sure you are online and your linked name is exact.\n"
                f"Raw RCON response: `{raw[:200] or 'empty'}`",
                ephemeral=True,
            )

        x, y, z   = coords["x"], coords["y"], coords["z"]
        server_id = str(self._srv["server_id"])

        try:
            row_id = await _run(_add_tp_sync, server_id, self._direction, label, x, y, z)
        except ValueError as exc:
            return await inter.followup.send(f"❌ {exc}", ephemeral=True)
        variants  = await _run(_get_tps_for_direction_sync, server_id, self._direction)
        var_count = len(variants)

        embed = discord.Embed(
            title=f"✅ TP Location Added — {label}",
            description=(
                f"**{label}** added as variant **#{var_count}** for the "
                f"**{dir_label}** ({self._direction}) direction.\n"
                f"Players will be randomly sent to one of the {var_count} "
                f"location{'s' if var_count != 1 else ''} when they quick-chat {self._direction}."
            ),
            color=EMBED_OK,
        )
        embed.add_field(name="Name",       value=f"**{label}**",                              inline=True)
        embed.add_field(name="Direction",  value=f"{dir_label} ({self._direction})",           inline=True)
        embed.add_field(name="Variant",    value=f"#{var_count} of {var_count}",              inline=True)
        embed.add_field(name="Server",     value=f"**{self._server_name}**",                  inline=True)
        embed.add_field(name="Captured From", value=f"`{player}`",                            inline=True)
        embed.add_field(name="Coordinates",
                        value=f"`X: {x:.1f}  Y: {y:.1f}  Z: {z:.1f}`",                       inline=False)
        embed.add_field(name="Quick-Chat Trigger",
                        value=f"`{DIRECTIONS.get(self._direction, '?')}`",                     inline=True)
        embed.set_footer(text=f"Row ID: {row_id}  •  Use /tp list to see all variants")
        embed.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=embed, ephemeral=True)


class GetPosAndNameModal(discord.ui.Modal, title="Add TP Location"):
    """
    Shown when the admin is NOT linked — asks for both their IGN and the
    location name.
    """

    ign = discord.ui.TextInput(
        label="Your In-Game Name (IGN)",
        placeholder="Exact in-game name — must be online",
        min_length=1,
        max_length=64,
    )
    tp_label = discord.ui.TextInput(
        label="TP Location Name",
        placeholder='e.g. "Shopfront A", "Airfield North", "Cave Entrance"',
        min_length=1,
        max_length=40,
    )

    def __init__(self, srv: dict, server_name: str, direction: str) -> None:
        super().__init__()
        self._srv         = srv
        self._server_name = server_name
        self._direction   = direction

    async def on_submit(self, inter: discord.Interaction) -> None:
        player = self.ign.value.strip()
        label  = self.tp_label.value.strip()

        if not player:
            return await inter.response.send_message("❌ IGN cannot be blank.", ephemeral=True)
        if not label:
            return await inter.response.send_message("❌ Location name cannot be blank.", ephemeral=True)

        await inter.response.defer(ephemeral=True)

        raw    = await _rcon_srv(self._srv, f'printpos "{player}"')
        coords = _extract_coords(raw)
        dir_label = DIRECTION_LABELS.get(self._direction, self._direction)

        if not coords:
            return await inter.followup.send(
                f"❌ Could not fetch position for **{player}**.\n"
                f"Make sure they are online and the name is exact.\n"
                f"Raw RCON response: `{raw[:200] or 'empty'}`",
                ephemeral=True,
            )

        x, y, z   = coords["x"], coords["y"], coords["z"]
        server_id = str(self._srv["server_id"])

        try:
            row_id = await _run(_add_tp_sync, server_id, self._direction, label, x, y, z)
        except ValueError as exc:
            return await inter.followup.send(f"❌ {exc}", ephemeral=True)
        variants  = await _run(_get_tps_for_direction_sync, server_id, self._direction)
        var_count = len(variants)

        embed = discord.Embed(
            title=f"✅ TP Location Added — {label}",
            description=(
                f"**{label}** added as variant **#{var_count}** for the "
                f"**{dir_label}** ({self._direction}) direction.\n"
                f"Players will be randomly sent to one of the {var_count} "
                f"location{'s' if var_count != 1 else ''} when they quick-chat {self._direction}."
            ),
            color=EMBED_OK,
        )
        embed.add_field(name="Name",       value=f"**{label}**",                              inline=True)
        embed.add_field(name="Direction",  value=f"{dir_label} ({self._direction})",           inline=True)
        embed.add_field(name="Variant",    value=f"#{var_count} of {var_count}",              inline=True)
        embed.add_field(name="Server",     value=f"**{self._server_name}**",                  inline=True)
        embed.add_field(name="Captured From", value=f"`{player}`",                            inline=True)
        embed.add_field(name="Coordinates",
                        value=f"`X: {x:.1f}  Y: {y:.1f}  Z: {z:.1f}`",                       inline=False)
        embed.add_field(name="Quick-Chat Trigger",
                        value=f"`{DIRECTIONS.get(self._direction, '?')}`",                     inline=True)
        embed.set_footer(text=f"Row ID: {row_id}  •  Use /tp list to see all variants")
        embed.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=embed, ephemeral=True)


class SetTpPanel(discord.ui.View):
    def __init__(self, srv: dict, server_name: str, direction: str) -> None:
        super().__init__(timeout=300)
        self._srv         = srv
        self._server_name = server_name
        self._direction   = direction

    @discord.ui.button(label="📍 Get My Position", style=discord.ButtonStyle.primary)
    async def get_pos(self, inter: discord.Interaction, _btn: discord.ui.Button) -> None:
        # Look up the admin's linked IGN — if found, skip the IGN field entirely
        linked_ign = await _run(_get_linked_ign_sync, inter.user.id)
        if linked_ign:
            modal: discord.ui.Modal = GetNameOnlyModal(
                srv=self._srv,
                server_name=self._server_name,
                direction=self._direction,
                ign=linked_ign,
            )
        else:
            modal = GetPosAndNameModal(
                srv=self._srv,
                server_name=self._server_name,
                direction=self._direction,
            )
        await inter.response.send_modal(modal)


# ── UI — /tp delete: pick variant when multiple exist ─────────────────────────

class DeleteVariantView(discord.ui.View):
    def __init__(self, variants: list[dict], server_name: str) -> None:
        super().__init__(timeout=120)
        self._server_name = server_name

        for i, tp in enumerate(variants[:24]):   # cap at 24 + delete-all = 25 buttons max
            name  = _tp_display_label(tp)
            label = f"❌ #{i+1} — {name[:22]}"
            btn   = discord.ui.Button(label=label, style=discord.ButtonStyle.danger)
            btn.callback = self._make_delete_cb(tp, i + 1, len(variants))
            self.add_item(btn)

        if len(variants) > 1:
            all_btn = discord.ui.Button(label="🗑️ Delete ALL variants", style=discord.ButtonStyle.danger)
            all_btn.callback = self._make_delete_all_cb(variants)
            self.add_item(all_btn)

    def _make_delete_cb(self, tp: dict, num: int, total: int):
        async def callback(inter: discord.Interaction) -> None:
            deleted = await _run(_delete_tp_by_id_sync, tp["id"])
            name    = _tp_display_label(tp)
            if deleted:
                remaining = total - 1
                await inter.response.edit_message(
                    content=f"✅ Deleted variant **#{num} — {name}**. {remaining} location(s) remaining.",
                    view=None,
                )
            else:
                await inter.response.edit_message(content="❌ Could not delete — already removed?", view=None)
        return callback

    def _make_delete_all_cb(self, variants: list[dict]):
        async def callback(inter: discord.Interaction) -> None:
            server_id = variants[0]["server_id"]
            direction = variants[0]["direction"]
            count     = await _run(_delete_all_tps_for_direction_sync, server_id, direction)
            dir_label = DIRECTION_LABELS.get(direction, direction)
            await inter.response.edit_message(
                content=f"✅ Deleted all **{count}** {dir_label} ({direction}) TP locations.",
                view=None,
            )
        return callback


# ── UI — /tp list position check modal ───────────────────────────────────────

class CheckPosModal(discord.ui.Modal, title="Check In-Game Position"):
    ign = discord.ui.TextInput(
        label="Your In-Game Name (IGN)",
        placeholder="Exact in-game name...",
        min_length=1,
        max_length=64,
    )

    def __init__(self, srv: dict, tp: dict) -> None:
        super().__init__()
        self._srv = srv
        self._tp  = tp

    async def on_submit(self, inter: discord.Interaction) -> None:
        player = self.ign.value.strip()
        if not player:
            return await inter.response.send_message("❌ IGN cannot be blank.", ephemeral=True)

        await inter.response.defer(ephemeral=True)
        raw    = await _rcon_srv(self._srv, f'printpos "{player}"')
        coords = _extract_coords(raw)
        sx, sy, sz = self._tp["x"], self._tp["y"], self._tp["z"]
        dir_label  = DIRECTION_LABELS.get(self._tp["direction"], self._tp["direction"])
        tp_name    = _tp_display_label(self._tp)

        if not coords:
            return await inter.followup.send(
                f"❌ Could not fetch position for **{player}** — are they online?\n"
                f"Raw: `{raw[:200] or 'empty'}`",
                ephemeral=True,
            )

        embed = discord.Embed(title=f"📍 Position Check — {tp_name}", color=EMBED_INFO)
        embed.add_field(
            name=f"Your Position ({player})",
            value=f"`X: {coords['x']:.1f}  Y: {coords['y']:.1f}  Z: {coords['z']:.1f}`",
            inline=False,
        )
        embed.add_field(
            name=f"Saved TP — {tp_name} ({dir_label})",
            value=f"`X: {sx:.1f}  Y: {sy:.1f}  Z: {sz:.1f}`",
            inline=False,
        )
        embed.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=embed, ephemeral=True)


class TpListView(discord.ui.View):
    """One 'Check Pos' button per saved TP variant (capped at 25 total)."""

    def __init__(self, srv: dict, tps: list[dict], variant_counts: dict[str, int]) -> None:
        super().__init__(timeout=300)
        added = 0
        for tp in tps:
            if added >= 25:
                break
            direction  = tp["direction"]
            name       = _tp_display_label(tp)
            total_vars = variant_counts.get(direction, 1)
            var_idx    = tp.get("_var_idx", 1)
            suffix     = f" ({var_idx}/{total_vars})" if total_vars > 1 else ""
            btn = discord.ui.Button(
                label=f"📍 {direction} — {name[:20]}{suffix}",
                style=discord.ButtonStyle.secondary,
            )
            btn.callback = self._make_callback(srv, tp)
            self.add_item(btn)
            added += 1

    def _make_callback(self, srv: dict, tp: dict):
        async def callback(inter: discord.Interaction) -> None:
            await inter.response.send_modal(CheckPosModal(srv, tp))
        return callback


# ── Cog ───────────────────────────────────────────────────────────────────────

class TpCog(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._listener_tasks: dict[str, asyncio.Task] = {}
        self._bg_tasks:       list[asyncio.Task]      = []

    async def cog_load(self) -> None:
        await _run(_db_init)
        self._bg_tasks.append(asyncio.create_task(self._start_all_listeners()))

    async def cog_unload(self) -> None:
        for t in self._listener_tasks.values():
            t.cancel()
        self._listener_tasks.clear()
        for t in self._bg_tasks:
            t.cancel()
        self._bg_tasks.clear()

    # ── RCON WebSocket listener ───────────────────────────────────────────────

    async def _start_all_listeners(self) -> None:
        await self.bot.wait_until_ready()
        try:
            servers = await _run(_gs_list_all)
            for srv in servers:
                self._ensure_listener(
                    str(srv["server_id"]),
                    str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"]),
                )
        except Exception:
            pass

    def _ensure_listener(self, server_id: str, host: str, port: int, pw: str) -> None:
        existing = self._listener_tasks.get(server_id)
        if existing and not existing.done():
            return
        self._listener_tasks[server_id] = asyncio.create_task(
            self._rcon_listener(server_id, host, port, pw)
        )

    async def _rcon_listener(self, server_id: str, host: str, port: int, pw: str) -> None:
        try:
            import websockets as _ws
        except ImportError:
            return

        pw_esc = pw.replace("/", "%2F")
        urls = [
            f"ws://{host}:{port}",
            f"ws://{host}:{port}/{pw_esc}",
            f"ws://{host}:{port}/?password={pw_esc}",
            f"ws://{host}:{port}/ws",
            f"ws://{host}:{port}/ws/{pw_esc}",
        ]

        while True:
            try:
                connected = False
                for url in urls:
                    try:
                        async with _ws.connect(
                            url, open_timeout=10, close_timeout=4,
                            ping_interval=20, ping_timeout=10,
                        ) as ws:
                            connected = True
                            async for raw in ws:
                                try:
                                    data = json.loads(raw)
                                    self._process_rcon_event(server_id, data)
                                except Exception:
                                    pass
                    except asyncio.CancelledError:
                        return
                    except Exception:
                        pass
                    if connected:
                        break
            except asyncio.CancelledError:
                return
            except Exception:
                pass

            try:
                await asyncio.sleep(RCON_RECONNECT_DELAY)
            except asyncio.CancelledError:
                return

    def _process_rcon_event(self, server_id: str, data: dict) -> None:
        msg_type = (data.get("Type") or "").strip()
        msg_type_lower = msg_type.lower()
        msg_raw  = str(data.get("Message", "")).strip()
        player   = (
            data.get("Username") or data.get("username") or
            data.get("DisplayName") or data.get("displayName") or ""
        ).strip()
        trigger  = msg_raw

        # Unwrap inner JSON if present
        try:
            inner = json.loads(msg_raw)
            if not player:
                player = (
                    inner.get("Username") or inner.get("username") or
                    inner.get("DisplayName") or inner.get("displayName") or ""
                ).strip()
            trigger = (inner.get("Message") or inner.get("message") or msg_raw).strip()
        except Exception:
            pass

        # ── Combat lock: detect damage events ────────────────────────────────
        victim: Optional[str] = None

        # 1. Type field from oxide/carbon hooks
        if _DMG_TYPE_RE.search(msg_type) and player:
            victim = player

        # 2. Username field + damage keywords in message
        elif player and _DMG_MSG_RE.search(trigger):
            victim = player

        # 3. Log-line pattern: "PlayerName received X damage"
        if victim is None:
            m = _DMG_VICTIM_RE.match(trigger)
            if m:
                victim = m.group(1).strip()

        if victim:
            bucket = _combat_locks.setdefault(server_id, {})
            # Extend combat lock — will be checked against guild setting at TP time
            # Store expiry as NOW + a generous window; exact duration applied in _handle_tp
            bucket[victim.lower()] = time.time() + 3600  # raw timestamp, trimmed later

        # ── TP trigger: quick-chat events ─────────────────────────────────────
        #
        # Rust RCON can deliver quick-chat events with Type == "quickchat",
        # "quick_chat", or as a plain "Chat" message whose content is the
        # quick-chat slot ID.  We match all three cases and do a substring
        # search so minor extra whitespace / casing never breaks detection.
        is_quickchat = msg_type_lower in ("quickchat", "quick_chat")
        is_chat_qc   = (
            msg_type_lower == "chat" and
            any(qc_id in trigger.lower() for qc_id in _TRIGGER_TO_DIR)
        )

        if (is_quickchat or is_chat_qc) and player and trigger:
            trigger_lower = trigger.strip().lower()

            # 1. Exact match (fastest path)
            direction = _TRIGGER_TO_DIR.get(trigger_lower)

            # 2. Substring match — handles extra whitespace or prefixes
            if direction is None:
                for qc_id, dir_key in _TRIGGER_TO_DIR.items():
                    if qc_id in trigger_lower:
                        direction = dir_key
                        break

            if direction:
                asyncio.create_task(self._handle_tp(server_id, player, direction))

    # ── Combat lock check ─────────────────────────────────────────────────────

    async def _is_combat_locked(self, server_id: str, player: str, guild_id: int) -> tuple[bool, float]:
        """
        Returns (is_locked, seconds_since_last_hit).
        Combat lock duration is fetched from settings.
        """
        cl_secs = await _run(_get_setting_sync, guild_id, "tp_combat_lock", COMBAT_LOCK_DEFAULT)
        if cl_secs <= 0:
            return False, 0.0

        bucket    = _combat_locks.get(server_id, {})
        raw_stamp = bucket.get(player.lower(), 0.0)
        if raw_stamp == 0.0:
            return False, 0.0

        # raw_stamp was set as time.time() + 3600; actual hit_time = raw_stamp - 3600
        hit_time  = raw_stamp - 3600
        elapsed   = time.time() - hit_time
        if elapsed < cl_secs:
            return True, elapsed
        return False, 0.0

    # ── TP cooldown check ─────────────────────────────────────────────────────

    async def _check_cooldown(self, server_id: str, player: str, guild_id: int) -> tuple[bool, float]:
        cd_secs = await _run(_get_setting_sync, guild_id, "tp_cooldown", COOLDOWN_DEFAULT)
        if cd_secs <= 0:
            return False, 0.0

        bucket = _cooldowns.setdefault(server_id, {})
        key    = player.lower()
        now    = time.time()
        expiry = bucket.get(key, 0.0)

        if now < expiry:
            return True, expiry - now

        bucket[key] = now + cd_secs
        return False, 0.0

    # ── Teleport handler ──────────────────────────────────────────────────────

    async def _handle_tp(self, server_id: str, player: str, direction: str) -> None:
        # Guard: ignore if a TP is already pending for this player on this server.
        # (Prevents duplicate fires if the player spams the quick-chat.)
        pending = _pending_tps.setdefault(server_id, set())
        player_key = player.lower()
        if player_key in pending:
            return
        pending.add(player_key)

        try:
            await self._do_tp(server_id, player, direction)
        finally:
            pending.discard(player_key)

    async def _do_tp(self, server_id: str, player: str, direction: str) -> None:
        variants = await _run(_get_tps_for_direction_sync, server_id, direction)
        if not variants:
            return  # No TP points configured for this direction

        srv = await _run(_gs_get_by_id, server_id)
        if not srv:
            return

        guild_id = int(srv.get("guild_id") or 0)

        # ── Combat lock check ─────────────────────────────────────────────────
        locked, elapsed = await self._is_combat_locked(server_id, player, guild_id)
        if locked:
            cl_secs = await _run(_get_setting_sync, guild_id, "tp_combat_lock", COMBAT_LOCK_DEFAULT)
            secs_left = max(0, int(cl_secs - elapsed))
            await _say(srv,
                f"<b><color=#FFA500>[TP]</color></b> "
                f"<color=#FF6B6B>{player}</color> — "
                f"you are <color=#FF0000>combat locked</color> for "
                f"<color=#FFD700>{secs_left}s</color> more!")
            return

        # ── Cooldown check ────────────────────────────────────────────────────
        on_cd, remaining = await self._check_cooldown(server_id, player, guild_id)
        if on_cd:
            secs_left = int(remaining)
            await _say(srv,
                f"<b><color=#FFA500>[TP]</color></b> "
                f"<color=#FF6B6B>{player}</color> — "
                f"cooldown active, try again in "
                f"<color=#FFD700>{secs_left}s</color>.")
            return

        # ── Pick a weighted random variant ────────────────────────────────────
        # Weight 0 excludes a location; higher values make it proportionally
        # more likely to be selected. If every location is disabled, do not TP.
        enabled_variants = [
            item for item in variants if int(item.get("weight", 1) or 0) > 0
        ]
        if not enabled_variants:
            await _say(srv,
                f"<b><color=#FFA500>[TP]</color></b> "
                f"No active locations are configured for {direction}.")
            return

        tp = random.choices(
            enabled_variants,
            weights=[int(item.get("weight", 1) or 0) for item in enabled_variants],
            k=1,
        )[0]
        x, y, z = tp["x"], tp["y"], tp["z"]
        tp_name = _tp_display_label(tp)

        # ── Announce countdown ────────────────────────────────────────────────
        await _say(srv,
            f"<b><color=#FFA500>[TP]</color></b> "
            f"<color=#00BFFF>{player}</color> — "
            f"Teleporting to <color=#FFD700>{tp_name}</color> in "
            f"<color=#00FF00>{TP_COUNTDOWN_SECS}s</color>...")

        await asyncio.sleep(TP_COUNTDOWN_SECS)

        # ── Execute teleport ──────────────────────────────────────────────────
        # Strip any quotes from the player name to match KOTH cog convention
        safe_player = player.replace('"', '').strip()
        cmd = TP_CMD.format(player=safe_player, x=x, y=y, z=z)
        result = await _rcon_srv(srv, cmd)
        log.warning("[TP] teleportpos result for %s → %r  (cmd=%r)", player, result, cmd)

        # Detect failure keywords in the RCON response
        _FAIL = ("error", "unknown", "invalid", "not found", "couldn't", "failed", "no player")
        result_l = (result or "").lower()
        if not result_l or any(kw in result_l for kw in _FAIL):
            await asyncio.sleep(COMMAND_SPACING)
            await _say(srv,
                f"<b><color=#FFA500>[TP]</color></b> "
                f"<color=#FF0000>Teleport failed for {player} — "
                f"check the server console.</color>")
            await _log_tp_event(self.bot, srv, player, direction, tp_name, "failed", result or "RCON returned an empty response")
            return

        await asyncio.sleep(COMMAND_SPACING)
        await _say(srv,
            f"<b><color=#FFA500>[TP]</color></b> "
            f"<color=#00BFFF>{player}</color> — "
            f"Teleported to <color=#FFD700>{tp_name}</color>!")
        await _log_tp_event(self.bot, srv, player, direction, tp_name, "success", f"Coordinates: {x:.2f}, {y:.2f}, {z:.2f}")

    # ── Slash commands ────────────────────────────────────────────────────────

    tp = app_commands.Group(name="tp", description="Custom teleport points")

    @tp.command(name="set", description="Add a TP location — multiple per direction are supported (random selection)")
    @app_commands.describe(
        server="Game server (from game-server list)",
        direction="Compass direction quick-chat slot (N, NE, E, SE, S, SW, W, NW)",
    )
    @app_commands.autocomplete(server=_server_ac, direction=_direction_ac)
    async def cmd_set(self, inter: discord.Interaction, server: str, direction: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)

        direction = direction.upper()
        if direction not in DIRECTIONS:
            return await inter.response.send_message(
                f"❌ Invalid direction **{direction}**. Valid: {', '.join(_DIR_ORDER)}",
                ephemeral=True,
            )

        srv = await _run(_gs_get_by_name, inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'❌ No server named **"{server}"** found. '
                "Use `/game-server add` to register it first.",
                ephemeral=True,
            )

        dir_label = DIRECTION_LABELS[direction]
        server_id = str(srv["server_id"])
        existing  = await _run(_get_tps_for_direction_sync, server_id, direction)
        ex_count  = len(existing)
        ex_note   = (
            f"\n> ⚠️ **{ex_count} location{'s' if ex_count != 1 else ''} already set** "
            f"for {dir_label}. The new one will be added as an additional variant."
        ) if ex_count else ""

        # Check if this admin is already linked so we can tell them in the UI
        linked_ign = await _run(_get_linked_ign_sync, inter.user.id)
        ign_note = (
            f"\nYour linked IGN **{linked_ign}** will be used automatically — "
            f"just enter the location name."
        ) if linked_ign else (
            "\nYou are not linked — you will be asked for your IGN as well."
        )

        embed = discord.Embed(
            title=f"Add TP Location — {server} / {dir_label} ({direction})",
            description=(
                f"**Step 1 —** Go in-game and stand at the exact spot you want "
                f"**{dir_label}** to teleport players to.\n\n"
                f"**Step 2 —** Click **📍 Get My Position** below."
                f"{ign_note}"
                f"{ex_note}"
            ),
            color=EMBED_INFO,
        )
        embed.add_field(name="Server",        value=f"**{server}**",                inline=True)
        embed.add_field(name="Direction",     value=f"{dir_label} ({direction})",   inline=True)
        embed.add_field(name="Quick-Chat ID", value=f"`{DIRECTIONS[direction]}`",   inline=True)
        if ex_count:
            embed.add_field(name="Existing Variants", value=str(ex_count), inline=True)
        embed.set_footer(text="Panel expires in 5 minutes")
        embed.timestamp = discord.utils.utcnow()

        view = SetTpPanel(srv=srv, server_name=server, direction=direction)
        await inter.response.send_message(embed=embed, view=view, ephemeral=True)

    @tp.command(name="setweight", description="Set how often a TP location is selected (0 disables it)")
    @app_commands.describe(
        server="Game server",
        direction="Direction containing the TP location",
        variant="Variant number shown by /tp list",
        weight="Selection weight: 0 disables, 1 is normal, higher is more likely (max 1000)",
    )
    @app_commands.autocomplete(server=_server_ac, direction=_direction_ac)
    async def cmd_setweight(
        self, inter: discord.Interaction, server: str, direction: str,
        variant: app_commands.Range[int, 1, 10],
        weight: app_commands.Range[int, 0, 1000],
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)

        direction = direction.upper()
        if direction not in DIRECTIONS:
            return await inter.response.send_message(
                f"❌ Invalid direction **{direction}**.", ephemeral=True
            )

        srv = await _run(_gs_get_by_name, inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'❌ No server named "{server}" found.', ephemeral=True
            )

        variants = await _run(_get_tps_for_direction_sync, str(srv["server_id"]), direction)
        if variant > len(variants):
            return await inter.response.send_message(
                f"❌ Variant **#{variant}** does not exist. "
                f"There are **{len(variants)}** locations for {direction}.",
                ephemeral=True,
            )

        selected = variants[variant - 1]
        await _run(_set_tp_weight_sync, int(selected["id"]), int(weight))
        location_name = _tp_display_label(selected)
        if weight == 0:
            result = "disabled and will never be selected"
        elif weight == 1:
            result = "set to normal selection chance"
        else:
            result = f"set to weight **{weight}** (relative selection chance)"

        await inter.response.send_message(
            f"✅ **{location_name}** (variant #{variant}, {direction}) on **{server}** "
            f"has been {result}. Use `/tp list` to view all weights.",
            ephemeral=True,
        )

    @tp.command(name="setlogchannel", description="Set the separate Discord channel for teleport logs")
    @app_commands.describe(channel="Channel where successful and failed teleports will be logged")
    async def cmd_setlogchannel(self, inter: discord.Interaction, channel: discord.TextChannel) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        await _run(_set_setting_sync, inter.guild.id, "tp_log_channel", channel.id)
        await inter.response.send_message(f"✅ TP logs will be sent to {channel.mention}. This is separate from your other bot logs.", ephemeral=True)

    @tp.command(name="setcooldown", description="Set TP cooldown between uses per player (admin only)")
    @app_commands.describe(seconds="Seconds between teleports per player (0 = no cooldown)")
    async def cmd_setcooldown(self, inter: discord.Interaction, seconds: int) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        if seconds < 0:
            return await inter.response.send_message("❌ Cannot be negative.", ephemeral=True)

        await _run(_set_setting_sync, inter.guild.id, "tp_cooldown", max(0, seconds))
        msg = (
            "✅ TP cooldown **disabled** — players can teleport any time."
            if seconds == 0 else
            f"✅ TP cooldown set to **{seconds} seconds** per player."
        )
        await inter.response.send_message(msg, ephemeral=True)

    @tp.command(name="setcombatlock", description="Block TP after a player takes damage (admin only)")
    @app_commands.describe(seconds="How long (seconds) after taking damage TP is blocked (0 = off)")
    async def cmd_setcombatlock(self, inter: discord.Interaction, seconds: int) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        if seconds < 0:
            return await inter.response.send_message("❌ Cannot be negative.", ephemeral=True)

        await _run(_set_setting_sync, inter.guild.id, "tp_combat_lock", max(0, seconds))
        msg = (
            "✅ Combat lock **disabled** — players can TP even while in combat."
            if seconds == 0 else
            f"✅ Combat lock set to **{seconds} seconds** after taking damage."
        )
        await inter.response.send_message(msg, ephemeral=True)

    @tp.command(name="delete", description="Remove a TP location (or all variants for a direction)")
    @app_commands.describe(server="Game server", direction="Compass direction to remove")
    @app_commands.autocomplete(server=_server_ac, direction=_direction_ac)
    async def cmd_delete(self, inter: discord.Interaction, server: str, direction: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)

        direction = direction.upper()
        if direction not in DIRECTIONS:
            return await inter.response.send_message(
                f"❌ Invalid direction **{direction}**.", ephemeral=True
            )

        srv = await _run(_gs_get_by_name, inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'❌ No server named **"{server}"** found.', ephemeral=True
            )

        server_id = str(srv["server_id"])
        variants  = await _run(_get_tps_for_direction_sync, server_id, direction)
        dir_label = DIRECTION_LABELS[direction]

        if not variants:
            return await inter.response.send_message(
                f"❌ No TP locations saved for **{dir_label} ({direction})** on **{server}**.",
                ephemeral=True,
            )

        if len(variants) == 1:
            await _run(_delete_tp_by_id_sync, variants[0]["id"])
            name = _tp_display_label(variants[0])
            return await inter.response.send_message(
                f"✅ Deleted **{name}** ({dir_label} {direction}) from **{server}**.",
                ephemeral=True,
            )

        # Multiple variants — let admin pick
        embed = discord.Embed(
            title=f"🗑️ Delete TP Location — {dir_label} ({direction})",
            description=f"**{len(variants)} locations** saved for this direction. Which one should be removed?",
            color=EMBED_ERR,
        )
        for i, tp in enumerate(variants):
            name = _tp_display_label(tp)
            embed.add_field(
                name=f"#{i+1} — {name}",
                value=f"`X: {tp['x']:.1f}  Y: {tp['y']:.1f}  Z: {tp['z']:.1f}`",
                inline=True,
            )
        embed.timestamp = discord.utils.utcnow()

        view = DeleteVariantView(variants=variants, server_name=server)
        await inter.response.send_message(embed=embed, view=view, ephemeral=True)

    @tp.command(name="list", description="List all saved TP locations and variants")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_list(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)

        srv = await _run(_gs_get_by_name, inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'❌ No server named **"{server}"** found.', ephemeral=True
            )

        await inter.response.defer(ephemeral=True)
        server_id = str(srv["server_id"])
        all_tps   = await _run(_get_all_tps_sync, server_id)

        if not all_tps:
            return await inter.followup.send(
                f"No TP locations saved for **{server}**. Use `/tp set` to add some.",
                ephemeral=True,
            )

        guild_id = inter.guild.id
        cd_secs  = await _run(_get_setting_sync, guild_id, "tp_cooldown", COOLDOWN_DEFAULT)
        cl_secs  = await _run(_get_setting_sync, guild_id, "tp_combat_lock", COMBAT_LOCK_DEFAULT)

        # Group by direction
        by_dir: dict[str, list[dict]] = {}
        for tp in all_tps:
            by_dir.setdefault(tp["direction"], []).append(tp)

        embed = discord.Embed(
            title=f"📍 TP Locations — {server}",
            description=(
                f"**Cooldown:** `{cd_secs}s` per player  •  "
                f"**Combat Lock:** `{'Off' if cl_secs <= 0 else str(cl_secs) + 's'}` after damage  •  "
                f"**Countdown:** `{TP_COUNTDOWN_SECS}s` before teleport\n"
                f"Locations use weighted random selection. **Weight 0 = disabled**; "
                f"higher weights are selected more often. Maximum **10 locations per direction**. Use `/tp setweight` to change a variant."
            ),
            color=EMBED_INFO,
        )

        # Build variant index for buttons
        tagged_tps: list[dict] = []
        variant_counts: dict[str, int] = {d: len(v) for d, v in by_dir.items()}

        for direction in _DIR_ORDER:
            variants = by_dir.get(direction, [])
            if not variants:
                continue
            dir_label = DIRECTION_LABELS.get(direction, direction)
            lines = []
            for i, tp in enumerate(variants):
                name = _tp_display_label(tp)
                weight = int(tp.get("weight", 1) or 0)
                weight_text = "DISABLED" if weight <= 0 else f"weight {weight}"
                lines.append(f"**#{i+1}** {name} — `{weight_text}`")
                tp_copy = dict(tp)
                tp_copy["_var_idx"] = i + 1
                tagged_tps.append(tp_copy)
            embed.add_field(
                name=f"{direction} — {dir_label}  ({len(variants)} variant{'s' if len(variants)!=1 else ''})",
                value="\n".join(lines) + f"\nTrigger: `{DIRECTIONS.get(direction, '?')}`",
                inline=False,
            )

        embed.set_footer(text="📍 buttons let you check a live player's position vs. saved coords")
        embed.timestamp = discord.utils.utcnow()

        view = TpListView(srv=srv, tps=tagged_tps[:25], variant_counts=variant_counts)
        await inter.followup.send(embed=embed, view=view, ephemeral=True)

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ) -> None:
        import traceback
        cause = getattr(error, "original", error)
        tb    = "".join(traceback.format_exception(type(cause), cause, cause.__traceback__))
        msg   = f"❌ `{type(cause).__name__}: {cause}`\n```\n{tb[-1500:]}\n```"
        try:
            if inter.response.is_done():
                await inter.followup.send(msg, ephemeral=True)
            else:
                await inter.response.send_message(msg, ephemeral=True)
        except Exception:
            pass


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(TpCog(bot))