# cogs/zones.py — Custom Zone Manager
#
# /zones create  — create a zone at the linked player's current position
# /zones view    — list all zones or show details for a specific zone
# /zones edit    — edit a zone property (with position via printpos)
# /zones remove  — permanently delete a zone
#
# Requires: DB_PATH from db.py
# Self-contained — no dependency on koth.py

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Any, Dict, List, Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from cogs.game_servers import send_rcon_command
from config import THEME_COLOR

log = logging.getLogger("zones")

BRAND_COLOR = THEME_COLOR


# ── RCON helpers ──────────────────────────────────────────────────────────────

async def _rcon_send(rcon, command: str, timeout: float = 10.0) -> str:
    """Try every common RCON method name until one works."""
    last_exc: Optional[Exception] = None
    for name in ("send_command", "execute", "run_command", "run", "send"):
        fn = getattr(rcon, name, None)
        if not callable(fn):
            continue
        try:
            sig_timeout = False
            import inspect
            try:
                sig = inspect.signature(fn)
                sig_timeout = "timeout" in sig.parameters
            except (ValueError, TypeError):
                pass
            result = await (fn(command, timeout=timeout) if sig_timeout else fn(command))
            return result or ""
        except Exception as exc:
            last_exc = exc
    raise last_exc or RuntimeError(f"No callable RCON method found on {type(rcon).__name__}")


async def _send_rcon(bot, server_id: str, command: str) -> tuple[bool, str]:
    """
    Send an RCON command using direct per-server credentials from game_servers.
    server_id is the server_id column value (not the server name).
    """
    try:
        key_column = await _game_server_key_column()
        row = await _fetchone(
            f"SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE {key_column}=? LIMIT 1",
            (server_id,),
        )
        if not row:
            return False, (
                f"No game server found with server_id={server_id!r}. "
                "Make sure the server is registered via /game-server add."
            )
        result = await send_rcon_command(
            str(row["rcon_host"]), int(row["rcon_port"]), str(row["rcon_password"]),
            command, timeout=12.0,
        )
        return True, result
    except Exception as exc:
        log.warning("[zones] RCON error for command %r: %s", command, exc)
        return False, str(exc)


async def _get_player_position(bot, server_id: str, gamertag: str, timeout: float = 12) -> Dict[str, float]:
    """
    Fetch a player's XYZ position using per-server RCON credentials from game_servers.
    Uses a multi-strategy approach: playerlist JSON → global.players → printpos/getpos/etc.
    server_id is the server_id column value from game_servers.
    """
    key_column = await _game_server_key_column()
    row = await _fetchone(
        f"SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE {key_column}=? LIMIT 1",
        (server_id,),
    )
    if not row:
        raise RuntimeError(
            f"No game server found with server_id={server_id!r}. "
            "Make sure the server is registered via /game-server add."
        )

    host = str(row["rcon_host"])
    port = int(row["rcon_port"])
    pwd  = str(row["rcon_password"])

    async def _rcon(cmd: str) -> Optional[str]:
        try:
            return await asyncio.wait_for(
                send_rcon_command(host, port, pwd, cmd, min(timeout, 8.0)),
                timeout=timeout,
            )
        except Exception:
            return None

    name_lower = gamertag.lower()

    # 1. playerlist JSON
    raw = await _rcon("playerlist")
    if raw:
        try:
            players = json.loads(raw)
            if isinstance(players, list):
                for p in players:
                    if (p.get("DisplayName") or p.get("name") or "").lower() == name_lower:
                        pos = p.get("Position") or p.get("position")
                        if isinstance(pos, dict):
                            return {"x": float(pos["x"]), "y": float(pos["y"]), "z": float(pos["z"])}
                        if isinstance(pos, str):
                            nums = re.findall(r"-?\d+\.?\d*", pos)
                            if len(nums) >= 3:
                                return {"x": float(nums[0]), "y": float(nums[1]), "z": float(nums[2])}
        except Exception:
            pass

    # 2. global.players semicolon table
    raw = await _rcon("global.players")
    if raw:
        for line in raw.splitlines():
            parts = [p.strip() for p in line.split(";")]
            if len(parts) >= 6 and parts[1].lower() == name_lower:
                nums = re.findall(r"-?\d+\.?\d*", parts[5])
                if len(nums) >= 3:
                    return {"x": float(nums[0]), "y": float(nums[1]), "z": float(nums[2])}

    # 3. printpos / getpos / o.pos
    for cmd in (
        f'global.printpos "{gamertag}"',
        f"printpos {gamertag}",
        f"getpos {gamertag}",
        f"o.pos {gamertag}",
    ):
        raw = await _rcon(cmd)
        if not raw:
            continue
        for line in raw.splitlines():
            if gamertag.lower() not in line.lower() and cmd.startswith("printpos"):
                continue
            nums = re.findall(r"-?\d+(?:\.\d+)?", line)
            if len(nums) >= 3:
                return {"x": float(nums[0]), "y": float(nums[1]), "z": float(nums[2])}

    raise TimeoutError(
        f"Could not get position for **{gamertag}**.\n"
        "Make sure you are **online in-game**, standing still, and try again."
    )


# ── DB helpers ────────────────────────────────────────────────────────────────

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


async def _init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS custom_zones (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id        INTEGER NOT NULL,
                server_id       TEXT    NOT NULL,
                zone_name       TEXT    NOT NULL,
                position        TEXT    NOT NULL,
                rotation        INTEGER NOT NULL DEFAULT 0,
                shape           TEXT    NOT NULL,
                size            TEXT    NOT NULL,
                enable_pvp      INTEGER NOT NULL DEFAULT 0,
                enable_npc_dmg  INTEGER NOT NULL DEFAULT 0,
                radiation_dmg   INTEGER NOT NULL DEFAULT 0,
                allow_bld_dmg   INTEGER NOT NULL DEFAULT 0,
                allow_bld       INTEGER NOT NULL DEFAULT 0,
                created_by      INTEGER NOT NULL DEFAULT 0,
                created_at      INTEGER NOT NULL DEFAULT 0,
                UNIQUE(guild_id, server_id, zone_name)
            )
        """)
        await db.commit()


async def _fetchone(q: str, p=()) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchone()


async def _fetchall(q: str, p=()) -> List[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchall()


async def _execute(q: str, p=()) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(q, p)
        await db.commit()


# ── DB accessors ──────────────────────────────────────────────────────────────

async def _get_server(guild_id: int, name: str) -> Optional[aiosqlite.Row]:
    return await _fetchone(
        "SELECT * FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
        (guild_id, name),
    )


async def _get_linked_gamertag(guild_id: int, server_id: str, discord_id: int) -> Optional[str]:
    """Return the in-game gamertag for a linked Discord user on this server."""
    # Some existing databases were created with the older guild-wide
    # player_links schema.  Do not reference server_id unless it is present;
    # the link cog's migration may leave that legacy schema in place.
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("PRAGMA table_info(player_links)")
        columns = {row[1] for row in await cur.fetchall()}
    if "server_id" in columns:
        row = await _fetchone(
            "SELECT gamer_tag FROM player_links "
            "WHERE guild_id=? AND (server_id=? OR server_id='' OR server_id IS NULL) "
            "AND discord_id=? LIMIT 1",
            (guild_id, server_id, discord_id),
        )
    else:
        row = await _fetchone(
            "SELECT gamer_tag FROM player_links "
            "WHERE guild_id=? AND discord_id=? LIMIT 1",
            (guild_id, discord_id),
        )
    return str(row["gamer_tag"]) if row else None


async def _get_zone(guild_id: int, server_id: str, zone_name: str) -> Optional[aiosqlite.Row]:
    return await _fetchone(
        "SELECT * FROM custom_zones WHERE guild_id=? AND server_id=? AND zone_name=? LIMIT 1",
        (guild_id, server_id, zone_name),
    )


async def _list_zones(guild_id: int, server_id: str) -> List[aiosqlite.Row]:
    return await _fetchall(
        "SELECT * FROM custom_zones WHERE guild_id=? AND server_id=? ORDER BY zone_name",
        (guild_id, server_id),
    )


# ── Permission helpers ────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


async def _has_admin_role(inter: discord.Interaction, server_row: aiosqlite.Row) -> bool:
    """Check Discord admin OR the server-configured admin role."""
    if _is_admin(inter):
        return True
    # The admin role is stored in server_roles, not game_servers.  The old
    # implementation looked for admin_role_id on the server row, which made
    # configured admins fail with Discord's generic command error path.
    server_id = _server_key(server_row)
    role_row = await _fetchone(
        "SELECT admin_role FROM server_roles WHERE guild_id=? AND server_id=? LIMIT 1",
        (inter.guild.id, server_id),
    )
    admin_role_id = role_row["admin_role"] if role_row else None
    if admin_role_id and isinstance(inter.user, discord.Member):
        try:
            admin_role_id = int(admin_role_id)
        except (TypeError, ValueError):
            return False
        return any(r.id == admin_role_id for r in inter.user.roles)
    return False


# ── Embed builders ────────────────────────────────────────────────────────────

def _err(title: str, desc: str = "") -> discord.Embed:
    return discord.Embed(title=f"❌  {title}", description=desc, color=0xFF4444)


def _ok(title: str, desc: str = "") -> discord.Embed:
    return discord.Embed(title=f"✅  {title}", description=desc, color=BRAND_COLOR)


def _info(title: str, desc: str = "") -> discord.Embed:
    return discord.Embed(title=title, description=desc, color=BRAND_COLOR)


# ── Autocomplete helpers ──────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    rows = await _fetchall(
        "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (inter.guild.id, f"%{current}%"),
    )
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


async def _zone_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    server_name = inter.namespace.server
    if not server_name:
        return []
    server = await _get_server(inter.guild.id, server_name)
    if not server:
        return []
    rows = await _fetchall(
        "SELECT zone_name FROM custom_zones"
        " WHERE guild_id=? AND server_id=? AND zone_name LIKE ? ORDER BY zone_name LIMIT 25",
        (inter.guild.id, _server_key(server), f"%{current}%"),
    )
    return [app_commands.Choice(name=r["zone_name"], value=r["zone_name"]) for r in rows]


# ── Size parsing / formatting ─────────────────────────────────────────────────

def _parse_size(shape: str, size_input: str) -> tuple[bool, str, str]:
    """Returns (valid, size_string_for_rcon, error_message)."""
    if shape == "Box":
        parts = [p.strip() for p in size_input.split(",")]
        if len(parts) != 3:
            return False, "", 'Box size must be **"width,height,length"** e.g. `100,50,100`'
        try:
            w, h, length = float(parts[0]), float(parts[1]), float(parts[2])
        except ValueError:
            return False, "", "Box size values must be numbers."
        return True, f"({w},{h},{length})", ""
    else:
        try:
            r = float(size_input.strip())
        except ValueError:
            return False, "", "Sphere radius must be a number."
        return True, str(r), ""


# ── Cog ───────────────────────────────────────────────────────────────────────

class ZonesCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        await _init_db()
        log.info("[zones] Cog loaded — DB initialised.")

    zones = app_commands.Group(
        name="zones",
        description="Manage custom zones on your game server",
        guild_only=True,
    )

    # ── /zones create ─────────────────────────────────────────────────────────

    @zones.command(name="create", description="Create a custom zone at your current in-game position")
    @app_commands.describe(
        server="Name of the game server",
        zone_name="Unique name for the zone",
        shape="Zone shape",
        size='Box: "width,height,length" | Sphere: "radius"',
        enable_pvp="Allow players to damage other players?",
        enable_npc_damage="Allow NPCs to damage players?",
        allow_building_damage="Allow players to damage buildings?",
        allow_building="Allow players to build inside the zone?",
        rotation="Yaw rotation in degrees (0–360)",
        radiation_damage="Radiation damage per server tick (0–500)",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.choices(shape=[
        app_commands.Choice(name="Box",    value="Box"),
        app_commands.Choice(name="Sphere", value="Sphere"),
    ])
    async def create(
        self,
        inter: discord.Interaction,
        server: str,
        zone_name: str,
        shape: str,
        size: str,
        enable_pvp: bool,
        enable_npc_damage: bool,
        allow_building_damage: bool,
        allow_building: bool,
        rotation: Optional[int] = 0,
        radiation_damage: Optional[int] = 0,
    ):
        await inter.response.defer()

        server_row = await _get_server(inter.guild.id, server)
        if not server_row:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'))

        if not await _has_admin_role(inter, server_row):
            return await inter.followup.send(embed=_err("Permission Denied",
                "You need the admin role or Discord Administrator to create zones."))

        server_id = _server_key(server_row)
        gamertag = await _get_linked_gamertag(inter.guild.id, server_id, inter.user.id)
        if not gamertag:
            return await inter.followup.send(embed=_err("Not Linked",
                "You must be linked to this server first. Use `/link` to link your account."))

        valid, size_str, size_err = _parse_size(shape, size)
        if not valid:
            return await inter.followup.send(embed=_err("Invalid Size", size_err))

        rotation = max(0, min(360, rotation or 0))
        radiation_damage = max(0, min(500, radiation_damage or 0))

        await inter.followup.send(embed=_info(
            "Fetching Position…",
            f"Sending `printpos` for **{gamertag}** — make sure you are online in the game."
        ))

        try:
            coords: Dict[str, float] = await _get_player_position(
                self.bot, server_id, gamertag, timeout=12
            )
        except Exception as exc:
            log.warning("[zones create] Position fetch failed for %s: %s", gamertag, exc)
            return await inter.edit_original_response(embed=_err(
                "Position Fetch Failed",
                f"Could not get your in-game position.\n> {exc}\n\nMake sure you are online on the server."
            ))

        x, y, z = coords["x"], coords["y"], coords["z"]
        pos_str = f"({x:.1f},{y:.1f},{z:.1f})"

        pvp_i     = 1 if enable_pvp else 0
        npc_i     = 1 if enable_npc_damage else 0
        bld_dmg_i = 1 if allow_building_damage else 0
        bld_i     = 1 if allow_building else 0

        rcon_cmd = (
            f'zones.createcustomzone "{zone_name}" {pos_str} {rotation} '
            f'{shape} {size_str} {pvp_i} {npc_i} {radiation_damage} {bld_dmg_i} {bld_i}'
        )
        log.info("[zones create] %s", rcon_cmd)
        ok, rcon_err = await _send_rcon(self.bot, server_id, rcon_cmd)
        if not ok:
            return await inter.edit_original_response(embed=_err(
                "RCON Error", f"Zone command sent but RCON reported: `{rcon_err}`"
            ))

        await _execute(
            """
            INSERT INTO custom_zones
                (guild_id, server_id, zone_name, position, rotation, shape, size,
                 enable_pvp, enable_npc_dmg, radiation_dmg, allow_bld_dmg, allow_bld,
                 created_by, created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(guild_id, server_id, zone_name) DO UPDATE SET
                position=excluded.position, rotation=excluded.rotation,
                shape=excluded.shape, size=excluded.size,
                enable_pvp=excluded.enable_pvp, enable_npc_dmg=excluded.enable_npc_dmg,
                radiation_dmg=excluded.radiation_dmg, allow_bld_dmg=excluded.allow_bld_dmg,
                allow_bld=excluded.allow_bld
            """,
            (
                inter.guild.id, server_id, zone_name,
                pos_str, rotation, shape, size,
                pvp_i, npc_i, radiation_damage, bld_dmg_i, bld_i,
                inter.user.id, int(time.time()),
            ),
        )

        e = _ok("Zone Created", f'Zone **"{zone_name}"** has been created at your position.')
        e.add_field(name="Position",          value=pos_str,                     inline=True)
        e.add_field(name="Shape",             value=shape,                       inline=True)
        e.add_field(name="Size",              value=size,                        inline=True)
        e.add_field(name="Rotation",          value=f"{rotation}°",              inline=True)
        e.add_field(name="PvP",               value="Yes" if pvp_i else "No",    inline=True)
        e.add_field(name="NPC Damage",        value="Yes" if npc_i else "No",    inline=True)
        e.add_field(name="Radiation",         value=str(radiation_damage),        inline=True)
        e.add_field(name="Building Damage",   value="Yes" if bld_dmg_i else "No", inline=True)
        e.add_field(name="Building Allowed",  value="Yes" if bld_i else "No",    inline=True)
        e.set_footer(text=f"Created by {inter.user.display_name}")
        e.timestamp = discord.utils.utcnow()
        await inter.edit_original_response(embed=e)

    # ── /zones view ───────────────────────────────────────────────────────────

    @zones.command(name="view", description="View all zones or details for a specific zone")
    @app_commands.describe(
        server="Name of the game server",
        zone_name="(Optional) Specific zone to inspect",
    )
    @app_commands.autocomplete(server=_server_autocomplete, zone_name=_zone_autocomplete)
    async def view(
        self,
        inter: discord.Interaction,
        server: str,
        zone_name: Optional[str] = None,
    ):
        await inter.response.defer()

        server_row = await _get_server(inter.guild.id, server)
        if not server_row:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'))

        server_id = _server_key(server_row)

        if zone_name:
            zone = await _get_zone(inter.guild.id, server_id, zone_name)
            if not zone:
                return await inter.followup.send(embed=_err("Zone Not Found",
                    f'No zone named **"{zone_name}"** exists on **{server}**.'))

            e = _info(f"Zone Details: {zone['zone_name']}", f"Server: **{server}**")
            e.add_field(name="Position",         value=zone["position"],                          inline=True)
            e.add_field(name="Shape",            value=zone["shape"],                             inline=True)
            e.add_field(name="Size",             value=zone["size"],                              inline=True)
            e.add_field(name="Rotation",         value=f"{zone['rotation']}°",                   inline=True)
            e.add_field(name="PvP",              value="Yes" if zone["enable_pvp"] else "No",     inline=True)
            e.add_field(name="NPC Damage",       value="Yes" if zone["enable_npc_dmg"] else "No", inline=True)
            e.add_field(name="Radiation",        value=str(zone["radiation_dmg"]),                inline=True)
            e.add_field(name="Building Damage",  value="Yes" if zone["allow_bld_dmg"] else "No", inline=True)
            e.add_field(name="Building Allowed", value="Yes" if zone["allow_bld"] else "No",     inline=True)
            if zone["created_by"]:
                e.add_field(name="Created By",   value=f"<@{zone['created_by']}>",               inline=True)
            if zone["created_at"]:
                e.add_field(
                    name="Created At",
                    value=f"<t:{zone['created_at']}:f>",
                    inline=True,
                )
            e.set_footer(text=f"Server: {server}")
            e.timestamp = discord.utils.utcnow()
            return await inter.followup.send(embed=e)

        zones_list = await _list_zones(inter.guild.id, server_id)
        e = _info(f"Custom Zones — {server}", f"Total zones: **{len(zones_list)}**")
        if not zones_list:
            e.description = "No custom zones have been created yet on this server."
        else:
            lines: List[str] = []
            for z in zones_list[:20]:
                pvp_icon = "⚔️" if z["enable_pvp"] else "🛡️"
                rad_icon = "☢️" if z["radiation_dmg"] > 0 else ""
                lines.append(f"{pvp_icon} **{z['zone_name']}** — {z['shape']} {rad_icon}")
            e.add_field(name="Zones", value="\n".join(lines), inline=False)
            if len(zones_list) > 20:
                e.add_field(name="Note", value=f"Showing first 20 of {len(zones_list)} zones.", inline=False)
        e.add_field(
            name="Legend",
            value="⚔️ PvP On  |  🛡️ PvP Off  |  ☢️ Radiation",
            inline=False,
        )
        e.set_footer(text=f"Use /zones view server:{server} zone_name:<name> for details")
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)

    # ── /zones edit ───────────────────────────────────────────────────────────

    @zones.command(name="edit", description="Edit a property of an existing zone")
    @app_commands.describe(
        server="Name of the game server",
        zone_name="Name of the zone to edit",
        property="Property to change",
        value='New value for the property',
    )
    @app_commands.autocomplete(server=_server_autocomplete, zone_name=_zone_autocomplete)
    @app_commands.choices(property=[
        app_commands.Choice(name="Enable/Disable Zone",  value="enabled"),
        app_commands.Choice(name="Position (use printpos)", value="position"),
        app_commands.Choice(name="Rotation",             value="rotation"),
        app_commands.Choice(name="Shape",                value="type"),
        app_commands.Choice(name="Size",                 value="size"),
        app_commands.Choice(name="Allow PvP Damage",     value="allowpvpdamage"),
        app_commands.Choice(name="Allow NPC Damage",     value="allownpcdamage"),
        app_commands.Choice(name="Radiation Damage",     value="radiationdamage"),
        app_commands.Choice(name="Allow Building Damage",value="allowbuildingdamage"),
        app_commands.Choice(name="Allow Building",       value="allowbuilding"),
        app_commands.Choice(name="Show Area",            value="showarea"),
        app_commands.Choice(name="Area Color (R,G,B)",   value="color"),
        app_commands.Choice(name="Show Chat Message",    value="showchatmessage"),
        app_commands.Choice(name="Enter Message",        value="entermessage"),
        app_commands.Choice(name="Leave Message",        value="leavemessage"),
    ])
    async def edit(
        self,
        inter: discord.Interaction,
        server: str,
        zone_name: str,
        property: str,
        value: str,
    ):
        await inter.response.defer()

        server_row = await _get_server(inter.guild.id, server)
        if not server_row:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'))

        if not await _has_admin_role(inter, server_row):
            return await inter.followup.send(embed=_err("Permission Denied",
                "You need the admin role or Discord Administrator to edit zones."))

        server_id = _server_key(server_row)
        zone = await _get_zone(inter.guild.id, server_id, zone_name)
        if not zone:
            return await inter.followup.send(embed=_err("Zone Not Found",
                f'No zone named **"{zone_name}"** on **{server}**.'))

        if property == "position":
            gamertag = await _get_linked_gamertag(inter.guild.id, server_id, inter.user.id)
            if not gamertag:
                return await inter.followup.send(embed=_err("Not Linked",
                    "Link your account with `/link` to use position-based editing."))

            await inter.followup.send(embed=_info(
                "Fetching Position…",
                f"Sending `printpos` for **{gamertag}** — make sure you are in-game."
            ))

            try:
                coords = await _get_player_position(self.bot, server_id, gamertag, timeout=12)
            except Exception as exc:
                return await inter.edit_original_response(embed=_err(
                    "Position Fetch Failed", f"> {exc}"
                ))
            x, y, z = coords["x"], coords["y"], coords["z"]
            value = f"({x:.1f},{y:.1f},{z:.1f})"

        bool_props = {"enabled", "allowpvpdamage", "allownpcdamage",
                      "allowbuildingdamage", "allowbuilding", "showarea", "showchatmessage"}
        num_props  = {"rotation", "radiationdamage"}

        if property in bool_props and value not in ("0", "1"):
            return await inter.followup.send(embed=_err("Invalid Value", "Value must be `0` or `1`."))

        if property in num_props:
            try:
                float(value)
            except ValueError:
                return await inter.followup.send(embed=_err("Invalid Value", "Value must be a number."))

        if property == "type" and value.lower() not in ("box", "sphere"):
            return await inter.followup.send(embed=_err("Invalid Value", 'Shape must be `Box` or `Sphere`.'))

        if property == "color":
            import re as _re
            if not _re.match(r"^\(\d+,\d+,\d+\)$", value):
                hex_m = _re.fullmatch(r"#?([0-9A-Fa-f]{3}|[0-9A-Fa-f]{6})", value)
                if not hex_m:
                    return await inter.followup.send(embed=_err("Invalid Color",
                        "Provide `(R,G,B)` (0–255 each) or a hex code like `#FF4400`."))
                h = hex_m.group(1)
                if len(h) == 3:
                    h = "".join(c * 2 for c in h)
                r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
                value = f"({r},{g},{b})"

        rcon_cmd = f'zones.editcustomzone "{zone_name}" "{property}" "{value}"'
        log.info("[zones edit] %s", rcon_cmd)
        await _send_rcon(self.bot, server_id, rcon_cmd)

        col_map: Dict[str, str] = {
            "allowpvpdamage":    "enable_pvp",
            "allownpcdamage":    "enable_npc_dmg",
            "radiationdamage":   "radiation_dmg",
            "allowbuildingdamage": "allow_bld_dmg",
            "allowbuilding":     "allow_bld",
            "rotation":          "rotation",
            "position":          "position",
        }
        if property in col_map:
            col = col_map[property]
            await _execute(
                f"UPDATE custom_zones SET {col}=? WHERE guild_id=? AND server_id=? AND zone_name=?",
                (value, inter.guild.id, server_id, zone_name),
            )

        e = _ok("Zone Updated", f'**"{zone_name}"** has been updated.')
        e.add_field(name="Property", value=property, inline=True)
        e.add_field(name="New Value", value=value,    inline=True)
        if property in {"showarea", "color", "showchatmessage", "entermessage", "leavemessage"}:
            e.add_field(
                name="Note",
                value="Visual settings are applied live on the server but not tracked in the bot database.",
                inline=False,
            )
        e.set_footer(text=f"Modified by {inter.user.display_name}")
        e.timestamp = discord.utils.utcnow()

        if property == "position":
            await inter.edit_original_response(embed=e)
        else:
            await inter.followup.send(embed=e)

    # ── /zones remove ─────────────────────────────────────────────────────────

    @zones.command(name="remove", description="Permanently remove a custom zone from the server")
    @app_commands.describe(
        server="Name of the game server",
        zone_name="Name of the zone to remove",
        confirm="You must set this to True — this cannot be undone",
    )
    @app_commands.autocomplete(server=_server_autocomplete, zone_name=_zone_autocomplete)
    async def remove(
        self,
        inter: discord.Interaction,
        server: str,
        zone_name: str,
        confirm: bool,
    ):
        await inter.response.defer()

        server_row = await _get_server(inter.guild.id, server)
        if not server_row:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'))

        if not await _has_admin_role(inter, server_row):
            return await inter.followup.send(embed=_err("Permission Denied",
                "You need the admin role or Discord Administrator to remove zones."))

        if not confirm:
            return await inter.followup.send(embed=_err("Removal Cancelled",
                "Set `confirm` to **True** to permanently delete this zone."))

        server_id = _server_key(server_row)
        zone = await _get_zone(inter.guild.id, server_id, zone_name)
        if not zone:
            return await inter.followup.send(embed=_err("Zone Not Found",
                f'No zone named **"{zone_name}"** was found on **{server}**.'))

        rcon_cmd = f'zones.deletecustomzone "{zone_name}"'
        log.info("[zones remove] %s", rcon_cmd)
        await _send_rcon(self.bot, server_id, rcon_cmd)

        await _execute(
            "DELETE FROM custom_zones WHERE guild_id=? AND server_id=? AND zone_name=?",
            (inter.guild.id, server_id, zone_name),
        )

        e = _ok("Zone Removed", f'Zone **"{zone_name}"** has been permanently deleted.')
        e.add_field(name="Zone",     value=zone_name,       inline=True)
        e.add_field(name="Shape",    value=zone["shape"],   inline=True)
        e.add_field(name="Position", value=zone["position"], inline=True)
        if zone["created_by"]:
            e.add_field(name="Originally Created By", value=f"<@{zone['created_by']}>", inline=True)
        e.set_footer(text=f"Removed by {inter.user.display_name}")
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(self, inter: discord.Interaction, error: app_commands.AppCommandError):
        log.error("[zones] Command error: %s", error)
        msg = "An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ You don't have permission to use this command."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(ZonesCog(bot))
