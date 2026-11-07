# cogs/kits.py  — SELF-CONTAINED (no external cog imports required)
#
# Slash commands provided:
#   /kits config  — admin: add/remove/enable/disable a kit on a server
#   /kits view    — list all configured kits for a server
#   /kits claim   — player claims a kit (cooldown enforced globally)
#   /kits give    — staff gives a kit to a player (button confirmation)
#   /kits clearup — refresh kit list from server via RCON
#   /kits copy    — copy kit configs from one server to another
#   /kits debug   — admin: dump raw kit state for a server
#
# Servers must be registered in the bot (game_servers table).
# Players must be linked (linked_users table) before claiming.
# Kit state lives in: kit_configs, kit_cooldowns, kit_settings tables.

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Dict, List, Optional, Tuple, Union

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH


# ── Logging ───────────────────────────────────────────────────────────────────

log = logging.getLogger("kits")


# ── Brand constants ───────────────────────────────────────────────────────────

BRAND_COLOR   = 0xFF2400
SUCCESS_COLOR = 0xFF2400
ERROR_COLOR   = 0xFF2400
KIT_ANNOUNCEMENT_DELAY_SECONDS = 3
DUPLICATE_CLAIM_GRACE_MS = 30_000

# ── In-game D11 quick-chat triggers ──────────────────────────────────────────
IN_GAME_TRIGGERS: Dict[str, str] = {
    "I need Wood": "d11_quick_chat_i_need_phrase_format wood",
    "I need Stones": "d11_quick_chat_i_need_phrase_format stones",
    "I need Metal Fragments": "d11_quick_chat_i_need_phrase_format d11_metal_fragments",
    "I need High Quality Metal": "d11_quick_chat_i_need_phrase_format metal.refined",
    "I need Low Grade Fuel": "d11_quick_chat_i_need_phrase_format lowgradefuel",
    "I need Scrap": "d11_quick_chat_i_need_phrase_format scrap",
    "I need Food": "d11_quick_chat_i_need_phrase_format d11_Food",
    "I need Water": "d11_quick_chat_i_need_phrase_format water",
    "I have Scrap": "d11_quick_chat_i_have_phrase_format scrap",
    "I have High Quality Metal": "d11_quick_chat_i_have_phrase_format metal.refined",
    "I have Low Grade Fuel": "d11_quick_chat_i_have_phrase_format lowgradefuel",
    "I have Hatchet": "d11_quick_chat_i_have_phrase_format hatchet",
    "I have Food": "d11_quick_chat_i_have_phrase_format d11_Food",
    "I have Water": "d11_quick_chat_i_have_phrase_format water",
    "I have Pickaxe": "d11_quick_chat_i_have_phrase_format pickaxe",
    "I have Hunting Bow": "d11_quick_chat_i_have_phrase_format bow.hunting",
    "I'm going for Stone": "d11_quick_chat_activities_phrase_format d11_Stone",
    "I'm going for Wood": "d11_quick_chat_activities_phrase_format d11_Wood",
    "I'm going for Metal": "d11_quick_chat_activities_phrase_format d11_Metal",
    "I'm going for Metal Fragments": "d11_quick_chat_activities_phrase_format d11_Metal_Fragments",
    "I'm going for Medicine": "d11_quick_chat_activities_phrase_format d11_Medicine",
    "I'm going for Food": "d11_quick_chat_activities_phrase_format d11_Food",
    "I'm going for Water": "d11_quick_chat_activities_phrase_format d11_Water",
    "I'm going for Scrap": "d11_quick_chat_activities_phrase_format d11_Scrap",
}
TRIGGER_NAME_BY_COMMAND = {value: key for key, value in IN_GAME_TRIGGERS.items()}
TRIGGER_CHOICES = [
    app_commands.Choice(name=short, value=command)
    for short, command in IN_GAME_TRIGGERS.items()
]




# ── Embed helpers ─────────────────────────────────────────────────────────────

def _e(title: str, desc: str = "", color: int = BRAND_COLOR) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=color)
    e.set_thumbnail(url="https://cdn.discordapp.com/banners/1475232515211006003/29b8e465618aa8f6af56a479e3f17e39.webp?size=480")
    return e


def ok_embed(title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=SUCCESS_COLOR)
    e.set_thumbnail(url="https://cdn.discordapp.com/banners/1475232515211006003/29b8e465618aa8f6af56a479e3f17e39.webp?size=480")
    return e


def error_embed(title: str, desc: str = "") -> discord.Embed:
    return discord.Embed(title=f"❌  {title}", description=desc, color=ERROR_COLOR)


# ── Permission helper ─────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    return (
        inter.guild is not None
        and isinstance(inter.user, discord.Member)
        and inter.user.guild_permissions.administrator
    )


# ── DB bootstrap ──────────────────────────────────────────────────────────────

async def _ensure_tables() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(
            """
            CREATE TABLE IF NOT EXISTS kit_settings (
                guild_id     INTEGER NOT NULL,
                server_id    TEXT    NOT NULL,
                kits_enabled INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (guild_id, server_id)
            );

            CREATE TABLE IF NOT EXISTS kit_configs (
                guild_id         INTEGER NOT NULL,
                server_id        TEXT    NOT NULL,
                kit_name         TEXT    NOT NULL,
                cooldown_minutes INTEGER NOT NULL DEFAULT 60,
                vip_only         INTEGER NOT NULL DEFAULT 0,
                custom_role_id   TEXT,
                require_link     INTEGER NOT NULL DEFAULT 1,
                copied_from      TEXT,
                trigger_name     TEXT,
                trigger_command  TEXT,
                created_at       INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, kit_name)
            );

            CREATE TABLE IF NOT EXISTS kit_cooldowns (
                guild_id    INTEGER NOT NULL,
                user_id     TEXT    NOT NULL,
                kit_name    TEXT    NOT NULL,
                server_name TEXT    NOT NULL,
                expires_at  INTEGER NOT NULL,
                claimed_at  INTEGER NOT NULL,
                PRIMARY KEY (guild_id, user_id, kit_name)
            );

            CREATE TABLE IF NOT EXISTS kit_log_channels (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                channel_id TEXT    NOT NULL,
                PRIMARY KEY (guild_id, server_id)
            );
            """
        )
        cur = await db.execute("PRAGMA table_info(kit_configs)")
        existing_columns = {row[1] for row in await cur.fetchall()}
        if "trigger_name" not in existing_columns:
            await db.execute("ALTER TABLE kit_configs ADD COLUMN trigger_name TEXT")
        if "trigger_command" not in existing_columns:
            await db.execute("ALTER TABLE kit_configs ADD COLUMN trigger_command TEXT")
        if "require_link" not in existing_columns:
            # Existing configurations behaved as linked-only, so preserve that
            # behavior when upgrading an older database.
            await db.execute(
                "ALTER TABLE kit_configs ADD COLUMN require_link INTEGER NOT NULL DEFAULT 1"
            )
        await db.commit()


# ── DB helpers ────────────────────────────────────────────────────────────────

async def get_server_row(guild_id: int, name: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
            (guild_id, name),
        )
        return await cur.fetchone()


async def get_server_row_by_id(guild_id: int, server_id: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, server_id),
        )
        return await cur.fetchone()


async def get_all_server_rows(guild_id: int) -> List[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? ORDER BY name",
            (guild_id,),
        )
        return await cur.fetchall()


async def get_all_server_connection_rows() -> List[aiosqlite.Row]:
    """Return all registered servers so the cog can watch their RCON events."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM game_servers ORDER BY guild_id, name")
        return await cur.fetchall()


async def kits_enabled(guild_id: int, server_id: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT kits_enabled FROM kit_settings WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, server_id),
        )
        row = await cur.fetchone()
    return bool(row["kits_enabled"]) if row else True


async def set_kits_enabled(guild_id: int, server_id: str, enabled: bool) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO kit_settings (guild_id, server_id, kits_enabled) VALUES (?,?,?)"
            " ON CONFLICT (guild_id, server_id) DO UPDATE SET kits_enabled=excluded.kits_enabled",
            (guild_id, server_id, int(enabled)),
        )
        await db.commit()


async def get_kit(guild_id: int, server_id: str, kit_name: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM kit_configs WHERE guild_id=? AND server_id=? AND kit_name=? LIMIT 1",
            (guild_id, server_id, kit_name),
        )
        return await cur.fetchone()


async def get_all_kits(guild_id: int, server_id: str) -> List[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM kit_configs WHERE guild_id=? AND server_id=? ORDER BY kit_name",
            (guild_id, server_id),
        )
        return await cur.fetchall()


async def upsert_kit(
    guild_id: int,
    server_id: str,
    kit_name: str,
    cooldown_minutes: int,
    vip_only: bool,
    custom_role_id: Optional[str],
    require_link: bool = True,
    copied_from: Optional[str] = None,
    trigger_name: Optional[str] = None,
    trigger_command: Optional[str] = None,
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO kit_configs
                (guild_id, server_id, kit_name, cooldown_minutes, vip_only, custom_role_id, require_link, copied_from, trigger_name, trigger_command, created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (guild_id, server_id, kit_name) DO UPDATE SET
                cooldown_minutes = excluded.cooldown_minutes,
                vip_only         = excluded.vip_only,
                custom_role_id   = excluded.custom_role_id,
                require_link     = excluded.require_link,
                copied_from      = excluded.copied_from,
                trigger_name     = excluded.trigger_name,
                trigger_command  = excluded.trigger_command
            """,
            (guild_id, server_id, kit_name, cooldown_minutes, int(vip_only), custom_role_id,
             int(require_link), copied_from, trigger_name, trigger_command,
             int(time.time() * 1000)),
        )
        await db.commit()


async def delete_kit(guild_id: int, server_id: str, kit_name: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM kit_configs WHERE guild_id=? AND server_id=? AND kit_name=?",
            (guild_id, server_id, kit_name),
        )
        await db.commit()
        return (cur.rowcount or 0) > 0


async def get_cooldown(guild_id: int, user_id: Union[int, str], kit_name: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM kit_cooldowns WHERE guild_id=? AND user_id=? AND kit_name=? LIMIT 1",
            (guild_id, str(user_id), kit_name),
        )
        return await cur.fetchone()


async def set_cooldown(
    guild_id: int, user_id: Union[int, str], kit_name: str, server_name: str, duration_ms: int
) -> None:
    now = int(time.time() * 1000)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO kit_cooldowns (guild_id, user_id, kit_name, server_name, expires_at, claimed_at)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT (guild_id, user_id, kit_name) DO UPDATE SET
                expires_at  = excluded.expires_at,
                claimed_at  = excluded.claimed_at,
                server_name = excluded.server_name
            """,
            (guild_id, str(user_id), kit_name, server_name, now + duration_ms, now),
        )
        await db.commit()


async def get_gamertag(guild_id: int, user_id: int) -> Optional[str]:
    """Look up a Discord user's linked gamertag."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        for table, id_col, tag_col in [
            ("player_links",  "discord_id", "gamer_tag"),   # primary table (used by all other cogs)
            ("linked_users",  "discord_id", "gamertag"),
            ("linked_users",  "discord_id", "gamer_tag"),
            ("user_links",    "user_id",    "gamertag"),
        ]:
            try:
                cur = await db.execute(
                    f"SELECT {tag_col} FROM {table} WHERE guild_id=? AND {id_col}=? LIMIT 1",
                    (guild_id, str(user_id)),
                )
                row = await cur.fetchone()
                if row:
                    return row[tag_col]
            except aiosqlite.OperationalError:
                continue
    return None

async def get_discord_id_for_gamertag(guild_id: int, gamertag: str) -> Optional[int]:
    """Find the Discord account linked to an in-game player name."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        for table, id_col, tag_col in [
            ("player_links", "discord_id", "gamer_tag"),
            ("linked_users", "discord_id", "gamertag"),
            ("linked_users", "discord_id", "gamer_tag"),
            ("user_links", "user_id", "gamertag"),
        ]:
            try:
                cur = await db.execute(
                    f"SELECT {id_col} FROM {table} WHERE guild_id=? AND lower({tag_col})=lower(?) LIMIT 1",
                    (guild_id, gamertag),
                )
                row = await cur.fetchone()
                if row and row[id_col] is not None:
                    return int(row[id_col])
            except (aiosqlite.OperationalError, TypeError, ValueError):
                continue
    return None



async def get_log_channel(guild_id: int, server_id: str) -> Optional[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        # /setupchannels stores the selected AutoKit channel here.
        try:
            cur = await db.execute(
                "SELECT autokit_channel FROM server_channels "
                "WHERE guild_id=? AND server_id=? LIMIT 1",
                (guild_id, server_id),
            )
            row = await cur.fetchone()
            if row and row["autokit_channel"]:
                return str(row["autokit_channel"])
        except aiosqlite.OperationalError:
            # Keep support for databases where server_setup has not created
            # server_channels yet.
            pass

        # Backward compatibility with the kits cog's older channel table.
        try:
            cur = await db.execute(
                "SELECT channel_id FROM kit_log_channels "
                "WHERE guild_id=? AND server_id=? LIMIT 1",
                (guild_id, server_id),
            )
            row = await cur.fetchone()
            return str(row["channel_id"]) if row and row["channel_id"] else None
        except aiosqlite.OperationalError:
            return None


async def send_kit_log(
    guild: discord.Guild,
    server_id: str,
    title: str,
    description: str,
    color: int = BRAND_COLOR,
) -> bool:
    """Post one kit claim outcome to the configured AutoKit log channel."""
    channel_id = None
    try:
        channel_id = await get_log_channel(guild.id, server_id)
        if not channel_id:
            return False
        parsed_channel_id = int(channel_id)
        channel = guild.get_channel(parsed_channel_id)
        if channel is None:
            channel = await guild.fetch_channel(parsed_channel_id)
        if not isinstance(channel, (discord.TextChannel, discord.Thread)):
            log.warning("[Kits] AutoKit log channel %s is not a text channel", channel_id)
            return False

        embed = discord.Embed(
            title=title,
            description=description,
            color=color,
            timestamp=discord.utils.utcnow(),
        )
        await channel.send(
            embed=embed,
            allowed_mentions=discord.AllowedMentions.none(),
        )
        return True
    except Exception as exc:
        log.warning("[Kits] Could not post AutoKit log in channel %s: %s", channel_id, exc)
        return False


# ── RCON helper ───────────────────────────────────────────────────────────────

async def _rcon(bot, server_id: str, cmd: str) -> Tuple[bool, str]:
    """Send an RCON command. Uses send_rcon from koth/nuketown pattern."""
    try:
        return await send_rcon(bot, server_id, cmd)
    except Exception as exc:
        log.error("[Kits] RCON error on %s: %s", server_id, exc)
        return False, str(exc)


async def send_rcon(bot, server_id: str, cmd: str) -> Tuple[bool, str]:
    """
    Delegates to the bot's central RCON sender if available,
    otherwise falls back to a direct Rust WebSocket RCON connection
    using credentials stored in the game_servers table.
    """
    if hasattr(bot, "send_rcon"):
        return await bot.send_rcon(server_id, cmd)
    if hasattr(bot, "rcon_send"):
        return await bot.rcon_send(server_id, cmd)
    # Neither bot-level sender is attached -- connect directly via WebSocket RCON
    return await _direct_rcon(server_id, cmd)


async def _direct_rcon(server_id: str, cmd: str) -> Tuple[bool, str]:
    """
    Direct Rust WebSocket RCON.  Reads host/port/password from the
    game_servers row -- tries the most common column-name patterns so
    this works regardless of how your servers table was originally set up.
    """
    import aiohttp

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE server_id=? LIMIT 1", (server_id,)
        )
        row = await cur.fetchone()

    if not row:
        return False, f"Server '{server_id}' not found in database"

    row_dict = dict(row)

    # Resolve host -- try several common column names
    host = (
        row_dict.get("rcon_host")
        or row_dict.get("host")
        or row_dict.get("ip")
        or row_dict.get("address")
    )
    # Resolve port -- default Rust RCON port is 28016
    port = int(
        row_dict.get("rcon_port")
        or row_dict.get("port")
        or 28016
    )
    # Resolve password
    password = (
        row_dict.get("rcon_password")
        or row_dict.get("password")
        or row_dict.get("rcon_pass")
    )

    if not host:
        return False, "No RCON host found in server record (check rcon_host / host / ip column)"
    if not password:
        return False, "No RCON password found in server record (check rcon_password / password column)"

    url = f"ws://{host}:{port}/{password}"
    try:
        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(url, timeout=timeout) as ws:
                payload = json.dumps({"Identifier": 1, "Message": cmd, "Name": "WebRcon"})
                await ws.send_str(payload)
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        return True, data.get("Message", "")
                    if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
        return False, "RCON connection closed without a response"
    except Exception as exc:
        log.error("[Kits] Direct RCON failed for server_id=%s: %s", server_id, exc)
        return False, str(exc)

# ── Format cooldown string ────────────────────────────────────────────────────

def _fmt_remaining(remaining_ms: int) -> str:
    total_s  = remaining_ms // 1000
    hours    = total_s // 3600
    minutes  = (total_s % 3600) // 60
    seconds  = total_s % 60
    parts = []
    if hours:   parts.append(f"{hours}h")
    if minutes: parts.append(f"{minutes}m")
    parts.append(f"{seconds}s")
    return " ".join(parts)


# ── Give-kit button View ──────────────────────────────────────────────────────

class GiveKitView(discord.ui.View):
    """Confirmation button for /kits give. Only the target user can accept."""

    def __init__(self, target_user_id: Optional[int] = None):
        super().__init__(timeout=600)
        self.target_user_id = target_user_id
        self.accepted_by: Optional[discord.Interaction] = None

    @discord.ui.button(label="Accept", style=discord.ButtonStyle.success)
    async def accept(self, inter: discord.Interaction, button: discord.ui.Button):
        if self.target_user_id and inter.user.id != self.target_user_id:
            return await inter.response.send_message(
                "This kit request is not for you.", ephemeral=True
            )
        self.accepted_by = inter
        self.stop()
        await inter.response.defer()


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _ac_server(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    if not inter.guild:
        return []
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
            (inter.guild.id, f"%{current}%"),
        )
        rows = await cur.fetchall()
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


async def _ac_kit(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    if not inter.guild:
        return []
    server_name = getattr(inter.namespace, "server", "") or ""
    if not server_name:
        return []
    row = await get_server_row(inter.guild.id, server_name)
    if not row:
        return []
    server_id = str(row["server_id"])
    kits = await get_all_kits(inter.guild.id, server_id)
    choices = []
    for k in kits:
        cd_h = k["cooldown_minutes"] // 60
        cd_m = k["cooldown_minutes"] % 60
        cd_str = f"{cd_h}h" if cd_h and not cd_m else (f"{cd_m}m" if not cd_h else f"{cd_h}h {cd_m}m")
        label = k["kit_name"]
        meta  = f"{cd_str} cooldown"
        if k["vip_only"]:    meta += ", VIP"
        if k["custom_role_id"]: meta += ", Role Required"
        if "require_link" in k.keys() and k["require_link"]: meta += ", Link Required"
        display = f"{label} ({meta})"
        if current.lower() in label.lower():
            choices.append(app_commands.Choice(name=display[:100], value=label))
    return choices[:25]


async def _ac_from_server(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    """Autocomplete for copy from_server — only shows servers that have kits."""
    if not inter.guild:
        return []
    rows = await get_all_server_rows(inter.guild.id)
    choices = []
    for r in rows:
        sid   = str(r["server_id"])
        kits  = await get_all_kits(inter.guild.id, sid)
        count = len(kits)
        if count == 0:
            continue
        label = f"{r['name']} ({count} kits)"
        if current.lower() in r["name"].lower():
            choices.append(app_commands.Choice(name=label[:100], value=r["name"]))
    return choices[:25]


async def _ac_to_server(inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
    if not inter.guild:
        return []
    from_name = getattr(inter.namespace, "from_server", "") or ""
    rows  = await get_all_server_rows(inter.guild.id)
    choices: List[app_commands.Choice] = [app_commands.Choice(name="All Servers", value="all")]
    for r in rows:
        if from_name and r["name"].lower() == from_name.lower():
            continue
        sid   = str(r["server_id"])
        kits  = await get_all_kits(inter.guild.id, sid)
        label = f"{r['name']} ({len(kits)} existing kits)"
        if current.lower() in r["name"].lower() or current == "":
            choices.append(app_commands.Choice(name=label[:100], value=r["name"]))
    return choices[:25]


# ── Cog ───────────────────────────────────────────────────────────────────────

class KitsCog(commands.Cog):
    """Full kit management — configure, claim, give, copy, clearup, debug."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._rcon_listener_tasks: Dict[str, asyncio.Task] = {}
        self._claims_in_flight: set = set()
        self._recent_trigger_events: Dict[tuple, float] = {}
        self._denial_log_sent: Dict[tuple, float] = {}

    async def _send_denial_log_once(
        self,
        guild: discord.Guild,
        server_id: str,
        kit_name: str,
        identity: str,
        reason: str,
        title: str,
        description: str,
        suppress_seconds: int = 300,
    ) -> bool:
        """Avoid flooding the AutoKit channel with repeated denial logs."""
        now = asyncio.get_running_loop().time()
        key = (
            guild.id,
            str(server_id),
            str(kit_name).casefold(),
            str(identity).casefold(),
            reason,
        )
        last_sent = self._denial_log_sent.get(key)
        if last_sent is not None and now - last_sent < suppress_seconds:
            return False

        self._denial_log_sent[key] = now
        if len(self._denial_log_sent) > 2048:
            cutoff = now - 86400
            self._denial_log_sent = {
                old_key: sent_at
                for old_key, sent_at in self._denial_log_sent.items()
                if sent_at >= cutoff
            }

        sent = await send_kit_log(
            guild, server_id, title, description, ERROR_COLOR
        )
        if not sent and self._denial_log_sent.get(key) == now:
            self._denial_log_sent.pop(key, None)
        return sent

    async def _announce_claim_after_delay(
        self,
        server_id: str,
        gamertag: str,
        kit_name: str,
        granted_at: float,
    ) -> None:
        """Send the in-game success notice three seconds after the kit grant."""
        elapsed = asyncio.get_running_loop().time() - granted_at
        delay = KIT_ANNOUNCEMENT_DELAY_SECONDS - elapsed
        if delay > 0:
            await asyncio.sleep(delay)
        ok, response = await _rcon(
            self.bot,
            server_id,
            f'global.say <color=red>[KITS]</color> <b>{gamertag}</b> claimed <b>{kit_name}</b>',
        )
        if not ok:
            log.warning(
                "[Kits] Kit was granted but its in-game announcement failed for %s/%s: %s",
                gamertag,
                kit_name,
                response,
            )

    async def cog_load(self) -> None:
        # The older implementation only exposed on_rcon_line and assumed
        # another cog would dispatch it. Start the QuickChat listener here so
        # this cog works on its own, like the known-good wheel-kit version.
        asyncio.create_task(self._start_rcon_listeners())

    async def cog_unload(self) -> None:
        for task in self._rcon_listener_tasks.values():
            task.cancel()
        self._rcon_listener_tasks.clear()

    async def _start_rcon_listeners(self) -> None:
        try:
            rows = await get_all_server_connection_rows()
        except Exception as exc:
            log.warning("[Kits] Could not load RCON servers: %s", exc)
            return
        for row in rows:
            self._ensure_rcon_listener(row)

    def _ensure_rcon_listener(self, server_row: aiosqlite.Row) -> None:
        try:
            values = dict(server_row)
            guild_id = int(values["guild_id"])
            server_id = str(values["server_id"])
            host = str(
                values.get("rcon_host")
                or values.get("host")
                or values.get("ip")
                or values.get("address")
                or ""
            )
            port = int(values.get("rcon_port") or values.get("port") or 28016)
            password = str(
                values.get("rcon_password")
                or values.get("password")
                or values.get("rcon_pass")
                or ""
            )
        except (KeyError, TypeError, ValueError):
            return
        if not host or not password:
            return
        key = f"{guild_id}:{server_id}"
        existing = self._rcon_listener_tasks.get(key)
        if existing and not existing.done():
            return
        self._rcon_listener_tasks[key] = asyncio.create_task(
            self._rcon_server_listener(guild_id, server_id, host, port, password)
        )

    async def _rcon_server_listener(
        self,
        guild_id: int,
        server_id: str,
        host: str,
        port: int,
        password: str,
    ) -> None:
        """Listen for Rust RCON Chat/QuickChat events and process them."""
        try:
            import websockets
        except ImportError:
            log.warning("[Kits] websockets is not installed; in-game triggers are disabled")
            return

        escaped_password = password.replace("/", "%2F")
        urls = (
            f"ws://{host}:{port}",
            f"ws://{host}:{port}/{escaped_password}",
            f"ws://{host}:{port}/?password={escaped_password}",
            f"ws://{host}:{port}/ws",
            f"ws://{host}:{port}/ws/{escaped_password}",
        )
        while True:
            connected = False
            try:
                for url in urls:
                    try:
                        async with websockets.connect(
                            url,
                            open_timeout=10,
                            close_timeout=4,
                            ping_interval=20,
                            ping_timeout=10,
                        ) as ws:
                            connected = True
                            async for raw in ws:
                                try:
                                    event = json.loads(raw)
                                except (TypeError, ValueError):
                                    continue
                                event_type = str(event.get("Type") or "").strip().casefold()
                                # Different RCON bridges call this event
                                # QuickChat, QUICKCHAT, Chat, or omit Type
                                # entirely. The matcher is already strict
                                # about known prompts, so let it decide
                                # whether an event is relevant.
                                if (
                                    event_type not in {"", "chat", "quickchat", "quick_chat"}
                                    and not self._match_ingame_trigger(json.dumps(event))
                                ):
                                    continue
                                await self._handle_server_rcon_line(
                                    guild_id, server_id, json.dumps(event)
                                )
                        if connected:
                            break
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        log.debug("[Kits] RCON listener connection failed for %s: %s", server_id, exc)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                log.debug("[Kits] RCON listener stopped for %s: %s", server_id, exc)
            try:
                await asyncio.sleep(30 if connected else 5)
            except asyncio.CancelledError:
                return

    async def _handle_server_rcon_line(
        self, guild_id: int, server_id: str, line: str
    ) -> None:
        guild = self.bot.get_guild(int(guild_id))
        if guild is None:
            return
        match = self._match_ingame_trigger(line)
        if not match:
            return
        trigger_name, full_command, gamertag = match
        if not await kits_enabled(guild.id, server_id):
            return
        server_row = await get_server_row_by_id(guild.id, server_id)
        if not server_row:
            return
        for kit_row in await get_all_kits(guild.id, server_id):
            if self._kit_trigger_matches(kit_row, trigger_name, full_command):
                await self._claim_from_ingame_trigger(guild, server_row, kit_row, gamertag)
                return

    def _extract_ingame_player(self, prefix: str) -> str:
        prefix = re.sub(r"\x1b\[[0-9;]*m", "", prefix or "").strip()
        prefix = re.sub(r"^\[[^\]]+\]\s*", "", prefix)
        prefix = re.sub(r"^(?:chat|global|local|team|player|user|name)\s*[-:=]\s*", "", prefix, flags=re.IGNORECASE)
        parts = [part.strip() for part in re.split(r"\s*[:|>]\s*", prefix) if part.strip()]
        candidate = parts[-1].strip(" <>[]()\"'/\\") if parts else prefix.strip(" <>[]()\"'/\\")
        if (
            not candidate
            or len(candidate) > 64
            or not re.search(r"[A-Za-z0-9]", candidate)
            or candidate.lower() in {
                "chat", "global", "local", "team", "server", "rcon",
                "quickchat", "message", "text", "type", "webrcon",
                "web-rcon", "web rcon", "websocket",
            }
            or candidate.startswith(("{", "[", "\""))
        ):
            return ""
        return candidate

    def _ingame_event_payloads(self, line: str) -> List[Tuple[str, str]]:
        """
        Return (message, player) pairs from raw RCON text or QuickChat JSON.

        The working wheel-kit cog receives events like:
          {"Type":"QuickChat","Username":"Bob","Message":"I need Wood"}
        while some RCON bridges send the Message value as another JSON string.
        The old matcher treated the whole JSON blob as chat text, so it could
        not find the player or the friendly prompt.
        """
        raw = str(line or "").strip()
        payloads: List[Tuple[str, str]] = []

        def walk(value, inherited_player: str = "") -> None:
            if isinstance(value, dict):
                player = str(
                    value.get("Username")
                    or value.get("username")
                    or value.get("DisplayName")
                    or value.get("displayName")
                    or value.get("PlayerName")
                    or value.get("playerName")
                    or value.get("player_name")
                    or value.get("Player")
                    or value.get("player")
                    or value.get("Username")
                    or value.get("username")
                    or value.get("User")
                    or value.get("user")
                    or inherited_player
                    or ""
                ).strip()
                message = (
                    value.get("Message")
                    or value.get("message")
                    or value.get("Text")
                    or value.get("text")
                    or value.get("Chat")
                    or value.get("chat")
                    or value.get("QuickChat")
                    or value.get("quickChat")
                )
                if message is not None and not isinstance(message, (dict, list)):
                    message_text = str(message).strip()
                    if message_text:
                        payloads.append((message_text, player))
                        # Message is often an encoded JSON object containing
                        # the actual Username/Message fields.
                        try:
                            nested = json.loads(message_text)
                        except (TypeError, ValueError):
                            nested = None
                        if nested is not None:
                            walk(nested, player)
                for child in value.values():
                    if isinstance(child, (dict, list)):
                        walk(child, player)
            elif isinstance(value, list):
                for child in value:
                    walk(child, inherited_player)

        try:
            decoded = json.loads(raw)
        except (TypeError, ValueError):
            decoded = None
        if decoded is not None:
            walk(decoded)

        # Always retain the plain line as a fallback. This covers the
        # "Player: I need Wood" format emitted by simpler RCON relays.
        payloads.append((raw, ""))
        return payloads

    def _match_ingame_trigger(self, line: str) -> Optional[Tuple[str, str, str]]:
        raw_line = str(line or "")
        for text, event_player in self._ingame_event_payloads(raw_line):
            lowered = text.casefold()
            for short_name, full_command in IN_GAME_TRIGGERS.items():
                # Accept both forms:
                #   the raw D11/RCON id (what QuickChat events usually carry)
                #   the friendly prompt (what chat relays usually carry)
                for needle in (full_command, short_name):
                    index = lowered.find(needle.casefold())
                    if index < 0:
                        continue
                    player = self._extract_ingame_player(
                        event_player or text[:index]
                    )
                    if player:
                        return short_name, full_command, player
        return None

    @staticmethod
    def _kit_trigger_matches(
        kit_row: aiosqlite.Row,
        trigger_name: str,
        full_command: str,
    ) -> bool:
        """Match both current raw D11 IDs and older friendly-label configs."""
        configured = str(kit_row["trigger_command"] or "").strip().casefold()
        if not configured:
            return False
        normalize = lambda value: re.sub(r"\s+", " ", str(value).strip().casefold())
        configured = normalize(configured)
        return configured in {
            normalize(trigger_name),
            normalize(full_command),
        }

    async def _claim_from_ingame_trigger(
        self,
        guild: discord.Guild,
        server_row: aiosqlite.Row,
        kit_row: aiosqlite.Row,
        gamertag: str,
    ) -> None:
        # The standalone listener and a central RCON cog can both observe the
        # same QuickChat. Prevent two simultaneous RCON gives before either
        # path has had time to write its cooldown row.
        claim_key = (
            guild.id,
            str(server_row["server_id"]),
            str(kit_row["kit_name"]).casefold(),
            gamertag.casefold(),
        )
        now = asyncio.get_running_loop().time()
        last_seen = self._recent_trigger_events.get(claim_key)
        if last_seen is not None and now - last_seen < 15:
            return
        if claim_key in self._claims_in_flight:
            return
        self._recent_trigger_events[claim_key] = now
        if len(self._recent_trigger_events) > 2048:
            cutoff = now - 300
            self._recent_trigger_events = {
                old_key: seen_at
                for old_key, seen_at in self._recent_trigger_events.items()
                if seen_at >= cutoff
            }
        self._claims_in_flight.add(claim_key)
        try:
            await self._claim_from_ingame_trigger_unlocked(
                guild, server_row, kit_row, gamertag
            )
        finally:
            self._claims_in_flight.discard(claim_key)

    async def _claim_from_ingame_trigger_unlocked(
        self,
        guild: discord.Guild,
        server_row: aiosqlite.Row,
        kit_row: aiosqlite.Row,
        gamertag: str,
    ) -> None:
        guild_id = guild.id
        server_id = str(server_row["server_id"])
        kit_name = str(kit_row["kit_name"])
        require_link = bool(kit_row["require_link"]) if "require_link" in kit_row.keys() else True
        # VIP and Discord-role checks necessarily require a linked Discord
        # account even when the kit itself is configured as link-optional.
        needs_discord_account = (
            require_link or bool(kit_row["vip_only"]) or bool(kit_row["custom_role_id"])
        )
        # Look up an existing link even when the kit is link-optional. That
        # lets `/kits claim` and an in-game trigger share the same cooldown
        # for linked players, while still allowing unlinked players to use
        # link-optional kits with an IGN-based cooldown key.
        discord_id = await get_discord_id_for_gamertag(guild_id, gamertag)
        if require_link and not discord_id:
            log.info("[Kits] Ignoring trigger for unlinked in-game player %s", gamertag)
            return
        if needs_discord_account and not discord_id:
            log.info("[Kits] Ignoring trigger for %s: Discord account required for VIP/role check", gamertag)
            return
        member = None
        if discord_id:
            member = guild.get_member(discord_id)
        if discord_id and member is None:
            try:
                member = await guild.fetch_member(discord_id)
            except discord.HTTPException:
                return
        if kit_row["vip_only"] and member is not None:
            vip_role = discord.utils.get(guild.roles, name="VIP")
            if not vip_role or vip_role not in member.roles:
                await self._send_denial_log_once(
                    guild,
                    server_id,
                    kit_name,
                    str(member.id),
                    "vip-role-required",
                    "Kit Claim Denied — Role Required",
                    f"**{gamertag}** tried to claim **{kit_name}** but does not have "
                    "the required **VIP** role.",
                    suppress_seconds=300,
                )
                return
        if kit_row["custom_role_id"] and member is not None:
            try:
                required_role = guild.get_role(int(kit_row["custom_role_id"]))
            except (TypeError, ValueError):
                required_role = None
            if required_role is None or required_role not in member.roles:
                requirement = (
                    f"the **{required_role.name}** role"
                    if required_role is not None
                    else "the configured role (which no longer exists)"
                )
                await self._send_denial_log_once(
                    guild,
                    server_id,
                    kit_name,
                    str(member.id),
                    "custom-role-required",
                    "Kit Claim Denied — Role Required",
                    f"**{gamertag}** tried to claim **{kit_name}** but does not have "
                    f"{requirement}.",
                    suppress_seconds=300,
                )
                return
        now = int(time.time() * 1000)
        # Link-optional triggers still need an isolated cooldown key. Using
        # None here would make every unlinked player share one cooldown.
        ign_cooldown_key = f"ign:{gamertag.strip().casefold()}"
        cooldown_keys = (
            [discord_id, ign_cooldown_key]
            if discord_id is not None
            else [ign_cooldown_key]
        )
        cooldown = None
        for cooldown_key in cooldown_keys:
            cooldown = await get_cooldown(guild_id, cooldown_key, kit_name)
            if cooldown and cooldown["expires_at"] > now:
                break
        if cooldown and cooldown["expires_at"] > now:
            # The WebRCON websocket and the central RCON cog can deliver the
            # same QuickChat a second time after the first claim has already
            # written its cooldown. Use the persisted claim timestamp as a
            # cross-listener guard so that duplicate cannot announce a false
            # cooldown message in-game.
            claimed_at = int(cooldown["claimed_at"] or 0)
            if (
                claimed_at
                and 0 <= now - claimed_at < DUPLICATE_CLAIM_GRACE_MS
            ):
                log.info(
                    "[Kits] Ignoring duplicate trigger for %s/%s immediately after a successful claim",
                    gamertag,
                    kit_name,
                )
                return
            remaining = cooldown["expires_at"] - now
            time_str = _fmt_remaining(remaining)
            await self._send_denial_log_once(
                guild,
                server_id,
                kit_name,
                str(discord_id or gamertag),
                "cooldown",
                "Kit Claim Denied — Cooldown",
                f"**{gamertag}** tried to claim **{kit_name}** but is still on cooldown "
                f"for **{time_str}**.",
                suppress_seconds=max(
                    60,
                    min(86400, int(kit_row["cooldown_minutes"]) * 60),
                ),
            )
            # Keep this wording identical to the /kits claim cooldown
            # announcement so players receive the same feedback either way.
            try:
                await _rcon(
                    self.bot,
                    server_id,
                    f'global.say <color=red>[KITS]</color> <b>{gamertag}</b>, '
                    f'you are on cooldown for: {time_str} before you can claim '
                    f'<b>{kit_name}</b>',
                )
            except Exception:
                pass
            return
        ok, response = await _rcon(self.bot, server_id, f'kit givetoplayer "{kit_name}" "{gamertag}"')
        if not ok:
            log.warning("[Kits] In-game trigger failed for %s/%s: %s", gamertag, kit_name, response)
            return
        granted_at = asyncio.get_running_loop().time()
        cooldown_ms = int(kit_row["cooldown_minutes"]) * 60 * 1000
        for cooldown_key in dict.fromkeys(cooldown_keys):
            await set_cooldown(
                guild_id,
                cooldown_key,
                kit_name,
                str(server_row["name"]),
                cooldown_ms,
            )
        await send_kit_log(
            guild,
            server_id,
            "Kit Claimed",
            f"**{gamertag}** claimed **{kit_name}** using "
            f"**{kit_row['trigger_name'] or 'an in-game trigger'}**.",
            SUCCESS_COLOR,
        )
        await self._announce_claim_after_delay(
            server_id,
            gamertag,
            kit_name,
            granted_at,
        )
        log.info("[Kits] In-game trigger gave %s to %s on %s", kit_name, gamertag, server_row["name"])

    @commands.Cog.listener()
    async def on_rcon_line(self, guild_id: int, line: str) -> None:
        """Claim a configured kit when RCON reports a D11 quick-chat trigger."""
        guild = self.bot.get_guild(int(guild_id)) if guild_id else None
        if guild is None and self.bot.guilds:
            guild = self.bot.guilds[0]
        if guild is None:
            return
        match = self._match_ingame_trigger(str(line))
        if not match:
            return
        trigger_name, full_command, gamertag = match
        rows = await get_all_server_rows(guild.id)
        for server_row in rows:
            server_id = str(server_row["server_id"])
            if not await kits_enabled(guild.id, server_id):
                continue
            for kit_row in await get_all_kits(guild.id, server_id):
                if self._kit_trigger_matches(kit_row, trigger_name, full_command):
                    await self._claim_from_ingame_trigger(guild, server_row, kit_row, gamertag)
                    return

    # ── /kits ─────────────────────────────────────────────────────────────────

    kits = app_commands.Group(name="kits", description="Manage auto kits: configure, view, claim, and give kits.")

    # ─── /kits config ─────────────────────────────────────────────────────────

    @kits.command(name="config", description="Configure auto kits for a server")
    @app_commands.describe(
        server="Server name",
        kit="Kit name",
        action="What to do",
        cooldown="Cooldown in minutes (required for add)",
        custom_role="Role required to claim this kit",
        vip="VIP-only kit?",
        require_link="Require the player's Discord account to be linked for in-game triggers?",
        trigger="Optional in-game D11 quick-chat trigger",
    )
    @app_commands.choices(action=[
        app_commands.Choice(name="Add/Update Kit",  value="add"),
        app_commands.Choice(name="Remove Kit",      value="remove"),
        app_commands.Choice(name="Enable System",   value="enable"),
        app_commands.Choice(name="Disable System",  value="disable"),
    ], trigger=TRIGGER_CHOICES)
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_config(
        self,
        inter: discord.Interaction,
        server: str,
        kit: str,
        action: str,
        cooldown: Optional[app_commands.Range[int, 1, 10080]] = None,
        custom_role: Optional[discord.Role] = None,
        vip: bool = False,
        require_link: bool = True,
        trigger: Optional[str] = None,
    ):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator required."), ephemeral=True
            )
        await inter.response.defer()

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])

        if action == "enable":
            await set_kits_enabled(inter.guild.id, server_id, True)
            return await inter.followup.send(embed=ok_embed("Kits - Config", "Kit system has been **enabled**."))

        if action == "disable":
            await set_kits_enabled(inter.guild.id, server_id, False)
            return await inter.followup.send(embed=_e("Kits - Config", "Kit system has been **disabled**."))

        if action == "remove":
            removed = await delete_kit(inter.guild.id, server_id, kit)
            if not removed:
                return await inter.followup.send(embed=_e("Kits - Config", f'Kit **"{kit}"** not found.'))
            return await inter.followup.send(embed=_e("Kits - Config", f'Kit **{kit}** has been removed.'))

        if action == "add":
            if not cooldown:
                return await inter.followup.send(
                    embed=_e("Kits - Config", "Please provide a `cooldown` in minutes for the kit.")
                )
            trigger_name = TRIGGER_NAME_BY_COMMAND.get(trigger) if trigger else None
            await upsert_kit(
                inter.guild.id, server_id, kit,
                cooldown_minutes=cooldown,
                vip_only=vip,
                custom_role_id=str(custom_role.id) if custom_role else None,
                require_link=require_link,
                trigger_name=trigger_name,
                trigger_command=trigger,
            )
            desc  = f'Kit **{kit}** configured with a **{cooldown}-minute** cooldown.'
            if trigger_name:
                desc += f"\n• In-game trigger: **{trigger_name}**"
            desc += f"\n• Linked Discord account required: **{'Yes' if require_link else 'No'}**"
            if vip:         desc += "\n• VIP Only: Yes"
            if custom_role: desc += f"\n• Required Role: {custom_role.mention}"
            return await inter.followup.send(embed=ok_embed("Kits - Config", desc))


    @cmd_config.autocomplete("kit")
    async def _ac_kit_config(self, inter: discord.Interaction, current: str) -> List[app_commands.Choice]:
        """Autocomplete for /kits config kit — pulls live kit names from RCON, merges with DB."""
        if not inter.guild:
            return []
        server_name = getattr(inter.namespace, "server", "") or ""
        if not server_name:
            return []
        row = await get_server_row(inter.guild.id, server_name)
        if not row:
            return []
        server_id = str(row["server_id"])

        rcon_names: List[str] = []
        try:
            ok, response = await asyncio.wait_for(
                _rcon(self.bot, server_id, "kit list"), timeout=2.0
            )
            if ok and response.strip():
                for ln in response.splitlines():
                    ln = ln.strip().strip("-•*").strip()
                    if ln and not any(c in ln for c in ["[", "]", ":", "/"]):
                        rcon_names.append(ln)
        except Exception:
            pass

        db_kits  = await get_all_kits(inter.guild.id, server_id)
        db_names = [k["kit_name"] for k in db_kits]
        seen: set = set()
        merged: List[str] = []
        for n in rcon_names + db_names:
            if n not in seen:
                merged.append(n)
                seen.add(n)

        choices = [
            app_commands.Choice(name=n, value=n)
            for n in merged
            if current.lower() in n.lower()
        ]

        # If RCON is offline and no kits exist in the DB yet, the list is
        # empty and Discord shows "No options match your search", blocking
        # admins from typing the very first kit name.
        # Return the typed text as a selectable option so a new kit name can
        # always be entered regardless of RCON or DB state.
        if not choices and current.strip():
            choices.append(app_commands.Choice(name=f'"{current}" (new kit)', value=current))

        return choices[:25]

    # ─── /kits view ───────────────────────────────────────────────────────────

    @kits.command(name="view", description="View configured kits for a server")
    @app_commands.describe(server="Server name")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_view(self, inter: discord.Interaction, server: str):
        await inter.response.defer()

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])
        kit_rows  = await get_all_kits(inter.guild.id, server_id)

        if not kit_rows:
            return await inter.followup.send(embed=_e(
                "Kits - View",
                f"No kits configured for **{server}**. Use `/kits config` to add some.",
            ))

        enabled = await kits_enabled(inter.guild.id, server_id)
        e = discord.Embed(
            title="Kits - View",
            description=f"Kit configuration for server **{server}**",
            color=BRAND_COLOR,
        )
        e.add_field(name="System Status", value="✅ Enabled" if enabled else "❌ Disabled", inline=False)

        for k in kit_rows[:25]:
            cd_h = k["cooldown_minutes"] // 60
            cd_m = k["cooldown_minutes"] % 60
            cd_s = f"{cd_h}h {cd_m}m" if cd_h and cd_m else (f"{cd_h}h" if cd_h else f"{cd_m}m")
            val  = f"Cooldown: {cd_s}\nVIP Only: {'Yes' if k['vip_only'] else 'No'}"
            val += f"\nDiscord Link Required: {'Yes' if ('require_link' not in k.keys() or k['require_link']) else 'No'}"
            if k["custom_role_id"]:
                val += f"\nRequired Role: <@&{k['custom_role_id']}>"
            e.add_field(name=k["kit_name"], value=val, inline=True)

        e.set_footer(text="Kits - View")
        await inter.followup.send(embed=e)

    # ─── /kits claim ──────────────────────────────────────────────────────────

    @kits.command(name="claim", description="Claim a kit")
    @app_commands.describe(server="Server name", kit="Which kit to claim?")
    @app_commands.autocomplete(server=_ac_server, kit=_ac_kit)
    async def cmd_claim(self, inter: discord.Interaction, server: str, kit: str):
        await inter.response.defer(ephemeral=True)

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])

        if not await kits_enabled(inter.guild.id, server_id):
            return await inter.followup.send(embed=_e("Kits - Claim", "Kits are currently **disabled** on this server."))

        kit_row = await get_kit(inter.guild.id, server_id, kit)
        if not kit_row:
            return await inter.followup.send(embed=_e(
                "Kits - Claim",
                f'Kit **{kit}** is not configured on **{server}**.\n'
                'Ask an admin to set it up with `/kits config`.',
            ))

        # VIP check
        if kit_row["vip_only"]:
            vip_role = discord.utils.get(inter.guild.roles, name="VIP")
            if not vip_role or vip_role not in inter.user.roles:
                await self._send_denial_log_once(
                    inter.guild,
                    server_id,
                    kit,
                    str(inter.user.id),
                    "vip-role-required",
                    "Kit Claim Denied — Role Required",
                    f"{inter.user.mention} tried to claim **{kit}** but does not have "
                    "the required **VIP** role.",
                    suppress_seconds=300,
                )
                return await inter.followup.send(embed=_e(
                    "Kits - Claim", f"You need **VIP** to claim the **{kit}** kit."
                ))

        # Custom role check
        if kit_row["custom_role_id"]:
            try:
                req_role = inter.guild.get_role(int(kit_row["custom_role_id"]))
            except (TypeError, ValueError):
                req_role = None
            if req_role is None or req_role not in inter.user.roles:
                required_name = (
                    req_role.name if req_role is not None
                    else "the configured role (which no longer exists)"
                )
                await self._send_denial_log_once(
                    inter.guild,
                    server_id,
                    kit,
                    str(inter.user.id),
                    "custom-role-required",
                    "Kit Claim Denied — Role Required",
                    f"{inter.user.mention} tried to claim **{kit}** but does not have "
                    f"**{required_name}**.",
                    suppress_seconds=300,
                )
                return await inter.followup.send(embed=_e(
                    "Kits - Claim",
                    (
                        f"You need the **{req_role.name}** role to claim the **{kit}** kit."
                        if req_role is not None
                        else f"The role configured for **{kit}** no longer exists. Ask an admin to reconfigure it."
                    ),
                ))

        # A Discord claim always needs a gamertag because RCON's
        # `kit givetoplayer` command must know which in-game player receives
        # the kit. `require_link=False` therefore relaxes the *in-game
        # trigger's Discord lookup*, but cannot safely remove this check from
        # `/kits claim`.
        require_link = bool(kit_row["require_link"]) if "require_link" in kit_row.keys() else True
        gamertag = await get_gamertag(inter.guild.id, inter.user.id)
        if not gamertag:
            return await inter.followup.send(embed=_e(
                "Kits - Claim",
                "You haven't linked your gamertag yet. Use `/link` first.\n"
                + (
                    "This kit also requires a linked Discord account."
                    if require_link
                    else "Discord claims still need a linked gamertag so the server knows who to give the kit to."
                ),
            ))

        # Cooldown check
        now        = int(time.time() * 1000)
        ign_cooldown_key = f"ign:{gamertag.strip().casefold()}"
        cd_row = await get_cooldown(inter.guild.id, inter.user.id, kit)
        if not cd_row:
            # An in-game trigger may have been claimed before the account
            # link was normalized, so also check the stable IGN key.
            cd_row = await get_cooldown(inter.guild.id, ign_cooldown_key, kit)
        cd_ms      = kit_row["cooldown_minutes"] * 60 * 1000

        if cd_row and cd_row["expires_at"] > now:
            remaining  = cd_row["expires_at"] - now
            time_str   = _fmt_remaining(remaining)
            await self._send_denial_log_once(
                inter.guild,
                server_id,
                kit,
                str(inter.user.id),
                "cooldown",
                "Kit Claim Denied — Cooldown",
                f"{inter.user.mention} tried to claim **{kit}** as **{gamertag}**, "
                f"but is still on cooldown for **{time_str}**.",
                suppress_seconds=max(60, min(86400, int(remaining / 1000))),
            )
            cooldown_announce = (
                f'global.say <color=red>[KITS]</color> <b>{gamertag}</b>, '
                f'you are on cooldown for: {time_str} before you can claim <b>{kit}</b>'
            )
            try:
                await _rcon(self.bot, server_id, cooldown_announce)
            except Exception:
                pass
            return await inter.followup.send(embed=_e(
                "Kits - Claim",
                f"You must wait **{time_str}** before claiming **{kit}** again.\n"
                "This cooldown is global across all servers in this Discord.",
            ))

        # Give the kit
        cmd = f'kit givetoplayer "{kit}" "{gamertag}"'
        ok, _ = await _rcon(self.bot, server_id, cmd)
        if not ok:
            return await inter.followup.send(embed=_e(
                "Kits - Claim", f"Failed to give kit **{kit}**. RCON may be offline."
            ))
        granted_at = asyncio.get_running_loop().time()

        # Save cooldown
        # Store both identities so either `/kits claim` or an in-game trigger
        # sees this same cooldown.
        await set_cooldown(inter.guild.id, inter.user.id, kit, server, cd_ms)
        await set_cooldown(inter.guild.id, ign_cooldown_key, kit, server, cd_ms)

        cd_h = kit_row["cooldown_minutes"] // 60
        cd_m = kit_row["cooldown_minutes"] % 60
        cd_s = f"{cd_h}h {cd_m}m" if cd_h and cd_m else (f"{cd_h}h" if cd_h else f"{cd_m}m")

        await inter.followup.send(embed=ok_embed(
            "Kits - Claim",
            f'You have successfully claimed the **{kit}** kit on **{server}**!\n\nCooldown: {cd_s}',
        ))

        await send_kit_log(
            inter.guild,
            server_id,
            "Kit Claimed",
            f"{inter.user.mention} (**{gamertag}**) claimed kit **{kit}** "
            f"on **{server}**.",
            SUCCESS_COLOR,
        )

        await self._announce_claim_after_delay(
            server_id,
            gamertag,
            kit,
            granted_at,
        )

        log.info("[Kits] %s claimed %s on %s", gamertag, kit, server)

    # ─── /kits give ───────────────────────────────────────────────────────────

    @kits.command(name="give", description="Give a kit to a player (button confirmation required)")
    @app_commands.describe(
        server="Server name",
        kit="Kit name",
        gamer_tag="Gamertag to give the kit to",
        discord_user="Discord user to give the kit to",
    )
    @app_commands.autocomplete(server=_ac_server, kit=_ac_kit)
    async def cmd_give(
        self,
        inter: discord.Interaction,
        server: str,
        kit: str,
        gamer_tag: Optional[str] = None,
        discord_user: Optional[discord.Member] = None,
    ):
        await inter.response.defer()

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])

        # Must have admin or a designated console-access role
        if not _is_admin(inter):
            return await inter.followup.send(embed=error_embed(
                "Permission Denied",
                "You must have the console access role or administrator to use this command.",
            ))

        # Resolve gamertag
        name: Optional[str] = gamer_tag
        target_user_id: Optional[int] = None

        if discord_user:
            target_user_id = discord_user.id
            if not name:
                name = await get_gamertag(inter.guild.id, discord_user.id)
                if not name:
                    return await inter.followup.send(embed=_e(
                        "Kits - Give", f"{discord_user.mention} hasn't linked their gamertag. Use `/link` first."
                    ))

        recipient_text = f"{name}, you have been requested to receive the kit **{kit}**. " if name else ""
        view = GiveKitView(target_user_id=target_user_id)

        msg = await inter.followup.send(
            embed=_e(
                "Kits - Give",
                f"{recipient_text}Click **Accept** to receive **{kit}**.\n"
                "Make sure your inventory is clear and you are in a safe location.",
            ),
            view=view,
        )

        timed_out = await view.wait()

        if timed_out or not view.accepted_by:
            for child in view.children:
                child.disabled = True
            try:
                await msg.edit(embed=_e("Kits - Give", "Request expired."), view=view)
            except Exception:
                pass
            return

        accept_inter = view.accepted_by

        # Resolve name from the person who clicked if no name yet
        if not name:
            name = await get_gamertag(inter.guild.id, accept_inter.user.id)
            if not name:
                return await msg.edit(
                    embed=_e("Kits - Give", "Your gamertag is not linked. Use `/link` first."),
                    view=None,
                )

        cmd = f'kit givetoplayer "{kit}" "{name}"'
        ok, _ = await _rcon(self.bot, server_id, cmd)

        if ok:
            await msg.edit(embed=ok_embed("Kits - Give", f"Kit **{kit}** has been given to **{name}**."), view=None)

            log_chan_id = await get_log_channel(inter.guild.id, server_id)
            if log_chan_id:
                chan = inter.guild.get_channel(int(log_chan_id))
                if chan:
                    try:
                        le = discord.Embed(title="Kit Given", color=SUCCESS_COLOR)
                        le.description = f"**{name}** was given kit: **{kit}**"
                        le.add_field(name="Given By",  value=inter.user.mention,                         inline=True)
                        le.add_field(name="Recipient", value=discord_user.mention if discord_user else name, inline=True)
                        le.add_field(name="Server",    value=server,                                     inline=True)
                        await chan.send(embed=le)
                    except Exception:
                        pass

            log.info("[Kits] %s gave %s to %s on %s", inter.user, kit, name, server)
        else:
            await msg.edit(
                embed=_e("Kits - Give", f"RCON error: failed to give **{kit}** to **{name}**."),
                view=None,
            )

    # ─── /kits clearup ────────────────────────────────────────────────────────

    @kits.command(name="clearup", description="Refresh the kit list from the server via RCON")
    @app_commands.describe(server="Server name")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_clearup(self, inter: discord.Interaction, server: str):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator required."), ephemeral=True
            )
        await inter.response.defer()

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])

        # Backup existing configs before clearing unconfigured entries
        existing = await get_all_kits(inter.guild.id, server_id)
        backup   = {k["kit_name"]: dict(k) for k in existing}
        enabled  = await kits_enabled(inter.guild.id, server_id)

        await inter.followup.send(embed=_e(
            "Kits - Clearup",
            f"Fetching fresh kit list from **{server}**...\nThis may take a few seconds.",
        ))

        ok, response = await _rcon(self.bot, server_id, "kit list")

        if not ok or not response.strip():
            return await inter.edit_original_response(embed=_e(
                "Kits - Clearup",
                f"No kits returned from **{server}**.\n\n"
                "Make sure:\n• The server is online\n• RCON is connected\n• The Kits plugin is installed",
            ))

        # Parse kit names from RCON response — kits typically appear one per line
        kit_names: List[str] = []
        for line in response.splitlines():
            line = line.strip().strip("-•*").strip()
            if line and not any(c in line for c in ["[", "]", ":", "/"]):
                kit_names.append(line)

        if not kit_names:
            return await inter.edit_original_response(embed=_e(
                "Kits - Clearup",
                f"Couldn't parse any kit names from the server response.\n\n"
                f"Raw output:\n```\n{response[:500]}\n```",
            ))

        # Remove kits that no longer exist on the server, keep configs for those that do
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "DELETE FROM kit_configs WHERE guild_id=? AND server_id=?",
                (inter.guild.id, server_id),
            )
            await db.commit()

        new_count      = 0
        restored_count = 0
        removed_count  = len([k for k in backup if k not in kit_names])

        for kname in kit_names:
            if kname in backup:
                b = backup[kname]
                await upsert_kit(
                    inter.guild.id, server_id, kname,
                    cooldown_minutes=b["cooldown_minutes"],
                    vip_only=bool(b["vip_only"]),
                    custom_role_id=b["custom_role_id"],
                    require_link=bool(b["require_link"]) if "require_link" in b.keys() else True,
                    copied_from=b.get("copied_from"),
                    trigger_name=b.get("trigger_name"),
                    trigger_command=b.get("trigger_command"),
                )
                restored_count += 1
            else:
                new_count += 1
                # Store as unconfigured (0 min cooldown = not claimable until admin configures)
                # We just note its existence but don't add it — admins must /kits config add it

        await set_kits_enabled(inter.guild.id, server_id, enabled)

        desc  = f"Kit list refreshed for **{server}**.\n\n📊 **Results:**\n"
        desc += f"• Fresh kits on server: **{len(kit_names)}**\n"
        desc += f"• Configurations restored: **{restored_count}**\n"
        if new_count:   desc += f"• New kits discovered (not yet configured): **{new_count}**\n"
        if removed_count: desc += f"• Old configs removed (kits gone from server): **{removed_count}**\n"
        desc += "\n*Use `/kits config add` to configure any new kits with a cooldown.*"

        await inter.edit_original_response(embed=ok_embed("Kits - Clearup", desc))
        log.info("[Kits] Clearup on %s: %d kits, %d restored, %d new", server, len(kit_names), restored_count, new_count)

    # ─── /kits copy ───────────────────────────────────────────────────────────

    @kits.command(name="copy", description="Copy kit configs from one server to another")
    @app_commands.describe(
        from_server='Server to copy kits FROM',
        to_server='Server to copy kits TO (use "all" for every other server)',
        overwrite="Overwrite existing kit configurations? (default: no)",
    )
    @app_commands.autocomplete(from_server=_ac_from_server, to_server=_ac_to_server)
    async def cmd_copy(
        self,
        inter: discord.Interaction,
        from_server: str,
        to_server: str,
        overwrite: bool = False,
    ):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator required."), ephemeral=True
            )
        await inter.response.defer()

        src_row = await get_server_row(inter.guild.id, from_server)
        if not src_row:
            return await inter.followup.send(embed=error_embed("Source Not Found", f"No server **{from_server}**."))

        src_id   = str(src_row["server_id"])
        src_kits = await get_all_kits(inter.guild.id, src_id)

        if not src_kits:
            return await inter.followup.send(embed=_e(
                "Kits - Copy",
                f'**{from_server}** has no configured kits to copy.\nUse `/kits config add` to set some up first.',
            ))

        # Determine targets
        all_rows = await get_all_server_rows(inter.guild.id)
        if to_server.lower() == "all":
            targets = [r for r in all_rows if r["name"].lower() != from_server.lower()]
        else:
            dst_row = await get_server_row(inter.guild.id, to_server)
            if not dst_row:
                return await inter.followup.send(embed=error_embed("Target Not Found", f"No server **{to_server}**."))
            if dst_row["name"].lower() == from_server.lower():
                return await inter.followup.send(embed=_e("Kits - Copy", "Cannot copy to the same server."))
            targets = [dst_row]

        copied_details: List[str] = []
        skipped_details: List[str] = []

        for target in targets:
            tid          = str(target["server_id"])
            existing     = {k["kit_name"] for k in await get_all_kits(inter.guild.id, tid)}
            server_copied = 0
            server_skip   = 0

            for k in src_kits:
                if k["kit_name"] in existing and not overwrite:
                    server_skip += 1
                    continue
                await upsert_kit(
                    inter.guild.id, tid, k["kit_name"],
                    cooldown_minutes=k["cooldown_minutes"],
                    vip_only=bool(k["vip_only"]),
                    custom_role_id=k["custom_role_id"],
                    require_link=bool(k["require_link"]) if "require_link" in k.keys() else True,
                    copied_from=from_server,
                    trigger_name=k["trigger_name"],
                    trigger_command=k["trigger_command"],
                )
                server_copied += 1

            if server_copied:
                line = f"• **{target['name']}**: {server_copied} copied"
                if server_skip: line += f" ({server_skip} skipped)"
                copied_details.append(line)
            elif server_skip:
                skipped_details.append(f"• **{target['name']}**: all {server_skip} already configured")

        kit_summary = "\n".join(
            f"• **{k['kit_name']}** — {k['cooldown_minutes']}m cooldown"
            + (" (VIP)" if k["vip_only"] else "")
            for k in src_kits[:10]
        )
        if len(src_kits) > 10:
            kit_summary += f"\n• … and {len(src_kits) - 10} more"

        desc  = f'**Copied kits from "{from_server}"**\n\n'
        desc += f"**Source kits ({len(src_kits)}):**\n{kit_summary}\n\n"
        if copied_details:
            desc += f"**✅ Copied to {len(copied_details)} server(s):**\n" + "\n".join(copied_details)
        if skipped_details:
            desc += f"\n\n**⚠️ Skipped {len(skipped_details)} server(s):**\n" + "\n".join(skipped_details)
            desc += "\n\n*Use `overwrite: True` to replace existing configs.*"

        color = SUCCESS_COLOR if copied_details else BRAND_COLOR
        e = discord.Embed(title="Kits - Copy", description=desc, color=color)
        e.set_thumbnail(url="https://i.imgur.com/Ldc7r85.png")
        await inter.followup.send(embed=e)
        log.info("[Kits] Copy from %s to %s — %d servers updated", from_server, to_server, len(copied_details))

    # ─── /kits debug ──────────────────────────────────────────────────────────

    @kits.command(name="debug", description="Debug kit configuration for a server (admin only)")
    @app_commands.describe(server="Server name")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_debug(self, inter: discord.Interaction, server: str):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator required."), ephemeral=True
            )
        await inter.response.defer(ephemeral=True)

        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(embed=error_embed("Server Not Found", f"No server **{server}**."))

        server_id = str(row["server_id"])
        kit_rows  = await get_all_kits(inter.guild.id, server_id)
        enabled   = await kits_enabled(inter.guild.id, server_id)

        # Active cooldowns
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM kit_cooldowns WHERE guild_id=? AND expires_at>? ORDER BY expires_at LIMIT 20",
                (inter.guild.id, int(time.time() * 1000)),
            )
            active_cds = await cur.fetchall()

        now = int(time.time() * 1000)
        info  = f"**Debug — {server}**\n\n"
        info += f"**Server Status:**\n"
        info += f"• Kits enabled: {'✅' if enabled else '❌'}\n"
        info += f"• Total configured kits: **{len(kit_rows)}**\n\n"

        info += "**Kit Configurations:**\n"
        for k in kit_rows[:10]:
            info += (
                f"**{k['kit_name']}** — {k['cooldown_minutes']}m cooldown"
                + (" | VIP" if k["vip_only"] else "")
                + (f" | Role: <@&{k['custom_role_id']}>" if k["custom_role_id"] else "")
                + (
                    f" | Link required: {'Yes' if ('require_link' not in k.keys() or k['require_link']) else 'No'}"
                )
                + "\n"
            )
        if len(kit_rows) > 10:
            info += f"… and {len(kit_rows) - 10} more\n"

        info += f"\n**Active Cooldowns ({len(active_cds)}):**\n"
        for cd in active_cds[:10]:
            remaining = cd["expires_at"] - now
            info += f"• <@{cd['user_id']}> → **{cd['kit_name']}** — {_fmt_remaining(remaining)} left (from {cd['server_name']})\n"

        log.info("[Kits] Debug requested for %s by %s", server, inter.user)
        await inter.followup.send(content=info[:2000])



# ── KitCog — /kit toggle + /kit status ──────────────────────────────────────────────────────────

class KitCog(commands.Cog):
    """Kit claiming toggle (/kit toggle + /kit status)."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    kit = app_commands.Group(name="kit", description="Kit management")

    @kit.command(name="toggle", description="Enable or disable kit claiming for a server")
    @app_commands.describe(server="Server to toggle kit claiming on")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_toggle(self, inter: discord.Interaction, server: str):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=error_embed("Permission Denied", "Administrator required."), ephemeral=True
            )
        await inter.response.defer(ephemeral=True)
        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No registered server named **{server}**.")
            )
        server_id         = str(row["server_id"])
        currently_enabled = await kits_enabled(inter.guild.id, server_id)
        new_state         = not currently_enabled
        await set_kits_enabled(inter.guild.id, server_id, new_state)
        status = "✅ Enabled" if new_state else "🔒 Disabled"
        desc   = (
            "Players can now claim kits on this server."
            if new_state
            else "Kit claiming is now **disabled**. Players will be blocked until re-enabled."
        )
        e = discord.Embed(title=f"Kit Claiming {status}", color=SUCCESS_COLOR)
        e.description = f"**{server}**\n\n{desc}"
        e.add_field(name="New Status", value="✅ On" if new_state else "🔒 Off", inline=True)
        e.set_footer(text=f"Changed by {inter.user.display_name} | Server: {server}")
        log.info("[Kit] %s toggled kit claiming on %s → %s", inter.user, server, "ON" if new_state else "OFF")
        await inter.followup.send(embed=e)

    @kit.command(name="status", description="Check whether kit claiming is enabled on a server")
    @app_commands.describe(server="Server to check")
    @app_commands.autocomplete(server=_ac_server)
    async def cmd_status(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=True)
        row = await get_server_row(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=error_embed("Server Not Found", f"No registered server named **{server}**.")
            )
        server_id = str(row["server_id"])
        enabled   = await kits_enabled(inter.guild.id, server_id)
        e = discord.Embed(title="Kit Claiming Status", color=BRAND_COLOR)
        e.add_field(name="Server", value=server,                                     inline=True)
        e.add_field(name="Status", value="✅ Enabled" if enabled else "🔒 Disabled", inline=True)
        await inter.followup.send(embed=e)


# ── Setup ─────────────────────────────────────────────────────────────────────

async def setup(bot: commands.Bot):
    await _ensure_tables()
    await bot.add_cog(KitsCog(bot))
    await bot.add_cog(KitCog(bot))
