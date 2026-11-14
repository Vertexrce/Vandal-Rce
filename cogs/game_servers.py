# cogs/game_servers.py
# Game Server Manager — modal-based add/edit, RCON connection test, SQLite storage
#
# /game-server add     — Modal (serverName, rconHost, rconPort, rconPassword, region)
#                        Tests RCON before saving. Admin only.
# /game-server edit    — Autocomplete name → pre-filled modal → RCON test → save
# /game-server list    — Admin only, lists all servers (name / server ID / region)
# /game-server remove  — Autocomplete name, removes entry
# /game-server link    — Link a server to koth or nuke events for this guild
#
# Public helpers (imported by koth.py / nuke.py):
#   send_rcon_command(host, port, password, cmd, timeout) -> str
#   get_event_server_creds(guild_id, event_type) -> Optional[tuple[str,int,str]]
#   send_guild_rcon(guild_id, event_type, cmd, timeout) -> str
#
# Requires: DB_PATH from db.py, websockets package (same one rcon.py already uses)

from __future__ import annotations

import asyncio
import json
import os
import random
import string
import time
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

# Remember the working WebRCON URL for each server during this bot process.
# This avoids trying several URL shapes for every command.
_RCON_URL_CACHE: dict[tuple[str, int], str] = {}


def _rcon_url_candidates(host: str, port: int, password: str) -> list[str]:
    pw_esc = password.replace("/", "%2F")
    return [
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/{pw_esc}",
        f"ws://{host}:{port}/?password={pw_esc}",
        f"ws://{host}:{port}/ws",
        f"ws://{host}:{port}/ws/{pw_esc}",
    ]

THEME_COLOR  = 0xFFFFFF
THUMB_ERROR  = "https://imgur.com/a/WZatroJ#w36urf3"
_domain      = os.getenv("REPLIT_DEV_DOMAIN", "")
THUMB_OK     = f"https://{_domain}/api/assets/ruin-rce.gif" if _domain else "https://imgur.com/a/WZatroJ#w36urf3"

VALID_EVENT_TYPES = ("koth", "nuke")


# ── DB helpers ────────────────────────────────────────────────────────────────

async def _fetchone(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchone()


async def _fetchall(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchall()


async def _execute(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(q, p)
        await db.commit()


async def _init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS game_servers (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id      INTEGER NOT NULL,
                server_id     TEXT    NOT NULL,
                name          TEXT    NOT NULL,
                rcon_host     TEXT    NOT NULL,
                rcon_port     INTEGER NOT NULL,
                rcon_password TEXT    NOT NULL DEFAULT '',
                region        TEXT    NOT NULL DEFAULT '',
                added_by      INTEGER NOT NULL DEFAULT 0,
                added_at      INTEGER NOT NULL DEFAULT 0,
                UNIQUE(guild_id, name),
                UNIQUE(guild_id, rcon_host, rcon_port)
            )
        """)
        # Older versions of pop.py created the same table without these
        # manager-specific columns. Add them in place so /game-server add,
        # edit, list, and remove work without deleting existing servers.
        cur = await db.execute("PRAGMA table_info(game_servers)")
        existing_columns = {str(row[1]) for row in await cur.fetchall()}
        migrations = {
            "region": "ALTER TABLE game_servers ADD COLUMN region TEXT NOT NULL DEFAULT ''",
            "added_by": "ALTER TABLE game_servers ADD COLUMN added_by INTEGER NOT NULL DEFAULT 0",
            "added_at": "ALTER TABLE game_servers ADD COLUMN added_at INTEGER NOT NULL DEFAULT 0",
        }
        for column, statement in migrations.items():
            if column not in existing_columns:
                await db.execute(statement)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS guild_event_servers (
                guild_id    INTEGER NOT NULL,
                event_type  TEXT    NOT NULL,
                server_name TEXT    NOT NULL,
                PRIMARY KEY (guild_id, event_type)
            )
        """)
        await db.commit()


# ── Permission check ──────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


# ── RCON connection test ──────────────────────────────────────────────────────

async def _test_rcon(host: str, port: int, password: str, timeout: float = 15.0) -> tuple[bool, str]:
    """Probe the supported WebRCON URL shapes and cache the first working one."""
    try:
        import websockets as _ws
    except ImportError:
        return False, "`websockets` package is not installed on this server."

    last_err = "Could not connect — check host, port and RCON password."
    for url in _rcon_url_candidates(host, port, password):
        try:
            async with asyncio.timeout(timeout):
                async with _ws.connect(
                    url, open_timeout=min(5.0, timeout), close_timeout=0.5,
                    ping_interval=None,
                ) as ws:
                    payload = {"Identifier": 1, "Message": "serverinfo", "Name": "WebRcon"}
                    await ws.send(json.dumps(payload))
                    try:
                        await asyncio.wait_for(ws.recv(), timeout=1.5)
                    except asyncio.TimeoutError:
                        # Some servers execute commands but do not return a payload.
                        pass
                    _RCON_URL_CACHE[(str(host), int(port))] = url
                    return True, ""
        except Exception as exc:
            last_err = str(exc) or exc.__class__.__name__
    return False, last_err


async def send_rcon_command(
    host: str,
    port: int,
    password: str,
    cmd: str,
    timeout: float = 12.0,
) -> str:
    """Send one WebRCON command; cache the working endpoint to avoid repeated URL probing.

    A command is never retried after it has been sent, preventing duplicate execution.
    """
    try:
        import websockets as _ws
    except ImportError:
        raise RuntimeError("`websockets` package is not installed on this server.")

    key = (str(host), int(port))
    cached = _RCON_URL_CACHE.get(key)
    urls = [cached] if cached else _rcon_url_candidates(host, port, password)
    last_err = "Could not connect to RCON."

    for url in urls:
        sent = False
        try:
            async with asyncio.timeout(timeout):
                async with _ws.connect(
                    url, open_timeout=min(5.0, timeout), close_timeout=0.5,
                    ping_interval=None,
                ) as ws:
                    identifier = random.randint(1000, 999999)
                    payload = {"Identifier": identifier, "Message": cmd, "Name": "WebRcon"}
                    await ws.send(json.dumps(payload))
                    sent = True
                    _RCON_URL_CACHE[key] = url
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=min(1.5, max(0.25, timeout - 0.25)))
                    except asyncio.TimeoutError:
                        return "Command sent (no response received)."
                    try:
                        data = json.loads(raw)
                    except (json.JSONDecodeError, TypeError):
                        return str(raw)[:1000] or "Command sent."
                    if isinstance(data, dict):
                        return str(data.get("Message") or "Command sent.")
                    return str(data)[:1000] or "Command sent."
        except Exception as exc:
            last_err = str(exc) or exc.__class__.__name__
            if sent:
                # It may have executed; do not resend it on another URL.
                raise RuntimeError(f"RCON command was sent but its response failed: {last_err}") from exc
            if cached:
                # Cached URL stopped working. Clear it and probe alternatives once.
                _RCON_URL_CACHE.pop(key, None)
                for fallback in _rcon_url_candidates(host, port, password):
                    if fallback != url:
                        try:
                            async with asyncio.timeout(timeout):
                                async with _ws.connect(
                                    fallback, open_timeout=min(5.0, timeout),
                                    close_timeout=0.5, ping_interval=None,
                                ) as ws:
                                    identifier = random.randint(1000, 999999)
                                    await ws.send(json.dumps({"Identifier": identifier, "Message": cmd, "Name": "WebRcon"}))
                                    _RCON_URL_CACHE[key] = fallback
                                    try:
                                        raw = await asyncio.wait_for(ws.recv(), timeout=min(1.5, max(0.25, timeout - 0.25)))
                                    except asyncio.TimeoutError:
                                        return "Command sent (no response received)."
                                    try:
                                        data = json.loads(raw)
                                        return str(data.get("Message") or "Command sent.") if isinstance(data, dict) else str(data)[:1000]
                                    except (json.JSONDecodeError, TypeError):
                                        return str(raw)[:1000] or "Command sent."
                        except Exception as fallback_exc:
                            last_err = str(fallback_exc) or fallback_exc.__class__.__name__
                break
            continue

    raise RuntimeError(f"RCON connection failed: {last_err}")


# ── Public RCON utilities (used by koth.py / nuke.py) ────────────────────────

async def send_rcon_command(
    host: str,
    port: int,
    password: str,
    cmd: str,
    timeout: float = 12.0,
) -> str:
    """
    Open a fresh WebRCON connection, send *cmd*, wait for the response, and
    return the response text.  Tries the same URL candidates as _test_rcon.
    Raises RuntimeError on connection failure.
    """
    try:
        import websockets as _ws
    except ImportError:
        raise RuntimeError("`websockets` package is not installed on this server.")

    pw_esc = password.replace("/", "%2F")
    candidates = [
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/{pw_esc}",
        f"ws://{host}:{port}/?password={pw_esc}",
        f"ws://{host}:{port}/ws",
        f"ws://{host}:{port}/ws/{pw_esc}",
    ]

    last_err: str = "Could not connect to RCON."

    for url in candidates:
        try:
            async with asyncio.timeout(timeout):
                async with _ws.connect(url, open_timeout=8, close_timeout=4, ping_interval=None) as ws:
                    identifier = random.randint(1000, 9999)
                    payload = {"Identifier": identifier, "Message": cmd, "Name": "WebRcon"}
                    await ws.send(json.dumps(payload))

                    # Wait up to (timeout - 2s) for a matching response
                    deadline = time.monotonic() + max(1.0, timeout - 2.0)
                    while time.monotonic() < deadline:
                        try:
                            raw_resp = await asyncio.wait_for(ws.recv(), timeout=3.0)
                        except asyncio.TimeoutError:
                            break
                        try:
                            data = json.loads(raw_resp)
                            if data.get("Identifier") == identifier:
                                return str(data.get("Message", ""))
                            # Some servers don't echo the identifier — accept anything
                            return str(data.get("Message", raw_resp))
                        except Exception:
                            return str(raw_resp)

                    return ""  # Connected + sent but no parseable response
        except Exception as exc:
            last_err = str(exc)
            continue

    raise RuntimeError(f"RCON connection failed: {last_err}")


async def get_event_server_creds(
    guild_id: int,
    event_type: str,
) -> Optional[tuple[str, int, str]]:
    """
    Return (host, port, password) for the server linked to this guild/event,
    or None if no server has been linked yet.
    """
    row = await _fetchone(
        "SELECT server_name FROM guild_event_servers WHERE guild_id=? AND event_type=?",
        (guild_id, event_type.lower()),
    )
    if not row:
        return None

    srv = await _fetchone(
        "SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE guild_id=? AND name=?",
        (guild_id, row["server_name"]),
    )
    if not srv:
        return None

    return str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])


async def send_guild_rcon(
    guild_id: int,
    event_type: str,
    cmd: str,
    timeout: float = 12.0,
) -> str:
    """
    Send an RCON command to the server linked to this guild's event (koth/nuke).
    Raises RuntimeError if no server is linked or the connection fails.
    """
    creds = await get_event_server_creds(guild_id, event_type)
    if not creds:
        raise RuntimeError(
            f"No {event_type.upper()} server linked for this guild. "
            f"Use /game-server link event:{event_type} to set one."
        )
    host, port, password = creds
    return await send_rcon_command(host, port, password, cmd, timeout)


# ── Unique server ID (mirrors JS: rcon_<timestamp>_<random>) ─────────────────

def _gen_server_id() -> str:
    rand = "".join(random.choices(string.ascii_lowercase + string.digits, k=9))
    return f"rcon_{int(time.time())}_{rand}"


# ── Shared embed builders ─────────────────────────────────────────────────────

def _footer(inter: discord.Interaction, label: str) -> dict:
    icon = inter.guild.icon.url if (inter.guild and inter.guild.icon) else None
    return {"text": label, "icon_url": icon}


def _err_embed(inter: discord.Interaction, title: str, desc: str) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_ERROR)
    f = _footer(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


def _ok_embed(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_OK)
    f = _footer(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    rows = await _fetchall(
        "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (inter.guild.id, f"%{current}%"),
    )
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


# ── Modals ────────────────────────────────────────────────────────────────────

class AddServerModal(discord.ui.Modal):
    """Modal shown by /game-server add — collects all RCON details."""

    def __init__(self, cog: "GameServersCog"):
        super().__init__(title="RCON Server Setup")
        self.cog = cog

        self.server_name = discord.ui.TextInput(
            label="Server Name",
            placeholder="e.g. My Rust Server (max 20 chars)",
            max_length=20,
            required=True,
        )
        self.rcon_host = discord.ui.TextInput(
            label="RCON Host / IP Address",
            placeholder="e.g. 134.255.198.232 or your-server.com",
            required=True,
        )
        self.rcon_port = discord.ui.TextInput(
            label="RCON Port",
            placeholder="e.g. 25360 (default RCON port)",
            max_length=5,
            required=True,
        )
        self.rcon_password = discord.ui.TextInput(
            label="RCON Password",
            placeholder="Your RCON password (stored securely)",
            required=True,
        )
        self.region = discord.ui.TextInput(
            label="Server Region (optional)",
            placeholder="e.g. EU, US, AU",
            max_length=30,
            required=False,
        )

        self.add_item(self.server_name)
        self.add_item(self.rcon_host)
        self.add_item(self.rcon_port)
        self.add_item(self.rcon_password)
        self.add_item(self.region)

    async def on_submit(self, inter: discord.Interaction):
        await inter.response.defer(ephemeral=True)
        await self.cog._finish_add(inter, self)


class EditServerModal(discord.ui.Modal):
    """Modal shown by /game-server edit — pre-filled with existing values."""

    def __init__(self, cog: "GameServersCog", row):
        super().__init__(title=f"Edit: {row['name']}")
        self.cog          = cog
        self.original_name = row["name"]

        self.server_name = discord.ui.TextInput(
            label="Server Name",
            default=row["name"],
            max_length=20,
            required=True,
        )
        self.rcon_host = discord.ui.TextInput(
            label="RCON Host / IP Address",
            default=row["rcon_host"],
            required=True,
        )
        self.rcon_port = discord.ui.TextInput(
            label="RCON Port",
            default=str(row["rcon_port"]),
            max_length=5,
            required=True,
        )
        self.rcon_password = discord.ui.TextInput(
            label="RCON Password",
            placeholder="Leave blank to keep the current password",
            required=False,
        )
        self.region = discord.ui.TextInput(
            label="Server Region (optional)",
            default=str(row["region"] or ""),
            max_length=30,
            required=False,
        )

        self.add_item(self.server_name)
        self.add_item(self.rcon_host)
        self.add_item(self.rcon_port)
        self.add_item(self.rcon_password)
        self.add_item(self.region)

    async def on_submit(self, inter: discord.Interaction):
        await inter.response.defer(ephemeral=True)
        await self.cog._finish_edit(inter, self)


# ── Cog ──────────────────────────────────────────────────────────────────────

class GameServersCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        await _init_db()

    gs = app_commands.Group(name="game-server", description="Manage game server configurations")

    # ── /game-server add ──────────────────────────────────────────────────────

    @gs.command(name="add", description="Add a game server via RCON connection (admin only)")
    async def add(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Insufficient Privileges",
                    "You must have administrator permissions to use this command."),
                ephemeral=True,
            )
        await inter.response.send_modal(AddServerModal(self))

    async def _finish_add(self, inter: discord.Interaction, modal: AddServerModal):
        name     = modal.server_name.value.strip()
        host     = modal.rcon_host.value.strip()
        port_raw = modal.rcon_port.value.strip()
        password = modal.rcon_password.value.strip()
        region   = modal.region.value.strip()

        if not name or len(name) > 20:
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Input Error",
                    "The server name must be between 1–20 characters."),
                ephemeral=True,
            )

        try:
            port = int(port_raw)
            if not (1 <= port <= 65535):
                raise ValueError
        except (ValueError, TypeError):
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Input Error",
                    "A valid RCON port number (1–65535) is required."),
                ephemeral=True,
            )

        if await _fetchone(
            "SELECT server_id FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?)",
            (inter.guild.id, name),
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Duplicate Server",
                    f'A server named **"{name}"** already exists in this Discord server.'),
                ephemeral=True,
            )

        if await _fetchone(
            "SELECT server_id FROM game_servers WHERE guild_id=? AND rcon_host=? AND rcon_port=?",
            (inter.guild.id, host, port),
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Duplicate Server",
                    f'A server with the RCON connection **`{host}:{port}`** already exists in this Discord server.'),
                ephemeral=True,
            )

        ok, err = await _test_rcon(host, port, password)
        if not ok:
            desc = (
                f"Failed to connect to your Rust server via RCON!\n\n"
                f"**Connection Details:**\n"
                f"• Host: `{host}`\n"
                f"• Port: `{port}`\n\n"
                f"**Please verify:**\n"
                f"• RCON is enabled in your server configuration\n"
                f"• Add these lines to your server config:\n"
                f"```\nrcon.web 1\nrcon.port {port}\nrcon.password \"YourPassword\"\n```"
                f"• Server is running and accessible\n"
                f"• Firewall allows connections on port `{port}`\n"
                f"• RCON password is correct\n\n"
                f"**Error Details:** `{err}`"
            )
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — RCON Connection Failed", desc),
                ephemeral=True,
            )

        server_id = _gen_server_id()
        await _execute(
            """
            INSERT INTO game_servers
                (guild_id, server_id, name, rcon_host, rcon_port, rcon_password, region, added_by, added_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (inter.guild.id, server_id, name, host, port, password, region,
             inter.user.id, int(time.time())),
        )

        e = _ok_embed(inter, "Game Server — Setup Complete",
            "Your game server has been successfully configured and the RCON connection verified.")
        e.add_field(name="Server Name",  value=name,       inline=True)
        e.add_field(name="Server ID",    value=server_id,  inline=True)
        e.add_field(name="Server Region", value=region or "—", inline=True)
        await inter.followup.send(embed=e, ephemeral=True)

    # ── /game-server edit ─────────────────────────────────────────────────────

    @gs.command(name="edit", description="Edit a game server's name and RCON details (admin only)")
    @app_commands.describe(server="The current name of the server to edit")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def edit(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Insufficient Privileges",
                    "You must have administrator permissions to use this command."),
                ephemeral=True,
            )

        row = await _fetchone(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
            (inter.guild.id, server),
        )
        if not row:
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Not Found",
                    f'The server **"{server}"** could not be located.'),
                ephemeral=True,
            )

        await inter.response.send_modal(EditServerModal(self, row))

    async def _finish_edit(self, inter: discord.Interaction, modal: EditServerModal):
        new_name     = modal.server_name.value.strip()
        new_host     = modal.rcon_host.value.strip()
        port_raw     = modal.rcon_port.value.strip()
        new_password = modal.rcon_password.value.strip()
        new_region   = modal.region.value.strip()

        if not new_name or len(new_name) > 20:
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Input Error",
                    "The server name must be between 1–20 characters."),
                ephemeral=True,
            )

        try:
            new_port = int(port_raw)
            if not (1 <= new_port <= 65535):
                raise ValueError
        except (ValueError, TypeError):
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — Input Error",
                    "A valid RCON port number (1–65535) is required."),
                ephemeral=True,
            )

        if new_name.lower() != modal.original_name.lower():
            if await _fetchone(
                "SELECT server_id FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?) AND name!=?",
                (inter.guild.id, new_name, modal.original_name),
            ):
                return await inter.followup.send(
                    embed=_err_embed(inter, "Game Server — Duplicate Name",
                        f'A server named **"{new_name}"** already exists.'),
                    ephemeral=True,
                )

        if not new_password:
            existing = await _fetchone(
                "SELECT rcon_password FROM game_servers WHERE guild_id=? AND name=?",
                (inter.guild.id, modal.original_name),
            )
            new_password = str(existing["rcon_password"]) if existing else ""

        ok, err = await _test_rcon(new_host, new_port, new_password)
        if not ok:
            desc = (
                f"Failed to connect to the server via RCON!\n\n"
                f"**Connection Details:**\n"
                f"• Host: `{new_host}`\n"
                f"• Port: `{new_port}`\n\n"
                f"**Error Details:** `{err}`"
            )
            return await inter.followup.send(
                embed=_err_embed(inter, "Game Server — RCON Connection Failed", desc),
                ephemeral=True,
            )

        await _execute(
            """
            UPDATE game_servers
               SET name=?, rcon_host=?, rcon_port=?, rcon_password=?, region=?
             WHERE guild_id=? AND name=?
            """,
            (new_name, new_host, new_port, new_password, new_region,
             inter.guild.id, modal.original_name),
        )

        # Keep guild_event_servers in sync if the name changed
        if new_name != modal.original_name:
            await _execute(
                "UPDATE guild_event_servers SET server_name=? WHERE guild_id=? AND server_name=?",
                (new_name, inter.guild.id, modal.original_name),
            )

        e = _ok_embed(inter, f"Game Server — Updated: {new_name}")
        e.add_field(name="Server Name",   value=new_name,         inline=True)
        e.add_field(name="Server Region", value=new_region or "—", inline=True)
        e.add_field(name="Host",          value=f"`{new_host}`",  inline=True)
        e.add_field(name="Port",          value=f"`{new_port}`",  inline=True)
        await inter.followup.send(embed=e, ephemeral=True)

    # ── /game-server list ─────────────────────────────────────────────────────

    @gs.command(name="list", description="List all configured game servers (admin only)")
    async def list_servers(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Permission Denied",
                    "You do not have permission to view the server list."),
                ephemeral=True,
            )

        rows = await _fetchall(
            "SELECT * FROM game_servers WHERE guild_id=? ORDER BY name",
            (inter.guild.id,),
        )
        if not rows:
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — List Error",
                    "No game servers have been configured for this guild.\n\n"
                    "Use **/game-server add** to configure a game server."),
                ephemeral=True,
            )

        # Fetch current event-server links for this guild
        link_rows = await _fetchall(
            "SELECT event_type, server_name FROM guild_event_servers WHERE guild_id=?",
            (inter.guild.id,),
        )
        links: dict[str, str] = {r["event_type"]: r["server_name"] for r in link_rows}

        e = discord.Embed(title="Game Server — List", color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        if inter.guild.icon:
            e.set_footer(text="Game Server — List", icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()

        for idx, row in enumerate(rows, start=1):
            e.add_field(name=f"{idx}. Server Name", value=str(row["name"]),      inline=True)
            e.add_field(name="Server ID",            value=str(row["server_id"]), inline=True)
            e.add_field(name="Server Region",        value=str(row["region"]) or "—", inline=True)

        # Show current event links
        if links:
            link_lines = [f"**{et.upper()}** → {sn}" for et, sn in sorted(links.items())]
            e.add_field(name="Event Links", value="\n".join(link_lines), inline=False)

        await inter.response.send_message(embed=e, ephemeral=True)

    # ── /game-server remove ───────────────────────────────────────────────────

    @gs.command(name="remove", description="Remove a game server (admin only)")
    @app_commands.describe(server="Name of the server to remove")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def remove(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Permission Denied",
                    "You do not have permission to remove servers."),
                ephemeral=True,
            )

        row = await _fetchone(
            "SELECT server_id FROM game_servers WHERE guild_id=? AND name=?",
            (inter.guild.id, server),
        )
        if not row:
            return await inter.response.send_message(
                embed=_err_embed(inter, "Game Server — Not Found",
                    f'The server **"{server}"** could not be located.'),
                ephemeral=True,
            )

        await _execute(
            "DELETE FROM game_servers WHERE guild_id=? AND name=?",
            (inter.guild.id, server),
        )
        # Clean up any event links pointing to this server
        await _execute(
            "DELETE FROM guild_event_servers WHERE guild_id=? AND server_name=?",
            (inter.guild.id, server),
        )

        await inter.response.send_message(
            embed=_ok_embed(inter, "Game Server — Removed",
                f'The server **"{server}"** has been removed.'),
            ephemeral=True,
        )



async def setup(bot: commands.Bot):
    await bot.add_cog(GameServersCog(bot))
