
# cogs/server_setup.py
# Admin setup commands — Ascend Bot.
#
# /setuproles    — Set guild-wide permission roles (admin, linked, console, vip)
# /setupchannels — Assign log/notification channels per game server
#
# Uses stdlib sqlite3 only — no aiosqlite required.
# Log-channel server autocomplete pulls from the connected game_servers table.

from __future__ import annotations

import asyncio
import os
import sqlite3
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

# Match the same DB path used by game_servers.py so autocomplete finds servers
try:
    from db import DB_PATH  # type: ignore
except ImportError:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bot_data.db")

EMBED_COLOR     = 0xFFFFFF
EMBED_COLOR_ERR = 0xFF0000


# ── DB bootstrap ──────────────────────────────────────────────────────────────

def _db_init() -> None:
    con = sqlite3.connect(DB_PATH)

    # Keep the old per-server table intact for existing data.
    con.execute("""
        CREATE TABLE IF NOT EXISTS server_roles (
            guild_id            INTEGER NOT NULL,
            server_id           TEXT    NOT NULL,
            admin_role          TEXT,
            linked_user_role    TEXT,
            console_access_role TEXT,
            vip_role            TEXT,
            PRIMARY KEY (guild_id, server_id)
        )
    """)

    # Role configuration is guild-wide and does not require a game server.
    con.execute("""
        CREATE TABLE IF NOT EXISTS guild_roles (
            guild_id            INTEGER PRIMARY KEY,
            admin_role          TEXT,
            linked_user_role    TEXT,
            console_access_role TEXT,
            vip_role            TEXT
        )
    """)

    # Per-server channels
    con.execute("""
        CREATE TABLE IF NOT EXISTS server_channels (
            guild_id             INTEGER NOT NULL,
            server_id            TEXT    NOT NULL,
            console_channel      TEXT,
            console_logs_channel TEXT,
            command_logs_channel TEXT,
            killfeed_channel     TEXT,
            zone_logs_channel    TEXT,
            orp_channel          TEXT,
            autokit_channel      TEXT,
            admin_logs_channel   TEXT,
            spawn_logs_channel   TEXT,
            PRIMARY KEY (guild_id, server_id)
        )
    """)
    for col in ("autokit_channel", "admin_logs_channel", "spawn_logs_channel"):
        try:
            con.execute(f"ALTER TABLE server_channels ADD COLUMN {col} TEXT")
        except Exception:
            pass

    # Patch game_servers table if a previous version of this cog created it
    # with a minimal schema — adds any missing RCON columns so game_servers.py works.
    for col_def in [
        "rcon_host     TEXT    NOT NULL DEFAULT ''",
        "rcon_port     INTEGER NOT NULL DEFAULT 0",
        "rcon_password TEXT    NOT NULL DEFAULT ''",
        "region        TEXT    NOT NULL DEFAULT ''",
        "added_by      INTEGER NOT NULL DEFAULT 0",
        "added_at      INTEGER NOT NULL DEFAULT 0",
    ]:
        try:
            con.execute(f"ALTER TABLE game_servers ADD COLUMN {col_def}")
        except Exception:
            pass  # column already exists — that's fine

    con.commit()
    con.close()


# ── DB helpers ────────────────────────────────────────────────────────────────

def _get_server_sync(guild_id: int, name: str) -> Optional[sqlite3.Row]:
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
            (guild_id, name),
        ).fetchone()
        con.close()
        return row
    except Exception:
        return None


def _list_servers_sync(guild_id: int, current: str) -> list[str]:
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


def _upsert_roles_sync(guild_id: int, server_id: str, updates: dict) -> None:
    cols = ", ".join(updates.keys())
    placeholders = ", ".join("?" for _ in updates)
    update_clause = ", ".join(f"{k}=excluded.{k}" for k in updates)
    con = sqlite3.connect(DB_PATH)
    con.execute(
        f"""INSERT INTO server_roles (guild_id, server_id, {cols})
            VALUES (?, ?, {placeholders})
            ON CONFLICT(guild_id, server_id) DO UPDATE SET {update_clause}""",
        [guild_id, server_id] + list(updates.values()),
    )
    con.commit()
    con.close()


def _upsert_guild_roles_sync(guild_id: int, updates: dict) -> None:
    cols = ", ".join(updates.keys())
    placeholders = ", ".join("?" for _ in updates)
    update_clause = ", ".join(f"{k}=excluded.{k}" for k in updates)
    con = sqlite3.connect(DB_PATH)
    con.execute(
        f"""INSERT INTO guild_roles (guild_id, {cols})
            VALUES (?, {placeholders})
            ON CONFLICT(guild_id) DO UPDATE SET {update_clause}""",
        [guild_id] + list(updates.values()),
    )
    con.commit()
    con.close()


def _get_guild_role_sync(guild_id: int, role_key: str) -> Optional[str]:
    allowed = {
        "admin_role",
        "linked_user_role",
        "console_access_role",
        "vip_role",
    }
    if role_key not in allowed:
        raise ValueError(f"Unknown role key: {role_key}")
    con = sqlite3.connect(DB_PATH)
    try:
        row = con.execute(
            f"SELECT {role_key} FROM guild_roles WHERE guild_id=?",
            (guild_id,),
        ).fetchone()
        return row[0] if row else None
    finally:
        con.close()


def _upsert_channels_sync(guild_id: int, server_id: str, updates: dict) -> None:
    cols = ", ".join(updates.keys())
    placeholders = ", ".join("?" for _ in updates)
    update_clause = ", ".join(f"{k}=excluded.{k}" for k in updates)
    con = sqlite3.connect(DB_PATH)
    con.execute(
        f"""INSERT INTO server_channels (guild_id, server_id, {cols})
            VALUES (?, ?, {placeholders})
            ON CONFLICT(guild_id, server_id) DO UPDATE SET {update_clause}""",
        [guild_id, server_id] + list(updates.values()),
    )
    con.commit()
    con.close()


# ── Async wrappers ────────────────────────────────────────────────────────────

async def _get_server(guild_id: int, name: str):
    return await asyncio.get_running_loop().run_in_executor(
        None, _get_server_sync, guild_id, name
    )


async def _upsert_roles(guild_id: int, server_id: str, updates: dict) -> None:
    await asyncio.get_running_loop().run_in_executor(
        None, _upsert_roles_sync, guild_id, server_id, updates
    )


async def _upsert_guild_roles(guild_id: int, updates: dict) -> None:
    await asyncio.get_running_loop().run_in_executor(
        None, _upsert_guild_roles_sync, guild_id, updates
    )


async def _get_guild_role(guild_id: int, role_key: str) -> Optional[str]:
    return await asyncio.get_running_loop().run_in_executor(
        None, _get_guild_role_sync, guild_id, role_key
    )


async def _upsert_channels(guild_id: int, server_id: str, updates: dict) -> None:
    await asyncio.get_running_loop().run_in_executor(
        None, _upsert_channels_sync, guild_id, server_id, updates
    )


async def assign_linked_user_role(member: discord.Member) -> bool:
    """Give a newly linked member the guild-wide linked role, if configured.

    The linking cog can call this after its account record has been committed.
    It deliberately does not depend on any game server being registered.
    """
    role_id = await _get_guild_role(member.guild.id, "linked_user_role")
    if not role_id:
        return False

    role = member.guild.get_role(int(role_id))
    if role is None:
        return False

    if role not in member.roles:
        await member.add_roles(role, reason="Player linked their game account")
    return True


# ── Autocomplete — reads game_servers table owned by game_servers.py ──────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    try:
        names = await asyncio.get_running_loop().run_in_executor(
            None, _list_servers_sync, inter.guild.id, current
        )
        return [app_commands.Choice(name=n, value=n) for n in names]
    except Exception:
        return []


# ── Helpers ───────────────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


def _ok(title: str, desc: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=EMBED_COLOR)
    e.set_footer(text=title, icon_url=guild.icon.url if guild.icon else None)
    e.timestamp = discord.utils.utcnow()
    return e


def _err(title: str, desc: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=EMBED_COLOR_ERR)
    e.set_footer(text=title, icon_url=guild.icon.url if guild.icon else None)
    e.timestamp = discord.utils.utcnow()
    return e


# ── Cog ───────────────────────────────────────────────────────────────────────

class ServerSetupCog(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def cog_load(self) -> None:
        await asyncio.get_running_loop().run_in_executor(None, _db_init)

    # ── /setuproles ───────────────────────────────────────────────────────────

    @app_commands.command(
        name="setuproles",
        description="Set this server's permission roles (admin only)",
    )
    @app_commands.describe(
        admin_role="Admin role — required to use admin commands",
        linked_user_role="Role given to users after they link their IGN",
        console_access_role="Role that can use RCON console commands",
        vip_role="VIP role for this server",
    )
    async def setuproles(
        self,
        inter: discord.Interaction,
        admin_role: discord.Role | None = None,
        linked_user_role: discord.Role | None = None,
        console_access_role: discord.Role | None = None,
        vip_role: discord.Role | None = None,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err("Setup Roles — Permission Denied",
                           "You must have administrator permissions to use this command.",
                           inter.guild),
                ephemeral=True,
            )

        provided = {
            "admin_role":          admin_role,
            "linked_user_role":    linked_user_role,
            "console_access_role": console_access_role,
            "vip_role":            vip_role,
        }
        updates = {k: str(v.id) for k, v in provided.items() if v is not None}

        if not updates:
            return await inter.response.send_message(
                embed=_err("Setup Roles — Nothing to Set",
                           "Please provide at least one role to configure.",
                           inter.guild),
                ephemeral=True,
            )

        await inter.response.defer()

        await _upsert_guild_roles(inter.guild.id, updates)

        labels = {
            "admin_role":          "Admin",
            "linked_user_role":    "Linked User",
            "console_access_role": "Console Access",
            "vip_role":            "VIP",
        }
        lines = [f"**{labels[k]}:** {provided[k].mention}" for k in updates]
        e = _ok("Roles Updated", "Guild-wide roles have been saved.", inter.guild)
        e.add_field(name="Roles Set", value="\n".join(lines), inline=False)
        await inter.followup.send(embed=e)

    # ── /setupchannels ────────────────────────────────────────────────────────

    @app_commands.command(
        name="setupchannels",
        description="Set log/notification channels for a game server (admin only)",
    )
    @app_commands.describe(
        server="The game server to configure",
        console_channel="Where RCON console output is posted",
        console_logs_channel="Where teleport and console command logs are posted",
        command_logs_channel="Where general bot command logs are posted",
        killfeed_channel="Where the kill feed is posted",
        zone_logs_channel="Where zone event logs are posted",
        orp_channel="Where offline protection requests are posted",
        autokit_channel="Where autokit claim logs are posted",
        admin_logs_channel="Where admin give/spawn logs are posted",
        spawn_logs_channel="Where player spawn and respawn events are posted",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def setupchannels(
        self,
        inter: discord.Interaction,
        server: str,
        console_channel: discord.TextChannel | None = None,
        console_logs_channel: discord.TextChannel | None = None,
        command_logs_channel: discord.TextChannel | None = None,
        killfeed_channel: discord.TextChannel | None = None,
        zone_logs_channel: discord.TextChannel | None = None,
        orp_channel: discord.TextChannel | None = None,
        autokit_channel: discord.TextChannel | None = None,
        admin_logs_channel: discord.TextChannel | None = None,
        spawn_logs_channel: discord.TextChannel | None = None,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err("Setup Channels — Permission Denied",
                           "You must have administrator permissions to use this command.",
                           inter.guild),
                ephemeral=True,
            )

        provided = {
            "console_channel":      console_channel,
            "console_logs_channel": console_logs_channel,
            "command_logs_channel": command_logs_channel,
            "killfeed_channel":     killfeed_channel,
            "zone_logs_channel":    zone_logs_channel,
            "orp_channel":          orp_channel,
            "autokit_channel":      autokit_channel,
            "admin_logs_channel":   admin_logs_channel,
            "spawn_logs_channel":   spawn_logs_channel,
        }
        updates = {k: str(v.id) for k, v in provided.items() if v is not None}

        if not updates:
            return await inter.response.send_message(
                embed=_err("Setup Channels — Nothing to Set",
                           "Please provide at least one channel to configure.",
                           inter.guild),
                ephemeral=True,
            )

        await inter.response.defer()

        row = await _get_server(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err("Setup Channels — Server Not Found",
                           f'No connected game server named **"{server}"** was found.\n\n'
                           "Add one with **/pop-server add** first.",
                           inter.guild),
            )

        await _upsert_channels(inter.guild.id, row["server_id"], updates)

        labels = {
            "console_channel":      "Console Output",
            "console_logs_channel": "Console Logs",
            "command_logs_channel": "Command Logs",
            "killfeed_channel":     "Kill Feed",
            "zone_logs_channel":    "Zone Logs",
            "orp_channel":          "ORP Requests",
            "autokit_channel":      "Autokit Logs",
            "admin_logs_channel":   "Admin Logs",
            "spawn_logs_channel":   "Spawn Logs",
        }
        lines = [f"**{labels[k]}:** {provided[k].mention}" for k in updates]
        e = _ok("Channels Updated", f"Channels configured for **{server}**!", inter.guild)
        e.add_field(name="Channels Set", value="\n".join(lines), inline=False)
        await inter.followup.send(embed=e)

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ) -> None:
        msg = "An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ Administrator only."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(ServerSetupCog(bot))