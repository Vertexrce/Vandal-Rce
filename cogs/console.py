# cogs/console.py
# Console — send WebRCON commands or prepare a Nitrado Live Console handoff
#
# /console server:<autocomplete> command:<text>   — slash command
# !console <server_name> <command>                — prefix command
#   Server name is the first word after !console, command is the rest.
#   Server list is pulled from the game_servers table (same DB as game_servers.py).
#   Permission: Discord Administrator, guild owner, OWNER_ID env-var, or a role
#   stored in clan_roles (consoleAccessRole / adminRole / ownerRole / moderatorRole).
#
# Requires: DB_PATH from db.py, websockets package

from __future__ import annotations

import asyncio
import inspect
import json
import os
from urllib.parse import quote, urlsplit

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from helpers.rcon import is_nitrado_rce_mode, NITRADO_RCE_MESSAGE

try:
    from config import THEME_COLOR, THUMBNAIL_URL
except (ImportError, AttributeError):
    THEME_COLOR   = 0xFF0000
    _domain       = os.getenv("REPLIT_DEV_DOMAIN", "")
    THUMBNAIL_URL = (
        f"https://{_domain}/api/assets/vandal6x.png"
        if _domain
        else ""
    )

def _set_safe_thumbnail(embed: discord.Embed) -> None:
    """Only attach a thumbnail when the configured value is a valid HTTP(S) URL."""
    value = str(THUMBNAIL_URL or "").strip()
    try:
        parsed = urlsplit(value)
        image_path = (parsed.path or "").lower()
        direct_image = image_path.endswith((".png", ".jpg", ".jpeg", ".gif", ".webp"))
        if (
            parsed.scheme in ("http", "https")
            and parsed.netloc
            and parsed.hostname
            and direct_image
        ):
            embed.set_thumbnail(url=value)
    except (TypeError, ValueError):
        # A bad optional thumbnail must never prevent the console embed from sending.
        return

_NO_ROLE_MSG = "You must have the console access role \U0001f511 `console key` to use this command!"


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


# ── Server autocomplete ────────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    rows = await _fetchall(
        "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (inter.guild.id, f"%{current}%"),
    )
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


# ── Permission check ──────────────────────────────────────────────────────────

async def _check_access_slash(inter: discord.Interaction, server_id: str) -> tuple[bool, str]:
    member = inter.user
    if not isinstance(member, discord.Member):
        return False, "Could not resolve your guild membership."

    member_role_ids = {str(r.id) for r in member.roles}
    role_id = await _configured_console_role(inter.guild.id, server_id)
    if role_id and role_id in member_role_ids:
        return True, ""

    return False, _NO_ROLE_MSG


async def _check_access_prefix(ctx: commands.Context, server_id: str) -> tuple[bool, str]:
    member = ctx.author
    if not isinstance(member, discord.Member):
        return False, "Could not resolve your guild membership."

    member_role_ids = {str(r.id) for r in member.roles}
    role_id = await _configured_console_role(ctx.guild.id, server_id)
    if role_id and role_id in member_role_ids:
        return True, ""

    return False, _NO_ROLE_MSG


# ── RCON send ─────────────────────────────────────────────────────────────────

async def _rcon_send(host: str, port: int, password: str, command: str, timeout: float = 18.0) -> str:
    """Use the shared provider-aware RCON sender."""
    from cogs.game_servers import send_rcon_command
    return await send_rcon_command(host, port, password, command, timeout=timeout)


def _manual_console_embed(server_name: str, commands: list[str], guild=None) -> discord.Embed:
    """Prepare copy-ready commands; this embed never claims they were executed."""
    safe_commands = [command.replace("```", "ˋˋˋ") for command in commands]
    body = "\n".join(safe_commands)
    if len(body) > 3500:
        body = body[:3490] + "\n…"
    embed = discord.Embed(
        title="📋 Ready for Nitrado Live Console",
        description=(
            "**Not executed.** Nitrado Rust Console Edition does not expose external RCON. "
            "Copy these commands into your server's **Live Console** in the Nitrado panel.\n\n"
            f"```\n{body}\n```"
        ),
        color=THEME_COLOR,
    )
    embed.add_field(name="Server", value=server_name, inline=True)
    embed.set_footer(text="Manual handoff • No command was sent by the bot")
    embed.timestamp = discord.utils.utcnow()
    return embed


# ── Embed helpers ─────────────────────────────────────────────────────────────

def _err_embed(title: str, desc: str, guild: discord.Guild | None = None) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    _set_safe_thumbnail(e)
    if guild and guild.icon:
        e.set_footer(text=guild.name, icon_url=guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e


def _ok_embed(title: str, command: str, server_name: str, response: str, guild: discord.Guild | None = None) -> discord.Embed:
    e = discord.Embed(
        title=title,
        description=f"**Command:**\n```\n{command}\n```",
        color=THEME_COLOR,
    )
    _set_safe_thumbnail(e)
    e.add_field(name="Server", value=server_name, inline=True)
    if response and response not in ("Command sent.", "Command sent (no response received)."):
        e.add_field(name="Response", value=f"```\n{response[:1000]}\n```", inline=False)
    if guild and guild.icon:
        e.set_footer(text=server_name, icon_url=guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e


def _multi_ok_embed(
    server_name: str,
    results: list[tuple[str, str | None]],
    guild: discord.Guild | None = None,
    requested_by: discord.Member | discord.User | None = None,
) -> discord.Embed:
    """Embed for multiple commands — numbered ✅/❌ list + summary table."""
    _silent = {"Command sent.", "Command sent (no response received)."}
    success = sum(
        1 for _, r in results
        if r is None or (not str(r).startswith("❌") and r not in _silent)
        or r in _silent
    )
    fail = len(results) - success

    lines: list[str] = []
    for i, (cmd, resp) in enumerate(results, 1):
        is_err = resp is not None and str(resp).startswith("❌")
        icon   = "❌" if is_err else "✅"
        lines.append(f"{icon} {i}. {cmd}")
        if resp and resp not in _silent:
            # Indent the server response; cap per-line to keep embed readable
            for resp_line in resp.strip().splitlines()[:4]:
                lines.append(f"\u2003{resp_line[:180]}")

    desc = "\n".join(lines)
    if len(desc) > 3800:
        desc = desc[:3790] + "\n…"

    e = discord.Embed(
        title="🖥️ Console Commands Executed",
        description=desc,
        color=THEME_COLOR,
    )
    _set_safe_thumbnail(e)

    # Summary row — three inline fields like the screenshot
    status_str = f"✅{success}" + (f" | ❌{fail}" if fail else "")
    e.add_field(name="Server",         value=server_name,      inline=True)
    e.add_field(name="Total Commands", value=str(len(results)), inline=True)
    e.add_field(name="Status",         value=status_str,        inline=True)

    # Footer: "Requested by username"
    if requested_by:
        e.set_footer(
            text=f"Requested by {requested_by.display_name}",
            icon_url=requested_by.display_avatar.url,
        )
    elif guild and guild.icon:
        e.set_footer(text=server_name, icon_url=guild.icon.url)

    e.timestamp = discord.utils.utcnow()
    return e


# ── DB init ───────────────────────────────────────────────────────────────────

async def _init_console_db():
    async with aiosqlite.connect(DB_PATH) as db:
        # /setuproles stores the current guild-wide role configuration here.
        await db.execute("""
            CREATE TABLE IF NOT EXISTS guild_roles (
                guild_id            INTEGER PRIMARY KEY,
                admin_role          TEXT,
                linked_user_role    TEXT,
                console_access_role TEXT,
                vip_role            TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_roles (
                guild_id            INTEGER NOT NULL,
                server_id           TEXT    NOT NULL,
                console_access_role TEXT,
                admin_role          TEXT,
                owner_role          TEXT,
                moderator_role      TEXT,
                PRIMARY KEY (guild_id, server_id)
            )
        """)
        await db.commit()


async def _configured_console_role(guild_id: int, server_id: str) -> str | None:
    """Use /setuproles' guild role, falling back to older per-server settings."""
    try:
        row = await _fetchone(
            "SELECT console_access_role FROM guild_roles WHERE guild_id=?",
            (guild_id,),
        )
        if row and row["console_access_role"]:
            return str(row["console_access_role"])
    except Exception:
        # Older databases may not have been initialized by server_setup yet.
        pass

    try:
        row = await _fetchone(
            "SELECT console_access_role FROM server_roles "
            "WHERE guild_id=? AND server_id=?",
            (guild_id, server_id),
        )
        if row and row["console_access_role"]:
            return str(row["console_access_role"])
    except Exception:
        pass
    return None


# ── Shared RCON logic ─────────────────────────────────────────────────────────

async def _resolve_server_by_name(guild_id: int, name: str):
    """Look up a server row by exact name (case-insensitive)."""
    return await _fetchone(
        "SELECT * FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?)",
        (guild_id, name.strip()),
    )


async def _get_all_servers(guild_id: int):
    return await _fetchall(
        "SELECT * FROM game_servers WHERE guild_id=? ORDER BY name",
        (guild_id,),
    )


async def _resolve_server_greedy(guild_id: int, args: str):
    """
    Try to find a server whose name matches a prefix of args.
    Tries the longest possible match first (most words → fewest).
    Returns (server_row, remaining_command) or (None, "").
    Newlines in the command portion are preserved.
    """
    rows = await _get_all_servers(guild_id)
    if not rows:
        return None, ""

    # Only tokenise the first line so multiline command bodies stay intact
    first_line = args.split("\n")[0] if "\n" in args else args
    words = first_line.split()

    # Try matching from longest to shortest prefix
    for num_words in range(len(words), 0, -1):
        candidate_name = " ".join(words[:num_words])
        for row in rows:
            if row["name"].lower() == candidate_name.lower():
                # Slice the original args string after the server name so
                # newlines in the command body are never destroyed
                remaining = args[len(candidate_name):].lstrip(" \t")
                return row, remaining

    return None, ""


# ── Cog ───────────────────────────────────────────────────────────────────────

class ConsoleCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        await _init_console_db()

    # ── /console — slash command ───────────────────────────────────────────────

    @app_commands.command(name="console", description="Send or prepare a console command for a game server.")
    @app_commands.describe(
        server  = "The game server to target",
        command = "The console command to send",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def console_slash(self, inter: discord.Interaction, server: str, command: str):
        await inter.response.defer(ephemeral=False)

        row = await _resolve_server_by_name(inter.guild.id, server)
        if not row:
            all_servers = await _get_all_servers(inter.guild.id)
            if all_servers:
                names = "\n".join(f"• `{r['name']}`" for r in all_servers)
                hint = f"Registered servers:\n{names}"
            else:
                hint = "No servers registered. Use `/game-server add` to add one."
            return await inter.followup.send(
                embed=_err_embed("❌ Server Not Found",
                    f'No game server named **"{server}"** is registered.\n\n{hint}',
                    inter.guild),
                ephemeral=True,
            )

        allowed, reason = await _check_access_slash(inter, str(row["server_id"]))
        if not allowed:
            return await inter.followup.send(
                embed=_err_embed("Permission Denied", reason, inter.guild),
                ephemeral=True,
            )

        server_name = str(row["name"])
        host        = str(row["rcon_host"])
        port        = int(row["rcon_port"])
        password    = str(row["rcon_password"])

        # Split on newlines or semicolons — always use the numbered embed
        raw_parts = command.splitlines() if "\n" in command else command.split(";")
        cmds = [c.strip() for c in raw_parts if c.strip()]

        if is_nitrado_rce_mode():
            return await inter.followup.send(
                embed=_manual_console_embed(server_name, cmds, inter.guild),
                ephemeral=True,
                allowed_mentions=discord.AllowedMentions.none(),
            )

        results: list[tuple[str, str | None]] = []
        for cmd in cmds:
            try:
                resp = await _rcon_send(host, port, password, cmd)
                results.append((cmd, resp))
            except Exception as exc:
                results.append((cmd, f"❌ Error: {exc}"))
                break
        await inter.followup.send(
            embed=_multi_ok_embed(server_name, results, inter.guild, inter.user)
        )

    # ── !console — prefix command ──────────────────────────────────────────────

    @commands.command(name="console", aliases=["rcon"])
    @commands.guild_only()
    async def console_prefix(self, ctx: commands.Context, *, args: str = ""):
        args = args.strip()

        if not args:
            return await ctx.send("❌ Please provide a server name on the first line after !console")

        server_row, command = await _resolve_server_greedy(ctx.guild.id, args)

        if not server_row:
            all_servers = await _get_all_servers(ctx.guild.id)
            if all_servers:
                return await ctx.send(
                    "❌ No commands provided. Use format:\n"
                    "```\n"
                    "!console\n"
                    "servername\n"
                    "command1\n"
                    "command2\n"
                    "```"
                )
            else:
                return await ctx.send("❌ No servers registered. Use `/game-server add` to add one.")

        command = command.strip()
        if not command:
            return await ctx.send(
                "❌ No commands provided. Use format:\n"
                "```\n"
                "!console\n"
                "servername\n"
                "command1\n"
                "command2\n"
                "```"
            )

        allowed, reason = await _check_access_prefix(ctx, str(server_row["server_id"]))
        if not allowed:
            return await ctx.send(embed=_err_embed("Permission Denied", reason, ctx.guild))

        # Split on newlines (primary) or semicolons (fallback) — always use numbered embed
        raw_parts = command.splitlines() if "\n" in command else command.split(";")
        cmds = [c.strip() for c in raw_parts if c.strip()]

        server_name = str(server_row["name"])
        host        = str(server_row["rcon_host"])
        port        = int(server_row["rcon_port"])
        password    = str(server_row["rcon_password"])

        if is_nitrado_rce_mode():
            return await ctx.send(
                embed=_manual_console_embed(server_name, cmds, ctx.guild),
                allowed_mentions=discord.AllowedMentions.none(),
            )

        # Send immediate feedback
        msg = await ctx.send(embed=discord.Embed(
            description=f"⏳ Sending **{len(cmds)}** command(s) to **{server_name}**...",
            color=THEME_COLOR,
        ))

        results: list[tuple[str, str | None]] = []
        for cmd in cmds:
            try:
                resp = await _rcon_send(host, port, password, cmd)
                results.append((cmd, resp))
            except Exception as exc:
                results.append((cmd, f"❌ Error: {exc}"))
                break  # stop on first RCON failure

        await msg.edit(embed=_multi_ok_embed(server_name, results, ctx.guild, ctx.author))

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(self, inter: discord.Interaction, error: app_commands.AppCommandError):
        msg = str(error)
        if inter.response.is_done():
            await inter.followup.send(f"❌ {msg}", ephemeral=True)
        else:
            await inter.response.send_message(f"❌ {msg}", ephemeral=True)

    @console_prefix.error
    async def console_prefix_error(self, ctx: commands.Context, error: commands.CommandError):
        if isinstance(error, commands.NoPrivateMessage):
            return await ctx.send("This command can only be used in a server.")
        await ctx.send(embed=_err_embed("❌ Error", str(error), ctx.guild))


async def setup(bot: commands.Bot):
    await bot.add_cog(ConsoleCog(bot))
