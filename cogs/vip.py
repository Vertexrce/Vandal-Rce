# cogs/vip.py
# Discord commands for adding/removing a linked player from the server VIP list.
#
# /vip add    — select a server and Discord member, then send:
#                VipID "player username"
# /vip remove — select a server and Discord member, then send:
#                removevip "player username"
#
# The selected member must already be linked with /link for the selected server.
# Command usage is recorded by cogs/logs.py in the configured command log channel.

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH


log = logging.getLogger("vip_cog")

THEME_COLOR = 0x00FFFF


async def _fetchone(query: str, params=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        return await cur.fetchone()


async def _fetchall(query: str, params=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        return await cur.fetchall()


async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    try:
        rows = await _fetchall(
            """
            SELECT name FROM game_servers
             WHERE guild_id=? AND name LIKE ?
             ORDER BY name LIMIT 25
            """,
            (inter.guild.id, f"%{current}%"),
        )
    except Exception:
        return []
    return [app_commands.Choice(name=row["name"], value=row["name"]) for row in rows]


async def _rcon_send(
    host: str,
    port: int,
    password: str,
    command: str,
    timeout: float = 15.0,
) -> str:
    """Send one RCON command to the selected game server."""
    try:
        import websockets
    except ImportError as exc:
        raise RuntimeError("The `websockets` package is not installed.") from exc

    escaped_password = password.replace("/", "%2F")
    candidates = (
        f"ws://{host}:{port}/{escaped_password}",
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/?password={escaped_password}",
        f"ws://{host}:{port}/ws/{escaped_password}",
        f"ws://{host}:{port}/ws",
    )
    last_error = "Could not connect to the game server."

    for url in candidates:
        try:
            async with websockets.connect(
                url,
                open_timeout=8,
                close_timeout=4,
                ping_interval=None,
            ) as ws:
                await ws.send(
                    json.dumps(
                        {
                            "Identifier": 1,
                            "Message": command,
                            "Name": "VipCog",
                        }
                    )
                )

                loop = asyncio.get_running_loop()
                deadline = loop.time() + timeout
                while loop.time() < deadline:
                    remaining = deadline - loop.time()
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    except asyncio.TimeoutError:
                        return "Command sent (no response received)."

                    try:
                        payload = json.loads(raw)
                    except (TypeError, json.JSONDecodeError):
                        continue

                    # Ignore server-pushed log frames and wait for our response.
                    if payload.get("Identifier") == 1:
                        return str(payload.get("Message", "") or "Command sent.")

                return "Command sent (no response received)."
        except Exception as exc:
            last_error = str(exc)

    raise RuntimeError(last_error)


def _quote_player_name(player_name: str) -> str:
    """Escape a linked username while preserving the requested quoted syntax."""
    return player_name.replace("\\", "\\\\").replace('"', '\\"')


async def _get_server(guild_id: int, server_name: str):
    return await _fetchone(
        """
        SELECT * FROM game_servers
         WHERE guild_id=? AND LOWER(name)=LOWER(?)
         LIMIT 1
        """,
        (guild_id, server_name.strip()),
    )


async def _get_linked_player(guild_id: int, server_id: str, discord_id: int):
    return await _fetchone(
        """
        SELECT gamer_tag, console
          FROM player_links
         WHERE guild_id=? AND server_id=? AND discord_id=?
         LIMIT 1
        """,
        (guild_id, server_id, discord_id),
    )


async def _has_permission(inter: discord.Interaction, server_id: str) -> bool:
    """Allow Discord admins, the owner, OWNER_ID, or the configured admin role."""
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False

    member = inter.user
    if member.guild_permissions.administrator or member.id == inter.guild.owner_id:
        return True
    if str(member.id) == os.getenv("OWNER_ID", "").strip():
        return True

    try:
        role_row = await _fetchone(
            "SELECT admin_role FROM server_roles WHERE guild_id=? AND server_id=?",
            (inter.guild.id, server_id),
        )
    except Exception:
        role_row = None

    admin_role = str(role_row["admin_role"]) if role_row and role_row["admin_role"] else ""
    return bool(admin_role and admin_role in {str(role.id) for role in member.roles})


def _embed(
    *,
    title: str,
    description: str,
    color: int = THEME_COLOR,
    guild: Optional[discord.Guild] = None,
) -> discord.Embed:
    embed = discord.Embed(title=title, description=description, color=color)
    if guild and guild.icon:
        embed.set_footer(text=guild.name, icon_url=guild.icon.url)
    embed.timestamp = discord.utils.utcnow()
    return embed


class VipCog(commands.Cog):
    """Add and remove linked players from a Rust Console Edition VIP list."""

    vip = app_commands.Group(name="vip", description="Manage linked player VIP access")

    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def _run_vip(
        self,
        inter: discord.Interaction,
        server_name: str,
        member: discord.Member,
        *,
        add: bool,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)

        server = await _get_server(inter.guild.id, server_name)
        if not server:
            return await inter.followup.send(
                embed=_embed(
                    title="VIP — Server Not Found",
                    description=f'No game server named **"{server_name}"** is configured.',
                    color=0xFF0000,
                    guild=inter.guild,
                ),
                ephemeral=True,
            )

        if not await _has_permission(inter, str(server["server_id"])):
            return await inter.followup.send(
                embed=_embed(
                    title="VIP — Permission Denied",
                    description="You need administrator permissions or the configured admin role.",
                    color=0xFF0000,
                    guild=inter.guild,
                ),
                ephemeral=True,
            )

        link = await _get_linked_player(
            inter.guild.id,
            str(server["server_id"]),
            member.id,
        )
        if not link:
            return await inter.followup.send(
                embed=_embed(
                    title="VIP — User Not Linked",
                    description=(
                        f"{member.mention} is not linked to **{server['name']}**.\n"
                        "They must use **/link** for this server first."
                    ),
                    color=0xFF0000,
                    guild=inter.guild,
                ),
                ephemeral=True,
            )

        player_name = str(link["gamer_tag"]).strip()
        command = (
            f'VipID "{_quote_player_name(player_name)}"'
            if add
            else f'removevip "{_quote_player_name(player_name)}"'
        )

        try:
            response = await _rcon_send(
                str(server["rcon_host"]),
                int(server["rcon_port"]),
                str(server["rcon_password"]),
                command,
            )
        except Exception as exc:
            log.exception("VIP RCON command failed for server %s", server["server_id"])
            return await inter.followup.send(
                embed=_embed(
                    title="VIP — RCON Failed",
                    description=f"Could not send the VIP command: `{str(exc)[:900]}`",
                    color=0xFF0000,
                    guild=inter.guild,
                ),
                ephemeral=True,
            )

        if response.startswith("RCON_ERROR"):
            return await inter.followup.send(
                embed=_embed(
                    title="VIP — RCON Failed",
                    description=f"`{response[:1000]}`",
                    color=0xFF0000,
                    guild=inter.guild,
                ),
                ephemeral=True,
            )

        action = "Added to VIP" if add else "Removed from VIP"
        result = _embed(
            title=f"✅ {action}",
            description=f"{member.mention} is linked as **{player_name}**.",
            guild=inter.guild,
        )
        result.add_field(name="Server", value=str(server["name"]), inline=True)
        result.add_field(name="RCON Command", value=f"`{command}`", inline=False)
        if response and response not in {
            "Command sent.",
            "Command sent (no response received).",
        }:
            result.add_field(name="Server Response", value=response[:1000], inline=False)
        await inter.followup.send(embed=result, ephemeral=True)

    @vip.command(name="add", description="Add a linked player to the server VIP list")
    @app_commands.describe(
        server="The game server to update",
        user="The Discord user whose linked player should receive VIP",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def add(
        self,
        inter: discord.Interaction,
        server: str,
        user: discord.Member,
    ) -> None:
        await self._run_vip(inter, server, user, add=True)

    @vip.command(name="remove", description="Remove a linked player from the server VIP list")
    @app_commands.describe(
        server="The game server to update",
        user="The Discord user whose linked player should lose VIP",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def remove(
        self,
        inter: discord.Interaction,
        server: str,
        user: discord.Member,
    ) -> None:
        await self._run_vip(inter, server, user, add=False)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(VipCog(bot))