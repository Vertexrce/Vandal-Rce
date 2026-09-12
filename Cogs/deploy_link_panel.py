# cogs/deploy_link_panel.py  –  Deploys the account linking panel  –  Vertex Bot
#
# /deploylink  — Send the Link / Unlink button panel in a channel (admin only)
#
# Button interactions:
#   link_account_btn    → modal to collect IGN, then link
#   unlink_account_btn  → immediately unlinks the user
#
# All bot responses (link, unlink, errors) are ephemeral — only the person
# who clicked the button can see them.
#
# Uses the SAME data model as cogs/link.py:
#   - stdlib sqlite3 only – no aiosqlite required
#   - player_links(guild_id, discord_id, gamer_tag, linked_at) – one IGN per
#     user per guild, no per-server / console split
#   - linked_user_role / admin_role read from server_roles (set by /setuproles)

from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands
try:
    from config import THEME_COLOR, THUMBNAIL_URL, SERVER_NAME
except ImportError:
    import builtins as _builtins
    THEME_COLOR   = getattr(_builtins, "THEME_COLOR",   0xFF0000)
    THUMBNAIL_URL = getattr(_builtins, "THUMBNAIL_URL", "")
    SERVER_NAME   = getattr(_builtins, "SERVER_NAME",   "Server")


# ── DB path (shared with link.py / game_servers / server_setup) ─────────────
try:
    from db import DB_PATH  # type: ignore
except Exception:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bot_data.db")

EMBED_COLOR_OK  = 0x2ECC71
EMBED_COLOR_ERR = 0xFF0000

LINK_BTN_ID   = "link_account_btn"
UNLINK_BTN_ID = "unlink_account_btn"


# ── DB helpers (mirrors cogs/link.py) ────────────────────────────────────────

def _ensure_tables(con: sqlite3.Connection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS player_links (
            guild_id   INTEGER NOT NULL,
            discord_id INTEGER NOT NULL,
            gamer_tag  TEXT    NOT NULL,
            linked_at  INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (guild_id, discord_id)
        )
    """)


def _get_link_sync(guild_id: int, discord_id: int):
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM player_links WHERE guild_id=? AND discord_id=?",
            (guild_id, discord_id),
        ).fetchone()
        con.close()
        return row
    except Exception as exc:
        print(f"[deploy_link_panel] _get_link_sync error: {exc}", file=sys.stderr)
        return None


def _save_link_sync(guild_id: int, discord_id: int, gamer_tag: str) -> None:
    import time
    con = sqlite3.connect(DB_PATH)
    _ensure_tables(con)
    now = int(time.time())
    updated = con.execute(
        "UPDATE player_links SET gamer_tag=?, linked_at=? WHERE guild_id=? AND discord_id=?",
        (gamer_tag, now, guild_id, discord_id),
    ).rowcount
    if updated == 0:
        con.execute(
            "INSERT INTO player_links (guild_id, discord_id, gamer_tag, linked_at) VALUES (?,?,?,?)",
            (guild_id, discord_id, gamer_tag, now),
        )
    con.commit()
    con.close()


def _delete_link_sync(guild_id: int, discord_id: int) -> None:
    con = sqlite3.connect(DB_PATH)
    _ensure_tables(con)
    con.execute(
        "DELETE FROM player_links WHERE guild_id=? AND discord_id=?",
        (guild_id, discord_id),
    )
    con.commit()
    con.close()


def _get_linked_role_id_sync(guild_id: int) -> Optional[str]:
    try:
        con = sqlite3.connect(DB_PATH)
        row = con.execute(
            "SELECT linked_user_role FROM server_roles "
            "WHERE guild_id=? AND linked_user_role IS NOT NULL LIMIT 1",
            (guild_id,),
        ).fetchone()
        con.close()
        return str(row[0]) if row and row[0] else None
    except Exception:
        return None


def _get_admin_role_ids_sync(guild_id: int) -> list:
    try:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute(
            "SELECT admin_role FROM server_roles WHERE guild_id=? AND admin_role IS NOT NULL",
            (guild_id,),
        ).fetchall()
        con.close()
        return [str(r[0]) for r in rows if r[0]]
    except Exception:
        return []


# ── Async wrappers ────────────────────────────────────────────────────────────

def _in_executor(fn, *args):
    return asyncio.get_running_loop().run_in_executor(None, fn, *args)


# ── Admin check (same rule as link.py: administrator OR configured admin role) ─

async def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    admin_ids = await _in_executor(_get_admin_role_ids_sync, inter.guild.id)
    member_ids = {str(r.id) for r in inter.user.roles}
    return bool(member_ids & set(admin_ids))


# ── Role helpers ──────────────────────────────────────────────────────────────

async def _assign_linked_role(guild: discord.Guild, member: discord.Member) -> None:
    try:
        role_id = await _in_executor(_get_linked_role_id_sync, guild.id)
        if not role_id:
            return
        role = guild.get_role(int(role_id))
        if role:
            await member.add_roles(role, reason="IGN linked")
    except Exception as exc:
        print(f"[deploy_link_panel] _assign_linked_role error: {exc}", file=sys.stderr)


async def _remove_linked_role(guild: discord.Guild, member: discord.Member) -> None:
    try:
        role_id = await _in_executor(_get_linked_role_id_sync, guild.id)
        if not role_id:
            return
        role = guild.get_role(int(role_id))
        if role and role in member.roles:
            await member.remove_roles(role, reason="IGN unlinked")
    except Exception as exc:
        print(f"[deploy_link_panel] _remove_linked_role error: {exc}", file=sys.stderr)


# ── Embeds (same style as link.py) ───────────────────────────────────────────

def _icon(guild: discord.Guild) -> Optional[str]:
    return guild.icon.url if guild and guild.icon else None


def _success_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title="✅ Successfully Linked!", color=EMBED_COLOR_OK)
    e.add_field(name=f"You've linked your IGN: `{ign}`", value="\u200b", inline=False)
    e.add_field(name="All Set!", value="You now have access to our commands and features.", inline=False)
    e.set_footer(text="Successfully Linked!", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _already_linked_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(
        title="⚠️ Already Linked",
        description=f"You're already linked as **{ign}**.\nContact an admin if you need to change your IGN.",
        color=THEME_COLOR,
    )
    e.set_footer(text="Already Linked", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _unlinked_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(
        title="🔓 Successfully Unlinked",
        description=f"Your IGN `{ign}` has been unlinked from your Discord account.",
        color=EMBED_COLOR_OK,
    )
    e.set_footer(text="Successfully Unlinked", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _err_embed(title: str, desc: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=EMBED_COLOR_ERR)
    e.set_footer(text=title, icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


# ── Link Modal (single IGN field — matches /link, no console field) ─────────

class LinkModal(discord.ui.Modal, title="Link Your Account"):
    ingame_username = discord.ui.TextInput(
        label="In-Game Name",
        placeholder="Enter your exact in-game name / gamertag",
        required=True,
        max_length=64,
    )

    async def on_submit(self, inter: discord.Interaction) -> None:
        if not inter.guild:
            await inter.response.send_message("Server only.", ephemeral=True)
            return

        ign = self.ingame_username.value.strip()
        if not ign:
            await inter.response.send_message(
                embed=_err_embed("Link — Invalid IGN", "Please enter a valid in-game name.", inter.guild),
                ephemeral=True,
            )
            return

        # ephemeral=True — only the user who clicked Link sees any response
        await inter.response.defer(ephemeral=True)

        existing = await _in_executor(_get_link_sync, inter.guild.id, inter.user.id)
        if existing:
            await inter.followup.send(
                embed=_already_linked_embed(existing["gamer_tag"], inter.guild),
                ephemeral=True,
            )
            return

        try:
            await _in_executor(_save_link_sync, inter.guild.id, inter.user.id, ign)
        except Exception as exc:
            print(f"[deploy_link_panel] LinkModal save error: {exc}", file=sys.stderr)
            await inter.followup.send(
                embed=_err_embed("Link — Error", f"Failed to save your link:\n```{exc}```", inter.guild),
                ephemeral=True,
            )
            return

        await inter.followup.send(embed=_success_embed(ign, inter.guild), ephemeral=True)

        member = inter.guild.get_member(inter.user.id)
        if member:
            asyncio.get_running_loop().create_task(_assign_linked_role(inter.guild, member))


# ── Cog ──────────────────────────────────────────────────────────────────────

class DeployLinkPanelCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    # ── /deploylink ───────────────────────────────────────────────────────────

    @app_commands.command(
        name="deploylink",
        description="Deploy the account linking panel in this channel (admin only)",
    )
    async def deploylink(self, inter: discord.Interaction) -> None:
        if not inter.guild:
            await inter.response.send_message("Server only.", ephemeral=True)
            return
        if not await _is_admin(inter):
            await inter.response.send_message(
                embed=_err_embed("Deploy Link Panel — Permission Denied",
                    "You need the configured **Admin** role to use this command.", inter.guild),
                ephemeral=True,
            )
            return

        await inter.response.defer(ephemeral=True)

        panel = discord.Embed(
            title="Account Linking",
            description=(
                "**Connect your Discord account with your in-game name to unlock exclusive features.**\n\n"
                "> ⚠️ Remember to enter your **exact** in-game name or the linking process won't work!\n\n"
                "Click the buttons below to **Link / Unlink** your account:"
            ),
            color=THEME_COLOR,
        )
        panel.set_footer(text=SERVER_NAME, icon_url=_icon(inter.guild))
        panel.timestamp = discord.utils.utcnow()

        view = discord.ui.View(timeout=None)
        view.add_item(discord.ui.Button(
            custom_id=LINK_BTN_ID,
            label="Link Account",
            style=discord.ButtonStyle.success,
            emoji="✅",
        ))
        view.add_item(discord.ui.Button(
            custom_id=UNLINK_BTN_ID,
            label="Unlink Account",
            style=discord.ButtonStyle.danger,
            emoji="🔗",
        ))

        await inter.channel.send(embed=panel, view=view)
        await inter.followup.send(
            content=f"✅ Link panel deployed in <#{inter.channel_id}>.",
            ephemeral=True,
        )

    # ── Button interaction handler ────────────────────────────────────────────

    @commands.Cog.listener("on_interaction")
    async def _handle_buttons(self, inter: discord.Interaction) -> None:
        if inter.type != discord.InteractionType.component:
            return
        if not inter.guild:
            return

        custom_id: str = inter.data.get("custom_id", "")  # type: ignore[union-attr]

        # ── Link button ───────────────────────────────────────────────────────
        if custom_id == LINK_BTN_ID:
            await inter.response.send_modal(LinkModal())

        # ── Unlink button ─────────────────────────────────────────────────────
        elif custom_id == UNLINK_BTN_ID:
            # ephemeral=True — only the user who clicked Unlink sees the response
            await inter.response.defer(ephemeral=True)

            existing = await _in_executor(_get_link_sync, inter.guild.id, inter.user.id)
            if not existing:
                await inter.followup.send(
                    embed=_err_embed("Unlink — Not Linked",
                        "You don't have an IGN linked.", inter.guild),
                    ephemeral=True,
                )
                return

            ign = existing["gamer_tag"]
            await _in_executor(_delete_link_sync, inter.guild.id, inter.user.id)

            if isinstance(inter.user, discord.Member):
                await _remove_linked_role(inter.guild, inter.user)

            await inter.followup.send(embed=_unlinked_embed(ign, inter.guild), ephemeral=True)

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ) -> None:
        msg = "❌ An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ You don't have permission to use this command."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(DeployLinkPanelCog(bot))
