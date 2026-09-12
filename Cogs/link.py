
# cogs/link.py  –  Player IGN linking  –  Ascend Bot
#
# /link <ign>              – Link your in-game name (confirm/cancel buttons)
# /admin-link user [ign]   – Admin: link a user, or leave ign blank to unlink
#
# Reads linked_user_role / admin_role from server_roles (set by /setuproles).
# Uses stdlib sqlite3 only – no aiosqlite required.

from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
import time
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

# ── DB path (shared with game_servers / server_setup) ────────────────────────
try:
    from db import DB_PATH  # type: ignore
except Exception:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bot_data.db")

EMBED_COLOR     = 0xFFFFFF
EMBED_COLOR_OK  = 0x2ECC71
EMBED_COLOR_ERR = 0xFF0000


# ── DB helpers ────────────────────────────────────────────────────────────────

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


def _migrate_player_links(con: sqlite3.Connection) -> None:
    """
    Migrate away from any old schema that contained a server_id column
    (or any other stale columns not in the current schema).
    SQLite does not support DROP COLUMN on older engines, so we use the
    rename-recreate pattern which works on all SQLite versions.
    """
    try:
        cols = [row[1] for row in con.execute("PRAGMA table_info(player_links)").fetchall()]
    except Exception:
        return  # table doesn't exist yet; _ensure_tables will create it

    current_cols = {"guild_id", "discord_id", "gamer_tag", "linked_at"}
    if not (set(cols) - current_cols):
        return  # schema is already clean – nothing to do

    # Rename old table, recreate with correct schema, copy surviving data.
    con.execute("ALTER TABLE player_links RENAME TO _player_links_old")
    con.execute("""
        CREATE TABLE player_links (
            guild_id   INTEGER NOT NULL,
            discord_id INTEGER NOT NULL,
            gamer_tag  TEXT    NOT NULL,
            linked_at  INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (guild_id, discord_id)
        )
    """)
    shared = ", ".join(c for c in ["guild_id", "discord_id", "gamer_tag", "linked_at"] if c in cols)
    con.execute(f"""
        INSERT OR IGNORE INTO player_links ({shared})
        SELECT {shared} FROM _player_links_old
    """)
    con.execute("DROP TABLE _player_links_old")
    print("[link] player_links schema migrated (removed stale columns)", file=sys.stderr)


def _db_init() -> None:
    try:
        con = sqlite3.connect(DB_PATH)
        _migrate_player_links(con)   # fix old schema BEFORE ensure_tables
        _ensure_tables(con)
        con.commit()
        con.close()
    except Exception as exc:
        print(f"[link] _db_init error: {exc}", file=sys.stderr)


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
        print(f"[link] _get_link_sync error: {exc}", file=sys.stderr)
        return None


def _save_link_sync(guild_id: int, discord_id: int, gamer_tag: str) -> None:
    con = sqlite3.connect(DB_PATH)
    _ensure_tables(con)
    now = int(time.time())
    # Use UPDATE first; if no row exists yet, INSERT.
    # This avoids relying on ON CONFLICT which requires a UNIQUE/PK constraint
    # that may not exist if the table was created by an older migration.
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


# ── Admin check ───────────────────────────────────────────────────────────────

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
        print(f"[link] _assign_linked_role error: {exc}", file=sys.stderr)


async def _remove_linked_role(guild: discord.Guild, member: discord.Member) -> None:
    try:
        role_id = await _in_executor(_get_linked_role_id_sync, guild.id)
        if not role_id:
            return
        role = guild.get_role(int(role_id))
        if role and role in member.roles:
            await member.remove_roles(role, reason="IGN unlinked")
    except Exception as exc:
        print(f"[link] _remove_linked_role error: {exc}", file=sys.stderr)


# ── Embeds ────────────────────────────────────────────────────────────────────

def _icon(guild: discord.Guild) -> Optional[str]:
    return guild.icon.url if guild and guild.icon else None


def _confirm_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title="🔗 Confirm Link", color=EMBED_COLOR)
    e.add_field(name="LINKING AS IGN:", value=f"**{ign}**", inline=False)
    e.add_field(name="\u200b", value="**ENSURE THIS IS CORRECT!**", inline=False)
    e.set_footer(text="Confirm Link", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _success_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title="✅ Successfully Linked!", color=EMBED_COLOR_OK)
    e.add_field(name=f"You've linked your IGN: `{ign}`", value="\u200b", inline=False)
    e.add_field(name="All Set!", value="You now have access to our commands and features.", inline=False)
    e.set_footer(text="Successfully Linked!", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _cancelled_embed(guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(
        title="❌ Link Cancelled",
        description="Your link request was cancelled. No changes were made.",
        color=EMBED_COLOR_ERR,
    )
    e.set_footer(text="Link Cancelled", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _already_linked_embed(ign: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(
        title="⚠️ Already Linked",
        description=f"You're already linked as **{ign}**.\nContact an admin if you need to change your IGN.",
        color=EMBED_COLOR,
    )
    e.set_footer(text="Already Linked", icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


def _err_embed(title: str, desc: str, guild: discord.Guild) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=EMBED_COLOR_ERR)
    e.set_footer(text=title, icon_url=_icon(guild))
    e.timestamp = discord.utils.utcnow()
    return e


# ── Confirm / Cancel view ─────────────────────────────────────────────────────

class ConfirmLinkView(discord.ui.View):
    def __init__(self, ign: str, user_id: int, guild: discord.Guild) -> None:
        super().__init__(timeout=120)
        self._ign     = ign
        self._user_id = user_id
        self._guild   = guild

    # ── Confirm ───────────────────────────────────────────────────────────────

    @discord.ui.button(label="Confirm Link", style=discord.ButtonStyle.success)
    async def confirm(self, interaction: discord.Interaction, _btn: discord.ui.Button) -> None:
        if interaction.user.id != self._user_id:
            await interaction.response.send_message(
                "This isn't your confirmation.", ephemeral=True
            )
            return

        guild = self._guild
        user_id = self._user_id
        ign = self._ign

        # ---------- FAST PATH: DB work first (SQLite is microseconds) ----------
        # Do all DB reads/writes BEFORE sending the response so we can call
        # response.edit_message() in one shot (avoids defer_update complexity).

        try:
            existing = await _in_executor(_get_link_sync, guild.id, user_id)
        except Exception as exc:
            print(f"[link] confirm – get_link error: {exc}", file=sys.stderr)
            existing = None

        if existing:
            self.stop()
            try:
                await interaction.response.edit_message(
                    embed=_already_linked_embed(existing["gamer_tag"], guild), view=None
                )
            except Exception as exc:
                print(f"[link] confirm – edit_message(already linked) error: {exc}", file=sys.stderr)
            return

        try:
            await _in_executor(_save_link_sync, guild.id, user_id, ign)
        except Exception as exc:
            print(f"[link] confirm – save_link error: {exc}", file=sys.stderr)
            try:
                await interaction.response.edit_message(
                    content=f"❌ Failed to save your link: `{exc}`\nPlease try `/link` again.",
                    embed=None, view=None,
                )
            except Exception:
                pass
            return

        # Respond immediately — must happen within 3 s of button press
        self.stop()
        try:
            await interaction.response.edit_message(
                embed=_success_embed(ign, guild), view=None
            )
        except Exception as exc:
            print(f"[link] confirm – edit_message(success) error: {exc}", file=sys.stderr)

        # Role assignment AFTER responding (Discord API call, can be slow)
        member = guild.get_member(user_id)
        if member:
            asyncio.get_running_loop().create_task(_assign_linked_role(guild, member))

    # ── Cancel ────────────────────────────────────────────────────────────────

    @discord.ui.button(label="Cancel Link", style=discord.ButtonStyle.danger)
    async def cancel(self, interaction: discord.Interaction, _btn: discord.ui.Button) -> None:
        if interaction.user.id != self._user_id:
            await interaction.response.send_message(
                "This isn't your confirmation.", ephemeral=True
            )
            return
        self.stop()
        try:
            await interaction.response.edit_message(
                embed=_cancelled_embed(self._guild), view=None
            )
        except Exception as exc:
            print(f"[link] cancel – edit_message error: {exc}", file=sys.stderr)

    # ── Timeout ───────────────────────────────────────────────────────────────

    async def on_timeout(self) -> None:
        self.stop()

    # ── Catch any uncaught error in callbacks ─────────────────────────────────

    async def on_error(
        self,
        interaction: discord.Interaction,
        error: Exception,
        item: discord.ui.Item,
    ) -> None:
        print(f"[link] View.on_error ({item}): {error}", file=sys.stderr)
        msg = f"❌ Unexpected error: `{error}`"
        try:
            if interaction.response.is_done():
                await interaction.edit_original_response(content=msg, embed=None, view=None)
            else:
                await interaction.response.edit_message(content=msg, embed=None, view=None)
        except Exception:
            pass


# ── Cog ───────────────────────────────────────────────────────────────────────

class LinkCog(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def cog_load(self) -> None:
        await _in_executor(_db_init)

    # ── /link ─────────────────────────────────────────────────────────────────

    @app_commands.command(
        name="link",
        description="Link your in-game name to your Discord account",
    )
    @app_commands.describe(ingame_username="Your in-game name / gamertag")
    async def link(self, inter: discord.Interaction, ingame_username: str) -> None:
        if not inter.guild:
            await inter.response.send_message("Server only.", ephemeral=True)
            return

        ign = ingame_username.strip()
        if not ign:
            await inter.response.send_message(
                embed=_err_embed("Link — Invalid IGN", "Please enter a valid in-game name.", inter.guild),
                ephemeral=True,
            )
            return

        existing = await _in_executor(_get_link_sync, inter.guild.id, inter.user.id)
        if existing:
            await inter.response.send_message(
                embed=_already_linked_embed(existing["gamer_tag"], inter.guild),
                ephemeral=True,
            )
            return

        view = ConfirmLinkView(ign=ign, user_id=inter.user.id, guild=inter.guild)
        await inter.response.send_message(
            embed=_confirm_embed(ign, inter.guild),
            view=view,
            ephemeral=True,
        )

    # ── /admin-link ───────────────────────────────────────────────────────────

    @app_commands.command(
        name="admin-link",
        description="Admin: link or unlink a user's IGN (leave ign blank to unlink)",
    )
    @app_commands.describe(
        user="The Discord user to link or unlink",
        ign="The in-game name to link — leave blank to unlink",
    )
    async def admin_link(
        self,
        inter: discord.Interaction,
        user: discord.Member,
        ign: str = "",
    ) -> None:
        if not inter.guild:
            await inter.response.send_message("Server only.", ephemeral=True)
            return

        if not await _is_admin(inter):
            await inter.response.send_message(
                embed=_err_embed(
                    "Permission Denied",
                    "You need the configured **Admin** role to use this command.",
                    inter.guild,
                ),
                ephemeral=True,
            )
            return

        await inter.response.defer(ephemeral=True)
        ign = ign.strip()

        try:
            # ── UNLINK ───────────────────────────────────────────────────────
            if not ign:
                existing = await _in_executor(_get_link_sync, inter.guild.id, user.id)
                if not existing:
                    await inter.followup.send(
                        embed=_err_embed(
                            "Admin Unlink — Not Linked",
                            f"{user.mention} doesn't have an IGN linked.",
                            inter.guild,
                        ),
                        ephemeral=True,
                    )
                    return

                old_ign = existing["gamer_tag"]
                await _in_executor(_delete_link_sync, inter.guild.id, user.id)
                await _remove_linked_role(inter.guild, user)

                e = discord.Embed(title="🔓 Admin Unlink — Done", color=EMBED_COLOR)
                e.description = f"{user.mention}'s IGN has been unlinked."
                e.add_field(name="Removed IGN", value=f"`{old_ign}`",      inline=True)
                e.add_field(name="Unlinked by",  value=inter.user.mention, inline=True)
                e.set_footer(text="Admin Unlink", icon_url=_icon(inter.guild))
                e.timestamp = discord.utils.utcnow()
                await inter.followup.send(embed=e, ephemeral=True)
                return

            # ── LINK ──────────────────────────────────────────────────────────
            await _in_executor(_save_link_sync, inter.guild.id, user.id, ign)
            asyncio.get_running_loop().create_task(_assign_linked_role(inter.guild, user))

            e = discord.Embed(title="🔗 Admin Link — Done", color=EMBED_COLOR_OK)
            e.description = f"{user.mention} has been linked successfully."
            e.add_field(name="IGN",       value=f"`{ign}`",          inline=True)
            e.add_field(name="Linked by", value=inter.user.mention,  inline=True)
            e.set_footer(text="Admin Link", icon_url=_icon(inter.guild))
            e.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=e, ephemeral=True)

        except Exception as exc:
            print(f"[link] admin_link error: {exc}", file=sys.stderr)
            try:
                await inter.followup.send(
                    embed=_err_embed(
                        "Admin Link — Error",
                        f"Something went wrong:\n```{exc}```",
                        inter.guild,
                    ),
                    ephemeral=True,
                )
            except Exception:
                pass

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
    await bot.add_cog(LinkCog(bot))
