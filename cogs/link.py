
# cogs/link.py  –  Player IGN linking  –  Ascend Bot
#
# /link <ign>              – Link your in-game name (confirm/cancel buttons)
# /admin-link user [ign]   – Admin: link a user, or leave ign blank to unlink
#
# Reads guild-wide roles from guild_roles (set by /setuproles), with a
# server_roles fallback for role settings saved by older versions.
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
    """Preserve either the guild-wide or per-server player_links schema.

    Older code rebuilt this table and dropped server_id/console columns. The
    link flow now writes an empty server_id when those columns exist, allowing
    links before a game server is configured without destroying existing rows.
    """
    # _ensure_tables creates the simple schema only when the table is absent.
    # Existing schemas are intentionally left untouched.
    return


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
    con = None
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        columns = {
            row[1] for row in con.execute("PRAGMA table_info(player_links)").fetchall()
        }
        order = (
            " ORDER BY CASE WHEN COALESCE(server_id, '')='' THEN 0 ELSE 1 END"
            if "server_id" in columns
            else ""
        )
        row = con.execute(
            "SELECT * FROM player_links WHERE guild_id=? AND discord_id=?"
            + order
            + " LIMIT 1",
            (guild_id, discord_id),
        ).fetchone()
        return row
    except Exception as exc:
        print(f"[link] _get_link_sync error: {exc}", file=sys.stderr)
        return None
    finally:
        if con is not None:
            con.close()


def _save_link_sync(guild_id: int, discord_id: int, gamer_tag: str) -> None:
    con = sqlite3.connect(DB_PATH)
    try:
        _ensure_tables(con)
        columns = {
            row[1] for row in con.execute("PRAGMA table_info(player_links)").fetchall()
        }
        now = int(time.time())

        if "server_id" in columns:
            existing = con.execute(
                "SELECT server_id FROM player_links WHERE guild_id=? AND discord_id=? "
                "ORDER BY CASE WHEN COALESCE(server_id, '')='' THEN 0 ELSE 1 END LIMIT 1",
                (guild_id, discord_id),
            ).fetchone()
            if existing:
                con.execute(
                    "UPDATE player_links SET gamer_tag=?, linked_at=? "
                    "WHERE guild_id=? AND discord_id=? AND server_id=?",
                    (gamer_tag, now, guild_id, discord_id, existing[0]),
                )
                con.commit()
                return

            fields = ["guild_id", "server_id", "discord_id", "gamer_tag", "linked_at"]
            values = [guild_id, "", discord_id, gamer_tag, now]
            if "console" in columns:
                fields.insert(2, "console")
                values.insert(2, "PC")
        else:
            existing = con.execute(
                "SELECT 1 FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
                (guild_id, discord_id),
            ).fetchone()
            if existing:
                con.execute(
                    "UPDATE player_links SET gamer_tag=?, linked_at=? "
                    "WHERE guild_id=? AND discord_id=?",
                    (gamer_tag, now, guild_id, discord_id),
                )
                con.commit()
                return
            fields = ["guild_id", "discord_id", "gamer_tag", "linked_at"]
            values = [guild_id, discord_id, gamer_tag, now]

        con.execute(
            f"INSERT INTO player_links ({', '.join(fields)}) "
            f"VALUES ({', '.join('?' for _ in fields)})",
            values,
        )
        con.commit()
    finally:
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
    con = None
    try:
        con = sqlite3.connect(DB_PATH)
        tables = {
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "guild_roles" in tables:
            row = con.execute(
                "SELECT linked_user_role FROM guild_roles "
                "WHERE guild_id=? AND linked_user_role IS NOT NULL",
                (guild_id,),
            ).fetchone()
            if row and row[0]:
                return str(row[0])
        if "server_roles" in tables:
            row = con.execute(
                "SELECT linked_user_role FROM server_roles "
                "WHERE guild_id=? AND linked_user_role IS NOT NULL LIMIT 1",
                (guild_id,),
            ).fetchone()
            if row and row[0]:
                return str(row[0])
        return None
    except Exception:
        return None
    finally:
        if con is not None:
            con.close()


def _get_admin_role_ids_sync(guild_id: int) -> list:
    con = None
    try:
        con = sqlite3.connect(DB_PATH)
        tables = {
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        role_ids = set()
        if "guild_roles" in tables:
            rows = con.execute(
                "SELECT admin_role FROM guild_roles "
                "WHERE guild_id=? AND admin_role IS NOT NULL",
                (guild_id,),
            ).fetchall()
            role_ids.update(str(row[0]) for row in rows if row[0])
        if "server_roles" in tables:
            rows = con.execute(
                "SELECT admin_role FROM server_roles "
                "WHERE guild_id=? AND admin_role IS NOT NULL",
                (guild_id,),
            ).fetchall()
            role_ids.update(str(row[0]) for row in rows if row[0])
        return sorted(role_ids)
    except Exception:
        return []
    finally:
        if con is not None:
            con.close()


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

async def _assign_linked_role(guild: discord.Guild, member: discord.Member) -> bool:
    try:
        role_id = await _in_executor(_get_linked_role_id_sync, guild.id)
        if not role_id:
            print(
                f"[link] no linked role is configured for guild {guild.id}",
                file=sys.stderr,
            )
            return False
        role = guild.get_role(int(role_id))
        if not role:
            print(f"[link] configured linked role {role_id} no longer exists", file=sys.stderr)
            return False
        if role not in member.roles:
            await member.add_roles(role, reason="IGN linked")
        return True
    except Exception as exc:
        print(f"[link] _assign_linked_role error: {exc}", file=sys.stderr)
        return False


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

        # The account record is saved even if role assignment fails. Await it
        # so Discord permission/hierarchy problems can be reported to the user.
        member = (
            interaction.user
            if isinstance(interaction.user, discord.Member)
            else guild.get_member(user_id)
        )
        if member and not await _assign_linked_role(guild, member):
            await interaction.followup.send(
                "Your IGN was saved, but I couldn't give you the linked role. "
                "Ask an admin to check `/setuproles`, and make sure I have "
                "**Manage Roles** with my bot role above the linked role.",
                ephemeral=True,
            )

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
            role_assigned = await _assign_linked_role(inter.guild, user)

            e = discord.Embed(title="🔗 Admin Link — Done", color=EMBED_COLOR_OK)
            e.description = f"{user.mention} has been linked successfully."
            e.add_field(name="IGN",       value=f"`{ign}`",          inline=True)
            e.add_field(name="Linked by", value=inter.user.mention,  inline=True)
            if not role_assigned:
                e.add_field(
                    name="Linked role not applied",
                    value="Check `/setuproles`, the bot's **Manage Roles** permission, "
                          "and the bot role's position.",
                    inline=False,
                )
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