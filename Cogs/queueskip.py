# cogs/queueskip.py — Queue Skip Balance System
#
# Slash commands:
#   /queueskip balance [user]         — check queue skip balance
#   /queueskip viewall                — show everyone with skips on a server
#   /queueskip use                    — spend 1 skip to jump the queue in-game
#   /queueskip give <user> <amount>   — staff: give skips to a user
#   /queueskip remove <user> <amount> — staff: remove skips from a user
#   /queueskip wipeall                — staff: wipe all balances for a server
#
# Requires:
#   - Server registered via /game-server add  (game_servers table)
#   - Player linked via /link                 (player_links table)
#   - Staff roles configured via /setuproles  (server_roles table)

from __future__ import annotations

import logging
import traceback
from typing import List, Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from cogs.game_servers import send_rcon_command
from config import THEME_COLOR, THUMBNAIL_URL

log = logging.getLogger(__name__)

THEME       = THEME_COLOR
SUCCESS     = THEME_COLOR
THUMB_OK    = THUMBNAIL_URL
THUMB_ERROR = THUMBNAIL_URL


def _row_value(row: Optional[aiosqlite.Row], *names: str):
    """Read the first available column from an aiosqlite.Row.

    Different versions of the setup-roles cog used slightly different column
    names.  Keeping the compatibility lookup in one place also prevents a
    missing column from turning a command into Discord's generic error.
    """
    if row is None:
        return None
    try:
        keys = set(row.keys())
        for name in names:
            if name in keys:
                return row[name]
    except AttributeError:
        for name in names:
            try:
                return row[name]
            except (KeyError, IndexError, TypeError):
                continue
    return None


def _role_mention(guild: discord.Guild, raw_role_id) -> str:
    try:
        role = guild.get_role(int(raw_role_id))
    except (TypeError, ValueError):
        role = None
    return role.mention if role else "—"


async def _send_queue_rcon(
    host: str, port: int, password: str, command: str, timeout: float = 12.0
) -> str:
    """Send queue command and convert string-based transport errors to exceptions."""
    result = await send_rcon_command(host, port, password, command, timeout=timeout)
    if isinstance(result, str) and result.startswith("RCON_ERROR"):
        raise RuntimeError(result)
    return result if isinstance(result, str) else ""


def _traceback_text(error: BaseException) -> str:
    return "".join(
        traceback.format_exception(type(error), error, error.__traceback__)
    )


# ── DB bootstrap ──────────────────────────────────────────────────────────────

async def _ensure_tables() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS queue_skip_balances (
                guild_id        INTEGER NOT NULL,
                server_id       TEXT    NOT NULL,
                discord_user_id TEXT    NOT NULL,
                balance         INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, discord_user_id)
            )
        """)
        # This table may already exist from the first version of the cog.
        # CREATE TABLE IF NOT EXISTS does not migrate an existing SQLite table.
        cur = await db.execute("PRAGMA table_info(queue_skip_balances)")
        columns = {row[1] for row in await cur.fetchall()}
        if "server_id" not in columns:
            await db.execute(
                "ALTER TABLE queue_skip_balances ADD COLUMN server_id TEXT NOT NULL DEFAULT ''"
            )
        if "discord_user_id" not in columns:
            await db.execute(
                "ALTER TABLE queue_skip_balances ADD COLUMN discord_user_id TEXT NOT NULL DEFAULT ''"
            )
        if "balance" not in columns:
            await db.execute(
                "ALTER TABLE queue_skip_balances ADD COLUMN balance INTEGER NOT NULL DEFAULT 0"
            )
        await db.commit()


# ── DB helpers ────────────────────────────────────────────────────────────────

def _server_key(row: aiosqlite.Row) -> str:
    """Return the installed game server identifier across schema versions."""
    keys = set(row.keys())
    if "server_id" in keys:
        return str(row["server_id"])
    if "id" in keys:
        return str(row["id"])
    raise RuntimeError("game_servers row has neither an id nor server_id column")


async def _get_server(guild_id: int, name: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
            (guild_id, name),
        )
        return await cur.fetchone()


async def _get_balance(guild_id: int, server_id: str, user_id: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT balance FROM queue_skip_balances WHERE guild_id=? AND server_id=? AND discord_user_id=? LIMIT 1",
            (guild_id, server_id, str(user_id)),
        )
        row = await cur.fetchone()
    return int(row["balance"]) if row else 0


async def _set_balance(guild_id: int, server_id: str, user_id: int, amount: int) -> int:
    amount = max(0, amount)
    async with aiosqlite.connect(DB_PATH) as db:
        # Use update-then-insert instead of SQLite's three-column UPSERT.
        # Older installations used a two-column primary key and cannot match
        # ON CONFLICT (guild_id, server_id, discord_user_id).
        cur = await db.execute(
            """
            UPDATE queue_skip_balances
               SET balance=?, server_id=?
             WHERE guild_id=? AND discord_user_id=?
               AND (server_id=? OR server_id='' OR server_id IS NULL)
            """,
            (amount, server_id, guild_id, str(user_id), server_id),
        )
        if cur.rowcount == 0:
            await db.execute(
                """
                INSERT INTO queue_skip_balances
                    (guild_id, server_id, discord_user_id, balance)
                VALUES (?, ?, ?, ?)
                """,
                (guild_id, server_id, str(user_id), amount),
            )
        await db.commit()
    return amount


async def _wipe_server(guild_id: int, server_id: str) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM queue_skip_balances WHERE guild_id=? AND server_id=?",
            (guild_id, server_id),
        )
        await db.commit()
        return cur.rowcount or 0


async def _get_all_balances(guild_id: int, server_id: str) -> list[aiosqlite.Row]:
    """Return positive balances, highest first, with optional linked names."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        # Older databases may not have the per-server column in player_links.
        # Build the join from the columns that actually exist so one stale
        # table cannot make every queue command fail with "no such column".
        cols_cur = await db.execute("PRAGMA table_info(player_links)")
        link_columns = {row[1] for row in await cols_cur.fetchall()}
        console_sql = "pl.console" if "console" in link_columns else "NULL"
        server_join_sql = (
            " AND (pl.server_id = q.server_id OR pl.server_id='' OR pl.server_id IS NULL)"
            if "server_id" in link_columns else ""
        )
        cur = await db.execute(
            f"""
            SELECT q.discord_user_id, q.balance,
                   pl.gamer_tag, {console_sql} AS console
            FROM queue_skip_balances AS q
            LEFT JOIN player_links AS pl
              ON pl.guild_id = q.guild_id
             {server_join_sql}
             AND CAST(pl.discord_id AS TEXT) = q.discord_user_id
            WHERE q.guild_id=? AND q.server_id=? AND q.balance > 0
            ORDER BY q.balance DESC, q.discord_user_id ASC
            """,
            (guild_id, server_id),
        )
        return await cur.fetchall()


def _console_label(raw: Optional[str]) -> str:
    if not raw:
        return "PC"
    v = raw.lower()
    if v == "xbox":
        return "Xbox"
    if v in ("ps4", "ps5", "playstation", "psn"):
        return "PlayStation"
    return raw


async def _get_linked_user_full(guild_id: int, server_id: str, user_id: int) -> Optional[dict]:
    """Return {'gamertag': str, 'console': str} from player_links, or None if not linked.
    Uses the exact schema from link.py: player_links(guild_id, server_id, discord_id, gamer_tag, console)."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cols_cur = await db.execute("PRAGMA table_info(player_links)")
        link_columns = {row[1] for row in await cols_cur.fetchall()}
        console_sql = "console" if "console" in link_columns else "NULL"
        server_where_sql = (
            " AND (server_id=? OR server_id='' OR server_id IS NULL)"
            if "server_id" in link_columns else ""
        )
        params = (guild_id, server_id, str(user_id)) if server_where_sql else (guild_id, str(user_id))
        cur = await db.execute(
            f"SELECT gamer_tag, {console_sql} AS console FROM player_links "
            f"WHERE guild_id=?{server_where_sql} AND discord_id=? LIMIT 1",
            params,
        )
        row = await cur.fetchone()
    if not row or not row["gamer_tag"]:
        return None
    return {"gamertag": row["gamer_tag"], "console": _console_label(row["console"])}


async def _get_gamertag(guild_id: int, server_id: str, user_id: int) -> Optional[str]:
    """Return the gamer_tag string from player_links, or None if not linked."""
    result = await _get_linked_user_full(guild_id, server_id, user_id)
    return result["gamertag"] if result else None


async def _get_server_roles(guild_id: int, server_id: str) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM server_roles WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, server_id),
        )
        return await cur.fetchone()


def _has_role(inter: discord.Interaction, role_id_raw) -> bool:
    if not role_id_raw:
        return False
    try:
        rid = int(role_id_raw)
    except (ValueError, TypeError):
        return False
    return isinstance(inter.user, discord.Member) and any(r.id == rid for r in inter.user.roles)


async def _is_staff(inter: discord.Interaction, server_id: str) -> bool:
    """Admin-role OR server administrator — for remove/wipe/skipfor commands."""
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    row = await _get_server_roles(inter.guild.id, server_id)
    if not row:
        return False
    return _has_role(inter, _row_value(row, "admin_role"))


async def _can_give(inter: discord.Interaction, server_id: str) -> bool:
    """Admin-role OR console_access_role — for the give command only."""
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    row = await _get_server_roles(inter.guild.id, server_id)
    if not row:
        return False
    return _has_role(inter, _row_value(row, "admin_role")) or _has_role(inter, _row_value(row, "console_access_role", "console_role", "console_access"))


# ── Embed helpers ─────────────────────────────────────────────────────────────

def _ok(title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME)
    e.set_thumbnail(url=THUMB_OK)
    return e


def _err(title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=f"❌  {title}", description=desc, color=THEME)
    e.set_thumbnail(url=THUMB_ERROR)
    return e


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_autocomplete(
    inter: discord.Interaction, current: str
) -> List[app_commands.Choice[str]]:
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


# ── Cog ───────────────────────────────────────────────────────────────────────

class QueueSkipCog(commands.Cog):
    """Queue skip balance system — give, use, and manage queue skips per server."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def cog_load(self) -> None:
        await _ensure_tables()

    queueskip = app_commands.Group(
        name="queueskip",
        description="Queue skip balance system",
        guild_only=True,
    )

    # ── /queskip balance ──────────────────────────────────────────────────────

    @queueskip.command(name="balance", description="Check queue skip balance")
    @app_commands.describe(
        server="Game server to check",
        user="User to check (staff only — defaults to yourself)",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def balance_cmd(
        self,
        inter: discord.Interaction,
        server: str,
        user: Optional[discord.Member] = None,
    ):
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        if user and user.id != inter.user.id:
            if not await _is_staff(inter, server_id):
                return await inter.followup.send(embed=_err("Permission Denied", "Only staff can check other users' balances."), ephemeral=False)

        target = user or inter.user
        bal    = await _get_balance(inter.guild.id, server_id, target.id)

        e = discord.Embed(title="🎫  Queue Skip Balance", color=THEME)
        e.set_thumbnail(url=THUMB_OK)
        e.add_field(name="User",    value=target.mention,         inline=True)
        e.add_field(name="Balance", value=f"**{bal}** skip(s)",   inline=True)
        e.add_field(name="Server",  value=f"**{server}**",        inline=True)
        e.set_footer(text=f"Requested by {inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e, ephemeral=False)

    # ── /queueskip viewall ─────────────────────────────────────────────────────

    @queueskip.command(
        name="viewall",
        description="Show everyone with queue skips on a server",
    )
    @app_commands.describe(server="Game server to view")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def viewall_cmd(self, inter: discord.Interaction, server: str):
        """Public leaderboard-style list of all users with positive balances."""
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err("Server Not Found", f'No server named **"{server}"**.'),
                ephemeral=False,
            )

        rows = await _get_all_balances(inter.guild.id, _server_key(srv))
        if not rows:
            return await inter.followup.send(
                embed=_ok(
                    f"🎫  Queue Skips — {server}",
                    f"No users currently have queue skips on **{server}**.",
                ),
                ephemeral=False,
            )

        # Discord embeds have a 4,096-character description limit. Split the
        # list into separate public embeds so large servers are fully shown.
        chunks: list[str] = []
        current: list[str] = []
        current_len = 0
        for index, row in enumerate(rows, start=1):
            user_id = str(row["discord_user_id"])
            display = f"<@{user_id}>"
            gamertag = row["gamer_tag"] if row["gamer_tag"] else None
            console = _console_label(row["console"]) if gamertag else None
            details = f" — `{gamertag}` ({console})" if gamertag else ""
            line = f"**{index}.** {display} — **{int(row['balance'])}** skip(s){details}"
            if current and current_len + len(line) + 1 > 3800:
                chunks.append("\n".join(current))
                current = []
                current_len = 0
            current.append(line)
            current_len += len(line) + 1
        if current:
            chunks.append("\n".join(current))

        for page, description in enumerate(chunks, start=1):
            embed = discord.Embed(
                title=f"🎫  Queue Skip Balances — {server}",
                description=description,
                color=THEME,
            )
            embed.set_thumbnail(url=THUMB_OK)
            embed.set_footer(
                text=f"{len(rows)} user(s) with skips"
                       + (f" • Page {page}/{len(chunks)}" if len(chunks) > 1 else "")
            )
            embed.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=embed, ephemeral=False)

    # ── /queskip use ──────────────────────────────────────────────────────────

    @queueskip.command(name="use", description="Use 1 queue skip to skip the queue in-game")
    @app_commands.describe(server="Game server to skip queue on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def use_cmd(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        gamertag = await _get_gamertag(inter.guild.id, server_id, inter.user.id)
        if not gamertag:
            return await inter.followup.send(embed=_err(
                "Not Linked",
                "You must link your gamertag first with `/link`.",
            ), ephemeral=False)

        bal = await _get_balance(inter.guild.id, server_id, inter.user.id)
        if bal <= 0:
            return await inter.followup.send(embed=_err(
                "No Skips",
                "You have **0** queue skips. Ask staff to give you some with `/queskip give`.",
            ), ephemeral=False)

        safe_tag = gamertag.replace('"', "")
        try:
            await _send_queue_rcon(
                str(srv["rcon_host"]),
                int(srv["rcon_port"]),
                str(srv["rcon_password"]),
                f'global.skipqueue "{safe_tag}"',
                timeout=12.0,
            )
        except Exception as exc:
            log.error("[queueskip] RCON error on %s: %s", server, exc)
            return await inter.followup.send(embed=_err(
                "RCON Failed",
                f"Could not reach **{server}** via RCON.\n```\n{exc}\n```",
            ), ephemeral=False)

        new_bal = await _set_balance(inter.guild.id, server_id, inter.user.id, bal - 1)

        e = _ok("✅  Queue Skip Used")
        e.add_field(name="Player",    value=f"`{gamertag}`",          inline=True)
        e.add_field(name="Remaining", value=f"**{new_bal}** skip(s)", inline=True)
        e.add_field(name="Server",    value=f"**{server}**",          inline=True)
        e.set_footer(text=f"{inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e, ephemeral=False)

    # ── /queskip give ─────────────────────────────────────────────────────────
    # Public response — whole channel sees it.
    # Accessible by: Discord administrator, admin_role, OR console_access_role.

    @queueskip.command(name="give", description="Give queue skip passes to a user")
    @app_commands.describe(
        server="Game server",
        user="User to give skips to",
        amount="Number of skips to give (1–1000)",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def give_cmd(
        self,
        inter: discord.Interaction,
        server: str,
        user: discord.Member,
        amount: app_commands.Range[int, 1, 1000],
    ):
        # Both successes and errors are public so everyone can see command results.
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        if not await _can_give(inter, server_id):
            return await inter.followup.send(
                embed=_err("Permission Denied", "You need the **console access role** or admin to give queue skips."),
                ephemeral=False,
            )

        old_bal = await _get_balance(inter.guild.id, server_id, user.id)
        new_bal = await _set_balance(inter.guild.id, server_id, user.id, old_bal + amount)

        # Look up recipient's linked console + their role
        linked   = await _get_linked_user_full(inter.guild.id, server_id, user.id)
        srv_roles = await _get_server_roles(inter.guild.id, server_id)

        # Resolve the console role mention (linked_user_role from server_roles)
        console_role_mention = "—"
        if srv_roles:
            linked_role_id = _row_value(srv_roles, "linked_user_role", "linked_role_id", "linked_role")
            if linked_role_id:
                console_role_mention = _role_mention(inter.guild, linked_role_id)

        console_str = linked["console"] if linked else "Not Linked"

        # Public success embed
        e = _ok("🎫  Queue Skips Given")
        e.add_field(name="Player",        value=user.mention,             inline=True)
        e.add_field(name="Console",       value=console_str,              inline=True)
        e.add_field(name="Role",          value=console_role_mention,     inline=True)
        e.add_field(name="Skips Given",   value=f"+**{amount}**",         inline=True)
        e.add_field(name="New Balance",   value=f"**{new_bal}** skip(s)", inline=True)
        e.add_field(name="Server",        value=f"**{server}**",          inline=True)
        e.set_footer(text=f"Given by {inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)

    # ── /queskip remove ───────────────────────────────────────────────────────

    @queueskip.command(name="remove", description="Remove queue skips from a user (staff only)")
    @app_commands.describe(
        server="Game server",
        user="User to remove skips from",
        amount="Number of skips to remove (1–1000)",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def remove_cmd(
        self,
        inter: discord.Interaction,
        server: str,
        user: discord.Member,
        amount: app_commands.Range[int, 1, 1000],
    ):
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        if not await _is_staff(inter, server_id):
            return await inter.followup.send(embed=_err("Permission Denied", "You need staff permissions to remove queue skips."), ephemeral=False)

        old_bal  = await _get_balance(inter.guild.id, server_id, user.id)
        actually = min(amount, old_bal)
        new_bal  = await _set_balance(inter.guild.id, server_id, user.id, old_bal - amount)

        e = _ok("✅  Queue Skips Removed")
        e.add_field(name="User",        value=user.mention,           inline=True)
        e.add_field(name="Removed",     value=f"-{actually}",         inline=True)
        e.add_field(name="New Balance", value=f"**{new_bal}**",       inline=True)
        e.add_field(name="Server",      value=f"**{server}**",        inline=True)
        e.set_footer(text=f"Removed by {inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e, ephemeral=False)

    # ── /queskip wipe ─────────────────────────────────────────────────────────

    @queueskip.command(name="wipeall", description="Remove all queue skip passes for a specific server (staff only)")
    @app_commands.describe(server="Game server to wipe balances for")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def wipe_cmd(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        if not await _is_staff(inter, server_id):
            return await inter.followup.send(embed=_err("Permission Denied", "You need staff permissions to wipe queue skips."), ephemeral=False)

        wiped = await _wipe_server(inter.guild.id, server_id)

        e = _ok("✅  Queue Skips Wiped", f"All queue skip balances for **{server}** have been cleared.")
        e.add_field(name="Server",        value=f"**{server}**", inline=True)
        e.add_field(name="Entries Wiped", value=str(wiped),      inline=True)
        e.set_footer(text=f"Wiped by {inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e, ephemeral=False)

    # ── /queueskip skipfor ────────────────────────────────────────────────────

    @queueskip.command(name="skipfor", description="Force-skip the queue for a linked player (staff only)")
    @app_commands.describe(
        server="Game server to skip queue on",
        player="The linked Discord user to skip the queue for",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def skipfor_cmd(
        self,
        inter: discord.Interaction,
        server: str,
        player: discord.Member,
    ):
        await inter.response.defer(ephemeral=False)

        srv = await _get_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err("Server Not Found", f'No server named **"{server}"**.'), ephemeral=False)

        server_id = _server_key(srv)

        if not await _is_staff(inter, server_id):
            return await inter.followup.send(embed=_err(
                "Permission Denied",
                "You need staff permissions to force-skip the queue for another player.",
            ), ephemeral=False)

        linked = await _get_linked_user_full(inter.guild.id, server_id, player.id)
        if not linked:
            return await inter.followup.send(embed=_err(
                "Not Linked",
                f"{player.mention} has not linked their gamertag.\nThey must use `/link` first.",
            ), ephemeral=False)

        safe_tag = linked["gamertag"].replace('"', "")
        try:
            await _send_queue_rcon(
                str(srv["rcon_host"]),
                int(srv["rcon_port"]),
                str(srv["rcon_password"]),
                f'global.skipqueue "{safe_tag}"',
                timeout=12.0,
            )
        except Exception as exc:
            log.error("[queueskip] RCON error on %s (skipfor): %s", server, exc)
            return await inter.followup.send(embed=_err(
                "RCON Failed",
                f"Could not reach **{server}** via RCON.\n```\n{exc}\n```",
            ), ephemeral=False)

        e = _ok("✅  Queue Skipped")
        e.description = f"Successfully skipped the queue for **{linked['gamertag']}**."
        e.add_field(name="Player",    value=player.mention,         inline=True)
        e.add_field(name="Gamertag",  value=f"`{linked['gamertag']}`", inline=True)
        e.add_field(name="Console",   value=linked["console"],       inline=True)
        e.add_field(name="Server",    value=f"**{server}**",         inline=True)
        e.add_field(name="Issued by", value=inter.user.mention,      inline=True)
        e.set_footer(text=f"Issued by {inter.user.display_name}", icon_url=inter.user.display_avatar.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e, ephemeral=False)

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(self, inter: discord.Interaction, error: app_commands.AppCommandError):
        original = getattr(error, "original", error)
        log.error("[queueskip] Command error: %s", original)
        log.error("[queueskip] Traceback:\n%s", _traceback_text(original))
        msg = f"❌ Queue-skip command failed: `{type(original).__name__}: {original}`"
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ You don't have permission to use this command."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=False)
        else:
            await inter.response.send_message(msg, ephemeral=False)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(QueueSkipCog(bot))