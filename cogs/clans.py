# cogs/clans.py
# Clan Management System — full conversion from JS Discord.js commands
#
# /clan setup        — Admin only, configure clan channels + settings
# /clan create       — Create a new clan (modal-based)
# /clan invite       — Invite a user to your clan
# /clan leave        — Leave your clan
# /clan disband      — Disband your clan (owner only)
# /clan delete       — Admin: delete one or all clans
# /clan invitecode   — Manage invite codes (create / delete / view)
# /clan kick         — Kick a member from your clan
# /clan view         — View clan info
# /clan join         — Join a clan via invite code
# /clan manage       — Admin: force add / force kick
# /clan purge        — Admin: purge clans below member threshold
# /clan milestone    — Admin: set / view / clear member count milestones
# /clan refresh-active-clans — Admin: force-refresh the active clans panel
# /clan-kills        — Kill/death leaderboard across clans
# /clan-stats        — K/D stats for a specific clan
#
# Server selection is autocompleted from the game_servers table.
# When no servers are registered, commands direct the user to /game-server add.

from __future__ import annotations

import asyncio
import os
import time
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

THEME_COLOR = 0xFF0000
_domain     = os.getenv("REPLIT_DEV_DOMAIN", "")

# Thumbnail: served from the API server when running on Replit;
# falls back to the THUMBNAIL_URL builtin (set by bot.py from config.py),
# then to the original imgur URL as a last resort.
if _domain:
    THUMB_OK = f"https://{_domain}/api/assets/vertex.gif"
else:
    import builtins as _builtins
    THUMB_OK = (
        getattr(_builtins, "THUMBNAIL_URL", None)
        or "https://cdn.discordapp.com/attachments/1523711138699673652/1525982193980014663/IMG_6562.jpeg?ex=6a555d2a&is=6a540baa&hm=762564ac80007e1900aef6bbf0653b3b51b1ce8e113c1f132b425bf82d85caf7"
    )
THUMB_ERROR = THUMB_OK

COLOR_MAP = {
    "red":    "#ff0000",
    "green":  "#00ff00",
    "blue":   "#0000ff",
    "pink":   "#ffc0cb",
    "orange": "#ffa500",
    "yellow": "#ffff00",
    "navy":   "#000080",
    "gray":   "#808080",
    "cyan":   "#00ffff",
    "white":  "#ffffff",
}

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


async def _executemany(q: str, rows):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executemany(q, rows)
        await db.commit()


# Per-(guild_id, server_id) lock — prevents concurrent panel writes.
_active_clans_locks: dict[tuple, asyncio.Lock] = {}

# Debounce: coalesces rapid bursts (e.g. several recruits at once) into a
# single panel refresh.  Each new call cancels the pending task and reschedules.
_ACTIVE_CLANS_DEBOUNCE: float = 0.5          # seconds to wait — coalesces simultaneous recruits
_active_clans_pending: dict[tuple, asyncio.Task] = {}


# ── DB init ───────────────────────────────────────────────────────────────────

async def _init_db():
    async with aiosqlite.connect(DB_PATH) as db:

        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_server_config (
                guild_id                INTEGER NOT NULL,
                server_id               TEXT    NOT NULL,
                app_channel_id          INTEGER,
                invite_channel_id       INTEGER,
                active_clans_channel_id INTEGER,
                active_clans_message_id INTEGER,
                role_creation           INTEGER NOT NULL DEFAULT 1,
                channel_creation        INTEGER NOT NULL DEFAULT 1,
                voice_channel_creation  INTEGER NOT NULL DEFAULT 1,
                auto_approve            INTEGER NOT NULL DEFAULT 1,
                chat_access_role_id     INTEGER,
                PRIMARY KEY (guild_id, server_id)
            )
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS clans (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id         INTEGER NOT NULL,
                server_id        TEXT    NOT NULL,
                name             TEXT    NOT NULL,
                clantag          TEXT    NOT NULL,
                color            TEXT    NOT NULL DEFAULT '#ffffff',
                description      TEXT,
                image_url        TEXT,
                owner_id         INTEGER NOT NULL,
                role_id          INTEGER,
                channel_id       INTEGER,
                voice_channel_id INTEGER,
                created_at       INTEGER NOT NULL,
                milestone_target INTEGER,
                milestone_set_at INTEGER,
                milestone_set_by INTEGER,
                UNIQUE(guild_id, server_id, name),
                UNIQUE(guild_id, server_id, clantag)
            )
        """)

        # Clan members (owner is also stored here with role='owner')
        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_members (
                clan_id   INTEGER NOT NULL,
                user_id   INTEGER NOT NULL,
                clan_role TEXT    NOT NULL DEFAULT 'member',
                joined_at INTEGER NOT NULL,
                PRIMARY KEY (clan_id, user_id)
            )
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_invite_codes (
                code          TEXT    NOT NULL,
                guild_id      INTEGER NOT NULL,
                server_id     TEXT    NOT NULL,
                clan_id       INTEGER NOT NULL,
                created_by    INTEGER NOT NULL,
                created_at    INTEGER NOT NULL,
                expires_at    INTEGER NOT NULL,
                max_uses      INTEGER,
                current_uses  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (code, guild_id)
            )
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_player_stats (
                guild_id  INTEGER NOT NULL,
                server_id TEXT    NOT NULL,
                user_id   INTEGER NOT NULL,
                gamertag  TEXT,
                kills     INTEGER NOT NULL DEFAULT 0,
                deaths    INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, user_id)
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

        # Migrate columns added after the initial clan setup schema.
        for column_sql in (
            "ALTER TABLE clan_server_config ADD COLUMN auto_approve INTEGER NOT NULL DEFAULT 1",
            "ALTER TABLE clan_server_config ADD COLUMN chat_access_role_id INTEGER",
            "ALTER TABLE clans ADD COLUMN image_url TEXT",
        ):
            try:
                await db.execute(column_sql)
            except Exception:
                # Column already exists.
                pass

        await db.execute("""
            CREATE TABLE IF NOT EXISTS clan_panels (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                PRIMARY KEY (guild_id, server_id)
            )
        """)

        await db.commit()


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    rows = await _fetchall(
        "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (inter.guild.id, f"%{current}%"),
    )
    if not rows:
        return [app_commands.Choice(
            name="⚠️ No servers registered — use /game-server add first",
            value="__no_server__",
        )]
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


# ── Embed helpers ─────────────────────────────────────────────────────────────

def _err_embed(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc or None, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_ERROR)
    if inter.guild and inter.guild.icon:
        e.set_footer(text=title, icon_url=inter.guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e


def _ok_embed(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc or None, color=THEME_COLOR)
    if inter.guild and inter.guild.icon:
        e.set_footer(text=title, icon_url=inter.guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e


# ── Permission helpers ────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


async def _has_console_access(inter: discord.Interaction, server_id: str) -> bool:
    member = inter.user
    if not isinstance(member, discord.Member):
        return False
    if member.guild_permissions.administrator:
        return True
    if inter.guild and inter.guild.owner_id == member.id:
        return True
    row = await _fetchone(
        "SELECT * FROM clan_roles WHERE guild_id=? AND server_id=?",
        (inter.guild.id, server_id),
    )
    if not row:
        return False
    member_role_ids = {str(r.id) for r in member.roles}
    for col in ("console_access_role", "admin_role", "owner_role", "moderator_role"):
        val = row[col]
        if val and val in member_role_ids:
            return True
    return False


# ── Shared look-up helpers ────────────────────────────────────────────────────

async def _resolve_server(guild_id: int, server_name: str):
    """Return game_servers row or None."""
    return await _fetchone(
        "SELECT * FROM game_servers WHERE guild_id=? AND LOWER(name)=LOWER(?)",
        (guild_id, server_name),
    )


async def _get_config(guild_id: int, server_id: str):
    return await _fetchone(
        "SELECT * FROM clan_server_config WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )


async def _get_clan_by_name(guild_id: int, server_id: str, name: str):
    return await _fetchone(
        "SELECT * FROM clans WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)",
        (guild_id, server_id, name),
    )


async def _is_in_any_clan(guild: discord.Guild, guild_id: int, user_id: int) -> bool:
    """
    Return True if user is in any clan in this guild (across all servers).
    Checks the DB first, then falls back to Discord role membership so that
    users added via /clan recruit are always caught even if their DB row is missing.
    """
    # 1 — DB check (any server_id)
    row = await _fetchone(
        """
        SELECT 1 FROM clans c
          JOIN clan_members cm ON cm.clan_id = c.id
         WHERE c.guild_id=? AND cm.user_id=?
         LIMIT 1
        """,
        (guild_id, user_id),
    )
    if row:
        return True

    # 2 — Role-based fallback: scan all clan roles in this guild
    clan_roles = await _fetchall(
        "SELECT role_id FROM clans WHERE guild_id=? AND role_id IS NOT NULL",
        (guild_id,),
    )
    if not clan_roles:
        return False
    clan_role_ids = {int(r["role_id"]) for r in clan_roles}

    # Try cache first; if missing, fetch from Discord
    member = guild.get_member(user_id)
    if member is None:
        try:
            member = await guild.fetch_member(user_id)
        except Exception:
            return False

    member_role_ids = {r.id for r in member.roles}
    if clan_role_ids & member_role_ids:
        # Sync whichever clan role they hold into clan_members so future checks hit the DB
        for clan_row in await _fetchall(
            "SELECT * FROM clans WHERE guild_id=? AND role_id IS NOT NULL", (guild_id,)
        ):
            if int(clan_row["role_id"]) in member_role_ids:
                await _sync_role_members(guild, clan_row)
        return True

    return False


async def _get_user_clan(guild_id: int, server_id: str, user_id: int):
    """Return clan row (with clan_role) if user is in a clan in the DB, else None."""
    row = await _fetchone(
        """
        SELECT c.*, cm.clan_role
          FROM clans c
          JOIN clan_members cm ON cm.clan_id = c.id
         WHERE c.guild_id=? AND c.server_id=? AND cm.user_id=?
        """,
        (guild_id, server_id, user_id),
    )
    return row


async def _get_clan_members(clan_id: int):
    return await _fetchall(
        "SELECT * FROM clan_members WHERE clan_id=?", (clan_id,)
    )


async def _member_count(clan_id: int) -> int:
    row = await _fetchone("SELECT COUNT(*) AS n FROM clan_members WHERE clan_id=?", (clan_id,))
    return row["n"] if row else 0


async def _remove_member(clan_id: int, user_id: int):
    await _execute("DELETE FROM clan_members WHERE clan_id=? AND user_id=?", (clan_id, user_id))


async def _add_member(clan_id: int, user_id: int, role: str = "member"):
    await _execute(
        "INSERT OR IGNORE INTO clan_members (clan_id, user_id, clan_role, joined_at) VALUES (?,?,?,?)",
        (clan_id, user_id, role, int(time.time())),
    )


async def join_clan_with_code(
    guild: discord.Guild,
    server_id: str,
    user_id: int,
    code: str,
) -> object:
    """Join through the shared invite-code table used by Discord and the website."""
    guild_id = guild.id
    code_key = str(code or "").strip().lower()
    if not code_key:
        raise ValueError("Enter an invite code.")
    member = guild.get_member(user_id)
    if member is None:
        try:
            member = await guild.fetch_member(user_id)
        except discord.NotFound:
            raise ValueError("Join the VANDAL Discord server before joining a clan.")
    if await _is_in_any_clan(guild, guild_id, user_id):
        raise ValueError("Leave your current clan before joining a new one.")

    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("BEGIN IMMEDIATE")
        cur = await db.execute(
            "SELECT * FROM clan_invite_codes WHERE code=? AND guild_id=?",
            (code_key, guild_id),
        )
        invite = await cur.fetchone()
        if not invite:
            await db.rollback()
            raise ValueError("This invite code does not exist or has been deleted.")
        if str(invite["server_id"]) != str(server_id):
            await db.rollback()
            raise ValueError("This invite code is for a different game server.")
        if int(invite["expires_at"]) < now:
            await db.rollback()
            raise ValueError("This invite code has expired.")
        if invite["max_uses"] and int(invite["current_uses"]) >= int(invite["max_uses"]):
            await db.rollback()
            raise ValueError("This invite code has reached its maximum number of uses.")

        cur = await db.execute("SELECT * FROM clans WHERE id=? AND guild_id=? AND server_id=?",
                               (invite["clan_id"], guild_id, str(server_id)))
        clan_row = await cur.fetchone()
        if not clan_row:
            await db.execute(
                "DELETE FROM clan_invite_codes WHERE code=? AND guild_id=?",
                (code_key, guild_id),
            )
            await db.commit()
            raise ValueError("The clan for this code no longer exists.")

        cur = await db.execute(
            """UPDATE clan_invite_codes
               SET current_uses=current_uses+1
               WHERE code=? AND guild_id=? AND expires_at>=?
                 AND (max_uses IS NULL OR current_uses<max_uses)""",
            (code_key, guild_id, now),
        )
        if cur.rowcount != 1:
            await db.rollback()
            raise ValueError("This invite code has expired or reached its usage limit.")
        await db.execute(
            "INSERT INTO clan_members (clan_id, user_id, clan_role, joined_at) VALUES (?,?,?,?)",
            (clan_row["id"], user_id, "member", now),
        )
        await db.commit()

    if clan_row["role_id"]:
        role = guild.get_role(int(clan_row["role_id"]))
        if role and member:
            try:
                await member.add_roles(role, reason="Joined a clan with an invite code")
            except Exception:
                # The membership and invite use are already committed. Preserve
                # the shared join result and let an admin repair Discord perms.
                pass

    await _update_active_clans(guild, guild_id, str(server_id))
    if clan_row["channel_id"]:
        channel = guild.get_channel(int(clan_row["channel_id"]))
        if channel:
            try:
                await channel.send(embed=discord.Embed(
                    title="👋 New Member!",
                    description=f"Welcome to **{clan_row['name']}**, {member.mention if member else f'<@{user_id}>'}!\nJoined via invite code `{code_key}`.",
                    color=THEME_COLOR,
                ))
            except Exception:
                pass
    return clan_row


# ── Role-member sync ──────────────────────────────────────────────────────────

async def _sync_role_members(guild: discord.Guild, clan_row) -> int:
    """
    Ensure every non-bot holder of the clan's Discord role is also in clan_members.
    This heals the gap that happens when recruit.py assigns the role but a previous
    DB write was skipped (e.g. due to an exception or a server_id mismatch).

    Returns the number of rows newly inserted.
    """
    if not clan_row["role_id"]:
        return 0
    disc_role = guild.get_role(int(clan_row["role_id"]))
    if not disc_role:
        return 0
    clan_id = int(clan_row["id"])
    inserted = 0
    for member in disc_role.members:
        if member.bot:
            continue
        existing = await _fetchone(
            "SELECT 1 FROM clan_members WHERE clan_id=? AND user_id=?",
            (clan_id, member.id),
        )
        if not existing:
            await _add_member(clan_id, member.id, "member")
            inserted += 1
    return inserted


async def _get_user_clan_with_sync(
    guild: discord.Guild,
    guild_id: int,
    server_id: str,
    user_id: int,
) -> Optional[object]:
    """
    Like _get_user_clan, but falls back to a role-sync if the user has the
    Discord clan role yet isn't in clan_members. This fixes members who were
    given the role via /clan recruit but whose DB row was missing.
    """
    row = await _get_user_clan(guild_id, server_id, user_id)
    if row:
        return row

    # Fallback: scan every clan the user's Discord roles imply membership in,
    # sync those clans, then re-check.
    member = guild.get_member(user_id)
    if member is None:
        return None

    member_role_ids = {r.id for r in member.roles}
    clans = await _fetchall(
        "SELECT * FROM clans WHERE guild_id=? AND server_id=? AND role_id IS NOT NULL",
        (guild_id, server_id),
    )
    synced_any = False
    for clan in clans:
        if int(clan["role_id"]) in member_role_ids:
            n = await _sync_role_members(guild, clan)
            if n > 0:
                synced_any = True

    if synced_any:
        return await _get_user_clan(guild_id, server_id, user_id)

    return None


# ── Discord asset cleanup ─────────────────────────────────────────────────────

async def _delete_clan_discord_assets(guild: discord.Guild, clan_row):
    """Delete role, text channel and voice channel from Discord."""
    if clan_row["role_id"]:
        role = guild.get_role(int(clan_row["role_id"]))
        if role:
            try:
                await role.delete(reason="Clan deleted")
            except Exception:
                pass
    if clan_row["channel_id"]:
        ch = guild.get_channel(int(clan_row["channel_id"]))
        if ch:
            try:
                await ch.delete(reason="Clan deleted")
            except Exception:
                pass
    if clan_row["voice_channel_id"]:
        vc = guild.get_channel(int(clan_row["voice_channel_id"]))
        if vc:
            try:
                await vc.delete(reason="Clan deleted")
            except Exception:
                pass


async def _delete_clan(guild_id: int, server_id: str, clan_id: int):
    """Remove clan, members, and invite codes from DB."""
    await _execute("DELETE FROM clan_invite_codes WHERE guild_id=? AND clan_id=?", (guild_id, clan_id))
    await _execute("DELETE FROM clan_members WHERE clan_id=?", (clan_id,))
    await _execute("DELETE FROM clans WHERE id=?", (clan_id,))


async def _update_active_clans(guild: discord.Guild, guild_id: int, server_id: str):
    """Schedule a debounced active-clans panel refresh.

    Cancels any already-pending refresh for this (guild_id, server_id) pair and
    reschedules it 0.5 s from now.  A burst of recruits therefore collapses into
    a single delete-old → post-new cycle instead of flooding the channel.
    Callers can await this; it returns almost immediately.
    """
    lock_key = (guild_id, server_id)

    existing = _active_clans_pending.get(lock_key)
    if existing and not existing.done():
        existing.cancel()

    async def _run():
        await asyncio.sleep(_ACTIVE_CLANS_DEBOUNCE)
        try:
            await _do_update_active_clans(guild, guild_id, server_id)
        finally:
            _active_clans_pending.pop(lock_key, None)

    _active_clans_pending[lock_key] = asyncio.ensure_future(_run())


async def _do_update_active_clans(guild: discord.Guild, guild_id: int, server_id: str):
    """Actual panel refresh — delete old message, post new one.

    Uses a per-(guild_id, server_id) lock so concurrent calls (if they somehow
    slip through the debounce) still serialise correctly.
    Unknown/deleted roles are automatically cleaned from the DB on each refresh.
    """
    lock_key = (guild_id, server_id)
    if lock_key not in _active_clans_locks:
        _active_clans_locks[lock_key] = asyncio.Lock()

    async with _active_clans_locks[lock_key]:
        config = await _get_config(guild_id, server_id)
        if not config or not config["active_clans_channel_id"]:
            return
        ch = guild.get_channel(int(config["active_clans_channel_id"]))
        if not ch:
            return

        clans = await _fetchall(
            "SELECT * FROM clans WHERE guild_id=? AND server_id=? ORDER BY name",
            (guild_id, server_id),
        )
        clan_counts: list[tuple] = []
        for c in clans:
            if c["role_id"]:
                disc_role = guild.get_role(int(c["role_id"]))
                if disc_role:
                    # Sync Discord role holders → DB so count is always accurate
                    await _sync_role_members(guild, c)
                else:
                    # The Discord role was deleted.  If the server is configured
                    # to create a role per clan this entry is now orphaned —
                    # delete it entirely so it never clutters the panel.
                    if config and config["role_creation"]:
                        await _delete_clan(guild_id, server_id, c["id"])
                        continue
                    # role_creation=False — just clear the stale role_id and
                    # keep the clan visible (a role was never expected for it).
                    await _execute(
                        "UPDATE clans SET role_id=NULL WHERE id=?",
                        (c["id"],),
                    )
                    c = dict(c)
                    c["role_id"] = None
            elif config and config["role_creation"]:
                # Clan has no role_id yet the server is configured to create
                # one per clan — this is an orphan (e.g. an old Moderator role
                # entry that was never tied to a real Discord role).
                # Delete it from the DB so it stops appearing in the panel.
                await _delete_clan(guild_id, server_id, c["id"])
                continue
            count = await _member_count(c["id"])
            clan_counts.append((dict(c), count))
        clan_counts.sort(key=lambda x: x[1], reverse=True)
        total_members = sum(cnt for _, cnt in clan_counts)

        e = discord.Embed(title="Active Clans", color=THEME_COLOR)
        if clan_counts:
            lines = []
            for c, count in clan_counts[:25]:
                role_display = (
                    f"<@&{c['role_id']}>"
                    if c["role_id"]
                    else f"**[{c['clantag']}] {c['name']}**"
                )
                lines.append(f"{role_display} — {count} member(s)")
            e.description = "\n".join(lines)
        else:
            e.description = "*No active clans at the moment.*"

        icon_url = guild.icon.url if guild.icon else None
        e.set_footer(
            text=f"{len(clan_counts)} clan(s) with {total_members} member(s)",
            icon_url=icon_url,
        )
        e.timestamp = discord.utils.utcnow()

        try:
            edited = False
            if config["active_clans_message_id"]:
                try:
                    old_msg = await ch.fetch_message(int(config["active_clans_message_id"]))
                    await old_msg.edit(embed=e)
                    edited = True
                except Exception:
                    pass
            if not edited:
                await _execute(
                    "UPDATE clan_server_config SET active_clans_message_id=NULL WHERE guild_id=? AND server_id=?",
                    (guild_id, server_id),
                )
                msg = await ch.send(embed=e)
                await _execute(
                    "UPDATE clan_server_config SET active_clans_message_id=? WHERE guild_id=? AND server_id=?",
                    (msg.id, guild_id, server_id),
                )
        except Exception:
            pass


async def create_clan_for_website(
    bot: commands.Bot,
    guild: discord.Guild,
    server_id: str,
    owner_id: int,
    payload: dict,
) -> object:
    """Create a website-submitted clan using the bot's configured clan system."""
    import re

    server_id = str(server_id)
    name = str(payload.get("name") or "").strip()
    tag = str(payload.get("tag") or "").strip().upper()
    description = str(payload.get("description") or "").strip()[:200]
    image_url = str(payload.get("imageUrl") or "").strip()[:500] or None
    raw_color = str(payload.get("color") or "blue").strip().lower()

    if not re.fullmatch(r"[a-zA-Z0-9 _-]{3,20}", name):
        raise ValueError("Clan name must be 3–20 characters using letters, numbers, spaces, hyphens, or underscores.")
    if not re.fullmatch(r"[A-Z0-9]{1,4}", tag):
        raise ValueError("Clan tag must be 1–4 letters or numbers.")
    color_hex = COLOR_MAP.get(raw_color, raw_color)
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", color_hex):
        raise ValueError("Choose a valid clan color.")
    if image_url and not image_url.startswith(("https://", "http://")):
        raise ValueError("Clan image URL is invalid.")

    server = await _fetchone(
        "SELECT * FROM game_servers WHERE guild_id=? AND server_id=?",
        (guild.id, server_id),
    )
    if not server:
        raise ValueError("This game server is not registered with the RCE bot.")
    config = await _get_config(guild.id, server_id)
    if not config or not config["active_clans_channel_id"]:
        raise ValueError("Clan setup is incomplete. Ask an admin to run `/clan setup` for this server first.")
    if not config["role_creation"] or not config["channel_creation"]:
        raise ValueError("Run `/clan setup` with clan role creation and text-channel creation enabled before creating clans on the website.")

    member = guild.get_member(int(owner_id))
    if member is None:
        try:
            member = await guild.fetch_member(int(owner_id))
        except discord.NotFound:
            raise ValueError("Join the VANDAL Discord server before creating a clan.")
    if await _is_in_any_clan(guild, guild.id, int(owner_id)):
        raise ValueError("Leave your current clan before creating another one.")
    if await _get_clan_by_name(guild.id, server_id, name):
        raise ValueError("A clan with that name already exists on this server.")
    if await _fetchone(
        "SELECT id FROM clans WHERE guild_id=? AND server_id=? AND LOWER(clantag)=LOWER(?)",
        (guild.id, server_id, tag),
    ):
        raise ValueError("That clan tag is already in use on this server.")

    now = int(time.time())
    await _execute(
        """INSERT INTO clans
           (guild_id, server_id, name, clantag, color, description, image_url, owner_id, created_at)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (guild.id, server_id, name, tag, color_hex, description, image_url, int(owner_id), now),
    )
    clan_row = await _get_clan_by_name(guild.id, server_id, name)
    clan_id = int(clan_row["id"])
    await _add_member(clan_id, int(owner_id), "owner")

    created_role = None
    created_text = None
    created_voice = None
    created_category = None
    try:
        role_id = channel_id = voice_id = None
        if config["role_creation"]:
            created_role = await guild.create_role(
                name=f"{name} [{tag}]",
                color=discord.Color(int(color_hex.lstrip("#"), 16)),
                mentionable=True,
                reason=f"Clan role for {name} created from the website",
            )
            role_id = created_role.id
            await member.add_roles(created_role, reason="Clan owner")

        bot_member = guild.me or (guild.get_member(bot.user.id) if bot.user else None)
        overwrites = {
            guild.default_role: discord.PermissionOverwrite(view_channel=False),
        }
        if bot_member:
            overwrites[bot_member] = discord.PermissionOverwrite(
                view_channel=True, send_messages=True, manage_messages=True,
                manage_channels=True, read_message_history=True,
            )
        if created_role:
            overwrites[created_role] = discord.PermissionOverwrite(
                view_channel=True, send_messages=True, read_message_history=True,
                add_reactions=True, attach_files=True, embed_links=True,
            )
        else:
            overwrites[member] = discord.PermissionOverwrite(
                view_channel=True, send_messages=True, read_message_history=True,
            )

        category_name = f"{server['name']} Clans"
        category = discord.utils.get(guild.categories, name=category_name)
        if not category:
            category = await guild.create_category(
                category_name,
                overwrites={
                    guild.default_role: discord.PermissionOverwrite(view_channel=False),
                    **({bot_member: discord.PermissionOverwrite(view_channel=True)} if bot_member else {}),
                },
                reason=f"Clan category for {server['name']}",
            )
            created_category = category

        if config["channel_creation"]:
            text_overwrites = dict(overwrites)
            chat_role_id = config["chat_access_role_id"] if "chat_access_role_id" in config.keys() else None
            chat_role = guild.get_role(int(chat_role_id)) if chat_role_id else None
            if chat_role:
                text_overwrites[chat_role] = discord.PermissionOverwrite(
                    view_channel=True, send_messages=True, read_message_history=True,
                    add_reactions=True, attach_files=True, embed_links=True,
                )
            channel_name = re.sub(r"[^a-z0-9-]+", "-", name.lower()).strip("-")[:90] or f"clan-{clan_id}"
            created_text = await guild.create_text_channel(
                channel_name, overwrites=text_overwrites, category=category,
                reason=f"Channel for clan {name} created from the website",
            )
            channel_id = created_text.id

        if config["voice_channel_creation"]:
            created_voice = await guild.create_voice_channel(
                f"{name} Voice"[:100], overwrites=overwrites, category=category,
                reason=f"Voice channel for clan {name} created from the website",
            )
            voice_id = created_voice.id

        await _execute(
            "UPDATE clans SET role_id=?, channel_id=?, voice_channel_id=? WHERE id=?",
            (role_id, channel_id, voice_id, clan_id),
        )
        if created_text:
            welcome = discord.Embed(
                title=f"Welcome to {name}!",
                description=f"Clan **[{tag}] {name}** was created from the VANDAL website.\nUse `/clan invitecode` to create a code members can use on Discord or the website.",
                color=discord.Color(int(color_hex.lstrip("#"), 16)),
            )
            await created_text.send(
                content=member.mention,
                embed=welcome,
                allowed_mentions=discord.AllowedMentions(users=[member]),
            )
        await _do_update_active_clans(guild, guild.id, server_id)
    except Exception:
        for asset in (created_voice, created_text, created_role):
            if asset:
                try:
                    await asset.delete(reason="Website clan creation rolled back")
                except Exception:
                    pass
        if created_category:
            try:
                if not created_category.channels:
                    await created_category.delete(reason="Website clan creation rolled back")
            except Exception:
                pass
        await _delete_clan(guild.id, server_id, clan_id)
        raise

    return await _fetchone("SELECT * FROM clans WHERE id=?", (clan_id,))


def _progress_bar(current: int, target: int, length: int = 10) -> str:
    ratio  = min(current / target, 1.0) if target else 0
    filled = round(ratio * length)
    empty  = length - filled
    pct    = round(ratio * 100)
    return f"`{'█' * filled}{'░' * empty}` {pct}%"


def _calc_kd(kills: int, deaths: int) -> str:
    if deaths == 0:
        return f"{kills:.2f}" if kills else "0.00"
    return f"{kills / deaths:.2f}"


# ── Modals ────────────────────────────────────────────────────────────────────

class CreateClanModal(discord.ui.Modal, title="Create Clan"):
    clan_name   = discord.ui.TextInput(label="Clan Name",        min_length=3, max_length=20, placeholder="e.g. Iron Wolves")
    clantag     = discord.ui.TextInput(label="Clan Tag",         min_length=1, max_length=4,  placeholder="e.g. IW")
    colour      = discord.ui.TextInput(label="Colour",           max_length=10, placeholder="red / green / blue / pink / orange / yellow / navy / gray / cyan")
    description = discord.ui.TextInput(label="Description (optional)", required=False, max_length=200, style=discord.TextStyle.paragraph)

    def __init__(self, cog: "ClansCog", server_row, config_row, from_panel: bool = False):
        super().__init__()
        self.cog        = cog
        self.server_row  = server_row
        self.config_row  = config_row
        self.from_panel  = from_panel

    async def on_submit(self, inter: discord.Interaction):
        # from_panel=True → ephemeral so only the creator sees the confirmation
        await inter.response.defer(ephemeral=self.from_panel)
        await self.cog._do_create_clan(inter, self.server_row, self.config_row, self)


class EditClanModal(discord.ui.Modal, title="Edit Clan"):
    new_name   = discord.ui.TextInput(label="Clan Name", min_length=3, max_length=20)
    new_tag    = discord.ui.TextInput(label="Clan Tag",  min_length=1, max_length=4)
    new_colour = discord.ui.TextInput(
        label="Colour", max_length=10,
        placeholder="red/green/blue/pink/orange/yellow/navy/gray/cyan",
    )

    def __init__(self, cog: "ClansCog", clan_row, server_id: str):
        super().__init__()
        self.cog       = cog
        self.clan_row  = clan_row
        self.server_id = server_id
        self.new_name.default   = clan_row["name"]
        self.new_tag.default    = clan_row["clantag"]
        self.new_colour.default = next((k for k, v in COLOR_MAP.items() if v == clan_row["color"]), "")

    async def on_submit(self, inter: discord.Interaction):
        await inter.response.defer(ephemeral=True)
        await self.cog._do_edit_clan(inter, self.clan_row, self.server_id, self)


class InviteCodeModal(discord.ui.Modal, title="Create Invite Code"):
    code         = discord.ui.TextInput(label="Custom Invite Code",   min_length=3, max_length=20, placeholder="e.g. wolfpack-2025")
    max_uses_inp = discord.ui.TextInput(label="Max Uses (blank = unlimited)", required=False, max_length=3, placeholder="1–100")
    expiry_hours = discord.ui.TextInput(label="Expires After (hours, blank = 24)", required=False, max_length=3, placeholder="1–168")

    def __init__(self, cog: "ClansCog", clan_row, server_row):
        super().__init__()
        self.cog        = cog
        self.clan_row   = clan_row
        self.server_row  = server_row

    async def on_submit(self, inter: discord.Interaction):
        await inter.response.defer(ephemeral=True)
        await self.cog._do_create_invite_code(inter, self.clan_row, self.server_row, self)


# ── Confirm View ──────────────────────────────────────────────────────────────

class ConfirmView(discord.ui.View):
    def __init__(self, author_id: int, label: str = "Confirm"):
        super().__init__(timeout=30)
        self.author_id = author_id
        self.confirmed: Optional[bool] = None

        self.confirm_btn = discord.ui.Button(label=label, style=discord.ButtonStyle.danger, emoji="🗑️")
        self.cancel_btn  = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary, emoji="❌")
        self.confirm_btn.callback = self._confirm
        self.cancel_btn.callback  = self._cancel
        self.add_item(self.confirm_btn)
        self.add_item(self.cancel_btn)

    async def interaction_check(self, inter: discord.Interaction) -> bool:
        return inter.user.id == self.author_id

    async def _confirm(self, inter: discord.Interaction):
        self.confirmed = True
        for item in self.children:
            item.disabled = True
        await inter.response.edit_message(view=self)
        self.stop()

    async def _cancel(self, inter: discord.Interaction):
        self.confirmed = False
        for item in self.children:
            item.disabled = True
        await inter.response.edit_message(view=self)
        self.stop()

    async def on_timeout(self):
        self.confirmed = None
        self.stop()



# ── Clan Panel Views ──────────────────────────────────────────────────────────

class _PanelBtn(discord.ui.Button):
    """A button whose async callback is assigned at construction time."""
    def __init__(self, *, label: str, style: discord.ButtonStyle, emoji: str,
                 custom_id: str, handler):
        super().__init__(label=label, style=style, emoji=emoji, custom_id=custom_id)
        self._handler = handler

    async def callback(self, inter: discord.Interaction):
        await self._handler(inter)


class ClanCodeSubView(discord.ui.View):
    """Ephemeral sub-menu shown when a user clicks 'Clan Code' on the panel."""

    def __init__(self, cog: "ClansCog", server_row, clan_row):
        super().__init__(timeout=60)
        self.cog        = cog
        self.server_row = server_row
        self.clan_row   = clan_row

    @discord.ui.button(label="Create Code", style=discord.ButtonStyle.success, emoji="➕")
    async def btn_create(self, inter: discord.Interaction, _: discord.ui.Button):
        await inter.response.send_modal(InviteCodeModal(self.cog, self.clan_row, self.server_row))

    @discord.ui.button(label="View Code", style=discord.ButtonStyle.primary, emoji="👁️")
    async def btn_view(self, inter: discord.Interaction, _: discord.ui.Button):
        await inter.response.defer(ephemeral=True)
        await self.cog._do_view_invite_codes(inter, self.clan_row, inter.guild.id)

    @discord.ui.button(label="Delete Code", style=discord.ButtonStyle.danger, emoji="🗑️")
    async def btn_delete(self, inter: discord.Interaction, _: discord.ui.Button):
        await inter.response.defer(ephemeral=True)
        await self.cog._do_delete_invite_code(inter, self.clan_row, inter.guild.id)


class ClanPanelView(discord.ui.View):
    """Persistent panel with Create / Edit / Code / Disband buttons.

    Posted via /clan panel <server>.  Survives bot restarts because ClansCog.cog_load
    re-registers one view per stored panel row.
    """

    def __init__(self, cog: "ClansCog", server_id: str):
        super().__init__(timeout=None)
        self.cog       = cog
        self.server_id = server_id
        sid            = server_id[:78]  # keep custom_id within 100 chars

        self.add_item(_PanelBtn(
            label="Create Clan", style=discord.ButtonStyle.success, emoji="🏰",
            custom_id=f"cp_create_{sid}", handler=self._on_create,
        ))
        self.add_item(_PanelBtn(
            label="Edit Clan", style=discord.ButtonStyle.primary, emoji="✏️",
            custom_id=f"cp_edit_{sid}", handler=self._on_edit,
        ))
        self.add_item(_PanelBtn(
            label="Clan Code", style=discord.ButtonStyle.secondary, emoji="🔗",
            custom_id=f"cp_code_{sid}", handler=self._on_code,
        ))
        self.add_item(_PanelBtn(
            label="Disband Clan", style=discord.ButtonStyle.danger, emoji="💥",
            custom_id=f"cp_disband_{sid}", handler=self._on_disband,
        ))

    # ── helpers ───────────────────────────────────────────────────────────────

    async def _get_srv(self, inter: discord.Interaction):
        return await _fetchone(
            "SELECT * FROM game_servers WHERE server_id=? AND guild_id=?",
            (self.server_id, inter.guild.id),
        )

    # ── button handlers ───────────────────────────────────────────────────────

    async def _on_create(self, inter: discord.Interaction):
        srv = await self._get_srv(inter)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    "This panel\'s game server is no longer registered. "
                    "Ask an admin to re-post `/clan panel`."),
                ephemeral=True,
            )
        config = await _get_config(inter.guild.id, self.server_id)
        if await _is_in_any_clan(inter.guild, inter.guild.id, inter.user.id):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Already in a Clan",
                    "You are already in a clan. Leave it first with `/clan leave`."),
                ephemeral=True,
            )
        await inter.response.send_modal(CreateClanModal(self.cog, srv, config, from_panel=True))

    async def _on_edit(self, inter: discord.Interaction):
        srv = await self._get_srv(inter)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    "This panel\'s game server is no longer registered."),
                ephemeral=True,
            )
        my_clan = await _get_user_clan_with_sync(
            inter.guild, inter.guild.id, self.server_id, inter.user.id,
        )
        if not my_clan:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not in a Clan", "You are not in any clan."),
                ephemeral=True,
            )
        if my_clan["owner_id"] != inter.user.id and my_clan["clan_role"] != "co-leader":
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Insufficient Permissions",
                    "Only the clan owner or a co-leader can edit clan details."),
                ephemeral=True,
            )
        await inter.response.send_modal(EditClanModal(self.cog, my_clan, self.server_id))

    async def _on_code(self, inter: discord.Interaction):
        srv = await self._get_srv(inter)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    "This panel\'s game server is no longer registered."),
                ephemeral=True,
            )
        my_clan = await _get_user_clan_with_sync(
            inter.guild, inter.guild.id, self.server_id, inter.user.id,
        )
        if not my_clan:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not in a Clan",
                    "You must be in a clan to manage invite codes."),
                ephemeral=True,
            )
        if my_clan["owner_id"] != inter.user.id and my_clan["clan_role"] != "co-leader":
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Insufficient Permissions",
                    "Only the clan owner or a co-leader can manage invite codes."),
                ephemeral=True,
            )
        e = discord.Embed(
            title="🔗 Invite Code Manager",
            description=(
                f"Managing invite code for **[{my_clan['clantag']}] {my_clan['name']}**\n\n"
                "**➕ Create Code** — Generate a new invite code\n"
                "**👁️ View Code** — See your current active code\n"
                "**🗑️ Delete Code** — Remove the current code"
            ),
            color=THEME_COLOR,
        )
        e.timestamp = discord.utils.utcnow()
        await inter.response.send_message(
            embed=e,
            view=ClanCodeSubView(self.cog, srv, my_clan),
            ephemeral=True,
        )

    async def _on_disband(self, inter: discord.Interaction):
        my_clan = await _get_user_clan_with_sync(
            inter.guild, inter.guild.id, self.server_id, inter.user.id,
        )
        if not my_clan:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not in a Clan", "You are not in any clan."),
                ephemeral=True,
            )
        if my_clan["owner_id"] != inter.user.id:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not the Owner",
                    "Only the clan owner can disband the clan."),
                ephemeral=True,
            )
        confirm_e = discord.Embed(
            title="⚠️ Disband Clan",
            description=(
                f"Are you sure you want to disband "
                f"**[{my_clan['clantag']}] {my_clan['name']}**?\n\n"
                "This removes the role, channel, and all clan data.\n"
                "**⚠️ This cannot be undone!**"
            ),
            color=THEME_COLOR,
        )
        view = ConfirmView(inter.user.id, "Disband")
        await inter.response.send_message(embed=confirm_e, view=view, ephemeral=True)
        await view.wait()
        if not view.confirmed:
            return

        guild_id  = inter.guild.id
        server_id = self.server_id

        members = await _get_clan_members(my_clan["id"])
        for m in members:
            if m["user_id"] == inter.user.id:
                continue
            member_obj = inter.guild.get_member(int(m["user_id"]))
            if member_obj:
                try:
                    await member_obj.send(embed=discord.Embed(
                        title="Clan Disbanded",
                        description=(
                            f"**{my_clan['name']}** in **{inter.guild.name}** has been "
                            "disbanded by the owner."
                        ),
                        color=THEME_COLOR,
                    ))
                except Exception:
                    pass

        await _delete_clan_discord_assets(inter.guild, my_clan)
        await _delete_clan(guild_id, server_id, my_clan["id"])
        await _update_active_clans(inter.guild, guild_id, server_id)
        await inter.edit_original_response(
            embed=_ok_embed(inter, "✅ Clan Disbanded",
                f"**[{my_clan['clantag']}] {my_clan['name']}** has been disbanded."),
            view=None,
        )


# ── Cog ──────────────────────────────────────────────────────────────────────

class ClansCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        # ── DB init (essential — re-raise on failure so bot logs the real error) ──
        try:
            await _init_db()
        except Exception as exc:
            print(f"[ClansCog] CRITICAL: _init_db() failed — cog will not load: {exc}")
            raise

        # ── Re-register persistent panel views (non-fatal) ────────────────────
        try:
            panels = await _fetchall("SELECT guild_id, server_id, message_id FROM clan_panels")
            for p in panels:
                try:
                    self.bot.add_view(ClanPanelView(self, str(p["server_id"])), message_id=p["message_id"])
                except Exception as exc:
                    print(f"[ClansCog] Warning: panel view restore failed for {p['server_id']!r}: {exc}")
        except Exception as exc:
            print(f"[ClansCog] Warning: could not query clan_panels: {exc}")

    # ── Role-gain listener: refresh active clans when a clan role is assigned ──

    @commands.Cog.listener()
    async def on_member_update(self, before: discord.Member, after: discord.Member):
        try:
            if before.roles == after.roles:
                return
            added_roles = set(after.roles) - set(before.roles)
            if not added_roles:
                return
            guild = after.guild
            added_ids = [r.id for r in added_roles]
            if not added_ids:
                return
            placeholders = ",".join("?" for _ in added_ids)
            clan_row = await _fetchone(
                f"SELECT * FROM clans WHERE guild_id=? AND role_id IN ({placeholders}) LIMIT 1",
                (guild.id, *added_ids),
            )
            if not clan_row:
                return
            await _update_active_clans(guild, guild.id, str(clan_row["server_id"]))
        except Exception:
            pass

    clan = app_commands.Group(name="clan", description="Manage clan operations")

    # ──────────────────────────────────────────────────────────────────────────
    # /clan setup
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="setup", description="Setup the clan system for a game server (Admin only)")
    @app_commands.describe(
        server                = "Game server to configure clans for",
        application_channel   = "Channel for clan applications",
        invite_channel        = "Channel for clan invites",
        active_clans_channel  = "Channel for the live active-clans embed",
        role_creation         = "Create a Discord role per clan?",
        channel_creation      = "Create a text channel per clan?",
        voice_channel_creation= "Create a voice channel per clan?",
        auto_approve          = "Skip the application step and create clans instantly?",
        chat_access_role      = "Optional role that can view and send messages in every clan text channel",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_setup(
        self,
        inter: discord.Interaction,
        server: str,
        application_channel: discord.TextChannel,
        invite_channel: discord.TextChannel,
        active_clans_channel: discord.TextChannel,
        role_creation: bool,
        channel_creation: bool,
        voice_channel_creation: bool,
        auto_approve: bool,
        chat_access_role: Optional[discord.Role] = None,
    ):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Permission Denied", "Administrator permission required."),
                ephemeral=True,
            )

        if server == "__no_server__":
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ No Game Servers",
                    "No game servers are registered yet. Use `/game-server add` first."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Server Not Found",
                    f'No game server named **"{server}"** found. Use `/game-server add` to add one.'),
                ephemeral=True,
            )

        me = inter.guild.me
        needed = discord.Permissions(
            view_channel=True, send_messages=True,
            embed_links=True, manage_messages=True,
        )
        for ch in (application_channel, invite_channel, active_clans_channel):
            if not ch.permissions_for(me).is_superset(needed):
                return await inter.followup.send(
                    embed=_err_embed(inter, "❌ Missing Permissions",
                        f"I need View Channel, Send Messages, Embed Links, and Manage Messages in <#{ch.id}>."),
                    ephemeral=True,
                )

        await _execute("""
            INSERT INTO clan_server_config
                (guild_id, server_id, app_channel_id, invite_channel_id, active_clans_channel_id,
                 role_creation, channel_creation, voice_channel_creation, auto_approve, chat_access_role_id)
            VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(guild_id, server_id) DO UPDATE SET
                app_channel_id=excluded.app_channel_id,
                invite_channel_id=excluded.invite_channel_id,
                active_clans_channel_id=excluded.active_clans_channel_id,
                role_creation=excluded.role_creation,
                channel_creation=excluded.channel_creation,
                voice_channel_creation=excluded.voice_channel_creation,
                auto_approve=excluded.auto_approve,
                chat_access_role_id=COALESCE(excluded.chat_access_role_id, clan_server_config.chat_access_role_id)
        """, (
            inter.guild.id, str(srv["server_id"]),
            application_channel.id, invite_channel.id, active_clans_channel.id,
            int(role_creation), int(channel_creation), int(voice_channel_creation), int(auto_approve),
            chat_access_role.id if chat_access_role else None,
        ))

        init_e = discord.Embed(title="Active Clans", description="*No active clans at the moment.*", color=THEME_COLOR)
        init_e.set_footer(text="0 clans with 0 members", icon_url=inter.guild.icon.url if inter.guild.icon else None)
        init_e.timestamp = discord.utils.utcnow()
        try:
            msg = await active_clans_channel.send(embed=init_e)
            await _execute(
                "UPDATE clan_server_config SET active_clans_message_id=? WHERE guild_id=? AND server_id=?",
                (msg.id, inter.guild.id, str(srv["server_id"])),
            )
        except Exception:
            pass

        e = _ok_embed(inter, "✅ Clan System Setup Complete",
            f"The clan system has been configured for **{server}**.")
        e.add_field(name="📋 Channels",
            value=(f"**Applications:** {application_channel.mention}\n"
                   f"**Invites:** {invite_channel.mention}\n"
                   f"**Active Clans:** {active_clans_channel.mention}"),
            inline=True)
        e.add_field(name="⚙️ Settings",
            value=(f"**Role Creation:** {'✅' if role_creation else '❌'}\n"
                   f"**Text Channels:** {'✅' if channel_creation else '❌'}\n"
                   f"**Voice Channels:** {'✅' if voice_channel_creation else '❌'}\n"
                   f"**Auto-Approve:** {'✅' if auto_approve else '❌'}\n"
                   f"**Clan Chat Access:** {chat_access_role.mention if chat_access_role else 'Not set'}"),
            inline=True)
        await inter.followup.send(embed=e)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan create
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="create", description="Create a new clan")
    @app_commands.describe(server="Game server to create the clan on")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_create(self, inter: discord.Interaction, server: str):
        if server == "__no_server__":
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ No Game Servers",
                    "No game servers are registered yet. Use `/game-server add` first."),
                ephemeral=True,
            )

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    f'No game server named **"{server}"** found. Use `/game-server add` to add one.'),
                ephemeral=True,
            )

        config = await _get_config(inter.guild.id, str(srv["server_id"]))
        if not config:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not Configured",
                    "The clan system has not been set up for this server. Ask an admin to run `/clan setup`."),
                ephemeral=True,
            )

        await inter.response.send_modal(CreateClanModal(self, srv, config))

    async def _do_create_clan(self, inter: discord.Interaction, srv, config, modal: CreateClanModal):
        name        = modal.clan_name.value.strip()
        tag         = modal.clantag.value.upper().strip()
        colour_name = modal.colour.value.strip().lower()
        description = modal.description.value.strip() if modal.description.value else ""
        user_id     = inter.user.id
        guild_id    = inter.guild.id
        server_id   = str(srv["server_id"])

        import re
        if not re.match(r'^[a-zA-Z0-9\s\-_]+$', name):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Invalid Name",
                    "Clan name may only contain letters, numbers, spaces, hyphens, and underscores."),
                ephemeral=True,
            )
        if not re.match(r'^[A-Z0-9]+$', tag):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Invalid Tag",
                    "Clan tag may only contain letters and numbers."),
                ephemeral=True,
            )

        color_hex = COLOR_MAP.get(colour_name, "#ffffff")

        if await _get_clan_by_name(guild_id, server_id, name):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Name Taken", f'A clan named **{name}** already exists.'),
                ephemeral=True,
            )
        if await _fetchone(
            "SELECT id FROM clans WHERE guild_id=? AND server_id=? AND LOWER(clantag)=LOWER(?)",
            (guild_id, server_id, tag),
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Tag Taken", f'The clan tag **[{tag}]** is already in use.'),
                ephemeral=True,
            )

        if await _is_in_any_clan(inter.guild, guild_id, user_id):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Already in a Clan",
                    "Leave your current clan before creating a new one."),
                ephemeral=True,
            )

        now = int(time.time())
        await _execute(
            """
            INSERT INTO clans (guild_id, server_id, name, clantag, color, description, owner_id, created_at)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (guild_id, server_id, name, tag, color_hex, description, user_id, now),
        )
        clan_row = await _get_clan_by_name(guild_id, server_id, name)
        clan_id  = clan_row["id"]

        await _add_member(clan_id, user_id, "owner")

        role_id = voice_id = channel_id = None
        guild   = inter.guild

        try:
            if config["role_creation"]:
                role = await guild.create_role(
                    name=f"{name} [{tag}]",
                    color=discord.Color(int(color_hex.lstrip("#"), 16)),
                    mentionable=True,
                    reason=f"Clan role for {name}",
                )
                role_id = role.id
                member  = guild.get_member(user_id)
                if member:
                    await member.add_roles(role)

            overwrites = {
                guild.default_role: discord.PermissionOverwrite(view_channel=False),
                guild.me:           discord.PermissionOverwrite(view_channel=True, send_messages=True, manage_messages=True, manage_channels=True),
            }
            if role_id:
                clan_role = guild.get_role(role_id)
                if clan_role:
                    overwrites[clan_role] = discord.PermissionOverwrite(
                        view_channel=True, send_messages=True, read_message_history=True,
                        add_reactions=True, attach_files=True, embed_links=True,
                    )
            else:
                member = guild.get_member(user_id)
                if member:
                    overwrites[member] = discord.PermissionOverwrite(
                        view_channel=True, send_messages=True, read_message_history=True,
                    )

            cat_name = f"{srv['name']} Clans"
            category = discord.utils.get(guild.categories, name=cat_name)
            if not category:
                category = await guild.create_category(cat_name, overwrites={
                    guild.default_role: discord.PermissionOverwrite(view_channel=False),
                    guild.me:           discord.PermissionOverwrite(view_channel=True),
                })

            if config["channel_creation"]:
                # This extra role is for clan text chat only. Existing clan-role
                # and owner permissions remain unchanged.
                text_overwrites = dict(overwrites)
                configured_chat_role_id = config["chat_access_role_id"] if "chat_access_role_id" in config.keys() else None
                if configured_chat_role_id:
                    chat_role = guild.get_role(int(configured_chat_role_id))
                    if chat_role:
                        text_overwrites[chat_role] = discord.PermissionOverwrite(
                            view_channel=True,
                            send_messages=True,
                            read_message_history=True,
                            add_reactions=True,
                            attach_files=True,
                            embed_links=True,
                        )

                ch = await guild.create_text_channel(
                    f"{name.lower().replace(' ', '-')}",
                    overwrites=text_overwrites,
                    category=category,
                    reason=f"Channel for clan {name}",
                )
                channel_id = ch.id

            if config["voice_channel_creation"]:
                vc = await guild.create_voice_channel(
                    f"{name} Voice",
                    overwrites=overwrites,
                    category=category,
                    reason=f"Voice for clan {name}",
                )
                voice_id = vc.id

        except Exception as exc:
            await inter.followup.send(f"⚠️ Clan created but some Discord assets failed: `{exc}`", ephemeral=True)

        await _execute(
            "UPDATE clans SET role_id=?, channel_id=?, voice_channel_id=? WHERE id=?",
            (role_id, channel_id, voice_id, clan_id),
        )

        if channel_id:
            ch = guild.get_channel(channel_id)
            if ch:
                try:
                    welcome_desc = (
                        "This is your clan's private channel. Here are some commands to get started:\n\n"
                        "📋 **Management Commands:**\n"
                        "• `/clan invite` — Invite new members\n"
                        "• `/clan join` — Join via invite code\n"
                        "• `/clan kick` — Remove members\n"
                        "• `/clan view` — View clan information\n"
                        "• `/clan disband` — Disband the clan\n\n"
                        "🔗 **Invite Code:**\n"
                        "• `/clan invitecode` — Create your clan invite code\n\n"
                        "💡 **Tips:**\n"
                        "• Create an invite code so members can easily join!\n"
                        "• Promote trusted members to Co-Leaders\n"
                        "• Keep your clan active to avoid auto-deletion"
                    )
                    welcome_e = discord.Embed(
                        title=f"🎉 Welcome to {name}!",
                        description=welcome_desc,
                        color=discord.Color(int(color_hex.lstrip("#"), 16)),
                    )
                    welcome_e.set_footer(
                        text=f"Clan Tag: {tag}  |  Owner: {inter.user.display_name}  |  Created: just now"
                    )
                    welcome_e.timestamp = discord.utils.utcnow()
                    await ch.send(content=inter.user.mention, embed=welcome_e)
                except Exception:
                    pass

        await _update_active_clans(guild, guild_id, server_id)

        e = _ok_embed(inter, "✅ Clan Created!", f"**[{tag}] {name}** has been created.")
        e.add_field(name="Owner",       value=inter.user.mention, inline=True)
        e.add_field(name="Tag",         value=f"[{tag}]",         inline=True)
        if description:
            e.add_field(name="Description", value=description, inline=False)
        if channel_id:
            e.add_field(name="Channel", value=f"<#{channel_id}>", inline=True)
        e.color = discord.Color(int(color_hex.lstrip("#"), 16))
        # Panel-triggered creates are ephemeral; /clan create stays public
        await inter.followup.send(embed=e, ephemeral=modal.from_panel)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan invite
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="invite", description="Invite a user to your clan")
    @app_commands.describe(
        server = "Game server",
        user   = "User to invite",
        role   = "Role to assign",
    )
    @app_commands.choices(role=[
        app_commands.Choice(name="Co-Leader", value="co-leader"),
        app_commands.Choice(name="Member",    value="member"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_invite(self, inter: discord.Interaction, server: str, user: discord.Member, role: str):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        if user.id == inter.user.id:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Invalid", "You cannot invite yourself."), ephemeral=True)
        if user.bot:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Invalid", "You cannot invite bots."), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        # Use sync-fallback so recruits who have the role but aren't in DB are visible
        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Not in a Clan",
                "You must be in a clan to invite others."), ephemeral=True)

        if my_clan["clan_role"] == "member" and my_clan["owner_id"] != inter.user.id:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Insufficient Permissions",
                "Only clan owners and co-leaders can invite members."), ephemeral=True)
        if my_clan["clan_role"] == "co-leader" and role == "co-leader":
            return await inter.followup.send(embed=_err_embed(inter, "❌ Insufficient Permissions",
                "Only the clan owner can invite co-leaders."), ephemeral=True)

        if await _is_in_any_clan(inter.guild, guild_id, user.id):
            return await inter.followup.send(embed=_err_embed(inter, "❌ Already in a Clan",
                f"{user.mention} is already in a clan."), ephemeral=True)

        config = await _get_config(guild_id, server_id)
        invite_ch = inter.guild.get_channel(int(config["invite_channel_id"])) if config and config["invite_channel_id"] else None
        if not invite_ch:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Config Error",
                "Invite channel not found. Run `/clan setup`."), ephemeral=True)

        inv_embed = discord.Embed(
            title="🎯 Clan Invitation",
            description=f"You have been invited to join **[{my_clan['clantag']}] {my_clan['name']}**!",
            color=THEME_COLOR,
        )
        inv_embed.add_field(name="Invited by",       value=inter.user.mention, inline=True)
        inv_embed.add_field(name="Role",              value="Co-Leader" if role == "co-leader" else "Member", inline=True)
        inv_embed.add_field(name="Current Members",   value=str(await _member_count(my_clan["id"])), inline=True)
        inv_embed.set_footer(text="This invitation expires in 24 hours")
        inv_embed.timestamp = discord.utils.utcnow()

        accept_id  = f"clan_inv_accept_{user.id}_{my_clan['id']}"
        decline_id = f"clan_inv_decline_{user.id}_{my_clan['id']}"

        view = discord.ui.View(timeout=86400)
        accept_btn  = discord.ui.Button(label="Accept",  style=discord.ButtonStyle.success, emoji="✅", custom_id=accept_id)
        decline_btn = discord.ui.Button(label="Decline", style=discord.ButtonStyle.danger,  emoji="❌", custom_id=decline_id)

        async def _on_accept(btn_inter: discord.Interaction):
            if btn_inter.user.id != user.id:
                return await btn_inter.response.send_message("This invitation is not for you.", ephemeral=True)
            await btn_inter.response.defer()
            for item in view.children:
                item.disabled = True
            await btn_inter.message.edit(view=view)

            if await _is_in_any_clan(btn_inter.guild, guild_id, user.id):
                return await btn_inter.followup.send("You are already in a clan.", ephemeral=True)

            await _add_member(my_clan["id"], user.id, role)

            if my_clan["role_id"]:
                disc_role = inter.guild.get_role(int(my_clan["role_id"]))
                target    = inter.guild.get_member(user.id)
                if disc_role and target:
                    try:
                        await target.add_roles(disc_role)
                    except Exception:
                        pass

            await _update_active_clans(inter.guild, guild_id, server_id)

            if my_clan["channel_id"]:
                clan_ch = inter.guild.get_channel(int(my_clan["channel_id"]))
                if clan_ch:
                    try:
                        await clan_ch.send(embed=discord.Embed(
                            title="👋 New Member!",
                            description=f"Welcome to **{my_clan['name']}**, {user.mention}!",
                            color=THEME_COLOR,
                        ))
                    except Exception:
                        pass

            ok = discord.Embed(title="✅ Invitation Accepted",
                description=f"{user.mention} has joined **{my_clan['name']}**!", color=THEME_COLOR)
            await btn_inter.followup.send(embed=ok)
            view.stop()

        async def _on_decline(btn_inter: discord.Interaction):
            if btn_inter.user.id != user.id:
                return await btn_inter.response.send_message("This invitation is not for you.", ephemeral=True)
            await btn_inter.response.defer()
            for item in view.children:
                item.disabled = True
            await btn_inter.message.edit(view=view)
            await btn_inter.followup.send(embed=discord.Embed(
                title="❌ Invitation Declined",
                description=f"{user.mention} declined the invitation to **{my_clan['name']}**.",
                color=THEME_COLOR,
            ))
            view.stop()

        accept_btn.callback  = _on_accept
        decline_btn.callback = _on_decline
        view.add_item(accept_btn)
        view.add_item(decline_btn)

        await invite_ch.send(content=user.mention, embed=inv_embed, view=view)
        await inter.followup.send(
            embed=_ok_embed(inter, "✅ Invitation Sent",
                f"Invited {user.mention} to **{my_clan['name']}** as **{'Co-Leader' if role == 'co-leader' else 'Member'}**."),
        )

    # ──────────────────────────────────────────────────────────────────────────
    # /clan leave
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="leave", description="Leave your current clan")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_leave(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        # Sync-fallback so recruit members can also leave
        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Not in a Clan",
                "You are not a member of any clan."), ephemeral=True)

        if my_clan["owner_id"] == inter.user.id:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Cannot Leave",
                "You are the clan owner. Use `/clan disband` to disband or transfer ownership first."),
                ephemeral=True)

        await _remove_member(my_clan["id"], inter.user.id)

        if my_clan["role_id"]:
            disc_role = inter.guild.get_role(int(my_clan["role_id"]))
            if disc_role:
                try:
                    await inter.user.remove_roles(disc_role)
                except Exception:
                    pass

        await _update_active_clans(inter.guild, guild_id, server_id)

        if my_clan["channel_id"]:
            ch = inter.guild.get_channel(int(my_clan["channel_id"]))
            if ch:
                try:
                    await ch.send(embed=discord.Embed(
                        title="👋 Member Left",
                        description=f"{inter.user.mention} has left the clan.",
                        color=THEME_COLOR,
                    ))
                except Exception:
                    pass

        await inter.followup.send(embed=_ok_embed(inter, "✅ Left Clan",
            f"You have left **{my_clan['name']}**."))

    # ──────────────────────────────────────────────────────────────────────────
    # /clan disband
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="disband", description="Disband your clan (owner only)")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_disband(self, inter: discord.Interaction, server: str):
        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.response.send_message(embed=_err_embed(inter, "❌ Not in a Clan",
                "You are not in a clan."), ephemeral=True)

        if my_clan["owner_id"] != inter.user.id:
            return await inter.response.send_message(embed=_err_embed(inter, "❌ Not the Owner",
                "Only the clan owner can disband the clan."), ephemeral=True)

        confirm_e = discord.Embed(
            title="⚠️ Confirm Disband",
            description=(
                f"Are you sure you want to disband **[{my_clan['clantag']}] {my_clan['name']}**?\n\n"
                "This will delete the clan role, channel, and all data.\n"
                "**⚠️ THIS CANNOT BE UNDONE!**"
            ),
            color=THEME_COLOR,
        )
        view = ConfirmView(inter.user.id, "Disband Clan")
        await inter.response.send_message(embed=confirm_e, view=view)
        await view.wait()

        if not view.confirmed:
            return await inter.edit_original_response(
                embed=discord.Embed(title="Disband Cancelled", color=THEME_COLOR), view=None)

        await _delete_clan_discord_assets(inter.guild, my_clan)
        await _delete_clan(guild_id, server_id, my_clan["id"])
        await _update_active_clans(inter.guild, guild_id, server_id)

        await inter.edit_original_response(
            embed=_ok_embed(inter, "✅ Clan Disbanded",
                f"**[{my_clan['clantag']}] {my_clan['name']}** has been disbanded."),
            view=None,
        )

    # ──────────────────────────────────────────────────────────────────────────
    # /clan edit
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="edit", description="Edit your clan name, tag, and colour (owner/co-leader only)")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_edit(self, inter: discord.Interaction, server: str):
        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not in a Clan", "You must be in a clan to edit it."),
                ephemeral=True)

        is_owner    = my_clan["owner_id"] == inter.user.id
        is_coleader = my_clan["clan_role"] == "co-leader"
        if not is_owner and not is_coleader and not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Insufficient Permissions",
                    "Only clan owners, co-leaders, or admins can edit the clan."),
                ephemeral=True)

        await inter.response.send_modal(EditClanModal(self, my_clan, server_id))

    async def _do_edit_clan(
        self,
        inter: discord.Interaction,
        old_clan,
        server_id: str,
        modal: "EditClanModal",
    ):
        import re as _re
        guild_id  = inter.guild.id
        guild     = inter.guild
        clan_id   = old_clan["id"]

        new_name   = modal.new_name.value.strip()
        new_tag    = modal.new_tag.value.upper().strip()
        colour_raw = modal.new_colour.value.strip().lower()
        new_color  = COLOR_MAP.get(colour_raw, old_clan["color"])

        # ── Validation ────────────────────────────────────────────────────────
        if not _re.match(r'^[a-zA-Z0-9\s\-_]+$', new_name):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Invalid Name",
                    "Clan name may only contain letters, numbers, spaces, hyphens, and underscores."),
                ephemeral=True)

        if not _re.match(r'^[A-Z0-9]+$', new_tag):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Invalid Tag",
                    "Clan tag may only contain letters and numbers."),
                ephemeral=True)

        name_changed  = new_name.lower()  != old_clan["name"].lower()
        tag_changed   = new_tag           != old_clan["clantag"]
        color_changed = new_color         != old_clan["color"]

        if not name_changed and not tag_changed and not color_changed:
            return await inter.followup.send(
                embed=_err_embed(inter, "ℹ️ Nothing Changed", "No changes were made."),
                ephemeral=True)

        # ── Uniqueness checks (only when value actually changed) ───────────────
        if name_changed and await _fetchone(
            "SELECT id FROM clans WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?) AND id!=?",
            (guild_id, server_id, new_name, clan_id),
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Name Taken", f'A clan named **{new_name}** already exists.'),
                ephemeral=True)

        if tag_changed and await _fetchone(
            "SELECT id FROM clans WHERE guild_id=? AND server_id=? AND LOWER(clantag)=LOWER(?) AND id!=?",
            (guild_id, server_id, new_tag, clan_id),
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Tag Taken", f'The clan tag **[{new_tag}]** is already in use.'),
                ephemeral=True)

        # ── Update DB ──────────────────────────────────────────────────────────
        await _execute(
            "UPDATE clans SET name=?, clantag=?, color=? WHERE id=?",
            (new_name, new_tag, new_color, clan_id),
        )

        # ── Update Discord role ────────────────────────────────────────────────
        disc_role = guild.get_role(int(old_clan["role_id"])) if old_clan["role_id"] else None
        role_updated = False
        if disc_role:
            try:
                kwargs = {}
                if name_changed or tag_changed:
                    kwargs["name"] = f"{new_name} [{new_tag}]"
                if color_changed:
                    kwargs["colour"] = discord.Colour(int(new_color.lstrip("#"), 16))
                if kwargs:
                    await disc_role.edit(reason=f"Clan edited by {inter.user}", **kwargs)
                    role_updated = True
            except discord.Forbidden:
                await inter.followup.send(
                    "⚠️ Clan updated in DB but I lack permissions to rename the Discord role.",
                    ephemeral=True)
            except discord.HTTPException as exc:
                await inter.followup.send(f"⚠️ Role update failed: `{exc}`", ephemeral=True)

        # ── Update Discord text channel ────────────────────────────────────────
        channel_updated = False
        if (name_changed or tag_changed) and old_clan["channel_id"]:
            ch = guild.get_channel(int(old_clan["channel_id"]))
            if ch:
                try:
                    new_ch_name = new_name.lower().replace(" ", "-")
                    await ch.edit(name=new_ch_name, reason=f"Clan renamed by {inter.user}")
                    channel_updated = True
                except Exception:
                    pass

        # ── Refresh active clans embed ─────────────────────────────────────────
        await _update_active_clans(guild, guild_id, server_id)

        # ── Success reply ──────────────────────────────────────────────────────
        changes = []
        if name_changed:   changes.append(f"**Name:** {old_clan['name']} → {new_name}")
        if tag_changed:    changes.append(f"**Tag:** [{old_clan['clantag']}] → [{new_tag}]")
        if color_changed:  changes.append(f"**Colour:** {old_clan['color']} → {new_color}")
        if role_updated:   changes.append("✅ Discord role renamed/recoloured")
        if channel_updated: changes.append("✅ Discord channel renamed")

        e = _ok_embed(inter, f"✅ Clan Updated — [{new_tag}] {new_name}", "\n".join(changes))
        e.color = discord.Colour(int(new_color.lstrip("#"), 16))
        await inter.followup.send(embed=e, ephemeral=True)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan delete  (admin)
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="delete", description="Admin: delete a clan or all clans")
    @app_commands.describe(server="Game server", clan_name="Clan name (blank = delete ALL clans)")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_delete(self, inter: discord.Interaction, server: str, clan_name: Optional[str] = None):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Permission Denied", "Administrator required."), ephemeral=True)

        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        if clan_name:
            target = await _get_clan_by_name(guild_id, server_id, clan_name)
            if not target:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Clan Not Found",
                    f'Clan **"{clan_name}"** not found.'), ephemeral=True)

            confirm_e = discord.Embed(
                title="⚠️ Confirm Delete Clan",
                description=(
                    f"Delete **[{target['clantag']}] {target['name']}**?\n\n"
                    "This removes the role, channel, and all clan data.\n"
                    "**⚠️ THIS CANNOT BE UNDONE!**"
                ),
                color=THEME_COLOR,
            )
            view = ConfirmView(inter.user.id, "Delete Clan")
            msg  = await inter.followup.send(embed=confirm_e, view=view)
            await view.wait()

            if not view.confirmed:
                return await msg.edit(embed=discord.Embed(title="Deletion Cancelled", color=THEME_COLOR), view=None)

            await _delete_clan_discord_assets(inter.guild, target)
            await _delete_clan(guild_id, server_id, target["id"])
            await _update_active_clans(inter.guild, guild_id, server_id)
            await msg.edit(embed=_ok_embed(inter, "✅ Clan Deleted",
                f"**[{target['clantag']}] {target['name']}** has been deleted."), view=None)

        else:
            all_clans = await _fetchall(
                "SELECT * FROM clans WHERE guild_id=? AND server_id=?", (guild_id, server_id))
            if not all_clans:
                return await inter.followup.send(embed=_err_embed(inter, "❌ No Clans",
                    "There are no clans on this server."), ephemeral=True)

            confirm_e = discord.Embed(
                title="⚠️ Confirm Delete ALL Clans",
                description=(
                    f"Delete **all {len(all_clans)} clan(s)** on **{server}**?\n\n"
                    "This removes all roles, channels and clan data.\n"
                    "**⚠️ THIS CANNOT BE UNDONE!**"
                ),
                color=THEME_COLOR,
            )
            view = ConfirmView(inter.user.id, f"Delete ALL {len(all_clans)} Clans")
            msg  = await inter.followup.send(embed=confirm_e, view=view)
            await view.wait()

            if not view.confirmed:
                return await msg.edit(embed=discord.Embed(title="Deletion Cancelled", color=THEME_COLOR), view=None)

            deleted = 0
            for c in all_clans:
                try:
                    await _delete_clan_discord_assets(inter.guild, c)
                    await _delete_clan(guild_id, server_id, c["id"])
                    deleted += 1
                except Exception:
                    pass

            await _update_active_clans(inter.guild, guild_id, server_id)
            await msg.edit(embed=_ok_embed(inter, "✅ All Clans Deleted",
                f"Deleted **{deleted}** clan(s) from **{server}**."), view=None)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan invitecode
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="invitecode", description="Manage clan invite codes")
    @app_commands.describe(server="Game server", action="What to do")
    @app_commands.choices(action=[
        app_commands.Choice(name="Create", value="create"),
        app_commands.Choice(name="Delete", value="delete"),
        app_commands.Choice(name="View",   value="view"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_invitecode(self, inter: discord.Interaction, server: str, action: str):
        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Server Not Found",
                    f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Not in a Clan", "You must be in a clan to manage invite codes."),
                ephemeral=True)

        is_owner    = my_clan["owner_id"] == inter.user.id
        is_coleader = my_clan["clan_role"] == "co-leader"
        if not is_owner and not is_coleader:
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Insufficient Permissions",
                    "Only clan owners and co-leaders can manage invite codes."), ephemeral=True)

        if action == "create":
            await inter.response.send_modal(InviteCodeModal(self, my_clan, srv))
        elif action == "delete":
            await inter.response.defer(ephemeral=True)
            await self._do_delete_invite_code(inter, my_clan, guild_id)
        elif action == "view":
            await inter.response.defer(ephemeral=True)
            await self._do_view_invite_codes(inter, my_clan, guild_id)

    async def _do_create_invite_code(self, inter: discord.Interaction, clan_row, srv, modal: InviteCodeModal):
        code_str     = modal.code.value.strip().lower()
        max_uses_raw = modal.max_uses_inp.value.strip()
        expiry_raw   = modal.expiry_hours.value.strip()
        guild_id     = inter.guild.id
        server_id    = str(srv["server_id"])

        import re
        if not re.match(r'^[a-z0-9\-]+$', code_str):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Invalid Code", "Codes may only contain letters, numbers, and hyphens."),
                ephemeral=True)

        max_uses = None
        if max_uses_raw:
            try:
                max_uses = int(max_uses_raw)
                if not (1 <= max_uses <= 100):
                    raise ValueError
            except ValueError:
                return await inter.followup.send(
                    embed=_err_embed(inter, "❌ Invalid Max Uses", "Must be 1–100."), ephemeral=True)

        expiry_hours = 24
        if expiry_raw:
            try:
                expiry_hours = int(expiry_raw)
                if not (1 <= expiry_hours <= 168):
                    raise ValueError
            except ValueError:
                return await inter.followup.send(
                    embed=_err_embed(inter, "❌ Invalid Expiry", "Must be 1–168 hours."), ephemeral=True)

        if await _fetchone(
            "SELECT code FROM clan_invite_codes WHERE code=? AND guild_id=?", (code_str, guild_id)
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Code Taken", f'The code `{code_str}` is already in use.'),
                ephemeral=True)

        if await _fetchone(
            "SELECT code FROM clan_invite_codes WHERE guild_id=? AND clan_id=?", (guild_id, clan_row["id"])
        ):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Code Already Exists",
                    "Your clan already has an invite code. Delete it first."), ephemeral=True)

        now        = int(time.time())
        expires_at = now + expiry_hours * 3600
        await _execute(
            """
            INSERT INTO clan_invite_codes
                (code, guild_id, server_id, clan_id, created_by, created_at, expires_at, max_uses)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (code_str, guild_id, server_id, clan_row["id"], inter.user.id, now, expires_at, max_uses),
        )

        e = _ok_embed(inter, "✅ Invite Code Created")
        e.add_field(name="Code",      value=f"`{code_str}`", inline=True)
        e.add_field(name="Expires",   value=f"<t:{expires_at}:R>", inline=True)
        e.add_field(name="Max Uses",  value=str(max_uses) if max_uses else "Unlimited", inline=True)
        e.add_field(name="Join with", value=f"`/clan join {srv['name']} {code_str}`", inline=False)
        await inter.followup.send(embed=e, ephemeral=True)

    async def _do_delete_invite_code(self, inter: discord.Interaction, clan_row, guild_id: int):
        code_row = await _fetchone(
            "SELECT * FROM clan_invite_codes WHERE guild_id=? AND clan_id=?",
            (guild_id, clan_row["id"]),
        )
        if not code_row:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ No Code", "Your clan has no invite code."), ephemeral=True)

        await _execute(
            "DELETE FROM clan_invite_codes WHERE code=? AND guild_id=?",
            (code_row["code"], guild_id),
        )
        await inter.followup.send(
            embed=_ok_embed(inter, "🗑️ Code Deleted", f'Invite code `{code_row["code"]}` has been removed.'),
            ephemeral=True,
        )

    async def _do_view_invite_codes(self, inter: discord.Interaction, clan_row, guild_id: int):
        code_row = await _fetchone(
            "SELECT * FROM clan_invite_codes WHERE guild_id=? AND clan_id=?",
            (guild_id, clan_row["id"]),
        )
        if not code_row:
            return await inter.followup.send(
                embed=_err_embed(inter, "📋 No Code", "Your clan has no active invite code."), ephemeral=True)

        now = int(time.time())
        expired = code_row["expires_at"] < now
        e = discord.Embed(title="🔗 Clan Invite Code", color=THEME_COLOR)
        e.add_field(name="Code",      value=f"`{code_row['code']}`", inline=True)
        e.add_field(name="Status",    value="❌ Expired" if expired else "✅ Active", inline=True)
        e.add_field(name="Uses",
            value=f"{code_row['current_uses']} / {code_row['max_uses'] or '∞'}", inline=True)
        e.add_field(name="Expires",   value=f"<t:{code_row['expires_at']}:R>", inline=True)
        await inter.followup.send(embed=e, ephemeral=True)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan kick
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="kick", description="Kick a member from your clan")
    @app_commands.describe(server="Game server", user="User to kick")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_kick(self, inter: discord.Interaction, server: str, user: discord.Member):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        if user.id == inter.user.id:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Invalid",
                "Use `/clan leave` to leave your own clan."), ephemeral=True)

        # Sync-fallback: if the kicker has the role but isn't in DB, heal it first
        my_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
        if not my_clan:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Not in a Clan",
                "You must be in a clan to kick members."), ephemeral=True)

        is_owner    = my_clan["owner_id"] == inter.user.id
        is_coleader = my_clan["clan_role"] == "co-leader"
        if not is_owner and not is_coleader:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Insufficient Permissions",
                "Only owners and co-leaders can kick members."), ephemeral=True)

        # Sync-fallback for the target too — heals anyone recruited via /clan recruit
        target_clan = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, user.id)
        if not target_clan or target_clan["id"] != my_clan["id"]:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Not in Your Clan",
                f"{user.mention} is not a member of your clan."), ephemeral=True)

        if target_clan["owner_id"] == user.id:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Cannot Kick Owner",
                "The clan owner cannot be kicked."), ephemeral=True)

        if is_coleader and not is_owner and target_clan["clan_role"] == "co-leader":
            return await inter.followup.send(embed=_err_embed(inter, "❌ Insufficient Permissions",
                "Co-leaders cannot kick other co-leaders."), ephemeral=True)

        await _remove_member(my_clan["id"], user.id)

        if my_clan["role_id"]:
            disc_role = inter.guild.get_role(int(my_clan["role_id"]))
            if disc_role:
                try:
                    await user.remove_roles(disc_role)
                except Exception:
                    pass

        await _update_active_clans(inter.guild, guild_id, server_id)

        if my_clan["channel_id"]:
            ch = inter.guild.get_channel(int(my_clan["channel_id"]))
            if ch:
                try:
                    await ch.send(embed=discord.Embed(
                        title="👢 Member Kicked",
                        description=f"{user.mention} has been kicked by {inter.user.mention}.",
                        color=THEME_COLOR,
                    ))
                except Exception:
                    pass

        try:
            await user.send(embed=discord.Embed(
                title="Kicked from Clan",
                description=f"You were kicked from **{my_clan['name']}** in **{inter.guild.name}**.",
                color=THEME_COLOR,
            ))
        except Exception:
            pass

        await inter.followup.send(embed=_ok_embed(inter, "✅ Member Kicked",
            f"Successfully kicked {user.mention} from **{my_clan['name']}**."))

    # ──────────────────────────────────────────────────────────────────────────
    # /clan view
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="view", description="View clan information")
    @app_commands.describe(server="Game server", clan_name="Clan to view (blank = your clan)")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_view(self, inter: discord.Interaction, server: str, clan_name: Optional[str] = None):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        if clan_name:
            target = await _get_clan_by_name(guild_id, server_id, clan_name)
            if not target:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Clan Not Found",
                    f'Clan **"{clan_name}"** not found.'), ephemeral=True)
        else:
            target = await _get_user_clan_with_sync(inter.guild, guild_id, server_id, inter.user.id)
            if not target:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Not in a Clan",
                    "Specify a clan name to view other clans."), ephemeral=True)

        # Sync all role-holders into DB so member count is accurate
        if target["role_id"]:
            await _sync_role_members(inter.guild, target)

        members    = await _get_clan_members(target["id"])
        if target["role_id"]:
            disc_role = inter.guild.get_role(int(target["role_id"]))
            n_members = len(disc_role.members) if disc_role else len(members)
        else:
            n_members  = len(members)
        owner_m    = inter.guild.get_member(int(target["owner_id"]))
        co_leaders = [m for m in members if m["clan_role"] == "co-leader"]
        regulars   = [m for m in members if m["clan_role"] == "member"]

        color_int = int(target["color"].lstrip("#"), 16) if target["color"] else THEME_COLOR
        e = discord.Embed(title=f"[{target['clantag']}] {target['name']}", color=color_int)
        if target["description"]:
            e.description = f"*{target['description']}*"

        e.add_field(name="👑 Owner",      value=owner_m.mention if owner_m else f"<@{target['owner_id']}>", inline=True)
        e.add_field(name="👥 Members",    value=str(n_members), inline=True)
        e.add_field(name="📅 Created",    value=f"<t:{target['created_at']}:R>", inline=True)

        if co_leaders:
            cl_mentions = " ".join(f"<@{m['user_id']}>" for m in co_leaders[:20])
            if len(co_leaders) > 20:
                cl_mentions += f"\n…and {len(co_leaders) - 20} more"
            e.add_field(name=f"⭐ Co-Leaders ({len(co_leaders)})", value=cl_mentions, inline=False)

        if regulars:
            reg_mentions = " ".join(f"<@{m['user_id']}>" for m in regulars[:30])
            if len(regulars) > 30:
                reg_mentions += f"\n…and {len(regulars) - 30} more"
            e.add_field(name=f"👥 Members ({len(regulars)})", value=reg_mentions, inline=False)

        features = []
        if target["role_id"]:          features.append("✅ Has Role")
        if target["channel_id"]:       features.append("✅ Has Text Channel")
        if target["voice_channel_id"]: features.append("✅ Has Voice Channel")
        if features:
            e.add_field(name="🎯 Features", value="\n".join(features), inline=False)

        if inter.guild.icon:
            e.set_footer(text=str(srv["name"]), icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan join
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="join", description="Join a clan using an invite code")
    @app_commands.describe(server="Game server", code="Invite code")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_join(self, inter: discord.Interaction, server: str, code: str):
        await inter.response.defer(ephemeral=True)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])
        code_key  = code.strip().lower()
        try:
            clan_row = await join_clan_with_code(inter.guild, server_id, inter.user.id, code_key)
        except ValueError as error:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Cannot Join", str(error)),
                ephemeral=True,
            )

        await inter.followup.send(embed=_ok_embed(inter, "✅ Joined Clan!",
            f"You have joined **[{clan_row['clantag']}] {clan_row['name']}**!"), ephemeral=True)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan manage  (admin)
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="manage", description="Force add or remove a clan member (console access only)")
    @app_commands.describe(
        server    = "Game server",
        action    = "Action to perform",
        clan_name = "Target clan name",
        user      = "User to add or kick",
        role      = "Role for force-add",
    )
    @app_commands.choices(action=[
        app_commands.Choice(name="Force Add",  value="forceadd"),
        app_commands.Choice(name="Force Kick", value="forcekick"),
    ])
    @app_commands.choices(role=[
        app_commands.Choice(name="Member",    value="member"),
        app_commands.Choice(name="Co-Leader", value="co-leader"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_manage(
        self,
        inter: discord.Interaction,
        server: str,
        action: str,
        clan_name: str,
        user: discord.Member,
        role: str = "member",
    ):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        if not await _has_console_access(inter, server_id):
            return await inter.followup.send(embed=_err_embed(inter, "❌ Access Denied",
                "You need Console Access or Administrator to use this command."), ephemeral=True)

        target_clan = await _get_clan_by_name(guild_id, server_id, clan_name)
        if not target_clan:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Clan Not Found",
                f'Clan **"{clan_name}"** not found.'), ephemeral=True)

        if action == "forceadd":
            if await _is_in_any_clan(inter.guild, guild_id, user.id):
                return await inter.followup.send(embed=_err_embed(inter, "❌ Already in Clan",
                    f"{user.mention} is already in a clan."), ephemeral=True)

            await _add_member(target_clan["id"], user.id, role)

            if target_clan["role_id"]:
                disc_role = inter.guild.get_role(int(target_clan["role_id"]))
                if disc_role:
                    try:
                        await user.add_roles(disc_role)
                    except Exception:
                        pass

            await _update_active_clans(inter.guild, guild_id, server_id)
            await inter.followup.send(embed=_ok_embed(inter, "✅ Force Added",
                f"Added {user.mention} to **{target_clan['name']}** as **{'Co-Leader' if role == 'co-leader' else 'Member'}**."))

        elif action == "forcekick":
            member_row = await _fetchone(
                "SELECT * FROM clan_members WHERE clan_id=? AND user_id=?",
                (target_clan["id"], user.id),
            )
            if not member_row:
                # Fallback: check if user has the role and sync
                await _sync_role_members(inter.guild, target_clan)
                member_row = await _fetchone(
                    "SELECT * FROM clan_members WHERE clan_id=? AND user_id=?",
                    (target_clan["id"], user.id),
                )
            if not member_row:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Not in Clan",
                    f"{user.mention} is not in **{target_clan['name']}**."), ephemeral=True)

            if target_clan["owner_id"] == user.id:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Cannot Kick Owner",
                    "Use `/clan delete` to remove the clan instead."), ephemeral=True)

            await _remove_member(target_clan["id"], user.id)

            if target_clan["role_id"]:
                disc_role = inter.guild.get_role(int(target_clan["role_id"]))
                if disc_role:
                    try:
                        await user.remove_roles(disc_role)
                    except Exception:
                        pass

            await _update_active_clans(inter.guild, guild_id, server_id)
            await inter.followup.send(embed=_ok_embed(inter, "✅ Force Kicked",
                f"Removed {user.mention} from **{target_clan['name']}**."))

    # ──────────────────────────────────────────────────────────────────────────
    # /clan purge  (admin)
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="purge", description="Delete clans at or below a member threshold (Admin only)")
    @app_commands.describe(server="Game server", member_count="Delete clans with this many members or fewer")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_purge(self, inter: discord.Interaction, server: str, member_count: int):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Permission Denied", "Administrator required."), ephemeral=True)
        if not (0 <= member_count <= 50):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Invalid", "Member count must be 0–50."), ephemeral=True)

        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        all_clans = await _fetchall(
            "SELECT c.*, COUNT(cm.user_id) AS mc FROM clans c "
            "LEFT JOIN clan_members cm ON cm.clan_id=c.id "
            "WHERE c.guild_id=? AND c.server_id=? GROUP BY c.id",
            (guild_id, server_id),
        )
        to_purge = [c for c in all_clans if c["mc"] <= member_count]

        if not to_purge:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Nothing to Purge",
                f"No clans found with {member_count} or fewer members."), ephemeral=True)

        preview = "\n".join(
            f"• **[{c['clantag']}] {c['name']}** — {c['mc']} member(s)"
            for c in to_purge[:10]
        )
        if len(to_purge) > 10:
            preview += f"\n*...and {len(to_purge) - 10} more*"

        confirm_e = discord.Embed(
            title="⚠️ Confirm Clan Purge",
            description=(
                f"Delete **{len(to_purge)} clan(s)** with **{member_count} or fewer** members?\n\n"
                f"{preview}\n\n**This cannot be undone!**"
            ),
            color=THEME_COLOR,
        )
        view = ConfirmView(inter.user.id, f"Purge {len(to_purge)} Clans")
        msg  = await inter.followup.send(embed=confirm_e, view=view)
        await view.wait()

        if not view.confirmed:
            return await msg.edit(embed=discord.Embed(title="Purge Cancelled", color=THEME_COLOR), view=None)

        deleted = failed = 0
        for c in to_purge:
            try:
                owner = inter.guild.get_member(int(c["owner_id"]))
                if owner:
                    try:
                        await owner.send(embed=discord.Embed(
                            title="❌ Clan Deleted",
                            description=(
                                f"Your clan **{c['name']}** in **{inter.guild.name}** was purged.\n"
                                f"Reason: below the {member_count + 1}-member minimum."
                            ),
                            color=THEME_COLOR,
                        ))
                    except Exception:
                        pass
                await _delete_clan_discord_assets(inter.guild, c)
                await _delete_clan(guild_id, server_id, c["id"])
                deleted += 1
            except Exception:
                failed += 1

        await _update_active_clans(inter.guild, guild_id, server_id)
        await msg.edit(embed=_ok_embed(inter, "✅ Purge Complete",
            f"Deleted **{deleted}** clan(s). Failed: **{failed}**."), view=None)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan milestone  (admin)
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="milestone", description="Manage member-count milestones for clans (Admin only)")
    @app_commands.describe(
        server    = "Game server",
        action    = "What to do",
        clan_name = "Clan name (required for set / clear)",
        target    = "Target member count (required for set / setall)",
    )
    @app_commands.choices(action=[
        app_commands.Choice(name="Set — set milestone for a specific clan",   value="set"),
        app_commands.Choice(name="Set All — same milestone for all clans",    value="setall"),
        app_commands.Choice(name="View — view all milestones",                value="view"),
        app_commands.Choice(name="Clear — remove milestone from a clan",      value="clear"),
        app_commands.Choice(name="Clear All — remove all milestones",         value="clearall"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_milestone(
        self,
        inter: discord.Interaction,
        server: str,
        action: str,
        clan_name: Optional[str] = None,
        target: Optional[int] = None,
    ):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Access Denied", "Administrator required."), ephemeral=True)

        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])
        now       = int(time.time())

        if action == "set":
            if not clan_name:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Missing clan_name",
                    "Provide `clan_name` for the **set** action."), ephemeral=True)
            if not target or target < 1:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Missing target",
                    "Provide a valid `target` (minimum 1)."), ephemeral=True)

            c = await _get_clan_by_name(guild_id, server_id, clan_name)
            if not c:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Clan Not Found",
                    f'Clan **"{clan_name}"** not found.'), ephemeral=True)

            await _execute(
                "UPDATE clans SET milestone_target=?, milestone_set_at=?, milestone_set_by=? WHERE id=?",
                (target, now, inter.user.id, c["id"]),
            )
            current = await _member_count(c["id"])
            reached = current >= target
            e = _ok_embed(inter, "🎯 Milestone Set",
                f"Milestone for **{c['name']}** set to **{target} members**.")
            e.add_field(name="Current",  value=str(current), inline=True)
            e.add_field(name="Target",   value=str(target),  inline=True)
            e.add_field(name="Status",   value="✅ Reached!" if reached else "⏳ In progress", inline=True)
            e.add_field(name="Progress", value=_progress_bar(current, target), inline=False)
            await inter.followup.send(embed=e)

        elif action == "setall":
            if not target or target < 1:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Missing target",
                    "Provide a valid `target` (minimum 1)."), ephemeral=True)
            clans = await _fetchall(
                "SELECT id FROM clans WHERE guild_id=? AND server_id=?", (guild_id, server_id))
            for c in clans:
                await _execute(
                    "UPDATE clans SET milestone_target=?, milestone_set_at=?, milestone_set_by=? WHERE id=?",
                    (target, now, inter.user.id, c["id"]),
                )
            await inter.followup.send(embed=_ok_embed(inter, "🎯 Milestones Set",
                f"Set a milestone of **{target} members** for all **{len(clans)}** clan(s)."))

        elif action == "clear":
            if not clan_name:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Missing clan_name",
                    "Provide `clan_name` for the **clear** action."), ephemeral=True)
            c = await _get_clan_by_name(guild_id, server_id, clan_name)
            if not c:
                return await inter.followup.send(embed=_err_embed(inter, "❌ Clan Not Found",
                    f'Clan **"{clan_name}"** not found.'), ephemeral=True)
            await _execute(
                "UPDATE clans SET milestone_target=NULL, milestone_set_at=NULL, milestone_set_by=NULL WHERE id=?",
                (c["id"],),
            )
            await inter.followup.send(embed=_ok_embed(inter, "🗑️ Milestone Cleared",
                f"Milestone removed from **{c['name']}**."))

        elif action == "clearall":
            await _execute(
                "UPDATE clans SET milestone_target=NULL, milestone_set_at=NULL, milestone_set_by=NULL "
                "WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            await inter.followup.send(embed=_ok_embed(inter, "🗑️ All Milestones Cleared",
                f"All milestones removed for **{server}**."))

        elif action == "view":
            clans = await _fetchall(
                "SELECT c.*, COUNT(cm.user_id) AS mc FROM clans c "
                "LEFT JOIN clan_members cm ON cm.clan_id=c.id "
                "WHERE c.guild_id=? AND c.server_id=? AND c.milestone_target IS NOT NULL "
                "GROUP BY c.id ORDER BY c.name",
                (guild_id, server_id),
            )
            if not clans:
                return await inter.followup.send(embed=_err_embed(inter, "📊 No Milestones",
                    "No milestones have been set. Use `/clan milestone set` to get started."))

            reached_count = sum(1 for c in clans if c["mc"] >= c["milestone_target"])
            e = discord.Embed(
                title=f"📊 Clan Milestones — {server}",
                description=f"**{reached_count}** of **{len(clans)}** clan(s) have reached their milestone.\n\u200b",
                color=THEME_COLOR,
            )
            for c in clans[:25]:
                reached = c["mc"] >= c["milestone_target"]
                e.add_field(
                    name=f"{'✅' if reached else '⏳'} [{c['clantag']}] {c['name']}",
                    value=f"{_progress_bar(c['mc'], c['milestone_target'])}\n**{c['mc']} / {c['milestone_target']}** members",
                    inline=False,
                )
            if inter.guild.icon:
                e.set_footer(text=server, icon_url=inter.guild.icon.url)
            e.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=e)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan-kills
    # ──────────────────────────────────────────────────────────────────────────

    @app_commands.command(name="clan-kills", description="Show clan kill/death leaderboard")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_kills(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(embed=_err_embed(inter, "❌ Server Not Found",
                f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        clans = await _fetchall(
            "SELECT * FROM clans WHERE guild_id=? AND server_id=?", (guild_id, server_id))
        if not clans:
            return await inter.followup.send(embed=_err_embed(inter, "❌ No Clans",
                "No clans exist on this server yet."))

        clan_stats = []
        for c in clans:
            members = await _get_clan_members(c["id"])
            kills = deaths = 0
            for m in members:
                row = await _fetchone(
                    "SELECT kills, deaths FROM clan_player_stats WHERE guild_id=? AND server_id=? AND user_id=?",
                    (guild_id, server_id, m["user_id"]),
                )
                if row:
                    kills  += row["kills"]
                    deaths += row["deaths"]
            clan_stats.append({"name": c["name"], "tag": c["clantag"], "kills": kills, "deaths": deaths,
                                "n": len(members)})

        clan_stats.sort(key=lambda x: x["kills"], reverse=True)
        e = discord.Embed(title=f"⚔️ Clan Kill Leaderboard — {server}", color=THEME_COLOR)
        lines = []
        for i, cs in enumerate(clan_stats[:15], 1):
            kd = _calc_kd(cs["kills"], cs["deaths"])
            lines.append(
                f"**{i}.** [{cs['tag']}] {cs['name']} — "
                f"**{cs['kills']}K** / {cs['deaths']}D (K/D: {kd}) · {cs['n']} members"
            )
        e.description = "\n".join(lines) if lines else "*No stats recorded yet.*"
        if inter.guild.icon:
            e.set_footer(text=server, icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)

    # ──────────────────────────────────────────────────────────────────────────
    # /clan-stats — K/D stats for a specific clan
    # ──────────────────────────────────────────────────────────────────────────

    @app_commands.command(name="clan-stats", description="Show K/D stats for a specific clan")
    @app_commands.describe(server="Game server", clan_name="Clan name to look up")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_stats(self, inter: discord.Interaction, server: str, clan_name: str):
        await inter.response.defer(ephemeral=False)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Server Not Found",
                    f'No game server **"{server}"** found.'), ephemeral=True)

        guild_id  = inter.guild.id
        server_id = str(srv["server_id"])

        clan = await _get_clan_by_name(guild_id, server_id, clan_name)
        if not clan:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Clan Not Found",
                    f'Clan **"{clan_name}"** not found on **{server}**.'), ephemeral=True)

        if clan["role_id"]:
            await _sync_role_members(inter.guild, clan)

        members       = await _get_clan_members(clan["id"])
        player_stats  = []
        total_kills   = total_deaths = 0

        for m in members:
            row = await _fetchone(
                "SELECT kills, deaths, gamertag FROM clan_player_stats "
                "WHERE guild_id=? AND server_id=? AND user_id=?",
                (guild_id, server_id, m["user_id"]),
            )
            if row:
                k = row["kills"];  d = row["deaths"]
                total_kills  += k;  total_deaths += d
                tag = row["gamertag"] or f"<@{m['user_id']}>"
                player_stats.append({"gamertag": tag, "kills": k, "deaths": d,
                                     "kd": _calc_kd(k, d)})

        player_stats.sort(key=lambda x: x["kills"], reverse=True)

        color_int = int(clan["color"].lstrip("#"), 16) if clan["color"] else THEME_COLOR
        e = discord.Embed(
            title=f"📊 [{clan['clantag']}] {clan['name']} — K/D Stats",
            color=color_int,
        )
        e.add_field(name="Total Kills",  value=str(total_kills),                    inline=True)
        e.add_field(name="Total Deaths", value=str(total_deaths),                   inline=True)
        e.add_field(name="Clan K/D",     value=_calc_kd(total_kills, total_deaths), inline=True)
        e.add_field(name="Members",      value=str(len(members)),                   inline=True)

        if player_stats:
            lines = [
                f"**{i}.** {ps['gamertag']} — **{ps['kills']}K** / {ps['deaths']}D (K/D: {ps['kd']})"
                for i, ps in enumerate(player_stats[:15], 1)
            ]
            e.add_field(name="🏆 Top Players", value="\n".join(lines), inline=False)
        else:
            e.description = "*No stats recorded for this clan yet.*"

        if inter.guild.icon:
            e.set_footer(text=str(srv["name"]), icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=e)



    # ──────────────────────────────────────────────────────────────────────────
    # /clan refresh-active-clans
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(
        name="refresh-active-clans",
        description="Delete the old Active Clans panel and post a fresh one (Admin only)",
    )
    @app_commands.describe(server="Game server whose active-clans embed to refresh")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def clan_refresh_active_clans(self, inter: discord.Interaction, server: str):
        await inter.response.defer(ephemeral=True)

        if not _is_admin(inter):
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Admin Only", "You must be an administrator."),
                ephemeral=True,
            )

        if server == "__no_server__":
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ No Servers", "Register a game server first with `/game-server add`."),
                ephemeral=True,
            )

        guild_id = inter.guild.id
        srv = await _resolve_server(guild_id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Server Not Found", f'No server named **"{server}"** found.'),
                ephemeral=True,
            )
        server_id = str(srv["server_id"])

        config = await _get_config(guild_id, server_id)
        if not config or not config["active_clans_channel_id"]:
            return await inter.followup.send(
                embed=_err_embed(
                    inter,
                    "❌ Not Configured",
                    "No active-clans channel is set for this server.\nRun `/clan setup` first.",
                ),
                ephemeral=True,
            )

        ch = inter.guild.get_channel(int(config["active_clans_channel_id"]))
        if not ch:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Channel Not Found", "The configured active-clans channel no longer exists."),
                ephemeral=True,
            )

        await _update_active_clans(inter.guild, guild_id, server_id)

        ok = discord.Embed(
            title="✅ Active Clans Refreshed",
            description=f"The active-clans panel has been reposted in {ch.mention}.",
            color=THEME_COLOR,
        )
        if inter.guild and inter.guild.icon:
            ok.set_footer(text="Active Clans", icon_url=inter.guild.icon.url)
        ok.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=ok, ephemeral=True)



    # ──────────────────────────────────────────────────────────────────────────
    # /clan panel  (admin)
    # ──────────────────────────────────────────────────────────────────────────

    @clan.command(name="panel", description="Post the clan management panel in this channel (Admin only)")
    @app_commands.describe(server="Game server this panel manages")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def clan_panel(self, inter: discord.Interaction, server: str):
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err_embed(inter, "❌ Admin Only", "Administrator required."), ephemeral=True)

        await inter.response.defer(ephemeral=True)

        if server == "__no_server__":
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ No Servers",
                    "Register a server first with `/game-server add`."),
                ephemeral=True)

        srv = await _resolve_server(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                embed=_err_embed(inter, "❌ Server Not Found", f'No server **"{server}"** found.'),
                ephemeral=True)

        server_id = str(srv["server_id"])

        embed = discord.Embed(
            title="🏰 Clan Panel",
            description=(
                "Use the buttons below to manage your clan.\n\n"
                "🏰 **Create Clan** — Start a new clan\n"
                "✏️ **Edit Clan** — Change your clan's name, tag, or colour\n"
                "🔗 **Clan Code** — Create, view, or delete your invite code\n"
                "💥 **Disband Clan** — Permanently disband your clan"
            ),
            color=THEME_COLOR,
        )
        embed.set_thumbnail(url=THUMB_OK)
        if inter.guild.icon:
            embed.set_footer(text=f"{server} · Clan Panel", icon_url=inter.guild.icon.url)
        embed.timestamp = discord.utils.utcnow()

        view = ClanPanelView(self, server_id)
        msg  = await inter.channel.send(embed=embed, view=view)

        # Persist so cog_load can re-register the view on next restart
        await _execute(
            "INSERT OR REPLACE INTO clan_panels (guild_id, server_id, channel_id, message_id)"
            " VALUES (?,?,?,?)",
            (inter.guild.id, server_id, inter.channel.id, msg.id),
        )

        await inter.followup.send(
            embed=_ok_embed(inter, "✅ Panel Posted",
                f"Clan panel posted in {inter.channel.mention}."),
            ephemeral=True,
        )

# ── Setup ─────────────────────────────────────────────────────────────────────

async def setup(bot: commands.Bot):
    await bot.add_cog(ClansCog(bot))