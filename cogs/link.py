# cogs/link.py
# Player gamer-tag linking commands linked to game_servers table.
#
# /link    — Link your gamer-tag to your Discord account for a specific server
# /unlink  — Unlink your gamer-tag from a specific server
#
# Both commands use autocomplete pulled from the game_servers table.
# Linked user role is pulled from guild_roles (set via /setuproles), with a legacy server_roles fallback.
# Requires game_servers.py and server_setup.py cogs.

from __future__ import annotations

import builtins
import os
import time

import aiohttp
import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

THEME_COLOR  = 0xCC5500
THUMB_ERROR  = ""
_domain      = os.getenv("REPLIT_DEV_DOMAIN", "")
THUMB_OK     = f"https://{_domain}/api/assets/ruin-rce.gif" if _domain else "https://cdn.discordapp.com/attachments/1510091748909781057/1579630886608183316/7021A563-14F9-4AD3-A07F-D5BCA730D7C7.gif?ex=6b188967&is=6b1737e7&hm=2de4ba8028afac2eba07ddea713baba7a0383f83de35d68ee3818a1b1b80900b"


# ── DB ────────────────────────────────────────────────────────────────────────

async def _init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS player_links (
                guild_id    INTEGER NOT NULL,
                server_id   TEXT    NOT NULL,
                discord_id  INTEGER NOT NULL,
                gamer_tag   TEXT    NOT NULL,
                console     TEXT    NOT NULL,
                linked_at   INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id, discord_id)
            )
        """)
        await db.commit()


async def _get_server(guild_id: int, name: str):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
            (guild_id, name),
        )
        return await cur.fetchone()


async def _get_linked_role_id(guild_id: int, server_id: str) -> str | None:
    """Read the guild-wide role configured by /setuproles.

    Fall back to the legacy per-game-server setting so older setups keep working.
    """
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row

        # Current /setuproles stores this in guild_roles (one role per Discord server).
        try:
            cur = await db.execute(
                "SELECT linked_user_role FROM guild_roles WHERE guild_id=?",
                (guild_id,),
            )
            row = await cur.fetchone()
            if row and row["linked_user_role"]:
                return str(row["linked_user_role"])
        except aiosqlite.OperationalError:
            # Older databases may not have the guild-wide table yet.
            pass

        # Backward compatibility for older per-game-server configurations.
        try:
            cur = await db.execute(
                "SELECT linked_user_role FROM server_roles WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            row = await cur.fetchone()
            return str(row["linked_user_role"]) if row and row["linked_user_role"] else None
        except aiosqlite.OperationalError:
            return None

async def _get_link(guild_id: int, server_id: str, discord_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM player_links WHERE guild_id=? AND server_id=? AND discord_id=?",
            (guild_id, server_id, discord_id),
        )
        return await cur.fetchone()


async def _sync_ascend_link(
    discord_id: int,
    server_id: str,
    server_name: str,
    game_name: str = "",
    console: str = "",
    unlink: bool = False,
) -> None:
    """Sync this verified Vandal RCE link to the Ascend 3X website."""
    site_url = os.getenv("ASCEND_SITE_URL", "").strip().rstrip("/")
    # Ascend's website server.js validates BOT_WEBHOOK_SECRET. Keep the
    # ASCEND_BOT_WEBHOOK_SECRET name as a backwards-compatible fallback.
    secret = (
        os.getenv("BOT_WEBHOOK_SECRET", "").strip()
        or os.getenv("ASCEND_BOT_WEBHOOK_SECRET", "").strip()
    )
    if not site_url:
        print("[Ascend sync] ASCEND_SITE_URL is not configured; link was not synced.")
        return
    if not secret:
        print("[Ascend sync] BOT_WEBHOOK_SECRET is not configured; link was not synced.")
        return

    payload = {
        "discordId": str(discord_id),
        "serverId": str(server_id),
        "serverName": str(server_name)[:80],
        "gameName": str(game_name)[:64],
        "console": str(console)[:24],
        "platformId": str(console)[:80],
        "unlink": bool(unlink),
    }
    try:
        timeout = aiohttp.ClientTimeout(total=8)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(
                f"{site_url}/api/bot/link",
                json=payload,
                headers={"x-ascend-secret": secret},
            ) as response:
                if response.status >= 400:
                    detail = (await response.text())[:300]
                    print(f"[Ascend sync] HTTP {response.status}: {detail}")
                else:
                    print(f"[Ascend sync] Successfully synced Discord user {discord_id} to Ascend 3X.")
    except Exception as exc:
        # A website outage must not prevent a player's Vandal RCE link/unlink action.
        print(f"[Ascend sync] Could not reach website: {exc}")


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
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


# ── Helpers ───────────────────────────────────────────────────────────────────

def _footer(inter: discord.Interaction, label: str):
    icon = inter.guild.icon.url if (inter.guild and inter.guild.icon) else None
    return {"text": label, "icon_url": icon}


def _thumb_ok() -> str:
    """Return the thumbnail URL for success embeds.

    Checks builtins.THUMBNAIL_URL at call-time so /set-thumbnail takes effect
    immediately without restarting.  Falls back to the module-level THUMB_OK.
    """
    return getattr(builtins, "THUMBNAIL_URL", None) or THUMB_OK


def _err(inter: discord.Interaction, title: str, desc: str) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_ERROR)
    f = _footer(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


def _ok(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=_thumb_ok())
    f = _footer(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


# ── Cog ──────────────────────────────────────────────────────────────────────

class LinkCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        await _init_db()

        # Backfill Ascend 3X from links that were already saved before the
        # website webhook was configured. This removes the need for users to
        # run /link again just to make their existing link appear on the site.
        site_url = os.getenv("ASCEND_SITE_URL", "").strip()
        secret = (
            os.getenv("BOT_WEBHOOK_SECRET", "").strip()
            or os.getenv("ASCEND_BOT_WEBHOOK_SECRET", "").strip()
        )
        if not site_url or not secret:
            print("[Ascend sync] Startup backfill skipped: website URL or webhook secret is missing.")
            return

        try:
            async with aiosqlite.connect(DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                cur = await db.execute("""
                    SELECT pl.discord_id, pl.server_id, pl.gamer_tag, pl.console,
                           gs.name AS server_name
                    FROM player_links AS pl
                    INNER JOIN game_servers AS gs
                      ON gs.guild_id = pl.guild_id
                     AND gs.server_id = pl.server_id
                    ORDER BY pl.linked_at ASC
                """)
                rows = await cur.fetchall()

            if not rows:
                print("[Ascend sync] Startup backfill: no saved player links found.")
                return

            # The Ascend profile currently displays one game account per
            # Discord user. Processing oldest to newest leaves the newest
            # saved link as the displayed account when there are several.
            for row in rows:
                await _sync_ascend_link(
                    discord_id=int(row["discord_id"]),
                    server_id=str(row["server_id"]),
                    server_name=str(row["server_name"]),
                    game_name=str(row["gamer_tag"]),
                    console=str(row["console"]),
                )
            print(f"[Ascend sync] Startup backfill processed {len(rows)} saved player link(s).")
        except Exception as exc:
            # A backfill issue must not prevent the Discord bot from loading.
            print(f"[Ascend sync] Startup backfill failed: {exc}")

    # ── /link ─────────────────────────────────────────────────────────────────

    @app_commands.command(
        name="link",
        description="Link your gamer-tag to your Discord account for a game server",
    )
    @app_commands.describe(
        server="The game server to link to",
        gamer_tag="Your gamer-tag / gamertag",
        console="Your console platform",
    )
    @app_commands.choices(console=[
        app_commands.Choice(name="Xbox",        value="xbox"),
        app_commands.Choice(name="PlayStation", value="playstation"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    async def link(
        self,
        inter: discord.Interaction,
        server: str,
        gamer_tag: str,
        console: str,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)

        await inter.response.defer()

        row = await _get_server(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err(inter, "Link — Server Not Found",
                    f'No game server named **"{server}"** found.'),
                ephemeral=True,
            )

        server_id = row["server_id"]
        gamer_tag = gamer_tag.strip()

        if not gamer_tag:
            return await inter.followup.send(
                embed=_err(inter, "Link — Invalid Gamer-Tag",
                    "Please enter a valid gamer-tag."),
                ephemeral=True,
            )

        # Block re-linking if already linked — show public embed with their info
        existing = await _get_link(inter.guild.id, server_id, inter.user.id)
        if existing:
            await _sync_ascend_link(
                discord_id=inter.user.id,
                server_id=server_id,
                server_name=server,
                game_name=existing["gamer_tag"],
                console=existing["console"],
            )
            console_label = "Xbox" if existing["console"] == "xbox" else "PlayStation"
            role_id = await _get_linked_role_id(inter.guild.id, server_id)
            role_obj = inter.guild.get_role(int(role_id)) if role_id else None
            role_status = "Not configured"
            if role_id:
                if not role_obj:
                    role_status = "Configured role no longer exists"
                elif isinstance(inter.user, discord.Member):
                    try:
                        if role_obj not in inter.user.roles:
                            await inter.user.add_roles(role_obj, reason="Ensure linked role is assigned")
                        role_status = role_obj.mention
                    except discord.Forbidden:
                        role_status = "Could not assign — check Manage Roles and bot role hierarchy"
                    except discord.HTTPException:
                        role_status = "Discord rejected the role assignment"

            already_embed = discord.Embed(
                title="✅ Already Linked!",
                description=f"{inter.user.mention} is already linked on **{server}**!",
                color=THEME_COLOR,
            )
            already_embed.set_thumbnail(url=_thumb_ok())
            already_embed.add_field(name="Tag",     value=existing["gamer_tag"], inline=True)
            already_embed.add_field(name="Console", value=console_label,         inline=True)
            already_embed.add_field(
                name="Role",
                value=role_status,
                inline=True,
            )
            already_embed.set_footer(
                text="Already Linked",
                icon_url=inter.guild.icon.url if inter.guild.icon else None,
            )
            already_embed.timestamp = discord.utils.utcnow()
            return await inter.followup.send(embed=already_embed)

        # Save the link
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO player_links (guild_id, server_id, discord_id, gamer_tag, console, linked_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (inter.guild.id, server_id, inter.user.id, gamer_tag, console, int(time.time())),
            )
            await db.commit()

        await _sync_ascend_link(
            discord_id=inter.user.id,
            server_id=server_id,
            server_name=server,
            game_name=gamer_tag,
            console=console,
        )

        # Add linked_user_role if configured
        role_id = await _get_linked_role_id(inter.guild.id, server_id)
        role_obj = None
        role_status = "Not configured"
        if role_id and isinstance(inter.user, discord.Member):
            role_obj = inter.guild.get_role(int(role_id))
            if role_obj:
                try:
                    await inter.user.add_roles(role_obj, reason="Gamer-tag linked")
                    role_status = role_obj.mention
                except discord.Forbidden:
                    role_obj = None
                    role_status = "Could not assign — check Manage Roles and bot role hierarchy"
                except discord.HTTPException:
                    role_obj = None
                    role_status = "Discord rejected the role assignment"
            else:
                role_status = "Configured role no longer exists"

        console_label = "Xbox" if console == "xbox" else "PlayStation"

        pub = discord.Embed(
            title="Gamer-Tag Linked!",
            description=f"{inter.user.mention} has linked their gamer-tag on **{server}**!",
            color=THEME_COLOR,
        )
        pub.set_thumbnail(url=_thumb_ok())
        pub.add_field(name="Tag",           value=gamer_tag,     inline=True)
        pub.add_field(name="Console",       value=console_label, inline=True)
        pub.add_field(
            name="Role Assigned",
            value=role_status,
            inline=True,
        )
        pub.set_footer(
            text="Gamer-Tag Linked!",
            icon_url=inter.guild.icon.url if inter.guild.icon else None,
        )
        pub.timestamp = discord.utils.utcnow()

        await inter.followup.send(embed=pub)

    # ── /unlink ───────────────────────────────────────────────────────────────

    @app_commands.command(
        name="unlink",
        description="Unlink your gamer-tag from a game server",
    )
    @app_commands.describe(server="The game server to unlink from")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def unlink(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)

        row = await _get_server(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err(inter, "Unlink — Server Not Found",
                    f'No game server named **"{server}"** found.'),
                ephemeral=True,
            )

        server_id = row["server_id"]

        existing = await _get_link(inter.guild.id, server_id, inter.user.id)
        if not existing:
            return await inter.followup.send(
                embed=_err(inter, "Unlink — Not Linked",
                    f"You don't have a gamer-tag linked on **{server}**."),
                ephemeral=True,
            )

        gamer_tag = existing["gamer_tag"]

        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "DELETE FROM player_links WHERE guild_id=? AND server_id=? AND discord_id=?",
                (inter.guild.id, server_id, inter.user.id),
            )
            await db.commit()

        await _sync_ascend_link(
            discord_id=inter.user.id,
            server_id=server_id,
            server_name=server,
            unlink=True,
        )

        # Remove linked_user_role if configured
        role_id = await _get_linked_role_id(inter.guild.id, server_id)
        if role_id and isinstance(inter.user, discord.Member):
            role = inter.guild.get_role(int(role_id))
            if role:
                try:
                    await inter.user.remove_roles(role, reason="Gamer-tag unlinked")
                except discord.Forbidden:
                    pass

        e = _ok(inter, "Gamer-Tag Unlinked!",
            f"> Your gamer-tag `{gamer_tag}` has been unlinked from **{server}**.")
        e.set_footer(
            text=inter.user.display_name,
            icon_url=inter.user.display_avatar.url,
        )
        await inter.followup.send(embed=e, ephemeral=True)

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ):
        msg = "An unexpected error occurred."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(LinkCog(bot))
