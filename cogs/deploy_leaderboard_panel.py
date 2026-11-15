# deploy_leaderboard_panel.py
# Deploys the Event Leaderboard Hub panel into a channel.
#
# /deployleaderboardpanel  — Send the hub embed + "RAZE Events" button (admin only)
# /removeleaderboardpanel  — Delete the panel message from a channel (admin only)
# /wipeleaderboard         — Wipe leaderboard data for a server (admin only)
#
# Button interaction:
#   lb_panel_btn_<serverKey>  → immediately shows ALL event leaderboards (ephemeral)
#
# Reads from the event_leaderboard table written by koth.py and nuketown.py.
# Aggregates points/wins/participations across all event_name variants per event_type.

from __future__ import annotations

import base64
import os
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

BRAND    = 0xFF2400
GIF_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "assets", "raze-r.gif")

EVENT_TYPES = [
    ("KOTH",           "koth",     ""),
    ("Nuketown (Bo3)", "nuketown", ""),
    ("Maze",     "maze",     ""),
    ("Snowroams", "snowroams", ""),
]

EVENT_TYPE_CHOICES = [
    app_commands.Choice(name=label, value=event_type)
    for label, event_type, _ in EVENT_TYPES
]


# ── Server key encode / decode ────────────────────────────────────────────────

def _enc(name: str) -> str:
    return base64.b64encode(name.encode()).decode().replace("=", "")[:80]


def _dec(key: str) -> str:
    pad = "=" * ((4 - len(key) % 4) % 4)
    return base64.b64decode(key + pad).decode()


# ── GIF helper ────────────────────────────────────────────────────────────────

def _gif() -> Optional[discord.File]:
    try:
        return discord.File(GIF_PATH, filename="raze-r.gif")
    except (FileNotFoundError, OSError):
        return None


# ── DB helpers ────────────────────────────────────────────────────────────────

async def _get_server(guild_id: int, name: str):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
            (guild_id, name),
        )
        return await cur.fetchone()


async def _get_lb_entries(guild_id: int, server_id: str, event_type: str, limit: int = 10):
    """
    Aggregate all rows for this event_type regardless of event_name.
    koth.py writes event_name='koth'; nuketown.py writes event_name='nuketown'.
    Grouping by gamer_tag gives total points/wins/participations across all runs.
    """
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            """
            SELECT
                gamer_tag,
                SUM(points)         AS points,
                SUM(wins)           AS wins,
                SUM(participations) AS participations
            FROM event_leaderboard
            WHERE guild_id=? AND server_id=? AND event_type=?
            GROUP BY gamer_tag
            ORDER BY points DESC, wins DESC
            LIMIT ?
            """,
            (guild_id, server_id, event_type, limit),
        )
        return [dict(r) for r in await cur.fetchall()]


async def _wipe_lb_entries(guild_id: int, server_id: str, event_type: Optional[str] = None) -> int:
    """
    Delete leaderboard rows for a server, optionally filtered to one event_type.
    Returns the number of rows deleted.
    """
    async with aiosqlite.connect(DB_PATH) as db:
        if event_type:
            cur = await db.execute(
                "DELETE FROM event_leaderboard WHERE guild_id=? AND server_id=? AND event_type=?",
                (guild_id, server_id, event_type),
            )
        else:
            cur = await db.execute(
                "DELETE FROM event_leaderboard WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
        await db.commit()
        return cur.rowcount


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


# ── Embed builders ────────────────────────────────────────────────────────────

def _hub_embed(guild_icon: Optional[str], with_gif: bool = True) -> discord.Embed:
    e = discord.Embed(
        title="🎉 Event Leaderboard Hub",
        description=(
            "Click the button below to view all event leaderboard standings.\n\n"
            "Shows **KOTH**, **Nuketown (Bo3)**, **Maze**, and **Snowroams** standings."
        ),
        color=BRAND,
    )
    if with_gif:
        e.set_thumbnail(url="attachment://raze-r.gif")
    e.set_footer(
        text=f"Event Leaderboard Hub — Last Updated: "
             f"{discord.utils.utcnow().strftime('%m/%d/%Y, %I:%M:%S %p')}",
        icon_url=guild_icon,
    )
    e.timestamp = discord.utils.utcnow()
    return e


def _lb_embed(entries: list, label: str, emoji: str, server_name: str,
              guild_icon: Optional[str], with_gif: bool = True) -> discord.Embed:
    e = discord.Embed(title=f"{emoji} {label} Leaderboard", color=BRAND)
    if with_gif:
        e.set_thumbnail(url="attachment://raze-r.gif")

    if not entries:
        e.description = "*No points recorded yet. Finish events to earn points!*"
    else:
        medals = ["🥇", "🥈", "🥉"]
        lines = []
        for i, ent in enumerate(entries[:10]):
            medal = medals[i] if i < 3 else f"**{i + 1}.**"
            lines.append(
                f"{medal} **{ent['gamer_tag']}** — "
                f"{ent['points']} pts | {ent['wins']} W | {ent['participations']} events"
            )
        e.description = "\n".join(lines)

    e.set_footer(text=f"Server: {server_name}", icon_url=guild_icon)
    e.timestamp = discord.utils.utcnow()
    return e


def _err_embed(title: str, desc: str = "") -> discord.Embed:
    return discord.Embed(title=f"❌ {title}", description=desc or None, color=0xFF4444)


class _LeaderboardPanelButton(discord.ui.Button):
    """Panel button with its own callback instead of relying on on_interaction."""

    def __init__(self, cog: "DeployLeaderboardPanelCog", server_name: str):
        super().__init__(
            custom_id=f"lb_panel_btn_{_enc(server_name)}",
            label="Vandal Events",
            style=discord.ButtonStyle.primary,
            emoji="🏆",
        )
        self.cog = cog
        self.server_name = server_name

    async def callback(self, inter: discord.Interaction):
        await self.cog._send_leaderboards(inter, self.server_name)


class _LeaderboardPanelView(discord.ui.View):
    def __init__(self, cog: "DeployLeaderboardPanelCog", server_name: str):
        super().__init__(timeout=None)
        self.add_item(_LeaderboardPanelButton(cog, server_name))


# ── Cog ───────────────────────────────────────────────────────────────────────

class DeployLeaderboardPanelCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    # ── /deployleaderboardpanel ───────────────────────────────────────────────

    @app_commands.command(
        name="deployleaderboardpanel",
        description="Deploy the Event Leaderboard Hub panel in this channel (Admin only)",
    )
    @app_commands.describe(server="The game server to show leaderboards for")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def deployleaderboardpanel(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member)
                and inter.user.guild_permissions.administrator):
            return await inter.response.send_message(
                embed=_err_embed("Permission Denied", "Administrator permission required."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)

        row = await _get_server(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err_embed("Server Not Found",
                    f'No game server named **"{server}"** found.\n\nAdd one with **/game-server add**.'),
                ephemeral=True,
            )

        icon = inter.guild.icon.url if inter.guild.icon else None

        view = _LeaderboardPanelView(self, server)

        file = _gif()
        embed = _hub_embed(icon, with_gif=file is not None)
        kwargs = {"embed": embed, "view": view}
        if file:
            kwargs["file"] = file
        panel_message = await inter.channel.send(**kwargs)
        # Register this persistent view for this message during the current bot session.
        self.bot.add_view(view, message_id=panel_message.id)

        await inter.followup.send(
            content=f"✅ Leaderboard hub panel deployed in <#{inter.channel_id}> for **{server}**.",
            ephemeral=True,
        )

    # ── /removeleaderboardpanel ───────────────────────────────────────────────

    @app_commands.command(
        name="removeleaderboardpanel",
        description="Remove the leaderboard hub panel message from a channel (Admin only)",
    )
    @app_commands.describe(
        channel="The channel containing the panel (defaults to current channel)",
    )
    async def removeleaderboardpanel(
        self,
        inter: discord.Interaction,
        channel: Optional[discord.TextChannel] = None,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member)
                and inter.user.guild_permissions.administrator):
            return await inter.response.send_message(
                embed=_err_embed("Permission Denied", "Administrator permission required."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)

        target: discord.TextChannel = channel or inter.channel  # type: ignore[assignment]

        # Scan recent messages in the channel for the bot's panel embed
        removed = 0
        try:
            async for msg in target.history(limit=200):
                if msg.author.id != self.bot.user.id:
                    continue
                # The panel message always has the hub embed title and a panel button
                has_panel_embed = any(
                    e.title and "Event Leaderboard Hub" in e.title
                    for e in msg.embeds
                )
                has_panel_button = any(
                    getattr(comp, "custom_id", "").startswith("lb_panel_btn_")
                    for row in msg.components
                    for comp in getattr(row, "children", [])
                )
                if has_panel_embed or has_panel_button:
                    await msg.delete()
                    removed += 1
        except discord.Forbidden:
            return await inter.followup.send(
                embed=_err_embed("Missing Permissions",
                    f"I don't have permission to read or delete messages in <#{target.id}>."),
                ephemeral=True,
            )

        if removed:
            await inter.followup.send(
                content=f"✅ Removed **{removed}** leaderboard panel message(s) from <#{target.id}>.",
                ephemeral=True,
            )
        else:
            await inter.followup.send(
                content=f"⚠️ No leaderboard panel found in <#{target.id}> (searched last 200 messages).",
                ephemeral=True,
            )

    # ── /wipeleaderboard ─────────────────────────────────────────────────────

    @app_commands.command(
        name="wipeleaderboard",
        description="Wipe leaderboard data for a server (Admin only — PERMANENT)",
    )
    @app_commands.describe(
        server="The game server whose leaderboard data you want to wipe",
        event_type="Which event type to wipe (leave blank to wipe ALL event types)",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.choices(event_type=EVENT_TYPE_CHOICES)
    async def wipeleaderboard(
        self,
        inter: discord.Interaction,
        server: str,
        event_type: Optional[str] = None,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member)
                and inter.user.guild_permissions.administrator):
            return await inter.response.send_message(
                embed=_err_embed("Permission Denied", "Administrator permission required."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)

        row = await _get_server(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err_embed("Server Not Found",
                    f'No game server named **"{server}"** found.'),
                ephemeral=True,
            )

        server_id = str(row["server_id"])

        # Confirmation view
        scope_label = (
            f"**{event_type}**" if event_type else "**ALL event types**"
        )

        confirm_view = _ConfirmWipeView(
            guild_id=inter.guild.id,
            server_id=server_id,
            server_name=server,
            event_type=event_type,
            scope_label=scope_label,
        )

        await inter.followup.send(
            embed=discord.Embed(
                title="⚠️ Confirm Leaderboard Wipe",
                description=(
                    f"You are about to permanently delete {scope_label} leaderboard data "
                    f"for server **{server}**.\n\n"
                    "**This cannot be undone.** Are you sure?"
                ),
                color=0xFF8800,
            ),
            view=confirm_view,
            ephemeral=True,
        )

    # ── Button callback — show ALL leaderboards at once ──────────────────────

    async def _send_leaderboards(self, inter: discord.Interaction, server_name: str):
        # Acknowledge immediately so database reads cannot cause an interaction timeout.
        if not inter.response.is_done():
            await inter.response.defer(ephemeral=True)

        try:
            if not inter.guild:
                return await inter.followup.send(
                    "❌ This button can only be used inside the server.",
                    ephemeral=True,
                )

            row = await _get_server(inter.guild.id, server_name)
            if not row:
                return await inter.followup.send(
                    f'❌ Server **"{server_name}"** no longer exists.',
                    ephemeral=True,
                )

            server_id = str(row["server_id"])
            icon = inter.guild.icon.url if inter.guild.icon else None

            file = _gif()
            embeds = [
                _lb_embed(
                    await _get_lb_entries(inter.guild.id, server_id, event_type),
                    label, emoji, server_name, icon, with_gif=file is not None,
                )
                for label, event_type, emoji in EVENT_TYPES
            ]

            kwargs = {"embeds": embeds, "ephemeral": True}
            if file:
                kwargs["file"] = file
            await inter.followup.send(**kwargs)

        except Exception as exc:
            # Log the full exception for the bot owner, but show users a useful response.
            print(
                f"[LeaderboardPanel] Button failed for server "
                f"{server_name!r}: {type(exc).__name__}: {exc}"
            )
            try:
                await inter.followup.send(
                    "❌ I couldn't load the leaderboards. The bot logged the error; "
                    "please contact an administrator.",
                    ephemeral=True,
                )
            except discord.HTTPException:
                pass

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ):
        msg = "An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ Administrator only."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


# ── Confirm-wipe view ─────────────────────────────────────────────────────────

class _ConfirmWipeView(discord.ui.View):
    def __init__(
        self,
        guild_id: int,
        server_id: str,
        server_name: str,
        event_type: Optional[str],
        scope_label: str,
    ):
        super().__init__(timeout=60)
        self.guild_id    = guild_id
        self.server_id   = server_id
        self.server_name = server_name
        self.event_type  = event_type
        self.scope_label = scope_label

    @discord.ui.button(label="Yes, Wipe It", style=discord.ButtonStyle.danger, emoji="🗑️")
    async def confirm(self, inter: discord.Interaction, button: discord.ui.Button):
        await inter.response.defer(ephemeral=True)
        try:
            deleted = await _wipe_lb_entries(self.guild_id, self.server_id, self.event_type)
        except Exception as e:
            await inter.followup.send(
                embed=_err_embed("Wipe Failed", str(e)), ephemeral=True)
            self.stop()
            return

        self.stop()
        await inter.followup.send(
            embed=discord.Embed(
                title="✅ Leaderboard Wiped",
                description=(
                    f"Deleted **{deleted}** row(s) of {self.scope_label} data "
                    f"for server **{self.server_name}**."
                ),
                color=0x00CC66,
            ),
            ephemeral=True,
        )

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, inter: discord.Interaction, button: discord.ui.Button):
        self.stop()
        await inter.response.edit_message(
            embed=discord.Embed(
                title="Cancelled",
                description="Leaderboard wipe cancelled. No data was deleted.",
                color=0x888888,
            ),
            view=None,
        )


async def setup(bot: commands.Bot):
    await bot.add_cog(DeployLeaderboardPanelCog(bot))
