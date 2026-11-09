# cogs/deploy_link_panel.py
# Deploys the account linking panel (embed + buttons) into a channel,
# and handles the Link / Unlink button interactions directly.
#
# /deploylink  — Send the Link / Unlink button panel for a game server (admin only)
#
# Button interactions:
#   link_account_btn_<serverKey>   → modal to collect gamer-tag + console
#   unlink_account_btn_<serverKey> → immediately unlinks the user
#
# All bot responses (link, unlink, errors) are ephemeral — only the person
# who clicked the button can see them.
#
# Reads from game_servers, player_links, and guild_roles (with a legacy server_roles fallback).

from __future__ import annotations

import base64
import os
import time

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

THEME_COLOR  = 0xFF2400
THUMB_ERROR  = "https://cdn.discordapp.com/attachments/1507707741454733333/1534535429271982181/logo.png?ex=6a747afc&is=6a73297c&hm=78e03a83d263447a71137fd81b3774ec3bfe2e7e80889dcc8e49a20ab776852f"
_domain      = os.getenv("REPLIT_DEV_DOMAIN", "")
THUMB_OK     = f"https://{_domain}/api/assets/ruin-rce.gif" if _domain else "https://cdn.discordapp.com/attachments/1507707741454733333/1534535429271982181/logo.png?ex=6a747afc&is=6a73297c&hm=78e03a83d263447a71137fd81b3774ec3bfe2e7e80889dcc8e49a20ab776852f"


# ── Server key encode / decode ────────────────────────────────────────────────

def _encode_server_key(server_name: str) -> str:
    encoded = base64.b64encode(server_name.encode()).decode().replace("=", "")
    return encoded[:80]


def _decode_server_key(key: str) -> str:
    padding = "=" * ((4 - len(key) % 4) % 4)
    return base64.b64decode(key + padding).decode()


# ── DB helpers ────────────────────────────────────────────────────────────────

async def _get_server_by_name(guild_id: int, name: str):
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

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


def _footer_data(inter: discord.Interaction, label: str) -> dict:
    icon = inter.guild.icon.url if (inter.guild and inter.guild.icon) else None
    return {"text": label, "icon_url": icon}


def _err(inter: discord.Interaction, title: str, desc: str) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_ERROR)
    f = _footer_data(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


def _ok(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_OK)
    f = _footer_data(inter, title)
    e.set_footer(text=f["text"], icon_url=f["icon_url"])
    e.timestamp = discord.utils.utcnow()
    return e


# ── Link Modal ────────────────────────────────────────────────────────────────

class LinkModal(discord.ui.Modal, title="Link Your Account"):
    gamer_tag = discord.ui.TextInput(
        label="Gamer-Tag",
        placeholder="Enter your exact gamer-tag",
        required=True,
        max_length=64,
    )
    console = discord.ui.TextInput(
        label="Console (xbox or playstation)",
        placeholder="xbox  or  playstation",
        required=True,
        max_length=15,
    )

    def __init__(self, server_name: str, server_id: str):
        super().__init__()
        self.server_name = server_name
        self.server_id   = server_id

    async def on_submit(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)

        # ephemeral=True — only the user who clicked Link sees any response
        await inter.response.defer(ephemeral=True)

        console_raw = self.console.value.strip().lower()
        if console_raw not in ("xbox", "playstation"):
            return await inter.followup.send(
                embed=_err(inter, "Link — Invalid Console",
                    'Please enter **xbox** or **playstation** in the Console field.'),
                ephemeral=True,
            )

        gamer_tag = self.gamer_tag.value.strip()
        if not gamer_tag:
            return await inter.followup.send(
                embed=_err(inter, "Link — Invalid Gamer-Tag",
                    "Please enter a valid gamer-tag."),
                ephemeral=True,
            )

        # Already linked?
        existing = await _get_link(inter.guild.id, self.server_id, inter.user.id)
        if existing:
            console_label = "Xbox" if existing["console"] == "xbox" else "PlayStation"
            role_id = await _get_linked_role_id(inter.guild.id, self.server_id)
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

            e = discord.Embed(
                title="✅ Already Linked!",
                description=f"{inter.user.mention} is already linked on **{self.server_name}**!",
                color=THEME_COLOR,
            )
            e.set_thumbnail(url=THUMB_OK)
            e.add_field(name="Tag",     value=existing["gamer_tag"], inline=True)
            e.add_field(name="Console", value=console_label,         inline=True)
            e.add_field(name="Role",    value=role_status, inline=True)
            e.set_footer(
                text="Already Linked",
                icon_url=inter.guild.icon.url if inter.guild.icon else None,
            )
            e.timestamp = discord.utils.utcnow()
            # ephemeral=True — only visible to the user
            return await inter.followup.send(embed=e, ephemeral=True)

        # Save
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO player_links
                    (guild_id, server_id, discord_id, gamer_tag, console, linked_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (inter.guild.id, self.server_id, inter.user.id,
                 gamer_tag, console_raw, int(time.time())),
            )
            await db.commit()

        # Assign linked_user_role
        role_id  = await _get_linked_role_id(inter.guild.id, self.server_id)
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

        console_label = "Xbox" if console_raw == "xbox" else "PlayStation"

        e = discord.Embed(
            title="Gamer-Tag Linked!",
            description=f"{inter.user.mention} has linked their gamer-tag on **{self.server_name}**!",
            color=THEME_COLOR,
        )
        e.set_thumbnail(url=THUMB_OK)
        e.add_field(name="Tag",           value=gamer_tag,     inline=True)
        e.add_field(name="Console",       value=console_label, inline=True)
        e.add_field(name="Role Assigned", value=role_status, inline=True)
        e.set_footer(
            text="Gamer-Tag Linked!",
            icon_url=inter.guild.icon.url if inter.guild.icon else None,
        )
        e.timestamp = discord.utils.utcnow()
        # ephemeral=True — only visible to the user who linked
        await inter.followup.send(embed=e, ephemeral=True)


# ── Cog ──────────────────────────────────────────────────────────────────────

class DeployLinkPanelCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    # ── /deploylink ───────────────────────────────────────────────────────────

    @app_commands.command(
        name="deploylink",
        description="Deploy the account linking panel in this channel (admin only)",
    )
    @app_commands.describe(server="The game server name to link accounts to")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def deploylink(self, inter: discord.Interaction, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Deploy Link Panel — Permission Denied",
                    "You must have administrator permissions to use this command."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)

        row = await _get_server_by_name(inter.guild.id, server)
        if not row:
            return await inter.followup.send(
                embed=_err(inter, "Deploy Link Panel — Server Not Found",
                    f'No game server named **"{server}"** found.\n\n'
                    f'Add one first with **/game-server add**.'),
                ephemeral=True,
            )

        server_key = _encode_server_key(server)

        panel = discord.Embed(
            title="Account Linking",
            description=(
                "**Connect your Discord account with your gamertag to unlock exclusive features.**\n\n"
                "> ⚠️ Remember to enter your **exact** gamertag or the linking process won't work!\n\n"
                "Click the buttons below to **Link / Unlink** your account:"
            ),
            color=THEME_COLOR,
        )
        panel.set_footer(text=f"Server: {server}")
        panel.timestamp = discord.utils.utcnow()

        view = discord.ui.View(timeout=None)
        view.add_item(discord.ui.Button(
            custom_id=f"link_account_btn_{server_key}",
            label="Link Account",
            style=discord.ButtonStyle.success,
            emoji="✅",
        ))
        view.add_item(discord.ui.Button(
            custom_id=f"unlink_account_btn_{server_key}",
            label="Unlink Account",
            style=discord.ButtonStyle.danger,
            emoji="🔗",
        ))

        await inter.channel.send(embed=panel, view=view)
        await inter.followup.send(
            content=f"✅ Link panel deployed in <#{inter.channel_id}> for server **{server}**.",
            ephemeral=True,
        )

    # ── Button interaction handler ────────────────────────────────────────────

    @commands.Cog.listener("on_interaction")
    async def _handle_buttons(self, inter: discord.Interaction):
        if inter.type != discord.InteractionType.component:
            return
        if not inter.guild:
            return

        custom_id: str = inter.data.get("custom_id", "")  # type: ignore[union-attr]

        # ── Link button ───────────────────────────────────────────────────────
        if custom_id.startswith("link_account_btn_"):
            server_key  = custom_id[len("link_account_btn_"):]
            try:
                server_name = _decode_server_key(server_key)
            except Exception:
                return await inter.response.send_message(
                    "❌ Could not decode server key. Please re-deploy the panel.", ephemeral=True)

            row = await _get_server_by_name(inter.guild.id, server_name)
            if not row:
                return await inter.response.send_message(
                    f'❌ Server **"{server_name}"** no longer exists.', ephemeral=True)

            # Modal response is inherently only visible to the user who submitted it
            await inter.response.send_modal(
                LinkModal(server_name=server_name, server_id=str(row["server_id"]))
            )

        # ── Unlink button ─────────────────────────────────────────────────────
        elif custom_id.startswith("unlink_account_btn_"):
            server_key  = custom_id[len("unlink_account_btn_"):]
            try:
                server_name = _decode_server_key(server_key)
            except Exception:
                return await inter.response.send_message(
                    "❌ Could not decode server key. Please re-deploy the panel.", ephemeral=True)

            # ephemeral=True — only the user who clicked Unlink sees the response
            await inter.response.defer(ephemeral=True)

            row = await _get_server_by_name(inter.guild.id, server_name)
            if not row:
                return await inter.followup.send(
                    f'❌ Server **"{server_name}"** no longer exists.', ephemeral=True)

            server_id = str(row["server_id"])
            existing  = await _get_link(inter.guild.id, server_id, inter.user.id)
            if not existing:
                return await inter.followup.send(
                    embed=_err(inter, "Unlink — Not Linked",
                        f"You don't have a gamer-tag linked on **{server_name}**."),
                    ephemeral=True,
                )

            gamer_tag = existing["gamer_tag"]

            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute(
                    "DELETE FROM player_links WHERE guild_id=? AND server_id=? AND discord_id=?",
                    (inter.guild.id, server_id, inter.user.id),
                )
                await db.commit()

            # Remove linked_user_role
            role_id = await _get_linked_role_id(inter.guild.id, server_id)
            if role_id and isinstance(inter.user, discord.Member):
                role = inter.guild.get_role(int(role_id))
                if role:
                    try:
                        await inter.user.remove_roles(role, reason="Gamer-tag unlinked")
                    except discord.Forbidden:
                        pass

            e = discord.Embed(
                title="Gamer-Tag Unlinked!",
                description=f"> Your gamer-tag `{gamer_tag}` has been unlinked from **{server_name}**.",
                color=THEME_COLOR,
            )
            e.set_thumbnail(url=THUMB_OK)
            e.set_footer(
                text=inter.user.display_name,
                icon_url=inter.user.display_avatar.url,
            )
            e.timestamp = discord.utils.utcnow()
            await inter.followup.send(embed=e, ephemeral=True)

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


async def setup(bot: commands.Bot):
    await bot.add_cog(DeployLinkPanelCog(bot))