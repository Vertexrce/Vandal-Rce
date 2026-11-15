# cogs/snowroams.py — single-round, timed Snowroams event.
#
# The bot discovers this cog automatically. All live game actions require a
# reachable Rust WebRCON endpoint and the server-side Zone/kit plugins.

from __future__ import annotations

import asyncio
import math
import re
import time
from datetime import datetime, timezone
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH
from helpers.database import get_guild_data, set_guild_data
from helpers.rcon import register_console_listener
from cogs.koth import (
    KothRconHelper,
    _db_get_gamertag,
    _db_get_user_clan,
    _server_autocomplete,
    state_manager,
)


EVENT_KEY = "snowroams"
EVENT_TYPE = "snowroams"
EVENT_LABEL = "Snowroams"
SPAWN_COUNT = 12
MAX_GATES = 12
ZONE_RADIUS = 4
MAX_NODE_COUNT = 100
BRAND_CYAN = 0x00FFFF
_event_locks: dict[str, asyncio.Lock] = {}


def _lock_for(guild_id: str, server_id: str) -> asyncio.Lock:
    key = f"{guild_id}:{server_id}"
    if key not in _event_locks:
        _event_locks[key] = asyncio.Lock()
    return _event_locks[key]


def _event_for(server_data: dict) -> Optional[dict]:
    return (server_data.get("snowroamsEvents") or {}).get(EVENT_KEY)


def _same_player(first: str, second: str) -> bool:
    return state_manager.gamertags_are_similar(
        str(first or "").casefold().strip(),
        str(second or "").casefold().strip(),
    )


def _safe_coordinates(coords: dict) -> dict[str, float]:
    values = {key: float(coords[key]) for key in ("x", "y", "z")}
    if not all(math.isfinite(value) and abs(value) <= 10000 for value in values.values()):
        raise ValueError("Coordinates are outside the valid game-world range.")
    return values


def _extract_spawned_entity_id(response: object) -> Optional[str]:
    """Find the network ID returned by Rust's entity.spawn command."""
    id_keys = {
        "entityid", "entity_id", "networkid", "network_id", "netid", "net_id",
        "spawnedentityid", "spawned_entity_id",
    }
    text_keys = {"response", "output", "message", "raw", "result", "data", "details"}

    if isinstance(response, dict):
        for key, value in response.items():
            if str(key).casefold() in id_keys and isinstance(value, (int, str)):
                candidate = str(value).strip()
                if candidate.isdigit() and len(candidate) >= 3:
                    return candidate
        for key, value in response.items():
            if str(key).casefold() in text_keys or isinstance(value, (dict, list, tuple)):
                found = _extract_spawned_entity_id(value)
                if found:
                    return found
        return None
    if isinstance(response, (list, tuple)):
        for value in response:
            found = _extract_spawned_entity_id(value)
            if found:
                return found
        return None
    if not isinstance(response, str):
        return None

    text = response.strip().strip("`'\" ")
    if text.isdigit() and len(text) >= 3:
        return text
    patterns = (
        r"\b(?:network\s*(?:entity\s*)?id|net\s*id|entity\s*(?:network\s*)?id)"
        r"\s*[:=#]?\s*['\"]?(\d{3,})\b",
        r"\b(?:entity|net)\s*#\s*(\d{3,})\b",
    )
    for pattern in patterns:
        match = re.search(pattern, text, re.IGNORECASE)
        if match:
            return match.group(1)
    return None


def _compact_node_positions(
    center: dict[str, float],
    count: int,
    spawn_points: list[dict[str, float]],
) -> list[tuple[float, float, float]]:
    """Arrange nodes in a tight grid around the saved center, outside gate zones."""
    spacing = 3.0
    search_limit = max(4, math.ceil(math.sqrt(max(1, count))) * 2 + 4)
    offsets = [
        (column, row)
        for row in range(-search_limit, search_limit + 1)
        for column in range(-search_limit, search_limit + 1)
    ]
    offsets.sort(
        key=lambda offset: (
            max(abs(offset[0]), abs(offset[1])),
            abs(offset[0]) + abs(offset[1]),
            offset[1],
            offset[0],
        )
    )

    positions: list[tuple[float, float, float]] = []
    for column, row in offsets:
        candidate = (
            center["x"] + column * spacing,
            center["y"],
            center["z"] + row * spacing,
        )
        if any(
            math.hypot(candidate[0] - gate["x"], candidate[2] - gate["z"])
            < ZONE_RADIUS + 1
            for gate in spawn_points
        ):
            continue
        if any(
            math.hypot(candidate[0] - prior[0], candidate[2] - prior[2]) < spacing
            for prior in positions
        ):
            continue
        positions.append(candidate)
        if len(positions) >= count:
            break
    return positions


def _safe_game_text(value: str, max_length: int = 64) -> str:
    """Remove RCON/control delimiters from names used inside console messages."""
    cleaned = re.sub(r'["\\;\r\n<>]', "", str(value or ""))
    return " ".join(cleaned.split())[:max_length].strip()


def _parse_player_kill(message: str) -> tuple[Optional[str], Optional[str]]:
    """Parse a victim and optional killer from a player-style death log line."""
    patterns = (
        re.compile(
            r'"([^"]+)"(?:\[[^\]]+\])?\s+was\s+killed\s+by\s+"([^"]+)"(?:\[[^\]]+\])?',
            re.IGNORECASE,
        ),
        re.compile(
            r'(?:^|\]\s*)"?([^"\[\n]+?)"?(?:\[[^\]]+\])?'
            r'\s+was\s+killed\s+by\s+"?([^"\[\n]+?)"?'
            r'(?:\[[^\]]+\])?\s*$',
            re.IGNORECASE,
        ),
    )
    for pattern in patterns:
        match = pattern.search(str(message or ""))
        if not match:
            continue
        victim, killer = (part.strip().strip('"') for part in match.groups())
        if len(victim) > 1 and len(killer) > 1:
            return victim, killer
    death_patterns = (
        re.compile(r'"([^"]+)"(?:\[[^\]]+\])?\s+(?:died|was\s+killed\s+by)', re.IGNORECASE),
        re.compile(
            r'(?:^|\]\s*)"?([^"\[\n]+?)"?(?:\[[^\]]+\])?'
            r'\s+(?:died|was\s+killed\s+by)(?:\s|$)',
            re.IGNORECASE,
        ),
    )
    for pattern in death_patterns:
        match = pattern.search(str(message or ""))
        if match:
            victim = match.group(1).strip().strip('"')
            if len(victim) > 1:
                return victim, None
    return None, None


async def _save_event(guild_id: str, server_id: str, event_data: dict) -> bool:
    guild_data = await get_guild_data(guild_id, True, False) or {"servers": []}
    index = next(
        (i for i, server in enumerate(guild_data.get("servers", []))
         if str(server.get("serverId")) == str(server_id)),
        -1,
    )
    if index < 0:
        return False
    guild_data["servers"][index].setdefault("snowroamsEvents", {})[EVENT_KEY] = event_data
    await set_guild_data(guild_id, guild_data, False)
    return True


async def _record_leaderboard(
    guild_id: str,
    server_id: str,
    clans: list[str],
    winner: Optional[str],
) -> None:
    """Write one participation per clan and one point/win for the winner."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS event_leaderboard (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                server_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                event_name TEXT NOT NULL,
                gamer_tag TEXT NOT NULL,
                points INTEGER DEFAULT 0,
                wins INTEGER DEFAULT 0,
                participations INTEGER DEFAULT 0,
                UNIQUE(guild_id, server_id, event_type, event_name, gamer_tag)
            )
            """
        )
        for clan in clans:
            is_winner = clan == winner
            await db.execute(
                """
                INSERT INTO event_leaderboard
                    (guild_id, server_id, event_type, event_name, gamer_tag,
                     points, wins, participations)
                VALUES (?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(guild_id, server_id, event_type, event_name, gamer_tag)
                DO UPDATE SET
                    points = points + excluded.points,
                    wins = wins + excluded.wins,
                    participations = participations + 1
                """,
                (
                    int(guild_id), str(server_id), EVENT_TYPE, EVENT_LABEL,
                    clan, 1 if is_winner else 0, 1 if is_winner else 0,
                ),
            )
        await db.commit()


async def _handle_console_message(guild_id: str, server_id: str, message: str) -> None:
    victim_name, killer_name = _parse_player_kill(message)
    if not victim_name:
        return
    try:
        guild_data = await get_guild_data(guild_id, True, False) or {}
        server_index = next(
            (i for i, server in enumerate(guild_data.get("servers", []))
             if str(server.get("serverId")) == str(server_id)),
            -1,
        )
        if server_index < 0:
            return
        server_data = guild_data["servers"][server_index]
        event_data = _event_for(server_data)
        if not event_data or not event_data.get("active"):
            return

        participants = event_data.get("participants") or []
        victim = next(
            (p for p in participants
             if _same_player(victim_name, p.get("gamertag", ""))),
            None,
        )
        if not victim or victim.get("isDead"):
            return

        victim["isDead"] = True
        victim["deaths"] = int(victim.get("deaths", 0)) + 1
        victim["deathTime"] = int(time.time())

        killer = next(
            (p for p in participants
             if _same_player(killer_name or "", p.get("gamertag", ""))
             and p is not victim),
            None,
        )
        # NPCs, environmental deaths, nonparticipants, and friendly-fire kills
        # are not credited to a team.
        if killer and str(killer.get("clan", "")).casefold() != str(victim.get("clan", "")).casefold():
            killer["kills"] = int(killer.get("kills", 0)) + 1
            victim["lastKilledBy"] = killer.get("gamertag")
        else:
            victim["lastKilledBy"] = killer_name or "environment"

        server_data.setdefault("snowroamsEvents", {})[EVENT_KEY] = event_data
        guild_data["servers"][server_index] = server_data
        await set_guild_data(guild_id, guild_data, False)
    except Exception as exc:
        print(f"[Snowroams] Kill listener error: {exc}")


class SnowroamsSetupView(discord.ui.View):
    """Staff panel for capturing configured gate spawns and a node-spawn center."""

    def __init__(
        self,
        bot: commands.Bot,
        server_data: dict,
        guild_id: str,
        owner_id: int,
        gate_count: int,
        event_data: dict,
    ):
        super().__init__(timeout=1800)
        self.bot = bot
        self.server_data = server_data
        self.guild_id = str(guild_id)
        self.owner_id = int(owner_id)
        self.gate_count = max(1, min(MAX_GATES, int(gate_count)))
        self.saved_points = list(event_data.get("spawnPoints") or [])
        self.node_ready = bool(
            (event_data.get("setupData") or {}).get("nodeCenter")
        )
        self.message: Optional[discord.Message] = None
        for index in range(self.gate_count):
            saved = bool(
                index < len(self.saved_points)
                and self.saved_points[index]
                and self.saved_points[index].get("coordinates")
            )
            button = discord.ui.Button(
                label=f"{'✅ ' if saved else ''}Gate {index + 1}",
                emoji=None if saved else "📍",
                style=discord.ButtonStyle.success if saved else discord.ButtonStyle.secondary,
                row=index // 4,
                custom_id=f"snowroams_spawn_{index + 1}",
            )
            button.callback = self._make_callback(index)
            self.add_item(button)

        node_button = discord.ui.Button(
            label="✅ Nodes Coordinates" if self.node_ready else "Set Nodes Coordinates",
            emoji=None if self.node_ready else "⛏️",
            style=discord.ButtonStyle.success if self.node_ready else discord.ButtonStyle.primary,
            row=(self.gate_count + 3) // 4,
            custom_id="snowroams_node_center",
        )
        node_button.callback = self._make_callback(None)
        self.add_item(node_button)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if int(interaction.user.id) != self.owner_id:
            await interaction.response.send_message(
                "Only the person who opened this setup panel can capture its positions.",
                ephemeral=False,
            )
            return False
        return True

    def _make_callback(self, spawn_index: Optional[int]):
        async def callback(interaction: discord.Interaction):
            await self._capture_position(interaction, spawn_index)
        return callback

    async def _capture_position(
        self,
        interaction: discord.Interaction,
        spawn_index: Optional[int],
    ) -> None:
        await interaction.response.defer(ephemeral=False)
        server_id = str(self.server_data.get("serverId", ""))
        gamertag = await _db_get_gamertag(
            int(self.guild_id), int(interaction.user.id), server_id
        )
        if not gamertag:
            await interaction.followup.send(
                "Link your in-game name with `/link` before capturing positions.",
                ephemeral=False,
            )
            return
        try:
            coords = await asyncio.wait_for(
                KothRconHelper.get_position_direct(
                    self.server_data, gamertag, timeout=12
                ),
                timeout=15,
            )
            async with _lock_for(self.guild_id, server_id):
                fresh = await get_guild_data(self.guild_id, True, False) or {}
                server = next(
                    (s for s in fresh.get("servers", [])
                     if str(s.get("serverId")) == server_id),
                    None,
                )
                if not server:
                    raise RuntimeError("The server was not found in the saved bot data.")
                event_data = _event_for(server) or {}
                if event_data.get("active"):
                    raise RuntimeError("Stop the active Snowroams event before changing its setup.")
                gate_count = int((event_data.get("setupData") or {}).get("gateCount", SPAWN_COUNT))
                points = event_data.setdefault("spawnPoints", [None] * gate_count)
                while len(points) < gate_count:
                    points.append(None)
                point = {
                    "coordinates": _safe_coordinates(coords),
                    "configuredAt": int(time.time()),
                }
                if spawn_index is None:
                    event_data.setdefault("setupData", {})["nodeCenter"] = point["coordinates"]
                    self.node_ready = True
                    response = "Node spawn center saved."
                else:
                    points[spawn_index] = point
                    self.saved_points = list(points)
                    response = f"Gate {spawn_index + 1} saved."
                server.setdefault("snowroamsEvents", {})[EVENT_KEY] = event_data
                fresh["servers"][
                    next(i for i, s in enumerate(fresh["servers"]) if str(s.get("serverId")) == server_id)
                ] = server
                await set_guild_data(self.guild_id, fresh, False)

            configured = sum(bool(p) for p in (_event_for(server) or {}).get("spawnPoints", []))
            if self.message:
                event_data = _event_for(server) or {}
                node_ready = bool((event_data.get("setupData") or {}).get("nodeCenter"))
                self._refresh_buttons(event_data)
                embed = self._setup_embed(configured, node_ready)
                await self.message.edit(embed=embed, view=self)
            await interaction.followup.send(
                f"✅ {response} Coordinates: "
                f"`{coords['x']:.1f}, {coords['y']:.1f}, {coords['z']:.1f}`",
                ephemeral=False,
            )
        except Exception as exc:
            await interaction.followup.send(
                f"Could not capture that position: {exc}\n"
                "Make sure you are online in-game and standing at the intended spot.",
                ephemeral=False,
            )

    def _refresh_buttons(self, event_data: dict) -> None:
        self.saved_points = list(event_data.get("spawnPoints") or [])
        self.node_ready = bool((event_data.get("setupData") or {}).get("nodeCenter"))
        for index in range(self.gate_count):
            button = next(
                (
                    item for item in self.children
                    if getattr(item, "custom_id", None) == f"snowroams_spawn_{index + 1}"
                ),
                None,
            )
            if button is None:
                continue
            saved = bool(
                index < len(self.saved_points)
                and self.saved_points[index]
                and self.saved_points[index].get("coordinates")
            )
            button.label = f"{'✅ ' if saved else ''}Gate {index + 1}"
            button.emoji = None if saved else "📍"
            button.style = discord.ButtonStyle.success if saved else discord.ButtonStyle.secondary

        node_button = next(
            (
                item for item in self.children
                if getattr(item, "custom_id", None) == "snowroams_node_center"
            ),
            None,
        )
        if node_button:
            node_button.label = "✅ Nodes Coordinates" if self.node_ready else "Set Nodes Coordinates"
            node_button.emoji = None if self.node_ready else "⛏️"
            node_button.style = (
                discord.ButtonStyle.success if self.node_ready
                else discord.ButtonStyle.primary
            )

    def _setup_embed(self, configured: int, node_ready: bool) -> discord.Embed:
        embed = discord.Embed(
            title="❄️ Snowroams Setup",
            description=(
                f"Capture all **{self.gate_count} gate/spawn points** by standing at each location "
                "in-game and clicking its button. A green checked button means that position "
                "is saved. Anti-camp zones are named **Anti Camp Zone 1**, **Anti Camp Zone 2**, "
                "and so on.\n\n"
                "Set **Nodes Coordinates** to save the center point for a compact, side-by-side "
                "node layout."
            ),
            color=BRAND_CYAN,
        )
        embed.add_field(name="Gate points", value=f"{configured}/{self.gate_count}", inline=True)
        embed.add_field(name="Nodes coordinates", value="✅ Saved" if node_ready else "Not set", inline=True)
        embed.add_field(name="Server", value=self.server_data.get("serverName", "Unknown"), inline=True)
        embed.set_footer(text="Panel expires in 30 minutes • click a button again to replace a position")
        return embed

    async def on_timeout(self) -> None:
        if self.message:
            try:
                await self.message.edit(view=None)
            except (discord.HTTPException, discord.NotFound):
                pass


class SnowroamsCog(commands.Cog):
    snowroams = app_commands.Group(
        name="snowroams",
        description="Set up and run Snowroams events",
        guild_only=True,
    )

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._timers: dict[str, asyncio.Task] = {}

    async def cog_load(self) -> None:
        register_console_listener(_handle_console_message)

    async def _get_server(self, interaction: discord.Interaction, name: str):
        guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {}
        server = next(
            (s for s in guild_data.get("servers", [])
             if s.get("serverName") == name),
            None,
        )
        if server:
            server["guildId"] = str(interaction.guild_id)
        return guild_data, server

    @staticmethod
    def _is_admin(interaction: discord.Interaction, server_data: dict) -> bool:
        role_ids = {
            str(value)
            for key, value in (server_data.get("roles") or {}).items()
            if key in ("adminRole", "modsRole", "ownerRole", "consoleAccessRole") and value
        }
        return (
            interaction.user.guild_permissions.administrator
            or any(str(role.id) in role_ids for role in interaction.user.roles)
        )

    async def _send_error(self, interaction: discord.Interaction, text: str) -> None:
        embed = discord.Embed(title="Snowroams", description=text, color=0xFF4444)
        if interaction.response.is_done():
            await interaction.edit_original_response(embed=embed)
        else:
            await interaction.response.send_message(embed=embed, ephemeral=False)

    def _announcement_embed(self, event_data: dict) -> discord.Embed:
        participants = event_data.get("participants") or []
        grouped: dict[str, list[dict]] = {}
        for participant in participants:
            clan = str(participant.get("clan") or "Unknown").strip() or "Unknown"
            grouped.setdefault(clan, []).append(participant)
        clan_names = sorted(grouped, key=str.casefold)
        ends_at = int(event_data.get("endsAt", 0) or 0)

        embed = discord.Embed(
            title="❄️ Snowroams is live" if event_data.get("active") else "❄️ Snowroams ended",
            description=(
                (
                    "Join or rejoin with `/snowroams join`."
                    + (f" The event ends <t:{ends_at}:R>." if ends_at else "")
                )
                if event_data.get("active")
                else "This event has ended."
            ),
            color=BRAND_CYAN,
        )
        embed.add_field(
            name="Total Participants",
            value=str(len(participants)),
            inline=False,
        )
        clan_list = "\n".join(
            f"• {discord.utils.escape_markdown(clan)}"
            for clan in clan_names
        ) or "No clans have joined yet."
        if len(clan_list) > 900:
            clan_list = clan_list[:876].rstrip() + "\n…"
        embed.add_field(name="Participating Clans", value=clan_list, inline=False)

        displayed_clans = clan_names[:10]
        overflow_clans = clan_names[len(displayed_clans):]
        overflow_text = "\n".join(
            f"• {discord.utils.escape_markdown(clan)} ({len(grouped[clan])})"
            for clan in overflow_clans
        )
        if len(overflow_text) > 700:
            overflow_text = overflow_text[:676].rstrip() + "\n…"
        fixed_chars = (
            400
            + len(clan_list)
            + len(overflow_text)
            + sum(min(len(clan), 128) + 24 for clan in displayed_clans)
        )
        roster_limit = min(
            1024,
            max(128, (5800 - fixed_chars) // max(1, len(displayed_clans))),
        )
        for clan in displayed_clans:
            roster_lines = []
            for participant in grouped[clan]:
                name = discord.utils.escape_markdown(
                    str(participant.get("gamertag") or "Unknown")
                )
                kills = int(participant.get("kills", 0) or 0)
                deaths = int(participant.get("deaths", 0) or 0)
                kdr = kills / max(deaths, 1)
                marker = "☠️ " if participant.get("isDead") else ""
                roster_lines.append(
                    f"• {marker}{name} (K: {kills} | D: {deaths} | KDR: {kdr:.1f})"
                )
            roster = "\n".join(roster_lines) or "No participants."
            if len(roster) > roster_limit:
                roster = roster[:roster_limit - 24].rstrip() + "\n…"
            embed.add_field(
                name=f"{discord.utils.escape_markdown(clan[:128])} ({len(grouped[clan])})",
                value=roster,
                inline=False,
            )

        if overflow_text:
            embed.add_field(name="More clans", value=overflow_text, inline=False)

        embed.add_field(
            name="Re kits per player",
            value=str(int(event_data.get("maxKitUses", 3) or 0)),
            inline=True,
        )
        display_time = (
            ends_at
            if event_data.get("active")
            else int(event_data.get("stoppedAt", 0) or ends_at)
        )
        if display_time:
            footer = "Event ends" if event_data.get("active") else "Event ended"
            embed.set_footer(text=f"{footer} • <t:{display_time}:F>")
        return embed

    async def _refresh_announcement(self, guild_id: str, event_data: dict) -> None:
        channel_id = event_data.get("announcementChannelId") or (
            event_data.get("setupData") or {}
        ).get("announcementChannelId")
        message_id = event_data.get("announcementMessageId")
        if not channel_id or not message_id:
            return
        guild = self.bot.get_guild(int(guild_id))
        channel = guild.get_channel(int(channel_id)) if guild else None
        if not channel:
            return
        try:
            message = await channel.fetch_message(int(message_id))
            await message.edit(embed=self._announcement_embed(event_data))
        except (discord.HTTPException, TypeError, ValueError) as exc:
            print(f"[Snowroams] Could not refresh the event announcement: {exc}")

    @snowroams.command(name="setup", description="Configure gate spawns and the resource-node area")
    @app_commands.describe(
        server="Game server to configure",
        announcement_channel="Where event start and results are posted",
        gate_count="Number of gate/spawn points to configure (1–12)",
        ping_role="Optional role to ping when the event starts",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def setup_event(
        self,
        interaction: discord.Interaction,
        server: str,
        announcement_channel: discord.TextChannel,
        gate_count: app_commands.Range[int, 1, MAX_GATES] = MAX_GATES,
        ping_role: Optional[discord.Role] = None,
    ) -> None:
        await interaction.response.defer(ephemeral=False)
        guild_data, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        if not self._is_admin(interaction, server_data):
            await self._send_error(interaction, "You need a configured staff role or Discord Administrator.")
            return
        event_data = _event_for(server_data) or {}
        if event_data.get("active"):
            await self._send_error(interaction, "Stop the active event before changing its setup.")
            return
        event_data.setdefault("setupData", {})
        event_data["setupData"].update({
            "announcementChannelId": str(announcement_channel.id),
            "gateCount": int(gate_count),
            "pingRoleId": str(ping_role.id) if ping_role else None,
        })
        old_points = event_data.get("spawnPoints") or []
        points = list(old_points[:gate_count])
        points.extend([None] * (gate_count - len(points)))
        event_data["spawnPoints"] = points
        event_data.update({"eventKey": EVENT_KEY, "active": False})
        if not await _save_event(str(interaction.guild_id), str(server_data["serverId"]), event_data):
            await self._send_error(interaction, "Could not save event setup to the bot database.")
            return
        view = SnowroamsSetupView(
            self.bot, server_data, str(interaction.guild_id), int(interaction.user.id),
            gate_count=int(gate_count), event_data=event_data,
        )
        view.message = await interaction.followup.send(
            embed=view._setup_embed(
                sum(bool(point) for point in points),
                bool((event_data.get("setupData") or {}).get("nodeCenter")),
            ),
            view=view,
            ephemeral=False,
            wait=True,
        )

    @snowroams.command(name="start", description="Start a one-round Snowroams event immediately")
    @app_commands.describe(
        server="Game server to run the event on",
        duration_minutes="How long the event runs (1–480 minutes)",
        kit="Kit given at each event join/rejoin",
        max_kit_uses="Maximum kit grants per player, including the first join",
        team_limit="Maximum players allowed per clan (optional)",
        anti_camp_zones="Create protected green zones at the gate spawns",
        node_type="Optional resource node type to spawn",
        node_amount="Number of nodes to spawn (0–100)",
    )
    @app_commands.choices(node_type=[
        app_commands.Choice(name="No nodes", value="none"),
        app_commands.Choice(name="Metal Node", value="metal"),
        app_commands.Choice(name="Sulfur Node", value="sulfur"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    async def start_event(
        self,
        interaction: discord.Interaction,
        server: str,
        duration_minutes: app_commands.Range[int, 1, 480] = 60,
        kit: str = "SNOWROAMS",
        max_kit_uses: app_commands.Range[int, 1, 20] = 3,
        team_limit: Optional[app_commands.Range[int, 1, 20]] = None,
        anti_camp_zones: bool = True,
        node_type: str = "none",
        node_amount: app_commands.Range[int, 0, MAX_NODE_COUNT] = 0,
    ) -> None:
        await interaction.response.defer(ephemeral=False)
        guild_id = str(interaction.guild_id)
        guild_data, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        if not self._is_admin(interaction, server_data):
            await self._send_error(interaction, "You need a configured staff role or Discord Administrator.")
            return
        safe_kit = re.sub(r"[^A-Za-z0-9 _.-]", "", str(kit)).strip()[:40]
        if not safe_kit:
            await self._send_error(interaction, "Kit name must contain letters or numbers.")
            return
        if node_type not in {"none", "metal", "sulfur"}:
            await self._send_error(interaction, "Choose No nodes, Metal Node, or Sulfur Node.")
            return
        async with _lock_for(guild_id, str(server_data.get("serverId", ""))):
            fresh = await get_guild_data(guild_id, True, False) or {}
            server_data = next(
                (s for s in fresh.get("servers", [])
                 if str(s.get("serverId")) == str(server_data.get("serverId"))),
                None,
            )
            event_data = _event_for(server_data or {}) or {}
            points = event_data.get("spawnPoints") or []
            gate_count = int((event_data.get("setupData") or {}).get("gateCount", SPAWN_COUNT))
            if not 1 <= gate_count <= MAX_GATES or len(points) != gate_count or any(
                not p or not p.get("coordinates") for p in points
            ):
                await self._send_error(
                    interaction,
                    f"Setup needs all {gate_count} gate/spawn positions. Run `/snowroams setup` first.",
                )
                return
            if event_data.get("active"):
                await self._send_error(interaction, "A Snowroams event is already active.")
                return
            if node_amount and node_type == "none":
                await self._send_error(interaction, "Choose Metal Node or Sulfur Node when node amount is above zero.")
                return
            node_center = (event_data.get("setupData") or {}).get("nodeCenter")
            if node_amount and not node_center:
                await self._send_error(
                    interaction,
                    "Set Nodes Coordinates in the setup panel before spawning resource nodes.",
                )
                return
            try:
                spawn_coordinates = [
                    _safe_coordinates(point["coordinates"]) for point in points
                ]
                safe_node_center = _safe_coordinates(node_center) if node_amount and node_center else None
            except (KeyError, TypeError, ValueError) as exc:
                await self._send_error(interaction, f"Setup contains invalid coordinates: {exc}")
                return
            verify = await KothRconHelper.verify_connection(server_data)
            if not verify.get("connected"):
                await self._send_error(
                    interaction,
                    f"RCON is not reachable: {verify.get('error') or 'connection failed'}",
                )
                return

            all_zone_names = self._zone_names(
                guild_id, str(server_data["serverId"]), MAX_GATES
            )
            zone_names = all_zone_names[:gate_count] if anti_camp_zones else []
            created_zones: list[str] = []
            # Remove orphaned zones from an interrupted run. When the toggle is
            # off, no gate zones are created for this event.
            await self._delete_zones(
                server_data,
                all_zone_names + self._legacy_zone_names(
                    guild_id, str(server_data["serverId"]), MAX_GATES
                ),
            )
            if anti_camp_zones:
                for index, coords in enumerate(spawn_coordinates):
                    name = zone_names[index]
                    command = (
                        f'zones.createcustomzone "{name}" '
                        f'{float(coords["x"]):.2f},{float(coords["y"]):.2f},{float(coords["z"]):.2f} '
                        f'360 sphere {ZONE_RADIUS} 0 0 0 0 0'
                    )
                    result = await KothRconHelper.send_command(server_data, command, 1)
                    if not result.get("success"):
                        await self._delete_zones(server_data, created_zones + [name])
                        await self._send_error(interaction, f"Could not create protected gate zone {index + 1}.")
                        return
                    created_zones.append(name)
                    color_result = await KothRconHelper.send_command(
                        server_data, f'zones.editcustomzone "{name}" color "(0,255,0)"', 1
                    )
                    if not color_result.get("success"):
                        await self._delete_zones(server_data, created_zones)
                        await self._send_error(interaction, f"Could not set gate zone {index + 1} to green.")
                        return

            node_shortname = {"metal": "metal-ore", "sulfur": "sulfur-ore"}.get(node_type)
            spawned_nodes = 0
            node_errors = 0
            node_tracking_failures = 0
            spawned_node_ids: list[str] = []
            spawned_node_positions: list[dict[str, object]] = []
            if node_amount and node_shortname and safe_node_center:
                positions = _compact_node_positions(
                    safe_node_center, int(node_amount), spawn_coordinates
                )
                node_errors += int(node_amount) - len(positions)
                for position in positions:
                    x, y, z = position
                    result = await KothRconHelper.send_command(
                        server_data,
                        f"entity.spawn {node_shortname} {x:.2f},{y:.2f},{z:.2f}",
                        1,
                    )
                    if result.get("success"):
                        spawned_nodes += 1
                        entity_id = _extract_spawned_entity_id(result)
                        node_record: dict[str, object] = {
                            "x": round(x, 2),
                            "y": round(y, 2),
                            "z": round(z, 2),
                            "entityId": entity_id,
                        }
                        spawned_node_positions.append(node_record)
                        if entity_id:
                            spawned_node_ids.append(entity_id)
                        else:
                            node_tracking_failures += 1
                    else:
                        node_errors += 1

            now = int(time.time())
            event_data.update({
                "eventKey": EVENT_KEY,
                "active": True,
                "countdownActive": False,
                "startedAt": now,
                "endsAt": now + int(duration_minutes) * 60,
                "durationMinutes": int(duration_minutes),
                "startedBy": str(interaction.user.id),
                "kit": safe_kit,
                "maxKitUses": int(max_kit_uses),
                "teamLimit": int(team_limit) if team_limit is not None else None,
                "antiCampZones": bool(anti_camp_zones),
                "nodeType": node_type,
                "nodeAmount": int(node_amount),
                "nodesSpawned": spawned_nodes,
                "nodeSpawnPositions": spawned_node_positions,
                "nodeSpawnEntityIds": spawned_node_ids,
                "nodeTrackingFailures": node_tracking_failures,
                "participants": [],
                "zoneNames": zone_names,
                "announcementChannelId": None,
                "announcementMessageId": None,
                "winMessageSent": False,
            })
            if not await _save_event(guild_id, str(server_data["serverId"]), event_data):
                await self._delete_zones(server_data, created_zones)
                await self._send_error(interaction, "The event could not be saved; protected zones were removed.")
                return

            self._start_timer(guild_id, str(server_data["serverId"]), int(event_data["endsAt"]))
            rcon_notice = (
                f'<color=#00FFFF><b>[SNOWROAMS]</b> Event started! '
                f'Join through Discord. Duration: {duration_minutes} minutes.</color>'
            )
            try:
                await KothRconHelper.announce(server_data, rcon_notice)
            except Exception as exc:
                print(f"[Snowroams] In-game start announcement failed: {exc}")
            channel_id = (event_data.get("setupData") or {}).get("announcementChannelId")
            channel = interaction.guild.get_channel(int(channel_id)) if channel_id else None
            if channel:
                ping_role_id = (event_data.get("setupData") or {}).get("pingRoleId")
                content = f"<@&{ping_role_id}>" if ping_role_id else None
                try:
                    announcement = await channel.send(
                        content=content,
                        embed=self._announcement_embed(event_data),
                    )
                    event_data["announcementChannelId"] = str(channel.id)
                    event_data["announcementMessageId"] = str(announcement.id)
                    await _save_event(guild_id, str(server_data["serverId"]), event_data)
                except discord.HTTPException as exc:
                    print(f"[Snowroams] Discord start announcement failed: {exc}")

            note = f"Snowroams started for {duration_minutes} minutes."
            if node_errors:
                note += f" {spawned_nodes}/{node_amount} node commands were accepted."
            if node_tracking_failures:
                note += f" {node_tracking_failures} spawned nodes did not return an ID for automatic cleanup."
            await interaction.edit_original_response(
                embed=discord.Embed(description=note, color=BRAND_CYAN)
            )

    @snowroams.command(name="join", description="Join or rejoin the active Snowroams event")
    @app_commands.describe(server="Game server with the active event")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def join_event(self, interaction: discord.Interaction, server: str) -> None:
        await interaction.response.defer(ephemeral=False)
        guild_id = str(interaction.guild_id)
        guild_data, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        server_id = str(server_data.get("serverId", ""))
        async with _lock_for(guild_id, server_id):
            fresh = await get_guild_data(guild_id, True, False) or {}
            server_data = next(
                (s for s in fresh.get("servers", [])
                 if str(s.get("serverId")) == server_id),
                None,
            )
            event_data = _event_for(server_data or {}) or {}
            if not event_data.get("active") or int(event_data.get("endsAt", 0)) <= int(time.time()):
                await self._send_error(interaction, "There is no active Snowroams event to join.")
                return

            gamertag = await _db_get_gamertag(
                int(interaction.guild_id), int(interaction.user.id), server_id
            )
            clan = await _db_get_user_clan(
                int(interaction.guild_id), int(interaction.user.id), server_id
            )
            if not gamertag or not clan:
                await self._send_error(interaction, "Link your in-game name and join a clan before entering.")
                return
            safe_name = _safe_game_text(gamertag)
            if not safe_name:
                await self._send_error(interaction, "Your linked in-game name is invalid.")
                return

            participants = event_data.setdefault("participants", [])
            participant = next(
                (p for p in participants
                 if str(p.get("discordId")) == str(interaction.user.id)
                 or _same_player(safe_name, p.get("gamertag", ""))),
                None,
            )
            if participant and not participant.get("isDead"):
                await self._send_error(interaction, "You are already alive in this event.")
                return
            team_limit = event_data.get("teamLimit")
            if team_limit:
                target_clan = str(clan).casefold()
                clan_members = sum(
                    1 for member in participants
                    if member is not participant
                    and str(member.get("clan", "")).casefold() == target_clan
                )
                if clan_members >= int(team_limit):
                    await self._send_error(
                        interaction,
                        f"Your clan has reached its team limit of {team_limit} players.",
                    )
                    return
            gate_count = max(1, len(event_data.get("spawnPoints") or []))
            spawn_index = (
                int(participant.get("joinCount", 0)) if participant else len(participants)
            ) % gate_count
            coords = (event_data["spawnPoints"][spawn_index] or {})["coordinates"]
            teleport = await KothRconHelper.teleport_player(server_data, safe_name, coords)
            if not teleport.get("success"):
                await self._send_error(
                    interaction,
                    f"Teleport failed. Make sure you are online on the server.\n{teleport.get('error', '')}",
                )
                return

            kit_limit = int(event_data.get("maxKitUses", 3))
            kit_count = int(participant.get("kitCount", 0)) if participant else 0
            kit_given = False
            kit_error = None
            if kit_count < kit_limit:
                kit_result = await KothRconHelper.give_kit(
                    server_data, safe_name, str(event_data.get("kit", "SNOWROAMS"))
                )
                kit_given = bool(kit_result.get("success"))
                if kit_given:
                    kit_count += 1
                else:
                    kit_error = kit_result.get("error") or "kit command failed"

            now = int(time.time())
            if participant:
                participant.update({
                    "gamertag": safe_name,
                    "clan": str(clan),
                    "isDead": False,
                    "assignedSpawn": spawn_index,
                    "lastJoinedAt": now,
                    "joinCount": int(participant.get("joinCount", 0)) + 1,
                    "kitCount": kit_count,
                })
            else:
                participant = {
                    "discordId": str(interaction.user.id),
                    "gamertag": safe_name,
                    "clan": str(clan),
                    "kills": 0,
                    "deaths": 0,
                    "isDead": False,
                    "assignedSpawn": spawn_index,
                    "joinedAt": now,
                    "lastJoinedAt": now,
                    "joinCount": 1,
                    "kitCount": kit_count,
                }
                participants.append(participant)
            event_data["participants"] = participants
            if not await _save_event(guild_id, server_id, event_data):
                await self._send_error(interaction, "You were teleported, but your event registration could not be saved.")
                return
            await self._refresh_announcement(guild_id, event_data)

            detail = (
                f"Teleported to gate **{spawn_index + 1}**. "
                f"{'Kit granted' if kit_given else ('Kit limit reached; no kit was granted' if kit_count >= kit_limit else 'Kit was not granted')}. "
                f"Kit grants: **{kit_count}/{kit_limit}**."
            )
            if kit_error:
                detail += f"\nKit error: `{kit_error}`"
            await interaction.edit_original_response(
                embed=discord.Embed(
                    title="❄️ Snowroams joined",
                    description=detail,
                    color=BRAND_CYAN,
                )
            )

    @snowroams.command(name="view", description="View Snowroams status and team kills")
    @app_commands.describe(server="Game server to view")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def view_event(self, interaction: discord.Interaction, server: str) -> None:
        await interaction.response.defer(ephemeral=False)
        _, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        if not self._is_admin(interaction, server_data):
            await self._send_error(interaction, "You need a configured staff role or Discord Administrator.")
            return
        event_data = _event_for(server_data) or {}
        participants = event_data.get("participants") or []
        scores: dict[str, int] = {}
        for participant in participants:
            clan = str(participant.get("clan") or "Unknown")
            scores[clan] = scores.get(clan, 0) + int(participant.get("kills", 0))
        score_text = "\n".join(
            f"**{clan}** — {kills} kills"
            for clan, kills in sorted(scores.items(), key=lambda item: (-item[1], item[0].casefold()))
        ) or "No teams have joined yet."
        ends_at = int(event_data.get("endsAt", 0) or 0)
        status = "Active" if event_data.get("active") else "Inactive"
        embed = discord.Embed(
            title=f"❄️ Snowroams — {status}",
            description=score_text,
            color=BRAND_CYAN if event_data.get("active") else 0x808080,
        )
        if event_data.get("active") and ends_at:
            embed.add_field(name="Ends", value=f"<t:{ends_at}:R>", inline=True)
        embed.add_field(name="Players", value=str(len(participants)), inline=True)
        embed.add_field(
            name="Gates",
            value=str(len(event_data.get("spawnPoints") or [])),
            inline=True,
        )
        embed.add_field(
            name="Team limit",
            value=str(event_data["teamLimit"]) if event_data.get("teamLimit") else "Unlimited",
            inline=True,
        )
        embed.add_field(
            name="Anti-camp zones",
            value="On" if event_data.get("antiCampZones") else "Off",
            inline=True,
        )
        await interaction.edit_original_response(embed=embed)

    @snowroams.command(name="stop", description="Stop Snowroams now and publish the kill standings")
    @app_commands.describe(server="Game server with the active event")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def stop_event(self, interaction: discord.Interaction, server: str) -> None:
        await interaction.response.defer(ephemeral=False)
        _, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        if not self._is_admin(interaction, server_data):
            await self._send_error(interaction, "You need a configured staff role or Discord Administrator.")
            return
        event_data = _event_for(server_data) or {}
        if not event_data.get("active"):
            await self._send_error(interaction, "There is no active Snowroams event to stop.")
            return
        finish_result = await self._finish_event(
            str(interaction.guild_id), str(server_data["serverId"]), server_data,
            reason="stopped by staff",
        )
        cleanup_status = finish_result.get("nodeCleanupStatus")
        if cleanup_status == "not_active":
            await self._send_error(interaction, "There is no active Snowroams event to stop.")
            return
        if cleanup_status in {"partial", "failed", "untracked"}:
            stop_text = "Snowroams ended, but not all event nodes could be removed automatically."
        else:
            stop_text = "Snowroams ended."
        await interaction.edit_original_response(
            embed=discord.Embed(description=stop_text, color=BRAND_CYAN)
        )

    @snowroams.command(name="remove", description="Remove inactive Snowroams setup from this server")
    @app_commands.describe(server="Game server to remove setup from")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def remove_event(self, interaction: discord.Interaction, server: str) -> None:
        await interaction.response.defer(ephemeral=False)
        guild_id = str(interaction.guild_id)
        _, server_data = await self._get_server(interaction, server)
        if not server_data:
            await self._send_error(interaction, "Game server not found.")
            return
        if not self._is_admin(interaction, server_data):
            await self._send_error(interaction, "You need a configured staff role or Discord Administrator.")
            return
        event_data = _event_for(server_data) or {}
        if event_data.get("active"):
            await self._send_error(interaction, "Stop the event before removing its setup.")
            return
        fresh = await get_guild_data(guild_id, True, False) or {}
        server = next(
            (s for s in fresh.get("servers", [])
             if str(s.get("serverId")) == str(server_data.get("serverId"))),
            None,
        )
        if server:
            server.setdefault("snowroamsEvents", {}).pop(EVENT_KEY, None)
            await set_guild_data(guild_id, fresh, False)
        await interaction.edit_original_response(
            embed=discord.Embed(description="Snowroams setup removed.", color=BRAND_CYAN)
        )

    @staticmethod
    def _zone_names(guild_id: str, server_id: str, gate_count: int) -> list[str]:
        return [f"Anti Camp Zone {index + 1}" for index in range(gate_count)]

    @staticmethod
    def _legacy_zone_names(guild_id: str, server_id: str, gate_count: int) -> list[str]:
        safe_server = re.sub(r"[^A-Za-z0-9]", "", str(server_id))[-8:] or "server"
        prefix = f"SR{str(guild_id)[-6:]}{safe_server}"
        return [f"{prefix}G{i + 1:02d}" for i in range(gate_count)]

    @staticmethod
    async def _delete_zones(server_data: dict, names: list[str]) -> None:
        for name in names:
            try:
                await KothRconHelper.send_command(
                    server_data, f'zones.deletecustomzone "{name}"', 1
                )
            except Exception:
                pass

    @staticmethod
    async def _delete_spawned_nodes(server_data: dict, event_data: dict) -> dict:
        node_count = int(event_data.get("nodesSpawned", 0) or 0)
        entity_ids = event_data.get("nodeSpawnEntityIds") or []
        if not entity_ids:
            entity_ids = [
                str(position.get("entityId"))
                for position in (event_data.get("nodeSpawnPositions") or [])
                if isinstance(position, dict) and position.get("entityId")
            ]
        entity_ids = list(dict.fromkeys(str(entity_id) for entity_id in entity_ids))
        if node_count <= 0:
            return {"nodeCleanupStatus": "not_needed"}
        if not entity_ids:
            return {
                "nodeCleanupStatus": "untracked",
                "nodeCleanupCount": 0,
                "nodeCleanupUntracked": node_count,
            }

        removed = 0
        errors = []
        for entity_id in entity_ids:
            if not entity_id.isdigit():
                errors.append(f"Invalid saved entity ID: {entity_id}")
                continue
            try:
                result = await KothRconHelper.send_command(
                    server_data, f"debug.deleteentitybyid {entity_id}", 1
                )
                if result.get("success"):
                    removed += 1
                else:
                    errors.append(result.get("error") or f"Could not remove entity {entity_id}")
            except Exception as exc:
                errors.append(str(exc))

        untracked = max(0, node_count - len(entity_ids))
        if removed == node_count and not errors and not untracked:
            status = "removed"
        elif removed:
            status = "partial"
        else:
            status = "untracked" if untracked and not errors else "failed"
        result = {
            "nodeCleanupStatus": status,
            "nodeCleanupCount": removed,
            "nodeCleanupUntracked": untracked,
        }
        if errors:
            result["nodeCleanupError"] = "; ".join(errors[:3])
        return result

    def _start_timer(self, guild_id: str, server_id: str, ends_at: int) -> None:
        key = f"{guild_id}:{server_id}"
        old_task = self._timers.get(key)
        if old_task and not old_task.done():
            old_task.cancel()
        self._timers[key] = asyncio.create_task(
            self._timer_loop(guild_id, server_id, ends_at),
            name=f"snowroams-timer-{key}",
        )

    async def _timer_loop(self, guild_id: str, server_id: str, ends_at: int) -> None:
        key = f"{guild_id}:{server_id}"
        try:
            while True:
                remaining = int(ends_at) - int(time.time())
                if remaining <= 0:
                    break
                await asyncio.sleep(min(30, remaining))
            fresh = await get_guild_data(guild_id, True, False) or {}
            server_data = next(
                (s for s in fresh.get("servers", [])
                 if str(s.get("serverId")) == str(server_id)),
                None,
            )
            if server_data:
                await self._finish_event(guild_id, server_id, server_data, reason="time limit reached")
        except asyncio.CancelledError:
            raise
        finally:
            if self._timers.get(key) is asyncio.current_task():
                self._timers.pop(key, None)

    @commands.Cog.listener()
    async def on_ready(self) -> None:
        # Resume active event clocks after a bot restart.
        for guild in self.bot.guilds:
            try:
                guild_data = await get_guild_data(str(guild.id), True, False) or {}
                for server in guild_data.get("servers", []):
                    event_data = _event_for(server)
                    if event_data and event_data.get("active") and event_data.get("endsAt"):
                        self._start_timer(
                            str(guild.id),
                            str(server.get("serverId", "")),
                            int(event_data["endsAt"]),
                        )
            except Exception as exc:
                print(f"[Snowroams] Could not resume a timer for guild {guild.id}: {exc}")

    async def _finish_event(
        self,
        guild_id: str,
        server_id: str,
        server_data: dict,
        reason: str,
    ) -> dict:
        async with _lock_for(guild_id, server_id):
            fresh = await get_guild_data(guild_id, True, False) or {}
            server_index = next(
                (i for i, s in enumerate(fresh.get("servers", []))
                 if str(s.get("serverId")) == str(server_id)),
                -1,
            )
            if server_index < 0:
                return {"nodeCleanupStatus": "failed"}
            server_data = fresh["servers"][server_index]
            event_data = _event_for(server_data)
            if not event_data or not event_data.get("active"):
                return {"nodeCleanupStatus": "not_active"}

            participants = event_data.get("participants") or []
            scores: dict[str, int] = {}
            for participant in participants:
                clan = str(participant.get("clan") or "").strip()
                if clan:
                    scores[clan] = scores.get(clan, 0) + int(participant.get("kills", 0))
            best_score = max(scores.values(), default=0)
            leaders = [clan for clan, kills in scores.items() if kills == best_score]
            winner = leaders[0] if len(leaders) == 1 else None
            clans = sorted(scores, key=str.casefold)

            try:
                await _record_leaderboard(guild_id, server_id, clans, winner)
            except Exception as exc:
                print(f"[Snowroams] Leaderboard write failed: {exc}")
            await self._delete_zones(server_data, event_data.get("zoneNames") or [])
            node_cleanup = await self._delete_spawned_nodes(server_data, event_data)
            event_data.update(node_cleanup)

            result_lines = [
                f"**{clan}** — {scores[clan]} player kills"
                for clan in sorted(scores, key=lambda name: (-scores[name], name.casefold()))
            ]
            if winner:
                headline = f"🏆 **{winner} wins with {best_score} kills.**"
            elif leaders:
                headline = f"🤝 Tie: **{'**, **'.join(leaders)}** each had {best_score} kills."
            else:
                headline = "No team joined, so there is no winner."
            result_embed = discord.Embed(
                title="❄️ Snowroams ended",
                description=f"{headline}\n\n" + ("\n".join(result_lines) or "No team scores were recorded."),
                color=BRAND_CYAN,
                timestamp=datetime.now(timezone.utc),
            )
            result_embed.set_footer(text=f"Event {reason}; no players were teleported home.")
            channel_id = (event_data.get("setupData") or {}).get("announcementChannelId")
            guild = self.bot.get_guild(int(guild_id))
            channel = guild.get_channel(int(channel_id)) if guild and channel_id else None
            if channel:
                try:
                    await channel.send(embed=result_embed)
                except discord.HTTPException:
                    pass
            if not event_data.get("winMessageSent"):
                safe_winner = winner or "No winner (tie or no teams)"
                safe_winner = _safe_game_text(safe_winner, 48)
                try:
                    await KothRconHelper.announce(
                        server_data,
                        f'<color=#00FFFF><b>[SNOWROAMS]</b> Event ended. '
                        f'Winner: {safe_winner}. {reason}.</color>',
                    )
                except Exception as exc:
                    print(f"[Snowroams] In-game end announcement failed: {exc}")

            ended_at = int(time.time())
            event_data.update({"active": False, "stoppedAt": ended_at})
            await self._refresh_announcement(guild_id, event_data)
            event_data.update({
                "countdownActive": False,
                "stopReason": reason,
                "winner": winner,
                "finalScores": scores,
                "lastResults": {
                    "winner": winner,
                    "scores": scores,
                    "endedAt": ended_at,
                    "reason": reason,
                },
                "participants": [],
                "zoneNames": [],
                "winMessageSent": True,
            })
            server_data.setdefault("snowroamsEvents", {})[EVENT_KEY] = event_data
            fresh["servers"][server_index] = server_data
            await set_guild_data(guild_id, fresh, False)

            key = f"{guild_id}:{server_id}"
            task = self._timers.get(key)
            if task and task is not asyncio.current_task() and not task.done():
                task.cancel()
                self._timers.pop(key, None)
            return node_cleanup


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(SnowroamsCog(bot))
