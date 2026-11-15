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
    ):
        super().__init__(timeout=1800)
        self.bot = bot
        self.server_data = server_data
        self.guild_id = str(guild_id)
        self.owner_id = int(owner_id)
        self.gate_count = max(1, min(MAX_GATES, int(gate_count)))
        self.message: Optional[discord.Message] = None
        for index in range(self.gate_count):
            button = discord.ui.Button(
                label=f"Gate {index + 1}",
                style=discord.ButtonStyle.secondary,
                row=index // 4,
                custom_id=f"snowroams_spawn_{index + 1}",
            )
            button.callback = self._make_callback(index)
            self.add_item(button)

        node_button = discord.ui.Button(
            label="Set Node Center",
            emoji="⛏️",
            style=discord.ButtonStyle.primary,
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
                    response = "Node spawn center saved."
                else:
                    points[spawn_index] = point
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

    def _setup_embed(self, configured: int, node_ready: bool) -> discord.Embed:
        embed = discord.Embed(
            title="❄️ Snowroams Setup",
            description=(
                f"Capture all **{self.gate_count} gate/spawn points** by standing at each location "
                "in-game and clicking its button. Each point becomes a green, "
                "4-unit spherical no-build/no-damage zone if anti-camp zones are enabled at start.\n\n"
                "Set **Node Center** if you want event ore nodes; nodes are placed "
                "around that point, outside the spawn-zone radius."
            ),
            color=BRAND_CYAN,
        )
        embed.add_field(name="Gate points", value=f"{configured}/{self.gate_count}", inline=True)
        embed.add_field(name="Node center", value="✅ Set" if node_ready else "Optional", inline=True)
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
            gate_count=int(gate_count),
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
                    "Set a Node Center in the setup panel before spawning resource nodes.",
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
            await self._delete_zones(server_data, all_zone_names)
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
            spawned_node_positions: list[dict[str, float]] = []
            if node_amount and node_shortname and safe_node_center:
                spawn_points = spawn_coordinates
                placed_positions: list[tuple[float, float, float]] = []
                for index in range(int(node_amount)):
                    # Keep nodes outside the radius-4 no-PvP spawn bubbles and
                    # avoid stacking several resource entities at one point.
                    center = safe_node_center
                    position = None
                    for attempt in range(48):
                        angle = (index * 2.399963229728653) + attempt * 0.65
                        radius = 8.0 + 1.5 * (index // 12) + 0.5 * attempt
                        candidate = (
                            center["x"] + math.cos(angle) * radius,
                            center["y"],
                            center["z"] + math.sin(angle) * radius,
                        )
                        if any(
                            math.hypot(candidate[0] - gate["x"], candidate[2] - gate["z"]) < ZONE_RADIUS + 1
                            for gate in spawn_points
                        ):
                            continue
                        if any(
                            math.hypot(candidate[0] - prior[0], candidate[2] - prior[2]) < 4.5
                            for prior in placed_positions
                        ):
                            continue
                        position = candidate
                        break
                    if position is None:
                        node_errors += 1
                        continue
                    x, y, z = position
                    result = await KothRconHelper.send_command(
                        server_data,
                        f"entity.spawn {node_shortname} {x:.2f},{y:.2f},{z:.2f}",
                        1,
                    )
                    if result.get("success"):
                        spawned_nodes += 1
                        placed_positions.append(position)
                        spawned_node_positions.append({
                            "x": round(x, 2), "y": round(y, 2), "z": round(z, 2),
                        })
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
                "participants": [],
                "zoneNames": zone_names,
                "winMessageSent": False,
            })
            if not await _save_event(guild_id, str(server_data["serverId"]), event_data):
                await self._delete_zones(server_data, created_zones)
                await self._send_error(interaction, "The event could not be saved; protected zones were removed.")
                return

            self._start_timer(guild_id, str(server_data["serverId"]), int(event_data["endsAt"]))
            node_label = {"metal": "Metal", "sulfur": "Sulfur"}.get(node_type, "None")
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
                embed = discord.Embed(
                    title="❄️ Snowroams is live",
                    description=(
                        "The event started immediately. Join or rejoin with `/snowroams join`.\n"
                        f"It ends in **{duration_minutes} minutes**; the clan with the most "
                        "player kills wins."
                    ),
                    color=BRAND_CYAN,
                    timestamp=datetime.now(timezone.utc),
                )
                embed.add_field(name="Kit", value=discord.utils.escape_markdown(str(kit)), inline=True)
                embed.add_field(name="Kit grants per player", value=str(max_kit_uses), inline=True)
                embed.add_field(name="Gate count", value=str(gate_count), inline=True)
                embed.add_field(name="Team limit", value=str(team_limit) if team_limit else "Unlimited", inline=True)
                embed.add_field(name="Anti-camp zones", value="On" if anti_camp_zones else "Off", inline=True)
                embed.add_field(name="Resources", value=f"{node_amount} × {node_label}", inline=True)
                content = f"<@&{ping_role_id}>" if ping_role_id else None
                try:
                    await channel.send(content=content, embed=embed)
                except discord.HTTPException as exc:
                    print(f"[Snowroams] Discord start announcement failed: {exc}")

            note = f"Snowroams started for {duration_minutes} minutes."
            if node_errors:
                note += f" {spawned_nodes}/{node_amount} node commands were accepted."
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
        finish_result = await self._finish_event(
            str(interaction.guild_id), str(server_data["serverId"]), server_data,
            reason="stopped by staff",
        )
        if finish_result.get("nodeCleanupStatus") == "failed":
            stop_text = "Snowroams ended, but the node cleanup command failed."
        elif finish_result.get("nodeCleanupStatus") == "sent":
            stop_text = "Snowroams ended; the node cleanup command was sent."
        else:
            stop_text = "Snowroams ended; no Snowroams nodes needed cleanup."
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
        shortname = {"metal": "metal-ore", "sulfur": "sulfur-ore"}.get(
            str(event_data.get("nodeType", "")).lower()
        )
        if node_count <= 0 or not shortname:
            return {"nodeCleanupStatus": "not_needed"}
        command = f"entity.deleteentity {shortname} 800"
        try:
            result = await KothRconHelper.send_command(server_data, command, 1)
            if result.get("success"):
                return {
                    "nodeCleanupStatus": "sent",
                    "nodeCleanupCommand": command,
                    "nodeCleanupCount": node_count,
                }
            return {
                "nodeCleanupStatus": "failed",
                "nodeCleanupCommand": command,
                "nodeCleanupError": result.get("error") or "RCON did not accept the command",
            }
        except Exception as exc:
            return {
                "nodeCleanupStatus": "failed",
                "nodeCleanupCommand": command,
                "nodeCleanupError": str(exc),
            }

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
            if node_cleanup.get("nodeCleanupStatus") == "sent":
                cleanup_text = f"Cleanup command sent for {node_cleanup.get('nodeCleanupCount', 0)} event nodes."
            elif node_cleanup.get("nodeCleanupStatus") == "failed":
                cleanup_text = "Node cleanup command failed; staff should check the server console."
            else:
                cleanup_text = "No event nodes needed cleanup."
            result_embed.add_field(name="Node cleanup", value=cleanup_text, inline=False)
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

            event_data.update({
                "active": False,
                "countdownActive": False,
                "stoppedAt": int(time.time()),
                "stopReason": reason,
                "winner": winner,
                "finalScores": scores,
                "lastResults": {
                    "winner": winner,
                    "scores": scores,
                    "endedAt": int(time.time()),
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
