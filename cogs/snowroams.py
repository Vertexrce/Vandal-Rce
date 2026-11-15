"""Snowroams event cog for the Rust Console Edition Discord bot.

Load the existing Nuketown cog first; Snowroams reuses its RCON, database,
coordinate-listener, blacklist, and server-validation helpers.
"""

import asyncio
import re
import time
import traceback
from datetime import datetime, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from nuketown import (
    NuketownRconHelper,
    _db_get_gamertag,
    _resolve_channel,
    _server_autocomplete,
    _validate_server_and_rcon,
    format_time,
    get_guild_data,
    get_user_gamertag,
    is_user_event_blacklisted,
    is_user_server_blacklisted,
    logger,
    set_guild_data,
    state_manager,
)


EVENT_KEY = "snowroams"
SPAWN_COUNT = 12
COUNTDOWN_SECONDS = 180
DEFAULT_DURATION_MINUTES = 30
MAX_DURATION_MINUTES = 480

_db_locks: dict[str, asyncio.Lock] = {}


def _db_lock(guild_id: str, server_id: str) -> asyncio.Lock:
    key = f"{guild_id}:{server_id}"
    if key not in _db_locks:
        _db_locks[key] = asyncio.Lock()
    return _db_locks[key]


def _monitor_id(guild_id: str, server_id: str) -> str:
    return f"{guild_id}_{server_id}_snowroams_monitor"


def _zone_names(server_id: str) -> list[str]:
    safe_id = re.sub(r"[^A-Za-z0-9_-]", "", str(server_id))[-24:] or "server"
    return [f"snowroams_{safe_id}_{i + 1}" for i in range(SPAWN_COUNT)]


def _has_permission(interaction: discord.Interaction, server_data: dict) -> bool:
    roles = server_data.get("roles", {})
    allowed = {
        str(value)
        for key, value in roles.items()
        if key in ("adminRole", "modsRole", "ownerRole", "consoleAccessRole") and value
    }
    return (
        interaction.user.guild_permissions.administrator
        or any(str(role.id) in allowed for role in getattr(interaction.user, "roles", []))
    )


async def _persist(guild_id: str, server_id: str, event: dict) -> bool:
    async with _db_lock(guild_id, server_id):
        try:
            data = await get_guild_data(guild_id, True, False) or {"servers": []}
            index = next(
                (i for i, server in enumerate(data.get("servers", []))
                 if str(server.get("serverId")) == str(server_id)),
                -1,
            )
            if index < 0:
                return False
            data["servers"][index].setdefault("snowroamsEvents", {})[EVENT_KEY] = event
            await set_guild_data(guild_id, data, False)
            verified = await get_guild_data(guild_id, True, False) or {"servers": []}
            server = next(
                (item for item in verified.get("servers", [])
                 if str(item.get("serverId")) == str(server_id)),
                None,
            )
            saved = (server or {}).get("snowroamsEvents", {}).get(EVENT_KEY)
            return bool(saved and saved.get("createdAt") == event.get("createdAt"))
        except Exception as exc:
            logger.error(f"[Snowroams] Database save failed: {exc}")
            return False


def _command_failed(result: dict) -> bool:
    if not result.get("success"):
        return True
    text = str(result.get("result") or "").casefold()
    return any(value in text for value in (
        "unknown command", "invalid command", "not authorized",
        "permission denied", "could not find", "error:",
    ))


async def _create_safe_zones(server_data: dict, spawn_points: list) -> tuple[bool, list[str], str | None]:
    names = _zone_names(server_data.get("serverId", ""))
    created = []
    for index, spawn in enumerate(spawn_points):
        coords = (spawn or {}).get("coordinates")
        if not coords:
            return False, created, f"Spawn {index + 1} has no coordinates."
        name = names[index]
        result = await NuketownRconHelper.create_zone(server_data, name, coords, size=4)
        if _command_failed(result):
            return False, created, f"Could not create spawn safety zone {index + 1}."
        created.append(name)
        for prop, value in (
            ("color", '"(0,255,0)"'),
            ("radiationdamage", 0),
            ("allowbuilding", 0),
            ("allowbuildingdamage", 0),
            ("allowpvpdamage", 0),
        ):
            result = await NuketownRconHelper.edit_zone(server_data, name, prop, value)
            if _command_failed(result):
                return False, created, f"Could not configure safety zone {index + 1} ({prop})."
    return True, created, None


async def _delete_safe_zones(server_data: dict, event: dict) -> None:
    names = event.get("zoneNames") or _zone_names(server_data.get("serverId", ""))
    for name in names:
        try:
            await NuketownRconHelper.delete_zone(server_data, name)
        except Exception as exc:
            logger.error(f"[Snowroams] Could not delete zone {name}: {exc}")


def _node_positions(center: dict, amount: int) -> list[dict]:
    offsets = [(0, 0)]
    ring = 1
    while len(offsets) < amount:
        for dx in range(-ring, ring + 1):
            offsets.append((dx, -ring))
            if len(offsets) >= amount:
                break
        if len(offsets) < amount:
            for dz in range(-ring + 1, ring + 1):
                offsets.append((ring, dz))
                if len(offsets) >= amount:
                    break
        if len(offsets) < amount:
            for dx in range(ring - 1, -ring - 1, -1):
                offsets.append((dx, ring))
                if len(offsets) >= amount:
                    break
        if len(offsets) < amount:
            for dz in range(ring - 1, -ring, -1):
                offsets.append((-ring, dz))
                if len(offsets) >= amount:
                    break
        ring += 1
    return [
        {
            "x": round(float(center["x"]) + dx * 6, 2),
            "y": round(float(center["y"]), 2),
            "z": round(float(center["z"]) + dz * 6, 2),
        }
        for dx, dz in offsets[:amount]
    ]


async def _spawn_nodes(server_data: dict, event: dict) -> tuple[int, str | None]:
    setup = event.get("setupData", {})
    node_type = setup.get("nodeType")
    amount = int(setup.get("nodeAmount", 0) or 0)
    center = setup.get("nodeCoordinates")
    if node_type not in ("metal-ore", "sulfur-ore") or not center or amount < 1:
        return 0, "Resource-node setup is incomplete."
    count = 0
    for coords in _node_positions(center, amount):
        command = f"entity.spawn {node_type} {coords['x']},{coords['y']},{coords['z']}"
        try:
            result = await NuketownRconHelper.send_command(server_data, command, 2)
            if _command_failed(result):
                logger.error(f"[Snowroams] Node spawn failed at {coords}: {result}")
            else:
                count += 1
        except Exception as exc:
            logger.error(f"[Snowroams] Node spawn failed at {coords}: {exc}")
        await asyncio.sleep(0.25)
    if count == amount:
        return count, None
    return count, f"Spawned {count}/{amount} configured resource nodes."


async def _remove_participant_roles(guild: discord.Guild, event: dict) -> None:
    role_id = event.get("setupData", {}).get("participantRoleId")
    role = guild.get_role(int(role_id)) if role_id else None
    if not role:
        return
    for participant in event.get("participants", []):
        try:
            member_id = int(participant.get("discordId", 0))
            member = guild.get_member(member_id)
            if not member:
                try:
                    member = await guild.fetch_member(member_id)
                except discord.NotFound:
                    continue
            if role in member.roles:
                await member.remove_roles(role, reason="Snowroams event ended")
        except Exception as exc:
            logger.error(f"[Snowroams] Could not remove participant role: {exc}")


async def _end_event(
    guild: discord.Guild,
    server_data: dict,
    event: dict,
    message: str = "The Snowroams event has ended.",
) -> None:
    await _delete_safe_zones(server_data, event)
    await _remove_participant_roles(guild, event)
    event.update({
        "active": False,
        "countdownActive": False,
        "participants": [],
        "zoneNames": [],
        "stoppedAt": int(time.time()),
    })
    await _persist(str(guild.id), str(server_data.get("serverId", "")), event)
    try:
        await NuketownRconHelper.announce(
            server_data,
            f'<color=cyan><b><size=40>[SNOWROAMS]</size></b></color> <size=35>{message}</size>',
        )
    except Exception as exc:
        logger.error(f"[Snowroams] End announcement failed: {exc}")
    channel_id = event.get("embedChannelId")
    if channel_id:
        try:
            channel = await _resolve_channel(guild, int(channel_id))
            if channel:
                await channel.send(embed=discord.Embed(
                    title="❄️ Snowroams Ended",
                    description="The event ended; participants and temporary safe zones were cleared.",
                    color=0x00FFFF,
                    timestamp=datetime.now(timezone.utc),
                ))
        except Exception as exc:
            logger.error(f"[Snowroams] End Discord message failed: {exc}")


async def _event_monitor(guild: discord.Guild, server_data: dict, monitor_id: str) -> None:
    guild_id = str(guild.id)
    server_id = str(server_data.get("serverId", ""))
    try:
        while True:
            await asyncio.sleep(3)
            data = await get_guild_data(guild_id, True, False) or {"servers": []}
            server = next(
                (item for item in data.get("servers", [])
                 if str(item.get("serverId")) == server_id),
                None,
            )
            if not server:
                state_manager.remove_monitor(monitor_id)
                return
            for key in ("rcon_host", "rcon_port", "rcon_password"):
                if key in server_data:
                    server[key] = server_data[key]
            event = server.get("snowroamsEvents", {}).get(EVENT_KEY)
            if not event or not event.get("active"):
                state_manager.remove_monitor(monitor_id)
                return

            now = int(time.time())
            if event.get("countdownActive"):
                remaining = max(0, int(event.get("countdownEndsAt", now)) - now)
                event["countdownRemaining"] = remaining
                sent = event.setdefault("countdownStepsTriggered", [])
                for step in (180, 60, 30, 10):
                    if remaining <= step and step not in sent:
                        sent.append(step)
                        try:
                            await NuketownRconHelper.announce(
                                server,
                                f'<color=yellow><b><size=40>[SNOWROAMS]</size></b></color> '
                                f'<size=35>Event starting in {format_time(step)}!</size>',
                            )
                        except Exception:
                            pass
                if remaining > 0:
                    await _persist(guild_id, server_id, event)
                    continue

                event["countdownActive"] = False
                event["startedAt"] = now
                event["eventEndsAt"] = now + int(event.get("durationSeconds", 1800))
                event["resourcesSpawned"] = True
                await _persist(guild_id, server_id, event)
                spawned, error = await _spawn_nodes(server, event)
                event["nodesSpawned"] = spawned
                await _persist(guild_id, server_id, event)
                if error:
                    logger.error(f"[Snowroams] {error}")
                try:
                    await NuketownRconHelper.announce(
                        server,
                        '<color=cyan><b><size=40>[SNOWROAMS]</size></b></color> '
                        '<size=35>The Snowroams event has started!</size>',
                    )
                except Exception as exc:
                    logger.error(f"[Snowroams] Start announcement failed: {exc}")
                if event.get("embedChannelId"):
                    try:
                        channel = await _resolve_channel(guild, int(event["embedChannelId"]))
                        if channel:
                            text = (
                                f"Snowroams is live for **{event.get('durationMinutes', 30)} minutes**. "
                                f"Spawned **{spawned}/{event.get('setupData', {}).get('nodeAmount', 0)}** nodes."
                            )
                            if error:
                                text += f"\n\n⚠️ {error}"
                            await channel.send(embed=discord.Embed(
                                title="❄️ Snowroams Started",
                                description=text,
                                color=0x00FFFF,
                                timestamp=datetime.now(timezone.utc),
                            ))
                    except Exception as exc:
                        logger.error(f"[Snowroams] Start Discord message failed: {exc}")
                continue

            if int(event.get("eventEndsAt", 0) or 0) <= now:
                await _end_event(
                    guild, server, event,
                    "The Snowroams event duration has expired.",
                )
                state_manager.remove_monitor(monitor_id)
                return
    except asyncio.CancelledError:
        return
    except Exception as exc:
        logger.error(f"[Snowroams] Event monitor failed: {exc}")
        logger.error(traceback.format_exc())
        state_manager.remove_monitor(monitor_id)


def _start_monitor(guild: discord.Guild, server_data: dict) -> None:
    monitor_id = _monitor_id(str(guild.id), str(server_data.get("serverId", "")))
    task = asyncio.create_task(_event_monitor(guild, server_data, monitor_id))
    state_manager.add_monitor(monitor_id, {"task": task})


class SnowroamsSetupView(discord.ui.View):
    def __init__(self, server_data: dict, guild_id: str, event: dict, message_ref: list):
        super().__init__(timeout=1800)
        self.server_data = server_data
        self.guild_id = guild_id
        self.event = event
        self.message_ref = message_ref
        self.spawns = list(event.get("spawnPoints", []))
        self.spawns = (self.spawns + [None] * SPAWN_COUNT)[:SPAWN_COUNT]
        self.node_coords = event.get("setupData", {}).get("nodeCoordinates")
        self.cooldowns = {}
        self._refresh()

    def _refresh(self):
        self.clear_items()
        for index in range(SPAWN_COUNT):
            configured = bool(self.spawns[index])
            button = discord.ui.Button(
                label=f"Spawn {index + 1}" + (" ✅" if configured else ""),
                custom_id=f"snowroams_spawn_{index + 1}",
                emoji="✅" if configured else "📍",
                style=discord.ButtonStyle.success if configured else discord.ButtonStyle.secondary,
                disabled=configured,
                row=index // 4,
            )
            button.callback = self._spawn_callback(index)
            self.add_item(button)
        button = discord.ui.Button(
            label="Set Node Location" + (" ✅" if self.node_coords else ""),
            custom_id="snowroams_node_location",
            emoji="✅" if self.node_coords else "⛏️",
            style=discord.ButtonStyle.success if self.node_coords else discord.ButtonStyle.primary,
            disabled=bool(self.node_coords),
            row=3,
        )
        button.callback = self._node_callback
        self.add_item(button)

    def _spawn_callback(self, index: int):
        async def callback(interaction: discord.Interaction):
            await self._capture(interaction, index)
        return callback

    async def _node_callback(self, interaction: discord.Interaction):
        await self._capture(interaction, None)

    async def _capture(self, interaction: discord.Interaction, index: Optional[int]):
        if not _has_permission(interaction, self.server_data):
            await interaction.response.send_message("Only event staff can configure Snowroams.", ephemeral=True)
            return
        user_id = str(interaction.user.id)
        if time.time() * 1000 - self.cooldowns.get(user_id, 0) < 2500:
            await interaction.response.send_message("Please wait before another coordinate request.", ephemeral=True)
            return
        self.cooldowns[user_id] = time.time() * 1000
        server_id = str(self.server_data.get("serverId", ""))
        gamertag = await _db_get_gamertag(int(self.guild_id), interaction.user.id, server_id)
        if not gamertag:
            await interaction.response.send_message("Link your gamertag with `/link` first.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        target = f"Spawn {index + 1}" if index is not None else "node location"
        status = None
        try:
            status = await interaction.channel.send(
                embed=discord.Embed(description=f"⏳ Capturing {target} for `{gamertag}`…", color=0xFFFF00)
            )
        except Exception:
            pass
        try:
            coords = await asyncio.wait_for(
                NuketownRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            if index is None:
                self.node_coords = coords
                self.event.setdefault("setupData", {})["nodeCoordinates"] = coords
            else:
                self.spawns[index] = {
                    "spawnIndex": index,
                    "spawnNumber": index + 1,
                    "coordinates": coords,
                    "configuredAt": time.time() * 1000,
                }
            self.event["spawnPoints"] = self.spawns
            if not await _persist(self.guild_id, server_id, self.event):
                raise RuntimeError("Database did not confirm the coordinate save.")
            self._refresh()
            done = sum(bool(point) for point in self.spawns)
            description = (
                f"✅ {target} saved at ({coords['x']:.2f}, {coords['y']:.2f}, {coords['z']:.2f}).\n\n"
                f"Player spawns: **{done}/{SPAWN_COUNT}** • Node location: **{'✅' if self.node_coords else '❌'}**"
            )
            if status:
                await status.edit(embed=discord.Embed(description=description, color=0x00FF00))
            message = self.message_ref[0] if self.message_ref else None
            if message and done == SPAWN_COUNT and self.node_coords:
                self.stop()
                await message.edit(embed=discord.Embed(
                    title="✅ Snowroams Setup Complete",
                    description="All 12 player spawns and the resource-node location are saved. Use `/snowroams start`.",
                    color=0x00FF00,
                ), view=None)
            elif message:
                await message.edit(embed=discord.Embed(
                    title="❄️ Snowroams Setup",
                    description=description + "\n\nCapture the remaining positions with the buttons.",
                    color=0x00FFFF,
                ), view=self)
        except Exception as exc:
            logger.error(f"[Snowroams Setup] Coordinate capture failed: {exc}")
            if status:
                try:
                    await status.edit(embed=discord.Embed(description=f"❌ Could not save {target}: {exc}", color=0xFF0000))
                except Exception:
                    pass
            try:
                await interaction.followup.send(f"Could not save {target}: {exc}", ephemeral=True)
            except Exception:
                pass

    async def on_timeout(self):
        message = self.message_ref[0] if self.message_ref else None
        if message:
            try:
                await message.edit(
                    embed=discord.Embed(description="Setup timed out. Run `/snowroams setup` again.", color=0xFF0000),
                    view=None,
                )
            except Exception:
                pass


async def _setup_event(
    interaction: discord.Interaction,
    server: dict,
    channel: discord.TextChannel,
    node_type: str,
    amount: int,
    participant_role: Optional[discord.Role],
    ping_role: Optional[discord.Role],
):
    if not _has_permission(interaction, server):
        await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to set up Snowroams.", color=0xFF0000))
        return
    if server.get("snowroamsEvents", {}).get(EVENT_KEY):
        await interaction.edit_original_response(embed=discord.Embed(
            description="Snowroams is already configured. Use `/snowroams remove` before creating a new setup.",
            color=0xFF0000,
        ))
        return
    event = {
        "active": False,
        "countdownActive": False,
        "setupData": {
            "announcementChannelId": str(channel.id),
            "nodeType": node_type,
            "nodeAmount": int(amount),
            "participantRoleId": str(participant_role.id) if participant_role else None,
            "pingRoleId": str(ping_role.id) if ping_role else None,
        },
        "spawnPoints": [None] * SPAWN_COUNT,
        "participants": [],
        "createdAt": int(time.time()),
        "createdBy": str(interaction.user.id),
        "embedChannelId": str(channel.id),
    }
    if not await _persist(str(interaction.guild_id), str(server.get("serverId")), event):
        await interaction.edit_original_response(embed=discord.Embed(description="Could not save Snowroams setup.", color=0xFF0000))
        return
    title = "Metal Node" if node_type == "metal-ore" else "Sulfur Node"
    embed = discord.Embed(
        title="❄️ Snowroams — Setup",
        description=(
            "Capture 12 player spawn positions and one resource-node location. "
            "The spawn zones will be green spheres, size 4, with building and PvP disabled."
        ),
        color=0x00FFFF,
    )
    embed.add_field(name="Resource", value=title, inline=True)
    embed.add_field(name="Amount", value=str(amount), inline=True)
    embed.add_field(name="Announcement Channel", value=channel.mention, inline=True)
    embed.add_field(name="Progress", value=f"Player spawns: 0/{SPAWN_COUNT} • Node location: ❌", inline=False)
    ref = [None]
    view = SnowroamsSetupView(server, str(interaction.guild_id), event, ref)
    ref[0] = await interaction.edit_original_response(embed=embed, view=view)


async def _start_event(
    interaction: discord.Interaction,
    server: dict,
    duration: int,
    kit: str,
    kit_limit: int,
):
    if not _has_permission(interaction, server):
        await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to start Snowroams.", color=0xFF0000))
        return
    event = server.get("snowroamsEvents", {}).get(EVENT_KEY)
    if not event:
        await interaction.edit_original_response(embed=discord.Embed(description="Run `/snowroams setup` first.", color=0xFF0000))
        return
    spawns = event.get("spawnPoints", [])
    if len(spawns) != SPAWN_COUNT or any(not point for point in spawns):
        await interaction.edit_original_response(embed=discord.Embed(description="Configure all 12 spawns first.", color=0xFF0000))
        return
    if not event.get("setupData", {}).get("nodeCoordinates"):
        await interaction.edit_original_response(embed=discord.Embed(description="Configure the node location first.", color=0xFF0000))
        return
    if event.get("active"):
        await interaction.edit_original_response(embed=discord.Embed(description="Snowroams is already active.", color=0xFF0000))
        return
    ok, names, error = await _create_safe_zones(server, spawns)
    if not ok:
        for name in names:
            try:
                await NuketownRconHelper.delete_zone(server, name)
            except Exception:
                pass
        await interaction.edit_original_response(embed=discord.Embed(
            title="❌ Could Not Create Spawn Zones",
            description=f"{error}\n\nSnowroams was not started.",
            color=0xFF0000,
        ))
        return
    now = int(time.time())
    event.update({
        "active": True,
        "countdownActive": True,
        "countdownEndsAt": now + COUNTDOWN_SECONDS,
        "countdownRemaining": COUNTDOWN_SECONDS,
        "countdownStepsTriggered": [],
        "durationMinutes": int(duration),
        "durationSeconds": int(duration) * 60,
        "eventEndsAt": None,
        "startedAt": None,
        "startedBy": str(interaction.user.id),
        "kit": kit,
        "kitLimit": int(kit_limit),
        "participants": [],
        "zoneNames": names,
        "resourcesSpawned": False,
        "nodesSpawned": 0,
    })
    if not await _persist(str(interaction.guild_id), str(server.get("serverId")), event):
        for name in names:
            try:
                await NuketownRconHelper.delete_zone(server, name)
            except Exception:
                pass
        await interaction.edit_original_response(embed=discord.Embed(description="Could not save event state; temporary zones were removed.", color=0xFF0000))
        return
    channel_id = event.get("embedChannelId")
    if channel_id:
        try:
            channel = await _resolve_channel(interaction.guild, int(channel_id))
            if channel:
                ping_id = event.get("setupData", {}).get("pingRoleId")
                await channel.send(
                    content=f"<@&{ping_id}>" if ping_id else None,
                    embed=discord.Embed(
                        title="❄️ Snowroams Starting",
                        description=(
                            f"Starts in **{format_time(COUNTDOWN_SECONDS)}**. One round, **{duration} minutes**, "
                            f"kit **{kit}** ({kit_limit} grants per player). No minimum team count."
                        ),
                        color=0x00FFFF,
                    ),
                )
        except Exception as exc:
            logger.error(f"[Snowroams] Start Discord message failed: {exc}")
    try:
        await NuketownRconHelper.announce(
            server,
            f'<color=yellow><b><size=40>[SNOWROAMS]</size></b></color> '
            f'<size=35>Snowroams begins in {format_time(COUNTDOWN_SECONDS)}! Use /snowroams join.</size>',
        )
    except Exception as exc:
        logger.error(f"[Snowroams] Countdown announcement failed: {exc}")
    _start_monitor(interaction.guild, server)
    await interaction.edit_original_response(embed=discord.Embed(
        title="❄️ Snowroams Countdown Started",
        description=(
            f"Duration: **{duration} minutes** • Kit: **{kit}** • Kit grants: **{kit_limit}**\n"
            f"One round • 12 safe spawn zones • no gates or minimum teams."
        ),
        color=0x00FF00,
    ))


async def _join_event(interaction: discord.Interaction, server: dict):
    guild_id = str(interaction.guild_id)
    server_id = str(server.get("serverId", ""))
    user_id = str(interaction.user.id)
    if is_user_event_blacklisted(interaction.user.roles, server) or is_user_server_blacklisted(interaction.user.roles, server):
        await interaction.edit_original_response(embed=discord.Embed(description="You are not allowed to join this server's events.", color=0xFF0000))
        return
    gamertag = get_user_gamertag(server, user_id) or await _db_get_gamertag(
        int(guild_id), int(user_id), server_id
    )
    if not gamertag:
        await interaction.edit_original_response(embed=discord.Embed(description="Link your gamertag with `/link` first.", color=0xFF0000))
        return
    async with state_manager.get_join_lock(server_id):
        data = await get_guild_data(guild_id, True, False) or {"servers": []}
        index = next(
            (i for i, item in enumerate(data.get("servers", []))
             if str(item.get("serverId")) == server_id),
            -1,
        )
        if index < 0:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found.", color=0xFF0000))
            return
        event = data["servers"][index].get("snowroamsEvents", {}).get(EVENT_KEY)
        if not event or not event.get("active"):
            await interaction.edit_original_response(embed=discord.Embed(description="Snowroams is not open.", color=0xFF0000))
            return
        participants = event.setdefault("participants", [])
        participant = next(
            (p for p in participants
             if str(p.get("discordId")) == user_id
             or str(p.get("gamertag", "")).casefold() == gamertag.casefold()),
            None,
        )
        if participant and not participant.get("isDead", False):
            await interaction.edit_original_response(embed=discord.Embed(description="You're already alive in Snowroams. Rejoin after you die and respawn.", color=0xFF0000))
            return
        if not participant and not event.get("countdownActive"):
            await interaction.edit_original_response(embed=discord.Embed(description="New participants can join during the countdown; live rejoining is for eliminated participants.", color=0xFF0000))
            return
        kit_limit = int(event.get("kitLimit", 1))
        grants = int((participant or {}).get("kitGrants", 0))
        if grants >= kit_limit:
            await interaction.edit_original_response(embed=discord.Embed(description=f"You used all {kit_limit} kit grants for this event.", color=0xFF0000))
            return
        if participant:
            spawn_index = int(participant.get("assignedSpawn", 0)) % SPAWN_COUNT
        else:
            occupied = {int(p.get("assignedSpawn", -1)) for p in participants}
            spawn_index = next((i for i in range(SPAWN_COUNT) if i not in occupied), len(participants) % SPAWN_COUNT)
        spawn = event.get("spawnPoints", [])[spawn_index]
        coords = (spawn or {}).get("coordinates")
        if not coords:
            await interaction.edit_original_response(embed=discord.Embed(description="Assigned spawn is not configured.", color=0xFF0000))
            return

        # No kill or forced respawn: the player must be alive and online already.
        teleport = await NuketownRconHelper.teleport_player(server, gamertag, coords)
        if not teleport.get("success"):
            await interaction.edit_original_response(embed=discord.Embed(
                title="❌ Join Failed",
                description=f"Be alive and online, then try `/snowroams join` again. {teleport.get('error', '')}",
                color=0xFF0000,
            ))
            return
        kit_result = await NuketownRconHelper.give_kit(server, gamertag, event.get("kit", "KOTH"))
        if not kit_result.get("success"):
            await interaction.edit_original_response(embed=discord.Embed(description="Teleported, but the kit was not confirmed. Ask an event admin.", color=0xE67E22))
            return
        if participant is None:
            participant = {
                "discordId": user_id,
                "gamertag": gamertag,
                "assignedSpawn": spawn_index,
                "isDead": False,
                "deaths": 0,
                "kills": 0,
                "kitGrants": 0,
                "joinedAt": time.time() * 1000,
            }
            participants.append(participant)
        participant["isDead"] = False
        participant["kitGrants"] = grants + 1
        participant["lastRejoinedAt"] = time.time() * 1000
        data["servers"][index]["snowroamsEvents"][EVENT_KEY] = event
        await set_guild_data(guild_id, data, False)
        role_id = event.get("setupData", {}).get("participantRoleId")
        if role_id:
            try:
                role = interaction.guild.get_role(int(role_id))
                if role:
                    await interaction.user.add_roles(role, reason="Joined Snowroams")
            except Exception as exc:
                logger.error(f"[Snowroams] Could not assign participant role: {exc}")
        await interaction.edit_original_response(embed=discord.Embed(
            title="❄️ Joined Snowroams",
            description=f"Spawn {spawn_index + 1} • Kit grants used: {participant['kitGrants']}/{kit_limit}.",
            color=0x00FF00,
        ))


class SnowroamsCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.snowroams.error(self._on_error)

    snowroams = app_commands.Group(
        name="snowroams",
        description="Set up and run Snowroams events",
        guild_only=True,
    )

    @snowroams.command(name="setup", description="Configure the 12 spawns and resource nodes")
    @app_commands.describe(
        server="Server to configure",
        announcement_channel="Channel for event announcements",
        node_type="Resource node to spawn",
        node_amount="Number of nodes to spawn",
        participant_role="Optional participant role removed when the event ends",
        ping_role="Optional role pinged when the event starts",
    )
    @app_commands.choices(node_type=[
        app_commands.Choice(name="Metal Node", value="metal-ore"),
        app_commands.Choice(name="Sulfur Node", value="sulfur-ore"),
    ])
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_setup(
        self,
        interaction: discord.Interaction,
        server: str,
        announcement_channel: discord.TextChannel,
        node_type: app_commands.Choice[str],
        node_amount: app_commands.Range[int, 1, 50] = 5,
        participant_role: Optional[discord.Role] = None,
        ping_role: Optional[discord.Role] = None,
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server)
        if result:
            await _setup_event(
                interaction, result["server"], announcement_channel,
                node_type.value, node_amount, participant_role, ping_role,
            )

    @snowroams.command(name="start", description="Start a single-round Snowroams event")
    @app_commands.describe(
        server="Server to start the event on",
        duration_minutes="Live event duration (1–480 minutes)",
        kit="Kit given to each participant",
        kit_limit="Maximum kit grants per player, including the first",
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_start(
        self,
        interaction: discord.Interaction,
        server: str,
        duration_minutes: app_commands.Range[int, 1, MAX_DURATION_MINUTES] = DEFAULT_DURATION_MINUTES,
        kit: str = "KOTH",
        kit_limit: app_commands.Range[int, 1, 20] = 3,
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if result:
            await _start_event(interaction, result["server"], duration_minutes, kit, kit_limit)

    @snowroams.command(name="join", description="Join Snowroams or rejoin after respawning")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_join(self, interaction: discord.Interaction, server: str):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server, verify_rcon=False)
        if result:
            await _join_event(interaction, result["server"])

    @snowroams.command(name="view", description="View Snowroams setup and status")
    @app_commands.describe(server="Server to view")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_view(self, interaction: discord.Interaction, server: str):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server, verify_rcon=False)
        if not result:
            return
        event = result["server"].get("snowroamsEvents", {}).get(EVENT_KEY)
        if not event:
            await interaction.edit_original_response(embed=discord.Embed(description="No Snowroams setup exists.", color=0xFF0000))
            return
        setup = event.get("setupData", {})
        node = "Metal Node" if setup.get("nodeType") == "metal-ore" else "Sulfur Node"
        status = "Countdown" if event.get("countdownActive") else ("Live" if event.get("active") else "Inactive")
        embed = discord.Embed(title=f"❄️ Snowroams — {server}", color=0x00FFFF)
        embed.add_field(name="Status", value=status, inline=True)
        embed.add_field(name="Format", value="One round • no gates", inline=True)
        embed.add_field(name="Duration", value=f"{event.get('durationMinutes', '—')} minutes", inline=True)
        embed.add_field(name="Player spawns", value=f"{sum(bool(p) for p in event.get('spawnPoints', []))}/{SPAWN_COUNT}", inline=True)
        embed.add_field(name="Safe zones", value="Green spheres • size 4 • no building/PvP", inline=True)
        embed.add_field(name="Nodes", value=f"{node} × {setup.get('nodeAmount', 0)}", inline=True)
        embed.add_field(name="Kit", value=f"{event.get('kit', '—')} • {event.get('kitLimit', '—')} grants", inline=True)
        embed.add_field(name="Participants", value=str(len(event.get("participants", []))), inline=True)
        if event.get("countdownActive"):
            embed.add_field(name="Countdown", value=f"{format_time(max(0, int(event.get('countdownEndsAt', 0)) - int(time.time())))} remaining", inline=True)
        elif event.get("eventEndsAt"):
            embed.add_field(name="Time remaining", value=format_time(max(0, int(event["eventEndsAt"]) - int(time.time()))), inline=True)
        await interaction.edit_original_response(embed=embed)

    @snowroams.command(name="stop", description="Stop the active Snowroams event")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_stop(self, interaction: discord.Interaction, server: str):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        server_data = result["server"]
        event = server_data.get("snowroamsEvents", {}).get(EVENT_KEY)
        if not _has_permission(interaction, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to stop Snowroams.", color=0xFF0000))
            return
        if not event or not event.get("active"):
            await interaction.edit_original_response(embed=discord.Embed(description="Snowroams is not active.", color=0xFF0000))
            return
        await _end_event(interaction.guild, server_data, event, "The Snowroams event was stopped by an admin.")
        state_manager.remove_monitor(_monitor_id(str(interaction.guild_id), str(server_data.get("serverId", ""))))
        await interaction.edit_original_response(embed=discord.Embed(title="❄️ Snowroams Stopped", description="Participants and temporary zones were cleared.", color=0x00FF00))

    @snowroams.command(name="remove", description="Remove the saved Snowroams setup")
    @app_commands.describe(server="Server to remove the event from")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_remove(self, interaction: discord.Interaction, server: str):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server, verify_rcon=False)
        if not result:
            return
        server_data = result["server"]
        event = server_data.get("snowroamsEvents", {}).get(EVENT_KEY)
        if not _has_permission(interaction, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to remove Snowroams.", color=0xFF0000))
            return
        if not event:
            await interaction.edit_original_response(embed=discord.Embed(description="No Snowroams setup exists.", color=0xFF0000))
            return
        if event.get("active"):
            await interaction.edit_original_response(embed=discord.Embed(description="Stop the active event before removing its setup.", color=0xFF0000))
            return
        await _delete_safe_zones(server_data, event)
        data = await get_guild_data(str(interaction.guild_id), True, False) or {"servers": []}
        index = next(
            (i for i, item in enumerate(data.get("servers", []))
             if str(item.get("serverId")) == str(server_data.get("serverId"))),
            -1,
        )
        if index < 0:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found.", color=0xFF0000))
            return
        data["servers"][index].setdefault("snowroamsEvents", {}).pop(EVENT_KEY, None)
        await set_guild_data(str(interaction.guild_id), data, False)
        await interaction.edit_original_response(embed=discord.Embed(title="❄️ Snowroams Removed", description="Saved setup removed.", color=0x00FF00))

    async def _on_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        logger.error(f"[Snowroams Command Error] {error}")
        logger.error(traceback.format_exc())
        try:
            embed = discord.Embed(description=f"An unexpected Snowroams error occurred: {error}", color=0xFF0000)
            if interaction.response.is_done():
                await interaction.edit_original_response(embed=embed)
            else:
                await interaction.response.send_message(embed=embed, ephemeral=True)
        except Exception:
            pass


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(SnowroamsCog(bot))
    logger.log("[Snowroams] Cog loaded successfully")
