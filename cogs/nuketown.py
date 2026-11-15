# nuketown.py - Complete Nuketown cog (single file)
# ===================================================
# Load with:  await bot.load_extension("nuketown")
# or:         await bot.add_cog(NuketownCog(bot))
# ===================================================

# ---------------------------------------------------------------------------
# IMPORTS
# ---------------------------------------------------------------------------
import asyncio
import json
import re
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import discord
from discord import app_commands
from discord.ext import commands

# ---------------------------------------------------------------------------
# EXTERNAL STUBS — implement these three modules alongside this file
# ---------------------------------------------------------------------------
import aiosqlite
from helpers.database import get_guild_data, set_guild_data
from helpers.rcon import register_console_listener, is_nitrado_rce_mode
from helpers.whos_online import is_player_online, get_online_players, get_sleeping_players
from db import DB_PATH as _GS_DB_PATH
# Note: game_servers is imported lazily inside functions to avoid circular imports.

# ---------------------------------------------------------------------------
# CONSTANTS
# ---------------------------------------------------------------------------
NUKETOWN_EVENT_NAME        = 'nuketown'
NUKETOWN_LOOT_TIME_SECONDS = 120   # 2 minutes loot time
NUKETOWN_COUNTDOWN_SECONDS = 180   # 3 minutes countdown
NUKETOWN_GATE_OPEN_SECONDS = 5     # Doors stay open for 5 seconds each round
TOTAL_SPAWNS               = 2     # Always 2 spawn points
MAX_CONCURRENT_EVENTS      = 3     # Slots 1-3 supported


def _event_key(event_number: int) -> str:
    """Convert a slot number (1-3) to the DB key, e.g. 'nuketown_1'."""
    return f"nuketown_{event_number}"


def _event_display(event_number: int) -> str:
    """Human-readable display name shown in game and Discord, e.g. 'NUKETOWN Bo3 #1'."""
    return f"NUKETOWN Bo3 #{event_number}"


def _event_number_from_key(event_key: str) -> int:
    """Extract the slot number from an event key, defaulting to 1."""
    try:
        return int(event_key.split('_')[-1])
    except (ValueError, IndexError):
        return 1


# ===========================================================================
# LOGGER
# ===========================================================================

def _setup_logger():
    log_file_path = Path(__file__).parent / 'nuketownlogs.txt'
    if not log_file_path.exists():
        log_file_path.write_text(
            f"Nuketown Debug Log Initialized - {datetime.now().isoformat()}\n"
            "=====================================\n\n",
            encoding='utf-8'
        )

    class _Logger:
        def __init__(self, path: Path):
            self.path = path

        def _fmt(self, args):
            parts = []
            for a in args:
                if isinstance(a, (dict, list)):
                    parts.append(json.dumps(a, indent=2, default=str))
                else:
                    parts.append(str(a))
            return ' '.join(parts)

        def _write(self, level: str, msg: str):
            ts = datetime.now().isoformat()
            try:
                with open(self.path, 'a', encoding='utf-8') as f:
                    f.write(f"[{ts}] {level}: {msg}\n")
            except Exception as e:
                print(f"Failed to write log: {e}")

        def log(self, *args):
            m = self._fmt(args); print(m); self._write('LOG', m)

        def error(self, *args):
            m = self._fmt(args); print(f"ERROR: {m}"); self._write('ERROR', m)

        def warn(self, *args):
            m = self._fmt(args); print(f"WARN: {m}"); self._write('WARN', m)

    return _Logger(log_file_path)


logger = _setup_logger()


# ===========================================================================
# STATE MANAGER
# ===========================================================================

class NuketownStateManager:
    def __init__(self):
        self.events: Dict[str, Any] = {}
        self.monitors: Dict[str, Any] = {}
        self.coordinate_requests: Dict[str, Dict[str, Any]] = {}
        self.coordinate_locks: Dict[str, set] = {}
        self.processing_lock = asyncio.Lock()
        self.global_cooldowns: Dict[str, float] = {}
        self.join_queues: Dict[str, list] = {}
        self.join_locks: Dict[str, asyncio.Lock] = {}
        self.monitor_debug_info: Dict[str, Any] = {}
        self.state_snapshots: Dict[str, Any] = {}
        self.conflict_resolution: Dict[str, Any] = {}
        self.participant_registry: Dict[str, Any] = {}
        self.offline_monitoring_stats: Dict[str, Any] = {}
        self.player_online_cache: Dict[str, Dict[str, Any]] = {}
        self.respawn_listeners: Dict[str, Dict[str, Any]] = {}
        # In-memory spawn claims — guards against stale DB cache under
        # rapid concurrent joins.  Key: "{server_id}:{event_key}" → set of spawn indices
        self.claimed_spawns: Dict[str, set] = {}

    # ---- coordinate requests ----

    def is_coordinate_request_pending(self, server_id: str, gamertag: str) -> bool:
        return gamertag.lower().strip() in self.coordinate_requests.get(server_id, {})

    def add_coordinate_request(self, server_id: str, gamertag: str, request: dict) -> None:
        if server_id not in self.coordinate_requests:
            self.coordinate_requests[server_id] = {}
        if server_id not in self.coordinate_locks:
            self.coordinate_locks[server_id] = set()
        server_requests = self.coordinate_requests[server_id]
        server_locks = self.coordinate_locks[server_id]
        normalized = gamertag.lower().strip()
        if normalized in server_locks:
            logger.warn(f"[State Manager] Coordinate request already pending for {gamertag} on server {server_id}")
            existing = server_requests.get(normalized)
            if existing:
                fut = existing.get('future')
                if fut and not fut.done():
                    fut.set_exception(Exception('Replaced by newer request'))
        server_locks.add(normalized)
        server_requests[normalized] = {
            **request,
            'gamertag': normalized,
            'originalGamertag': gamertag,
            'requestId': f"{int(time.time() * 1000)}_{id(request)}",
            'createdAt': time.time() * 1000
        }
        logger.log(f"[State Manager] Added coordinate request for {gamertag} on server {server_id}")

    def get_coordinate_request(self, server_id: str, gamertag: str) -> Optional[dict]:
        return self.coordinate_requests.get(server_id, {}).get(gamertag.lower().strip())

    def remove_coordinate_request(self, server_id: str, gamertag: str) -> bool:
        server_requests = self.coordinate_requests.get(server_id)
        server_locks = self.coordinate_locks.get(server_id)
        if not server_requests and not server_locks:
            return False
        normalized = gamertag.lower().strip()
        removed = False
        if server_requests and normalized in server_requests:
            del server_requests[normalized]
            removed = True
        if server_locks:
            server_locks.discard(normalized)
        if removed:
            logger.log(f"[State Manager] Removed coordinate request for {gamertag} on server {server_id}")
        if server_requests is not None and len(server_requests) == 0:
            self.coordinate_requests.pop(server_id, None)
        if server_locks is not None and len(server_locks) == 0:
            self.coordinate_locks.pop(server_id, None)
        return removed

    def get_all_coordinate_requests(self, server_id: str) -> dict:
        return self.coordinate_requests.get(server_id, {})

    def process_coordinate_response(self, server_id: str, gamertag: str, coordinates: dict) -> bool:
        server_requests = self.coordinate_requests.get(server_id, {})
        if not server_requests:
            return False
        normalized = gamertag.lower().strip()
        request = server_requests.get(normalized)
        if not request:
            for req_gamertag, req_obj in server_requests.items():
                if self.gamertags_are_similar(normalized, req_gamertag):
                    logger.log(f"[State Manager] Found similar match: {req_gamertag} ≈ {normalized}")
                    return self.process_coordinate_response(server_id, req_obj.get('originalGamertag', req_gamertag), coordinates)
            return False
        x, y, z = coordinates.get('x'), coordinates.get('y'), coordinates.get('z')
        if (isinstance(x, (int, float)) and isinstance(y, (int, float)) and isinstance(z, (int, float))
                and x == x and y == y and z == z):
            timeout_task = request.get('timeout_task')
            if timeout_task and not timeout_task.done():
                timeout_task.cancel()
            fut = request.get('future')
            if fut and not fut.done():
                fut.set_result(coordinates)
            self.remove_coordinate_request(server_id, gamertag)
            return True
        else:
            fut = request.get('future')
            if fut and not fut.done():
                fut.set_exception(Exception('Invalid coordinates received'))
            self.remove_coordinate_request(server_id, gamertag)
            return False

    def clear_coordinate_requests(self, server_id: str) -> None:
        server_requests = self.coordinate_requests.get(server_id, {})
        for gt, request in server_requests.items():
            t = request.get('timeout_task')
            if t and not t.done():
                t.cancel()
            fut = request.get('future')
            if fut and not fut.done():
                fut.set_exception(Exception(f"Coordinate requests cleared for server {server_id}"))
        self.coordinate_requests.pop(server_id, None)
        self.coordinate_locks.pop(server_id, None)
        logger.log(f"[State Manager] Cleared all coordinate requests for server {server_id}")

    # ---- respawn listeners ----

    def add_respawn_listener(self, server_id: str, listener: dict) -> None:
        if server_id not in self.respawn_listeners:
            self.respawn_listeners[server_id] = {}
        server_listeners = self.respawn_listeners[server_id]
        normalized = listener['gamertag'].lower().strip()
        if normalized in server_listeners:
            existing_fut = server_listeners[normalized].get('future')
            if existing_fut and not existing_fut.done():
                existing_fut.set_result(False)
        if 'createdAt' not in listener:
            listener['createdAt'] = time.time() * 1000
        server_listeners[normalized] = listener

    def remove_respawn_listener(self, server_id: str, gamertag: str) -> bool:
        server_listeners = self.respawn_listeners.get(server_id)
        if not server_listeners:
            return False
        normalized = gamertag.lower().strip()
        if normalized in server_listeners:
            del server_listeners[normalized]
            if not server_listeners:
                del self.respawn_listeners[server_id]
            return True
        return False

    def handle_player_respawn(self, server_id: str, message: str) -> bool:
        """Resolve a pending join only when that player's respawn is in the console stream."""
        server_listeners = self.respawn_listeners.get(server_id, {})
        if not server_listeners:
            return False

        raw_message = str(message or '').strip()
        lower_message = raw_message.lower()
        is_respawn = any(
            phrase in lower_message
            for phrase in ('has entered the game', 'joined the game', 'connected', 'respawned', 'has spawned', ' spawned')
        )
        if not is_respawn:
            return False

        normalized_message = self.extract_base_gamertag(raw_message)
        for matched_key, listener in list(server_listeners.items()):
            expected = self.extract_base_gamertag(matched_key)
            if not expected:
                continue
            name_pattern = r'(?<!\w)' + re.escape(expected) + r'(?!\w)'
            if not re.search(name_pattern, normalized_message):
                continue
            try:
                fut = listener.get('future')
                if fut and not fut.done():
                    fut.set_result(True)
            except Exception as e:
                logger.error(f"[State Manager] Error resolving respawn listener for {matched_key}: {e}")
            self.remove_respawn_listener(server_id, matched_key)
            logger.log(f"[Nuketown Join] Respawn confirmed for {matched_key}")
            return True
        return False

    def clear_respawn_listeners(self, server_id: str) -> None:
        server_listeners = self.respawn_listeners.get(server_id, {})
        for gt, listener in server_listeners.items():
            try:
                fut = listener.get('future')
                if fut and not fut.done():
                    fut.set_result(False)
            except Exception as e:
                logger.error(f"[State Manager] Error resolving respawn listener during cleanup: {e}")
        self.respawn_listeners.pop(server_id, None)

    # ---- gamertag matching ----

    def gamertags_are_similar(self, tag1: str, tag2: str) -> bool:
        if tag1 == tag2:
            return True
        clean1 = self.extract_base_gamertag(tag1)
        clean2 = self.extract_base_gamertag(tag2)
        if clean1 == clean2:
            return True
        if clean1 in clean2 or clean2 in clean1:
            if abs(len(clean1) - len(clean2)) <= 2:
                return True
        if abs(len(clean1) - len(clean2)) <= 2:
            dist = self.calculate_edit_distance(clean1, clean2)
            ml = max(len(clean1), len(clean2))
            if ml > 0 and (ml - dist) / ml >= 0.8:
                return True
        return False

    def extract_base_gamertag(self, gamertag: str) -> str:
        clean = gamertag.lower().strip()
        # Replace platform/ID tags with a space so adjacent words do not merge.
        clean = re.sub(r'\s*\[[^\]]+\]\s*', ' ', clean).strip()
        clean = re.sub(r'\s*\([^)]+\)\s*', '', clean).strip()
        clean = re.sub(r'^\*\s*log:\s*', '', clean)
        clean = re.sub(r'["\']', '', clean)
        clean = re.sub(r'\s+', ' ', clean).strip()
        return clean

    def calculate_edit_distance(self, str1: str, str2: str) -> int:
        matrix = [[0] * (len(str1) + 1) for _ in range(len(str2) + 1)]
        for i in range(len(str1) + 1):
            matrix[0][i] = i
        for j in range(len(str2) + 1):
            matrix[j][0] = j
        for j in range(1, len(str2) + 1):
            for i in range(1, len(str1) + 1):
                ind = 0 if str1[i - 1] == str2[j - 1] else 1
                matrix[j][i] = min(matrix[j][i - 1] + 1, matrix[j - 1][i] + 1, matrix[j - 1][i - 1] + ind)
        return matrix[len(str2)][len(str1)]

    # ---- monitors ----

    def add_monitor(self, monitor_id: str, monitor: dict) -> None:
        if monitor_id in self.monitors:
            logger.warn(f"[State Manager] Replacing existing monitor: {monitor_id}")
            self.remove_monitor(monitor_id)
        task = monitor.get('task')
        self.monitor_debug_info[monitor_id] = {
            'createdAt': time.time(),
            'type': 'task' if task else 'other',
            'hasCleanup': 'cleanup' in monitor,
            'monitorId': monitor_id,
        }
        self.monitors[monitor_id] = monitor

    def get_monitor(self, monitor_id: str) -> Optional[dict]:
        return self.monitors.get(monitor_id)

    def remove_monitor(self, monitor_id: str) -> None:
        monitor = self.monitors.get(monitor_id)
        if monitor:
            task = monitor.get('task')
            if task and not task.done():
                task.cancel()
            cleanup = monitor.get('cleanup')
            if cleanup:
                try:
                    cleanup()
                except Exception as e:
                    logger.error(f"[State Manager] Error in cleanup for {monitor_id}: {e}")
            del self.monitors[monitor_id]
            self.monitor_debug_info.pop(monitor_id, None)

    def stop_event_monitors(self, guild_id: str, server_id: str) -> None:
        monitors_to_stop = [
            mid for mid in list(self.monitors.keys())
            if (f"{guild_id}_{server_id}_" in mid
                or f"{guild_id}_main_{server_id}" in mid
                or f"{guild_id}_{server_id}_countdown" in mid
                or f"{guild_id}_{server_id}_death_listener" in mid
                or f"{guild_id}_{server_id}_offline_monitor" in mid)
            and '_interval' not in mid
        ]
        for mid in monitors_to_stop:
            self.remove_monitor(mid)
        self.clear_coordinate_requests(server_id)
        self.clear_respawn_listeners(server_id)

    def get_all_monitors(self) -> dict:
        return {
            mid: {'type': 'task' if m.get('task') else 'other', 'isInterval': '_interval' in mid}
            for mid, m in self.monitors.items()
        }

    # ---- cooldowns / queues ----

    def check_global_cooldown(self, command_name: str, cooldown_ms: float = 2000,
                               user_id: Optional[str] = None, server_id: Optional[str] = None) -> dict:
        key = f"cooldown-{command_name}"
        if user_id:
            key += f"-{user_id}"
        if server_id:
            key += f"-{server_id}"
        last_used = self.global_cooldowns.get(key, 0)
        time_since = (time.time() * 1000) - last_used
        if time_since < cooldown_ms:
            return {'canUse': False, 'remaining': cooldown_ms - time_since}
        self.global_cooldowns[key] = time.time() * 1000
        return {'canUse': True, 'remaining': 0}

    def add_to_join_queue(self, guild_id: str, join_data: Any) -> None:
        self.join_queues.setdefault(guild_id, []).append(join_data)

    def get_join_queue(self, guild_id: str) -> list:
        return self.join_queues.get(guild_id, [])

    def remove_from_join_queue(self, guild_id: str, user_id: str) -> None:
        queue = self.join_queues.get(guild_id)
        if queue:
            self.join_queues[guild_id] = [item for item in queue if item.get('userId') != user_id]

    def clear_join_queue(self, guild_id: str) -> None:
        self.join_queues.pop(guild_id, None)

    def get_join_lock(self, server_id: str) -> asyncio.Lock:
        """Return (creating if needed) a per-server asyncio.Lock for join serialisation."""
        if server_id not in self.join_locks:
            self.join_locks[server_id] = asyncio.Lock()
        return self.join_locks[server_id]

    # ---- event store ----

    def get_event_key(self, guild_id: str, server_id: str) -> str:
        return f"{guild_id}-{server_id}"

    def get_event(self, guild_id: str, server_id: str) -> Optional[Any]:
        return self.events.get(self.get_event_key(guild_id, server_id))

    def set_event(self, guild_id: str, server_id: str, event: Any) -> None:
        self.events[self.get_event_key(guild_id, server_id)] = event

    def remove_event(self, guild_id: str, server_id: str) -> None:
        self.events.pop(self.get_event_key(guild_id, server_id), None)


# Singleton
state_manager = NuketownStateManager()


# ===========================================================================
# RCON HELPER
# ===========================================================================

class NuketownRconHelper:

    @staticmethod
    async def send_command(server_data: dict, command: str, retries: int = 3) -> dict:
        last_error = None
        host     = server_data.get('rcon_host')
        port     = server_data.get('rcon_port')
        password = server_data.get('rcon_password', '')
        if not host or not port:
            return {'success': False, 'error': 'Missing RCON credentials in server_data'}
        attempts = 1 if is_nitrado_rce_mode() else retries
        for attempt in range(1, attempts + 1):
            try:
                from cogs.game_servers import send_rcon_command as _gs_rcon
                result = await _gs_rcon(host, int(port), password, command, timeout=10.0)
                return {'success': True, 'result': result}
            except Exception as e:
                last_error = str(e)
                error_text = str(e).lower()
                if 'after send' in error_text or 'command was sent' in error_text:
                    return {
                        'success': False, 'sent': True, 'uncertain': True,
                        'error': last_error,
                    }
            if attempt < attempts:
                await asyncio.sleep(attempt)
        return {'success': False, 'error': last_error}

    @staticmethod
    async def kill_player(server_data: dict, gamertag: str) -> dict:
        if not gamertag or not isinstance(gamertag, str):
            return {'success': False, 'error': 'Invalid gamertag'}
        clean = gamertag.strip()
        # Do not use teleporting the player below the map as a kill fallback.
        kill_commands = [
            f'global.killplayer "{clean}"',
            f'kill "{clean}"',
            f'hurt "{clean}" 200',
        ]
        last_error = None
        for i, cmd in enumerate(kill_commands):
            started = time.monotonic()
            result = await NuketownRconHelper.send_command(server_data, cmd, 2)
            elapsed = time.monotonic() - started
            if result.get('success'):
                logger.log(
                    f"[Nuketown Join] Kill command accepted for {clean}: "
                    f"method={i + 1}, elapsed={elapsed:.1f}s, command={cmd}"
                )
                return {'success': True, 'method': i + 1, 'command': cmd, 'elapsed': elapsed}
            last_error = result.get('error')
            if result.get('uncertain') or result.get('sent'):
                return {
                    'success': True, 'confirmed': False, 'sent': True,
                    'uncertain': True, 'command': cmd, 'error': last_error,
                    'elapsed': elapsed,
                }
            if i < len(kill_commands) - 1:
                await asyncio.sleep(0.25)
        return {'success': False, 'error': last_error or 'All kill methods failed'}

    @staticmethod
    async def get_player_position(server_data: dict, gamertag: str) -> dict:
        server_id = server_data.get('serverId')
        timeout_sec = 15.0
        if state_manager.is_coordinate_request_pending(server_id, gamertag):
            raise Exception(f"Coordinate request already pending for {gamertag}")
        loop = asyncio.get_event_loop()
        future = loop.create_future()

        async def _timeout():
            await asyncio.sleep(timeout_sec)
            if not future.done():
                state_manager.remove_coordinate_request(server_id, gamertag)
                future.set_exception(Exception(f"Position request timeout after {timeout_sec}s"))

        timeout_task = asyncio.create_task(_timeout())
        request = {'future': future, 'timeout_task': timeout_task, 'createdAt': time.time() * 1000}
        state_manager.add_coordinate_request(server_id, gamertag, request)
        try:
            result = await NuketownRconHelper.send_command(server_data, f'printpos "{gamertag}"', 2)
            if not result['success']:
                state_manager.remove_coordinate_request(server_id, gamertag)
                timeout_task.cancel()
                raise Exception(f"Failed to request position: {result.get('error')}")
        except Exception as e:
            state_manager.remove_coordinate_request(server_id, gamertag)
            timeout_task.cancel()
            raise e
        coords = await future
        return coords

    @staticmethod
    async def teleport_player(server_data: dict, gamertag: str, coordinates: dict) -> dict:
        if not coordinates or not isinstance(coordinates.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates'}
        x, y, z = coordinates.get('x'), coordinates.get('y'), coordinates.get('z')
        if x != x or y != y or z != z or abs(x) > 10000 or abs(z) > 10000:
            return {'success': False, 'error': 'Invalid coordinate values'}
        # Rust Console Edition's documented server command requires the
        # global.teleportpos namespace and coordinates wrapped as (x,y,z).
        # The previous PC-style form could receive an RCON response without
        # actually moving the selected player.
        command = f'global.teleportpos ({x},{y},{z}) "{gamertag}"'
        logger.log(f"[Nuketown Join] Sending player teleport for {gamertag}: {command}")
        result = await NuketownRconHelper.send_command(server_data, command, 2)
        if result.get('success'):
            response = str(result.get('result') or '').strip()
            lowered = response.casefold()
            if any(token in lowered for token in (
                'player not found', 'could not find', 'cannot find',
                'not authorized', 'permission denied', 'invalid', 'unknown command',
            )):
                return {
                    'success': False,
                    'error': response[:1000] or 'The server rejected the teleport command.',
                    'command': command,
                }
        result['command'] = command
        return result

    @staticmethod
    async def batch_teleport_players(server_data: dict, gamertags: list, coordinates: dict, delay_ms: int = 500) -> dict:
        if not coordinates or not isinstance(coordinates.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates', 'results': []}
        if not gamertags:
            return {'success': False, 'error': 'No gamertags provided', 'results': []}
        results = []
        success_count = 0
        for i, gt in enumerate(gamertags):
            try:
                result = await NuketownRconHelper.teleport_player(server_data, gt, coordinates)
                results.append({'gamertag': gt, **result})
                if result['success']:
                    success_count += 1
            except Exception as e:
                results.append({'gamertag': gt, 'success': False, 'error': str(e)})
            if i < len(gamertags) - 1 and delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000)
        return {'success': success_count > 0, 'successCount': success_count, 'totalCount': len(gamertags), 'results': results}

    @staticmethod
    async def spawn_broadcaster(server_data: dict, frequency) -> dict:
        """
        Open gates via Rf.spawnfakebroadcaster.
        Uses send_command (same path as announce/teleport) with 3 retries.
        ✅ Range 10000 keeps the same radius as the working live setup.
        """
        if frequency is None or not isinstance(frequency, (int, float)):
            return {'success': False, 'error': 'Invalid frequency'}
        cmd = f'Rf.spawnfakebroadcaster "{int(frequency)}" "10000"'
        result = await NuketownRconHelper.send_command(server_data, cmd, 3)
        logger.log(f"[Nuketown Gate] spawn_broadcaster freq={frequency} → {result}")
        return result

    @staticmethod
    async def remove_broadcaster(server_data: dict) -> dict:
        """
        Close gates via rf.removefakeboardcaster.
        ✅ 'boardcaster' spelling (not 'broadcaster') is the actual Rust RCON command.
        """
        result = await NuketownRconHelper.send_command(server_data, 'rf.removefakeboardcaster "0"', 2)
        logger.log(f"[Nuketown Gate] remove_broadcaster → {result}")
        return result

    @staticmethod
    async def give_kit(server_data: dict, gamertag: str, kit_name: str = 'KOTH') -> dict:
        return await NuketownRconHelper.send_command(server_data, f'kit givetoplayer "{kit_name}" "{gamertag}" ', 2)

    @staticmethod
    async def create_zone(server_data: dict, zone_name: str, coords: dict, size: int = 1) -> dict:
        if not coords or not isinstance(coords.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates'}
        cmd = f'zones.createcustomzone "{zone_name}" {coords["x"]},{coords["y"]},{coords["z"]} 360 sphere {size} 1 1 999 1 0'
        return await NuketownRconHelper.send_command(server_data, cmd)

    @staticmethod
    async def edit_zone(server_data: dict, zone_name: str, property_name: str, value) -> dict:
        if not zone_name or not property_name:
            return {'success': False, 'error': 'Invalid zone name or property'}
        return await NuketownRconHelper.send_command(server_data, f'zones.editcustomzone "{zone_name}" {property_name} {value}', 2)

    @staticmethod
    async def delete_zone(server_data: dict, zone_name: str) -> dict:
        if not zone_name:
            return {'success': False, 'error': 'Invalid zone name'}
        return await NuketownRconHelper.send_command(server_data, f'zones.deletecustomzone "{zone_name}"')

    @staticmethod
    async def announce(server_data: dict, message: str) -> dict:
        return await NuketownRconHelper.send_command(server_data, f'say {message}', 2)

    @staticmethod
    async def verify_connection(server_data: dict) -> dict:
        result = await NuketownRconHelper.send_command(server_data, 'serverinfo', 1)
        return {'connected': result['success'], 'error': None if result['success'] else result.get('error')}

    @staticmethod
    async def get_position_direct(server_data: dict, gamertag: str, timeout: float = 12.0) -> dict:
        """
        Get a player's position directly from RCON — identical strategy chain as sethome.py.
        Every individual RCON call is wrapped in asyncio.wait_for so a hung WebSocket
        cannot block forever.  Returns {'x', 'y', 'z'}.  Raises TimeoutError on failure.
        """
        import re as _re, json as _json
        from cogs.game_servers import send_rcon_command as _gs_rcon

        host     = str(server_data.get("rcon_host", ""))
        port     = int(server_data.get("rcon_port", 0))
        password = str(server_data.get("rcon_password", ""))
        name     = gamertag.replace('"', "").strip()

        def _parse_xyz(text):
            if not text: return None
            nums = _re.findall(r"-?\d+\.?\d*", text)
            if len(nums) >= 3:
                try: return (float(nums[0]), float(nums[1]), float(nums[2]))
                except ValueError: pass
            return None
        def _names_match(a, b):
            a = a.strip().lower(); b = b.strip().lower()
            ac = _re.sub(r"\[.*?\]", "", a).strip()
            bc = _re.sub(r"\[.*?\]", "", b).strip()
            return a == b or ac == bc or ac in bc or bc in ac

        _per_cmd_timeout = 5.0  # fast-fail per command so budget reaches printpos
        async def _rcon(cmd):
            try:
                resp = await asyncio.wait_for(
                    _gs_rcon(host, port, password, cmd, min(_per_cmd_timeout, 5.0)),
                    timeout=_per_cmd_timeout,
                )
                return str(resp) if resp else None
            except Exception:
                return None

        # 1. global.printpos — proven strategy (retried up to 6x like nuke.py)
        for _ in range(6):
            raw = await _rcon(f'global.printpos "{name}"')
            if raw:
                if "stand" in raw.lower() and "still" in raw.lower():
                    await asyncio.sleep(1.0)
                    continue
                v = _parse_xyz(raw)
                if v: return {"x": v[0], "y": v[1], "z": v[2]}
            await asyncio.sleep(0.5)

        # 2. playerlist JSON
        raw = await _rcon("playerlist")
        if raw:
            try:
                for p in _json.loads(raw):
                    if _names_match(p.get("DisplayName", ""), name):
                        pos = p.get("Position")
                        if isinstance(pos, dict):
                            return {"x": float(pos["x"]), "y": float(pos["y"]), "z": float(pos["z"])}
                        if isinstance(pos, str) and pos:
                            v = _parse_xyz(pos)
                            if v: return {"x": v[0], "y": v[1], "z": v[2]}
            except Exception:
                pass

        # 3. global.players semicolon table
        raw = await _rcon("global.players")
        if raw:
            for line in raw.splitlines():
                parts = [p.strip() for p in line.split(";")]
                if len(parts) >= 6 and _names_match(parts[1], name):
                    v = _parse_xyz(parts[5])
                    if v: return {"x": v[0], "y": v[1], "z": v[2]}

        # 4. users — confirm online then try plugin position commands
        raw = await _rcon("users")
        if raw:
            clean = raw.replace("\\n", "\n").replace('\\"', '"')
            found_online = any(
                _names_match(m.group(1), name)
                for line in clean.splitlines()
                for m in [_re.search(r'"([^"]+)"', line)]
                if m
            )
            if found_online:
                for cmd in (f"o.pos {name}", f"getpos {name}", f"teleportpos {name}", f"pos {name}"):
                    raw2 = await _rcon(cmd)
                    if raw2:
                        v = _parse_xyz(raw2)
                        if v: return {"x": v[0], "y": v[1], "z": v[2]}

        # 5. Additional fallbacks
        for cmd in (
            f"printpos {name}", f"getpos {name}", f"o.pos {name}",
            f"teleportpos {name}", f"location {name}", f"pos {name}",
        ):
            raw = await _rcon(cmd)
            if raw:
                v = _parse_xyz(raw)
                if v: return {"x": v[0], "y": v[1], "z": v[2]}

        raise TimeoutError(
            f"Could not get position for **{gamertag}**.\n"
            "Make sure you are **online in-game**, standing still, and try again."
        )

    @staticmethod
    async def batch_commands(server_data: dict, commands: list, delay_ms: int = 500) -> list:
        results = []
        for command in commands:
            result = await NuketownRconHelper.send_command(server_data, command)
            results.append({'command': command, **result})
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000)
        return results




# ===========================================================================
# ZORP INTEGRATION HELPERS
# ===========================================================================

async def _zorp_get_clan_zone(guild_id: int, server_id: str, clan_name: str):
    """Return the zorp_zones row for a clan, or None if not found."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM zorp_zones WHERE guild_id=? AND server_id=? AND LOWER(clan_name)=LOWER(?)",
                (guild_id, server_id, clan_name),
            )
            return await cur.fetchone()
    except Exception:
        return None


async def _zorp_set_purple(server_data: dict, clan_name: str) -> None:
    """
    Turn a clan's zorp zone purple - in-event state:
      - building IS allowed (teammates can build inside during the event)
      - building CANNOT be destroyed (bases are protected from being raided/blown up)
      - PVP/killing IS allowed (that's the whole point of the event)
      - no radiation damage while the event is live
    """
    try:
        for cmd in (
            f'zones.editcustomzone "{clan_name}" color "(128,0,128)"',
            f'zones.editcustomzone "{clan_name}" radiationdamage 0',
            f'zones.editcustomzone "{clan_name}" allowbuilding 1',
            f'zones.editcustomzone "{clan_name}" allowbuildingdamage 0',
            f'zones.editcustomzone "{clan_name}" allowpvpdamage 1',
        ):
            await NuketownRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Nuketown Zorp] Zone for {clan_name} set to purple (build yes, destroy no, pvp yes, no radiation)")
    except Exception as e:
        logger.error(f"[Nuketown Zorp] Error setting purple zone for {clan_name}: {e}")


async def _zorp_set_green(server_data: dict, clan_name: str) -> None:
    """Restore a clan's zorp zone to green (event ended - normal protected/inactive state)."""
    try:
        for cmd in (
            f'zones.editcustomzone "{clan_name}" color "(0,255,0)"',
            f'zones.editcustomzone "{clan_name}" radiationdamage 0',
            f'zones.editcustomzone "{clan_name}" allowbuilding 1',
            f'zones.editcustomzone "{clan_name}" allowbuildingdamage 1',
            f'zones.editcustomzone "{clan_name}" allowpvpdamage 0',
        ):
            await NuketownRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Nuketown Zorp] Zone for {clan_name} restored to green (event ended)")
    except Exception as e:
        logger.error(f"[Nuketown Zorp] Error restoring green zone for {clan_name}: {e}")


async def _zorp_restore_all_zones(server_data: dict, nuketown_event: dict) -> None:
    """Restore every clan whose zone was purpled during this event back to green."""
    for clan_name in nuketown_event.get('zorpPurpledClans', []):
        await _zorp_set_green(server_data, clan_name)

# ===========================================================================
# UTILITY FUNCTIONS
# ===========================================================================

def format_time(seconds: int) -> str:
    return f"{seconds // 60:02d}:{seconds % 60:02d}"


def get_user_clan(server_data: dict, user_id: str) -> Optional[str]:
    for clan_name, clan in server_data.get('clans', {}).items():
        if (clan.get('ownerId') == user_id
                or user_id in (clan.get('coLeaders') or [])
                or user_id in (clan.get('members') or [])):
            return clan_name
    return None


def get_user_gamertag(server_data: dict, user_id: str) -> Optional[str]:
    users = server_data.get('links', {}).get('users', [])
    match = next((u for u in users if u.get('discord_id') == user_id), None)
    return match.get('gamerTag') if match else None


# ---------------------------------------------------------------------------
# DB-backed helpers — clan/gamertag/sethome lookups against new SQLite tables
# ---------------------------------------------------------------------------

async def _db_get_gamertag(guild_id: int, user_id: int, server_id: str = "") -> Optional[str]:
    """
    Look up gamertag from player_links (link cog) for this guild+server+user.
    player_links is keyed (guild_id, server_id, discord_id) so we MUST pass
    server_id to get the right row.  Falls back to guild-wide search if
    server_id is empty, then tries the legacy linked_accounts table.
    """
    # 1. Exact match: guild + server + discord
    if server_id:
        try:
            async with aiosqlite.connect(_GS_DB_PATH) as _db:
                _db.row_factory = aiosqlite.Row
                _cur = await _db.execute(
                    "SELECT gamer_tag FROM player_links"
                    " WHERE guild_id=? AND server_id=? AND discord_id=? LIMIT 1",
                    (guild_id, server_id, user_id),
                )
                _row = await _cur.fetchone()
            if _row:
                return _row["gamer_tag"]
        except Exception:
            pass
    # 2. Guild-wide fallback (any server)
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT gamer_tag FROM player_links"
                " WHERE guild_id=? AND discord_id=? LIMIT 1",
                (guild_id, user_id),
            )
            _row = await _cur.fetchone()
        if _row:
            return _row["gamer_tag"]
    except Exception:
        pass
    # 3. Legacy linked_accounts table
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT account_name FROM linked_accounts WHERE discord_user_id=? LIMIT 1",
                (user_id,),
            )
            _row = await _cur.fetchone()
        if _row:
            return _row["account_name"]
    except Exception:
        pass
    return None


async def _db_get_user_clan(guild_id: int, user_id: int, server_id: str) -> Optional[str]:
    """Clan lookup from the clans-cog SQLite tables (server-scoped, then guild-wide fallback)."""
    for extra, params in [
        ("AND c.server_id = ?", (guild_id, user_id, server_id)),
        ("", (guild_id, user_id)),
    ]:
        try:
            async with aiosqlite.connect(_GS_DB_PATH) as _db:
                _db.row_factory = aiosqlite.Row
                _cur = await _db.execute(
                    f"""
                    SELECT c.name FROM clans c
                    JOIN clan_members cm ON cm.clan_id = c.id
                    WHERE c.guild_id = ? AND cm.user_id = ? {extra}
                    LIMIT 1
                    """,
                    params,
                )
                _row = await _cur.fetchone()
            if _row:
                return _row["name"]
        except Exception:
            pass
    return None


async def _db_get_clan_home(guild_id: int, server_id: str, clan_name: str) -> Optional[dict]:
    """Return {'x','y','z'} from koth_clan_homes (sethome cog), or None if not set.

    The sethome cog may or may not store server_id.  We try the narrow query
    (guild + server + clan) first; if that returns nothing we fall back to the
    guild-wide lookup that nuke.py uses so both storage formats are covered.
    """
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            # Attempt 1: exact match including server_id
            _cur = await _db.execute(
                "SELECT x, y, z FROM koth_clan_homes"
                " WHERE guild_id=? AND server_id=? AND clan_name=? LIMIT 1",
                (guild_id, server_id, clan_name),
            )
            _row = await _cur.fetchone()
            if not _row:
                # Attempt 2: guild-wide fallback (sethome cog may not store server_id)
                _cur = await _db.execute(
                    "SELECT x, y, z FROM koth_clan_homes"
                    " WHERE guild_id=? AND clan_name=? LIMIT 1",
                    (guild_id, clan_name),
                )
                _row = await _cur.fetchone()
        if _row:
            return {"x": float(_row["x"]), "y": float(_row["y"]), "z": float(_row["z"])}
    except Exception:
        pass
    return None


def is_user_event_blacklisted(user_roles, server_data: dict) -> bool:
    blacklist = server_data.get('eventmod', {}).get('blacklist', [])
    if not blacklist:
        return False
    role_ids = {r.id for r in user_roles}
    return any(entry.get('roleId') in role_ids for entry in blacklist)


def is_user_server_blacklisted(user_roles, server_data: dict) -> bool:
    blacklist = server_data.get('supplied', {}).get('blacklist', [])
    if not blacklist:
        return False
    role_ids = {r.id for r in user_roles}
    return any(entry.get('roleId') in role_ids for entry in blacklist)


def _clan_key(value) -> str:
    return str(value or "").strip().casefold()


def group_participants_by_clan(participants: list) -> dict:
    groups = {}
    display_names = {}
    for p in participants:
        clan_name = str(p.get('clan') or '').strip()
        if not clan_name or not p.get('gamertag'):
            continue
        key = _clan_key(clan_name)
        display_names.setdefault(key, clan_name)
        groups.setdefault(key, []).append(p)
    return {display_names[key]: members for key, members in groups.items()}


def get_participating_clans(nuketown_event: dict) -> list:
    clans = {}
    for p in nuketown_event.get('participants', []):
        clan_name = str(p.get('clan') or '').strip()
        if clan_name and p.get('gamertag'):
            clans.setdefault(_clan_key(clan_name), clan_name)
    return list(clans.values())


def _count_clan_members(event_data: dict, clan_name: str) -> int:
    """Count unique confirmed players plus pending join reservations for a clan."""
    target = _clan_key(clan_name)
    seen = set()
    for participant in event_data.get('participants', []):
        if _clan_key(participant.get('clan')) != target or not participant.get('gamertag'):
            continue
        identity = str(participant.get('discordId') or participant.get('gamertag')).strip().casefold()
        if identity:
            seen.add(identity)
    for reservation_user_id, reservation in (event_data.get('spawnReservations') or {}).items():
        if _clan_key(reservation.get('clan')) != target or not reservation.get('gamertag'):
            continue
        identity = str(reservation.get('discordId') or reservation_user_id or reservation.get('gamertag')).strip().casefold()
        if identity:
            seen.add(identity)
    return len(seen)


def get_total_teleported_participants(nuketown_event: dict) -> int:
    seen = set()
    count = 0
    for p in nuketown_event.get('participants', []):
        if p.get('gamertag') and p.get('teleported', True):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_teleported_participants(nuketown_event: dict) -> int:
    seen = set()
    count = 0
    for p in nuketown_event.get('participants', []):
        if p.get('gamertag') and p.get('teleported', True) and not p.get('isDead'):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_clans(nuketown_event: dict) -> dict:
    clans = {}
    processed = set()
    clan_groups = {}
    display_names = {}
    for p in nuketown_event.get('participants', []):
        clan_name = str(p.get('clan') or '').strip()
        if not clan_name or not p.get('gamertag'):
            continue
        n = str(p['gamertag']).lower().strip()
        if n in processed:
            continue
        processed.add(n)
        key = _clan_key(clan_name)
        display_names.setdefault(key, clan_name)
        clan_groups.setdefault(key, []).append(p)
    for clan_key, members in clan_groups.items():
        clan_name = display_names[clan_key]
        alive = [p for p in members if not p.get('isDead')]
        if alive:
            clans[clan_name] = {
                'aliveCount': len(alive),
                'participants': alive,
                'totalParticipants': len(members),
                'deadParticipants': len(members) - len(alive)
            }
    return clans


def should_event_end(nuketown_event: dict) -> bool:
    # clansEverJoined is the authoritative record of every clan that ever had a
    # participant in this event. We need it separately because disconnect/
    # sleep-eliminated players are fully removed from `participants` (so that
    # specific player - and only that player - can rejoin), which would
    # otherwise make a fully-disconnected clan vanish from this count and
    # prevent the event from ever declaring a winner.
    total_clans = set(nuketown_event.get('clansEverJoined') or [])
    if not total_clans:
        # Fallback for events created before clansEverJoined tracking existed.
        for p in nuketown_event.get('participants', []):
            if p.get('clan') and p.get('gamertag'):
                total_clans.add(p['clan'])
    alive_clans = get_alive_clans(nuketown_event)
    return len(alive_clans) == 1 and len(total_clans) >= 2


def calculate_clan_stats(nuketown_event: dict) -> dict:
    stats = {}
    for p in nuketown_event.get('participants', []):
        if not p.get('clan') or not p.get('gamertag'):
            continue
        clan = p['clan']
        if clan not in stats:
            stats[clan] = {'kills': 0, 'deaths': 0, 'bestPlayer': None, 'bestKills': 0,
                           'offlineDisconnects': 0, 'participants': 0, 'totalStrikes': 0}
        stats[clan]['participants'] += 1
        stats[clan]['kills'] += p.get('kills', 0)
        if p.get('isDead'):
            stats[clan]['deaths'] += 1
            if p.get('deathReason') == 'offline_disconnect':
                stats[clan]['offlineDisconnects'] += 1
                stats[clan]['totalStrikes'] += p.get('offlineStrikes', 0)
        if p.get('kills', 0) > stats[clan]['bestKills']:
            stats[clan]['bestKills'] = p['kills']
            stats[clan]['bestPlayer'] = p.get('gamertag')
    return stats


def get_winning_team_participants(nuketown_event: dict, winning_clan: str) -> list:
    return [
        p for p in nuketown_event.get('participants', [])
        if (p.get('clan') == winning_clan and not p.get('isDead')
            and p.get('originalPosition') and p.get('gamertag'))
    ]


def get_opponent_score(nuketown_event: dict, winning_clan: str) -> int:
    for clan, score in nuketown_event.get('bestOfThree', {}).get('scores', {}).items():
        if clan != winning_clan:
            return score
    return 0


def get_offline_monitoring_stats(nuketown_event: dict) -> dict:
    tracker = nuketown_event.get('offlineTracker')
    if not tracker:
        return {'active': False, 'lastCheck': None, 'trackedPlayers': 0, 'strikeTracking': 0}
    return {
        'active': tracker.get('monitoringActive', False),
        'lastCheck': tracker.get('lastCheckTime'),
        'trackedPlayers': len(tracker.get('trackedPlayers', {})),
        'strikeTracking': len(tracker.get('strikeTracking', {})),
        'totalStrikes': sum(tracker.get('strikeTracking', {}).values())
    }


def get_offline_disconnect_count(nuketown_event: dict) -> int:
    return sum(1 for p in nuketown_event.get('participants', [])
               if p.get('isDead') and p.get('deathReason') == 'offline_disconnect')


def create_nuketown_embed(nuketown_event: dict, server_name: str) -> discord.Embed:
    total = get_total_teleported_participants(nuketown_event)
    alive = get_alive_teleported_participants(nuketown_event)
    participating_clans = get_participating_clans(nuketown_event)
    has_started = not nuketown_event.get('countdownActive')
    alive_clans = participating_clans if not has_started else list(get_alive_clans(nuketown_event).keys())
    _ek = nuketown_event.get('eventKey', NUKETOWN_EVENT_NAME)
    _en = _event_number_from_key(_ek)
    _display = _event_display(_en)

    embed = discord.Embed(
        title=f"☢️ {_display} - {server_name}",
        description=(
            f"A {_display} event is ongoing in {server_name}!"
            if has_started else
            f"A {_display} event is starting soon in {server_name}!"
        ),
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )
    if nuketown_event.get('teamLimit'):
        embed.add_field(name='Team Limit', value=f"{nuketown_event['teamLimit']} per clan", inline=True)
    embed.add_field(name='Participating Clans', value='\n'.join(participating_clans) or 'None', inline=True)
    embed.add_field(name='Alive Clans', value='\n'.join(alive_clans) or 'None', inline=True)
    embed.add_field(name='Alive Participants', value=str(alive if has_started else total), inline=True)
    embed.add_field(name='Total Participants', value=str(total), inline=True)

    for p in nuketown_event.get('participants', []):
        pass
    participants = nuketown_event.get('participants', [])
    if participants:
        for clan_name, clan_participants in group_participants_by_clan(participants).items():
            teleported = [p for p in clan_participants if p.get('gamertag')]
            if not teleported:
                continue
            clan_kills = sum(p.get('kills', 0) for p in teleported)
            clan_deaths = sum(1 for p in teleported if p.get('isDead'))
            clan_kdr = f"{clan_kills / clan_deaths:.2f}" if clan_deaths > 0 else str(float(clan_kills))
            field_name = f"> {clan_name} (K: {clan_kills} | D: {clan_deaths} | KDR: {clan_kdr})"
            field_value = '\n'.join(
                f"- `{p['gamertag']}`{'' if not has_started else (' 💀' if p.get('isDead') else ' ⚔️')}"
                for p in teleported
            ) or 'No participants'
            if len(field_value) > 1024:
                field_value = field_value[:1020] + '...'
            embed.add_field(name=field_name, value=field_value, inline=False)

    bo3 = nuketown_event.get('bestOfThree', {})
    if bo3 and bo3.get('scores'):
        scores = bo3['scores']
        clans = list(scores.keys())
        if len(clans) >= 2:
            score_text = f"{scores.get(clans[0], 0)} - {scores.get(clans[1], 0)}"
        elif len(clans) == 1:
            score_text = f"{scores.get(clans[0], 0)} - 0"
        else:
            score_text = '0 - 0'
        embed.add_field(name='Score', value=score_text, inline=False)

    if nuketown_event.get('eventStartTime'):
        embed.add_field(
            name='Event Started' if has_started else 'Event Starting',
            value=f"<t:{nuketown_event['eventStartTime']}:R>",
            inline=False
        )
    return embed


def create_results_embed(nuketown_event: dict, server_name: str, winning_clan: str, clan_stats: dict) -> discord.Embed:
    description = f"🏆 **{winning_clan}** wins the Nuketown event!\n\n"

    if clan_stats:
        description += "**Event Statistics:**\n"
        for clan, stats in clan_stats.items():
            description += (
                f"**{clan}**: {stats.get('kills', 0)} kills | "
                f"{stats.get('deaths', 0)} eliminated | "
                f"best: {stats.get('bestPlayer') or '—'}\n"
            )

    embed = discord.Embed(
        title="🏆 Nuketown — Event Complete",
        description=description,
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )
    embed.add_field(name='Champion 🥇', value=f"**{winning_clan}**", inline=True)
    embed.add_field(name='Server', value=server_name, inline=True)
    embed.set_footer(text=f"Event completed • {server_name}", icon_url='https://i.imgur.com/RzsXOgu.png')
    return embed


async def _resolve_channel(
    guild: discord.Guild, channel_id: int
) -> Optional[discord.abc.Messageable]:
    """Return a channel object, fetching it if it isn't in the local cache.

    guild.get_channel() only works when the channel is already cached by the
    bot.  When the interval auto-fires it creates a MockInteraction whose
    .guild comes from fetch_guild(), which has an empty channel cache.
    Falling back to guild.fetch_channel() makes every send path work whether
    the event was started manually or by the auto-interval.
    """
    ch = guild.get_channel(channel_id)
    if ch is None:
        try:
            ch = await guild.fetch_channel(channel_id)
        except Exception:
            ch = None
    return ch


async def update_nuketown_embed(guild: discord.Guild, server_data: dict, nuketown_event: dict) -> None:
    try:
        if nuketown_event.get('lootTimeActive'):
            return
        if not nuketown_event.get('active') and nuketown_event.get('winMessageSent'):
            return
        channel_id = nuketown_event.get('embedChannelId')
        channel = await _resolve_channel(guild, int(channel_id)) if channel_id else None
        if not channel or not isinstance(channel, discord.abc.Messageable):
            return
        nuketown_embed = create_nuketown_embed(nuketown_event, server_data.get('serverName', ''))
        if nuketown_event.get('embedMessageId'):
            try:
                message = await channel.fetch_message(int(nuketown_event['embedMessageId']))
                await message.edit(embed=nuketown_embed)
                return
            except Exception:
                pass
        new_message = await channel.send(embed=nuketown_embed)
        nuketown_event['embedMessageId'] = str(new_message.id)
        guild_data = await get_guild_data(str(guild.id))
        server_index = next(
            (i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')),
            -1
        )
        if server_index != -1:
            event_key = nuketown_event.get('eventKey', NUKETOWN_EVENT_NAME)
            guild_data['servers'][server_index].setdefault('nuketownEvents', {})[event_key]['embedMessageId'] = str(new_message.id)
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Nuketown] Error updating embed: {e}")


# ===========================================================================
# COORDINATE HANDLER
# ===========================================================================

def _parse_coordinates(message: str):
    try:
        cleaned = message
        if cleaned.startswith('"') and cleaned.endswith('"'):
            cleaned = cleaned[1:-1]
        exclude_patterns = [
            re.compile(r'\[CreateCustomZone\]', re.IGNORECASE),
            re.compile(r'\[EditCustomZone\]', re.IGNORECASE),
            re.compile(r'\[RemoveCustomZone\]', re.IGNORECASE),
            re.compile(r'Successfully changed', re.IGNORECASE),
            re.compile(r'color.*from.*to', re.IGNORECASE),
            re.compile(r'entermessage', re.IGNORECASE),
            re.compile(r'Zone with name', re.IGNORECASE),
            re.compile(r'Already exists', re.IGNORECASE),
        ]
        for pattern in exclude_patterns:
            if pattern.search(cleaned):
                return None

        def _reasonable(coords):
            x, y, z = coords.get('x', 0), coords.get('y', 0), coords.get('z', 0)
            is_color_like = (
                0 <= x <= 255 and 0 <= y <= 255 and 0 <= z <= 255
                and (x in (0, 255) or y in (0, 255) or z in (0, 255))
            )
            return not is_color_like and abs(x) < 50000 and abs(y) < 50000 and abs(z) < 50000

        for pattern, flags in [
            (r'^[^a-zA-Z]*\((-?\d+\.?\d*),\s*(-?\d+\.?\d*),\s*(-?\d+\.?\d*)\)[^a-zA-Z]*$', 0),
            (r'LOG:DEFAULT:\s*\((-?\d+\.?\d*),\s*(-?\d+\.?\d*),\s*(-?\d+\.?\d*)\)', 0),
            (r'position:\s*\((-?\d+\.?\d*),\s*(-?\d+\.?\d*),\s*(-?\d+\.?\d*)\)', re.IGNORECASE),
        ]:
            m = re.search(pattern, cleaned, flags)
            if m:
                coords = {'x': float(m.group(1)), 'y': float(m.group(2)), 'z': float(m.group(3))}
                if _reasonable(coords):
                    return coords
        return None
    except Exception as e:
        logger.error(f"[Coordinate Parser] Error: {e}")
        return None


def _match_coordinates_to_player(server_id: str, coords: dict, raw_message: str):
    all_requests = state_manager.get_all_coordinate_requests(server_id)
    if not all_requests:
        return None
    request_array = list(all_requests.items())
    if len(request_array) == 1:
        return request_array[0][0]
    for gamertag, _ in request_array:
        if gamertag.lower() in raw_message.lower():
            return gamertag
    oldest_gamertag = None
    oldest_time = float('inf')
    for gamertag, request in request_array:
        created = request.get('createdAt', float('inf'))
        if created < oldest_time:
            oldest_time = created; oldest_gamertag = gamertag
    if oldest_gamertag:
        return oldest_gamertag
    return request_array[0][0]



# Module-level bot reference set in setup() so non-cog async handlers can post to channels.
_nuketown_bot: Optional[commands.Bot] = None


async def _get_killfeed_channel_id(guild_id: int, server_id: str) -> Optional[str]:
    """Return the killfeed channel ID from server_channels SQLite table, or None."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                'SELECT killfeed_channel FROM server_channels WHERE guild_id=? AND server_id=?',
                (guild_id, server_id),
            )
            row = await _cur.fetchone()
        return str(row['killfeed_channel']) if row and row['killfeed_channel'] else None
    except Exception:
        return None


async def _handle_death_event(guild_id: str, server_id: str, message: str) -> bool:
    """
    Parse a console message for Rust kill/death events.
    - Marks the victim as isDead=True.
    - Credits +1 kill to the killer participant if found.
    - Posts a killfeed message if _nuketown_bot is set and channel is configured.

    Patterns handled:
        "Victim" was killed by "Killer"
        Victim was killed by Killer
        "Victim" died
        Victim died
    """
    dead_gamertag: Optional[str] = None
    killer_gamertag: Optional[str] = None

    # Try patterns that capture both victim and killer first
    for pat in [
        # Rust-style with optional steamid bracket: "Name"[steamid/123] was killed by "Name2"[steamid/456]
        re.compile(r'"([^"]+)"(?:\[[\S]*?\])?\s+was\s+killed\s+by\s+"([^"]+)"(?:\[[\S]*?\])?', re.IGNORECASE),
        re.compile(r'"([^"]+)"(?:\[[\S]*?\])?\s+was\s+killed\s+by\s+([^\[\s"]+)(?:\[[\S]*?\])?', re.IGNORECASE),
        # Plain-name formats
        re.compile(r'"([^"]+)"\s+was\s+killed\s+by\s+([^\s"[][^\n]+)', re.IGNORECASE),
        re.compile(r'^([^\s"[][^\n]+?)\s+was\s+killed\s+by\s+"([^"]+)"', re.IGNORECASE),
        re.compile(r'^([^\s"[][^\n]+?)\s+was\s+killed\s+by\s+([^\s"[][^\n]+)', re.IGNORECASE),
    ]:
        m = pat.search(message)
        if m:
            v = m.group(1).strip().strip('"').strip()
            k = m.group(2).strip().strip('"').strip()
            if len(v) >= 2 and not v.lower().startswith('the '):
                dead_gamertag = v
                if len(k) >= 2:
                    killer_gamertag = k
                break

    # Fallback: victim-only patterns
    if not dead_gamertag:
        for pat in [
            re.compile(r'"([^"]+)"(?:\[[\S]*?\])?\s+was\s+killed\s+by', re.IGNORECASE),
            re.compile(r'"([^"]+)"\s+was\s+killed\s+by', re.IGNORECASE),
            re.compile(r'^([^\s"[][^\n]+?)\s+was\s+killed\s+by', re.IGNORECASE),
            re.compile(r'"([^"]+)"(?:\[[\S]*?\])?\s+died', re.IGNORECASE),
            re.compile(r'"([^"]+)"\s+died', re.IGNORECASE),
            re.compile(r'^([^\s"[][^\n]+?)\s+died(?:\s|$)', re.IGNORECASE),
        ]:
            m = pat.search(message)
            if m:
                v = m.group(1).strip().strip('"').strip()
                if len(v) >= 2 and not v.lower().startswith('the '):
                    dead_gamertag = v
                    break

    if not dead_gamertag:
        return False

    try:
        guild_data = await get_guild_data(guild_id)
        if not guild_data:
            return False
        server_entry = next(
            (s for s in guild_data.get('servers', []) if s.get('serverId') == server_id), None
        )
        if not server_entry:
            return False

        server_index = next(
            (i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_id), -1
        )
        nuketown_events = server_entry.get('nuketownEvents', {})
        updated = False
        updated_event_key = None
        dead_p: Optional[dict] = None
        killer_p: Optional[dict] = None

        for event_key, nuketown_event in nuketown_events.items():
            if not nuketown_event.get('active') or nuketown_event.get('countdownActive'):
                continue
            for participant in nuketown_event.get('participants', []):
                if participant.get('isDead'):
                    continue
                gt = participant.get('gamertag', '')
                if state_manager.gamertags_are_similar(dead_gamertag.lower(), gt.lower()):
                    participant['isDead'] = True
                    participant['deaths'] = participant.get('deaths', 0) + 1
                    participant['deathTime'] = time.time() * 1000
                    participant['deathReason'] = 'combat'
                    updated = True
                    updated_event_key = event_key
                    dead_p = participant
                    logger.log(
                        f"[Death Detection] Marked '{gt}' dead in '{event_key}' (matched '{dead_gamertag}')"
                    )
                    break
            # Credit killer's kill count (may be alive or dead — they just got a kill)
            if updated and killer_gamertag:
                for participant in nuketown_event.get('participants', []):
                    if participant is dead_p:
                        continue
                    gt = participant.get('gamertag', '')
                    if state_manager.gamertags_are_similar(killer_gamertag.lower(), gt.lower()):
                        participant['kills'] = participant.get('kills', 0) + 1
                        killer_p = participant
                        break
            if updated:
                break

        if updated and updated_event_key is not None and server_index != -1:
            guild_data['servers'][server_index]['nuketownEvents'][updated_event_key] = \
                nuketown_events[updated_event_key]
            await set_guild_data(guild_id, guild_data, False)

            # Post to killfeed channel if configured
            if _nuketown_bot and dead_p:
                try:
                    kf_ch_id = await _get_killfeed_channel_id(int(guild_id), server_id)
                    if kf_ch_id:
                        ch = _nuketown_bot.get_channel(int(kf_ch_id))
                        if ch:
                            dc = dead_p.get('clan', '?')
                            victim_kills  = dead_p.get('kills', 0)
                            victim_deaths = dead_p.get('deaths', 0)
                            if killer_p:
                                kc = killer_p.get('clan', '?')
                                killer_kills  = killer_p.get('kills', 0)
                                killer_deaths = killer_p.get('deaths', 0)
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills} D:{victim_deaths}) eliminated by '
                                    f'**{killer_p["gamertag"]}** `[{kc}]` '
                                    f'(K:{killer_kills} D:{killer_deaths})'
                                )
                            elif killer_gamertag:
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills} D:{victim_deaths}) eliminated by '
                                    f'**{killer_gamertag}**'
                                )
                            else:
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills} D:{victim_deaths}) was eliminated'
                                )
                            await ch.send(kf)
                except Exception as _ce:
                    logger.error(f'[Nuketown Killfeed] {_ce}')

            # Refresh the event embed so deaths appear on the event feed immediately
            if _nuketown_bot and updated and updated_event_key:
                try:
                    _guild_obj = _nuketown_bot.get_guild(int(guild_id))
                    if _guild_obj:
                        _fresh_gd2 = await get_guild_data(guild_id)
                        _fresh_srv2 = next(
                            (s for s in _fresh_gd2.get('servers', []) if s.get('serverId') == server_id), None
                        )
                        if _fresh_srv2:
                            _fresh_ev2 = _fresh_srv2.get('nuketownEvents', {}).get(updated_event_key)
                            if _fresh_ev2:
                                await update_nuketown_embed(_guild_obj, _fresh_srv2, _fresh_ev2)
                except Exception as _emb_e:
                    logger.error(f'[Nuketown Killfeed] Embed update error: {_emb_e}')

        return updated
    except Exception as e:
        logger.error(f"[Death Detection] Error processing death event: {e}")
        return False


async def _handle_console_message(guild_id: str, server_id: str, message: str) -> None:
    try:
        # 1. Player online notification (resolves offline-join futures)
        state_manager.handle_player_respawn(server_id, message)

        # 2. Kill / death detection → marks isDead, credits kills, posts killfeed
        await _handle_death_event(guild_id, server_id, message)

        # 3. Coordinate replies (for printpos / spawn setup)
        coords = _parse_coordinates(message)
        if not coords:
            return
        all_requests = state_manager.get_all_coordinate_requests(server_id)
        if not all_requests:
            return
        matched_gamertag = _match_coordinates_to_player(server_id, coords, message)
        if not matched_gamertag:
            return
        matched_request = all_requests.get(matched_gamertag)
        if not matched_request:
            return
        timeout_task = matched_request.get('timeout_task')
        if timeout_task and not timeout_task.done():
            timeout_task.cancel()
        future = matched_request.get('future')
        if future and not future.done():
            future.set_result(coords)
        state_manager.remove_coordinate_request(server_id, matched_gamertag)
    except Exception as e:
        logger.error(f'[Console Handler] Error: {e}')


def _initialize_coordinate_listener() -> None:
    register_console_listener(_handle_console_message)
    logger.log('[Nuketown] Console listener initialized (respawn + kill detection + coordinates)')


# ===========================================================================
# SPAWN SETUP VIEW
# ===========================================================================

# Per (guild_id, server_id) lock so two staff clicking spawn/middle buttons at
# the same time can't both read guild_data before either has written back —
# that race silently drops whichever save lost, e.g. "Middle coordinates set"
# shows success in Discord but never actually lands in the DB.
_setup_db_locks: Dict[str, asyncio.Lock] = {}


def _get_setup_db_lock(guild_id: str, server_id: str) -> asyncio.Lock:
    key = f"{guild_id}:{server_id}"
    lock = _setup_db_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _setup_db_locks[key] = lock
    return lock


class SpawnSetupView(discord.ui.View):
    def __init__(self, server_data: dict, event_name: str, event_data: dict,
                 guild_id: str, guild: discord.Guild, setup_msg_ref: list):
        super().__init__(timeout=1800)
        self.server_data = server_data
        self.event_name = event_name
        self.event_data = event_data
        self.guild_id = guild_id
        self.guild = guild
        self.setup_msg_ref = setup_msg_ref
        self.processed_spawns: set = set()
        self.spawn_coordinates: list = []
        self.user_cooldowns: dict = {}
        self.middle_coordinates_set = False
        self._update_buttons()

    def _update_buttons(self):
        self.clear_items()
        for i in range(1, TOTAL_SPAWNS + 1):
            configured = (i - 1) in self.processed_spawns
            btn = discord.ui.Button(
                label=f"Spawn {i} {'✅' if configured else ''}",
                custom_id=f"nuketown_spawn_{i}",
                emoji="✅" if configured else "📍",
                style=discord.ButtonStyle.success if configured else discord.ButtonStyle.secondary,
                disabled=configured,
                row=0
            )
            btn.callback = self._make_spawn_callback(i)
            self.add_item(btn)
        mid_btn = discord.ui.Button(
            label="Set Middle Coordinates",
            custom_id="nuketown_set_middle",
            emoji="✅" if self.middle_coordinates_set else "📍",
            style=discord.ButtonStyle.success if self.middle_coordinates_set else discord.ButtonStyle.primary,
            disabled=self.middle_coordinates_set,
            row=1
        )
        mid_btn.callback = self._handle_middle_click
        self.add_item(mid_btn)

    def _make_spawn_callback(self, spawn_number: int):
        async def callback(interaction: discord.Interaction):
            await self._handle_spawn_click(interaction, spawn_number)
        return callback

    async def on_timeout(self):
        state_manager.clear_coordinate_requests(self.server_data.get('serverId'))
        setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
        if setup_msg:
            try:
                await setup_msg.edit(
                    embed=discord.Embed(description="Setup timed out. Please run `/nuketown setup` again.", color=0xFF0000),
                    view=None
                )
            except Exception:
                pass

    async def _handle_spawn_click(self, interaction: discord.Interaction, spawn_number: int):
        user_id = str(interaction.user.id)
        server_id = self.server_data.get('serverId')
        if time.time() * 1000 - self.user_cooldowns.get(user_id, 0) < 3000:
            await interaction.response.send_message(
                embed=discord.Embed(description="Please wait 3 seconds between requests.", color=0xFF0000),
                ephemeral=True
            )
            return
        self.user_cooldowns[user_id] = time.time() * 1000
        spawn_index = spawn_number - 1
        if spawn_index in self.processed_spawns:
            await interaction.response.send_message(
                embed=discord.Embed(description=f"Spawn {spawn_number} is already configured!", color=0xFF0000),
                ephemeral=True
            )
            return
        if state_manager.is_coordinate_request_pending(server_id, f"spawn_{spawn_index}"):
            await interaction.response.send_message(
                embed=discord.Embed(description="A coordinate request is already in progress. Please wait.", color=0xFF0000),
                ephemeral=True
            )
            return
        # Look up the staff member's real gamertag so printpos works
        gamertag = await _db_get_gamertag(
            int(self.guild_id), interaction.user.id,
            self.server_data.get('serverId', '')
        )
        if not gamertag:
            await interaction.response.send_message(
                embed=discord.Embed(
                    description="❌ You need to link your gamertag first — use `/link` so the bot knows who to look up in-game.",
                    color=0xFF0000,
                ),
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True)
        setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
        # Status goes to the channel as a new message — panel embed is untouched
        status_msg = None
        try:
            status_msg = await interaction.channel.send(
                embed=discord.Embed(description=f"⏳ Getting position for Spawn {spawn_number} (`{gamertag}`)...", color=0xFFFF00)
            )
        except Exception:
            pass
        try:
            coords = await asyncio.wait_for(
                NuketownRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            saved = await self._save_spawn_to_db(spawn_index, coords)
            if not saved:
                err_desc = (
                    f"❌ Got the position for Spawn {spawn_number}, but the save to the database failed "
                    "(and was verified as not saved). Nothing changed — please try this spawn again."
                )
                if status_msg:
                    try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                    except Exception: pass
                # Panel (setup_msg) intentionally NOT edited — local state is untouched, buttons stay visible
                return
            spawn_data = {'spawnIndex': spawn_index, 'spawnNumber': spawn_number, 'coordinates': coords, 'configuredAt': time.time() * 1000}
            if len(self.spawn_coordinates) <= spawn_index:
                self.spawn_coordinates.extend([None] * (spawn_index + 1 - len(self.spawn_coordinates)))
            self.spawn_coordinates[spawn_index] = spawn_data
            self.processed_spawns.add(spawn_index)
            self._update_buttons()
            success_desc = (
                f"✅ Spawn {spawn_number} set to ({coords.get('x'):.2f}, {coords.get('y'):.2f}, {coords.get('z'):.2f})!\n\n"
                f"Configured: {len(self.processed_spawns)}/{TOTAL_SPAWNS} spawns, Middle: {'✅' if self.middle_coordinates_set else '❌'}"
            )
            if status_msg:
                try:
                    await status_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00))
                except Exception:
                    pass
            if setup_msg:
                await setup_msg.edit(
                    embed=discord.Embed(description=success_desc, color=0x00FF00),
                    view=self
                )
            await self._check_if_complete(interaction)
        except asyncio.TimeoutError:
            err_desc = f"❌ Timed out waiting for Spawn {spawn_number} coordinates. Make sure you are **online** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
            # Panel (setup_msg) intentionally NOT edited on error — buttons stay visible
        except Exception as e:
            logger.error(f"[Nuketown Setup] Spawn {spawn_number} position error: {e}")
            err_desc = f"❌ Failed to get position: {e}\nMake sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
            # Panel (setup_msg) intentionally NOT edited on error — buttons stay visible

    async def _handle_middle_click(self, interaction: discord.Interaction):
        user_id = str(interaction.user.id)
        server_id = self.server_data.get('serverId')
        if time.time() * 1000 - self.user_cooldowns.get(user_id, 0) < 3000:
            await interaction.response.send_message(
                embed=discord.Embed(description="Please wait 3 seconds between requests.", color=0xFF0000),
                ephemeral=True
            )
            return
        self.user_cooldowns[user_id] = time.time() * 1000
        if self.middle_coordinates_set:
            await interaction.response.send_message(
                embed=discord.Embed(description="Middle coordinates are already configured!", color=0xFF0000),
                ephemeral=True
            )
            return
        # Look up the staff member's real gamertag
        gamertag = await _db_get_gamertag(
            int(self.guild_id), interaction.user.id,
            self.server_data.get('serverId', '')
        )
        if not gamertag:
            await interaction.response.send_message(
                embed=discord.Embed(
                    description="❌ You need to link your gamertag first — use `/link` so the bot knows who to look up in-game.",
                    color=0xFF0000,
                ),
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True)
        setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
        # Status goes to the channel as a new message — panel embed is untouched
        status_msg = None
        try:
            status_msg = await interaction.channel.send(
                embed=discord.Embed(description=f"⏳ Getting middle position (`{gamertag}`)...", color=0xFFFF00)
            )
        except Exception:
            pass
        try:
            coords = await asyncio.wait_for(
                NuketownRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            saved = await self._save_middle_to_db(coords)
            if not saved:
                err_desc = (
                    "❌ Got the middle position, but the save to the database failed "
                    "(and was verified as not saved). Nothing changed — please try again."
                )
                if status_msg:
                    try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                    except Exception: pass
                # Panel (setup_msg) intentionally NOT edited — local state is untouched, buttons stay visible
                return
            self.middle_coordinates_set = True
            self.event_data.setdefault('setupData', {})['middleCoordinates'] = coords
            self._update_buttons()
            success_desc = (
                f"✅ Middle coordinates set to ({coords.get('x'):.2f}, {coords.get('y'):.2f}, {coords.get('z'):.2f})!\n\n"
                f"Configured: {len(self.processed_spawns)}/{TOTAL_SPAWNS} spawns, Middle: ✅"
            )
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00))
                except Exception: pass
            if setup_msg:
                await setup_msg.edit(
                    embed=discord.Embed(description=success_desc, color=0x00FF00),
                    view=self
                )
            await self._check_if_complete(interaction)
        except asyncio.TimeoutError:
            err_desc = "❌ Timed out. Make sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
            # Panel (setup_msg) intentionally NOT edited on error — buttons stay visible
        except Exception as e:
            logger.error(f"[Nuketown Setup] Middle position error: {e}")
            err_desc = f"❌ Failed to get middle coordinates: {e}\nMake sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
            # Panel (setup_msg) intentionally NOT edited on error — buttons stay visible

    async def _save_spawn_to_db(self, spawn_index: int, coords: dict) -> bool:
        """Persist one spawn coordinate. Serialized per (guild, server) so two staff
        clicking different spawn buttons at the same moment can't clobber each
        other's read-modify-write, and verified by re-reading after the write so a
        silently-dropped save is reported instead of shown as success."""
        lock = _get_setup_db_lock(self.guild_id, self.server_data.get('serverId'))
        async with lock:
            try:
                fresh_data = await get_guild_data(self.guild_id, True, False)
                si = next((i for i, s in enumerate(fresh_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if si == -1:
                    logger.error(f"[Nuketown Setup] Error saving spawn to DB: server {self.server_data.get('serverId')} not found in guild data")
                    return False
                event = fresh_data['servers'][si].get('nuketownEvents', {}).get(self.event_name, {})
                event.setdefault('spawnPoints', [])
                while len(event['spawnPoints']) <= spawn_index:
                    event['spawnPoints'].append(None)
                event['spawnPoints'][spawn_index] = {'coordinates': coords, 'spawnIndex': spawn_index, 'spawnNumber': spawn_index + 1, 'configuredAt': time.time() * 1000}
                fresh_data['servers'][si]['nuketownEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)

                # Verify: re-read and confirm this spawn actually landed in the DB.
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    logger.error("[Nuketown Setup] Spawn save verification failed: server missing after write")
                    return False
                saved_points = verify_data['servers'][vsi].get('nuketownEvents', {}).get(self.event_name, {}).get('spawnPoints', [])
                if spawn_index >= len(saved_points) or not saved_points[spawn_index]:
                    logger.error(f"[Nuketown Setup] Spawn {spawn_index} save verification failed: not present after write")
                    return False
                return True
            except Exception as e:
                logger.error(f"[Nuketown Setup] Error saving spawn to DB: {e}")
                return False

    async def _save_middle_to_db(self, coords: dict) -> bool:
        """Persist the middle coordinates. Same per-(guild, server) locking and
        post-write verification as _save_spawn_to_db — see its docstring."""
        lock = _get_setup_db_lock(self.guild_id, self.server_data.get('serverId'))
        async with lock:
            try:
                fresh_data = await get_guild_data(self.guild_id, True, False)
                si = next((i for i, s in enumerate(fresh_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if si == -1:
                    logger.error(f"[Nuketown Setup] Error saving middle coordinates to DB: server {self.server_data.get('serverId')} not found in guild data")
                    return False
                event = fresh_data['servers'][si].get('nuketownEvents', {}).get(self.event_name, {})
                event.setdefault('setupData', {})['middleCoordinates'] = coords
                fresh_data['servers'][si]['nuketownEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)

                # Verify: re-read and confirm the middle coordinates actually landed in the DB.
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    logger.error("[Nuketown Setup] Middle coordinates save verification failed: server missing after write")
                    return False
                saved_mid = verify_data['servers'][vsi].get('nuketownEvents', {}).get(self.event_name, {}).get('setupData', {}).get('middleCoordinates')
                if not saved_mid:
                    logger.error("[Nuketown Setup] Middle coordinates save verification failed: not present after write")
                    return False
                return True
            except Exception as e:
                logger.error(f"[Nuketown Setup] Error saving middle coordinates to DB: {e}")
                return False

    async def _check_if_complete(self, interaction: discord.Interaction):
        if len(self.processed_spawns) >= TOTAL_SPAWNS and self.middle_coordinates_set:
            self.stop()
            setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
            if setup_msg:
                embed = discord.Embed(
                    title="✅ Nuketown Complete!",
                    description=(
                        f"All {TOTAL_SPAWNS} spawn points and middle coordinates configured for **{self.event_name}**!\n\n"
                        "You can now use `/nuketown start` to begin the event."
                    ),
                    color=0x00FF00,
                    timestamp=datetime.now(timezone.utc)
                )
                spawn_summary = '\n'.join(
                    f"Spawn {i + 1}: ({sp['coordinates'].get('x', 0):.2f}, {sp['coordinates'].get('y', 0):.2f}, {sp['coordinates'].get('z', 0):.2f})"
                    for i, sp in enumerate(self.spawn_coordinates) if sp
                )
                embed.add_field(name='Spawn Points', value=spawn_summary or 'N/A', inline=False)
                mid = self.event_data.get('setupData', {}).get('middleCoordinates', {})
                if mid:
                    embed.add_field(name='Middle Coordinates', value=f"({mid.get('x', 0):.2f}, {mid.get('y', 0):.2f}, {mid.get('z', 0):.2f})", inline=False)
                await setup_msg.edit(embed=embed, view=None)


# ===========================================================================
# COMMAND IMPLEMENTATIONS
# ===========================================================================

# ---------------------------------------------------------------------------
# /nuketown setup
# ---------------------------------------------------------------------------

async def _setup_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    event_name: str,
    announcement_channel: discord.TextChannel,
    gate_frequency: int,
    spawn_points: int = TOTAL_SPAWNS,
    ping_role: Optional[discord.Role] = None
) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')

        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(
                embed=discord.Embed(description="You don't have permission to set up Nuketown events!", color=0xFF0000)
            )
            return

        _setup_ev_num = _event_number_from_key(event_name)
        _setup_disp = _event_display(_setup_ev_num)
        existing_events = server_data.get('nuketownEvents', {})
        if event_name in existing_events and existing_events[event_name].get('setupData', {}).get('middleCoordinates'):
            existing = existing_events[event_name]
            middle_coords = existing['setupData']['middleCoordinates']
            spawn_pts = existing.get('spawnPoints', [])
            embed = discord.Embed(
                title=f"☢️ {_setup_disp} Already Configured",
                description=(
                    f"**{_setup_disp}** is already fully configured on **{server_data.get('serverName')}**.\n\n"
                    f"To reconfigure, remove it first with `/nuketown remove event_number:{_setup_ev_num}`."
                ),
                color=0xFF0000
            )
            embed.add_field(name='Middle', value=f"({middle_coords.get('x', 0):.2f}, {middle_coords.get('y', 0):.2f}, {middle_coords.get('z', 0):.2f})", inline=True)
            embed.add_field(name='Spawns', value=str(len(spawn_pts)), inline=True)
            await interaction.edit_original_response(embed=embed)
            return

        verify = await NuketownRconHelper.verify_connection(server_data)
        if not verify['connected']:
            await interaction.edit_original_response(
                embed=discord.Embed(description=f"RCON connection issue: {verify.get('error')}", color=0xFF0000)
            )
            return

        event_data = {
            'active': False,
            'countdownActive': False,
            'eventKey': event_name,
            'setupData': {
                'gateFrequency': gate_frequency,
                'announcementChannelId': str(announcement_channel.id),
                'spawnPoints': spawn_points,
                'pingRoleId': str(ping_role.id) if ping_role else None
            },
            'spawnPoints': [],
            'participants': [],
            'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 3, 'scores': {}, 'roundHistory': []},
            'createdAt': int(time.time()),
            'embedChannelId': str(announcement_channel.id)
        }

        fresh_guild_data = await get_guild_data(guild_id, True, False)
        server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
        if server_index == -1:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
            return

        fresh_guild_data['servers'][server_index].setdefault('nuketownEvents', {})[event_name] = event_data
        await set_guild_data(guild_id, fresh_guild_data, False)

        setup_msg_ref = [None]
        _ev_num = _event_number_from_key(event_name)
        _ev_disp = _event_display(_ev_num)
        setup_embed = discord.Embed(
            title=f"☢️ {_ev_disp} — Setup",
            description=(
                f"Setting up **{_ev_disp}** on **{server_data.get('serverName')}**.\n\n"
                f"Click each button to capture spawn coordinates via RCON `printpos`. "
                f"You have **30 minutes** to complete setup.\n\n"
                f"Progress: **0/{TOTAL_SPAWNS}** spawns • Middle: **❌**"
            ),
            color=0x00FFFF,
            timestamp=datetime.now(timezone.utc)
        )
        setup_embed.add_field(name='Gate Frequency', value=str(gate_frequency), inline=True)
        setup_embed.add_field(name='Announcement Channel', value=announcement_channel.mention, inline=True)

        view = SpawnSetupView(server_data, event_name, event_data, guild_id, guild, setup_msg_ref)
        setup_message = await interaction.edit_original_response(embed=setup_embed, view=view)
        setup_msg_ref[0] = setup_message

    except Exception as e:
        logger.error(f"[Nuketown Setup] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred during setup: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /nuketown start  (monitors and Bo3 logic)
# ---------------------------------------------------------------------------

async def _start_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    team_limit: Optional[int] = None,
    enable_interval: bool = False,
    interval_duration: Optional[int] = None,
    kit: str = 'KOTH',
    event_name: str = NUKETOWN_EVENT_NAME
) -> None:
    try:
        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to start Nuketown events!", color=0xFF0000))
            return
        await _start_internal(interaction, guild_data, server_data, team_limit, enable_interval, interval_duration, kit, event_name)
    except Exception as e:
        logger.error(f"[Nuketown Start] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred starting the event: {e}", color=0xFF0000))
        except Exception:
            pass


async def _start_internal(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    team_limit: Optional[int],
    enable_interval: bool,
    interval_duration: Optional[int],
    kit: str,
    event_name: str = NUKETOWN_EVENT_NAME
) -> None:
    guild_id = str(interaction.guild_id)
    guild = interaction.guild
    server_id = server_data.get('serverId')

    nuketown_events = server_data.get('nuketownEvents', {})
    nuketown_event = nuketown_events.get(event_name)

    if not nuketown_event:
        await interaction.edit_original_response(
            embed=discord.Embed(
                description=f"No Nuketown event found with name `{event_name}` on **{server_data.get('serverName')}**.\nUse `/nuketown setup` first.",
                color=0xFF0000
            )
        )
        return

    setup_data = nuketown_event.get('setupData', {})
    spawn_points = nuketown_event.get('spawnPoints', [])

    if not setup_data.get('middleCoordinates'):
        await interaction.edit_original_response(embed=discord.Embed(description="Setup incomplete! Middle coordinates not set. Run `/nuketown setup` first.", color=0xFF0000))
        return
    if len(spawn_points) < 2:
        await interaction.edit_original_response(embed=discord.Embed(description=f"Setup incomplete! Only {len(spawn_points)}/2 spawn points set. Run `/nuketown setup` first.", color=0xFF0000))
        return
    if nuketown_event.get('active'):
        _act_disp = _event_display(_event_number_from_key(event_name))
        await interaction.edit_original_response(embed=discord.Embed(description=f"**{_act_disp}** is already active on **{server_data.get('serverName')}**!", color=0xFF0000))
        return

    verify = await NuketownRconHelper.verify_connection(server_data)
    if not verify['connected']:
        await interaction.edit_original_response(embed=discord.Embed(description=f"RCON connection issue: {verify.get('error')}", color=0xFF0000))
        return

    nuketown_event.update({
        'active': True, 'countdownActive': True, 'lootTimeActive': False, 'lootTimeStarted': False,
        'broadcasterSpawned': False, 'countdownRemaining': NUKETOWN_COUNTDOWN_SECONDS,
        'countdownStepsTriggered': [], 'participants': [], 'spawnReservations': {},
        'clanRestrictions': {}, 'startedBy': str(interaction.user.id),
        'startedAt': int(time.time()), 'kit': kit, 'eventKey': event_name, 'winMessageSent': False,
        'zorpPurpledClans': [], 'clansEverJoined': [],
        'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 3, 'scores': {}, 'roundHistory': []},
        'offlineTracker': {'trackedPlayers': {}, 'lastCheckTime': None, 'monitoringActive': False, 'strikeTracking': {}}
    })
    # Clear any leftover in-memory spawn claims from a previous event on this server
    _nt_claim_key = f"{server_id}:{event_name}"
    state_manager.claimed_spawns.pop(_nt_claim_key, None)
    if team_limit:
        nuketown_event['teamLimit'] = team_limit

    fresh_guild_data = await get_guild_data(guild_id, True, False)
    server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
    if server_index == -1:
        await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
        return

    nuketown_event['eventStartTime'] = int(time.time()) + NUKETOWN_COUNTDOWN_SECONDS
    fresh_guild_data['servers'][server_index].setdefault('nuketownEvents', {})[event_name] = nuketown_event
    await set_guild_data(guild_id, fresh_guild_data, False)

    state_manager.stop_event_monitors(guild_id, server_id)

    server_data['guildId'] = guild_id
    embed_channel_id = nuketown_event.get('embedChannelId') or setup_data.get('announcementChannelId')
    if embed_channel_id:
        channel = await _resolve_channel(guild, int(embed_channel_id))
        if channel:
            ping_role_id = setup_data.get('pingRoleId')
            role_content = f'<@&{ping_role_id}>' if ping_role_id else None
            embed_msg = await channel.send(content=role_content, embed=create_nuketown_embed(nuketown_event, server_data.get('serverName', '')))
            nuketown_event['embedMessageId'] = str(embed_msg.id)
            fresh_guild_data2 = await get_guild_data(guild_id, True, False)
            si2 = next((i for i, s in enumerate(fresh_guild_data2.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si2 != -1:
                fresh_guild_data2['servers'][si2]['nuketownEvents'][event_name]['embedMessageId'] = str(embed_msg.id)
                await set_guild_data(guild_id, fresh_guild_data2, False)

    try:
        _ev_disp_start = _event_display(_event_number_from_key(event_name))
        await NuketownRconHelper.announce(server_data, f'<color=yellow><b><size=40>[{_ev_disp_start}]</size></b></color> <size=35>A {_ev_disp_start} event is starting in {format_time(NUKETOWN_COUNTDOWN_SECONDS)}! Use /nuketown join to participate!</size>')
    except Exception as e:
        logger.error(f"[Nuketown Start] RCON announce failed: {e}")

    _ev_disp_resp = _event_display(_event_number_from_key(event_name))
    await interaction.edit_original_response(
        embed=discord.Embed(
            title=f"☢️ {_ev_disp_resp} Starting!",
            description=(
                f"**{_ev_disp_resp}** on **{server_data.get('serverName')}** is starting!\n\n"
                f"**Countdown:** {format_time(NUKETOWN_COUNTDOWN_SECONDS)}\n**Kit:** {kit}\n"
                f"{'**Team Limit:** ' + str(team_limit) + ' per clan' if team_limit else ''}\n\nPlayers can join with `/nuketown join`!"
            ),
            color=0x00FF00,
            timestamp=datetime.now(timezone.utc)
        )
    )

    _start_countdown_monitor(guild, server_data, event_name)

    if enable_interval and interval_duration:
        nuketown_event['intervalConfig'] = {'active': True, 'duration': interval_duration, 'startedAt': time.time() * 1000}
        try:
            await _start_nuketown_interval(interaction, fresh_guild_data, server_data, nuketown_event['intervalConfig'], event_name)
        except Exception as e:
            logger.error(f"[Nuketown Start] Failed to start interval: {e}")


# ---- Countdown monitor ----

def _start_countdown_monitor(guild: discord.Guild, server_data: dict, event_key: str = NUKETOWN_EVENT_NAME) -> None:
    monitor_id = f"{guild.id}_{server_data.get('serverId')}_countdown"
    task = asyncio.create_task(_run_countdown_monitor(guild, server_data, event_key, monitor_id))
    state_manager.add_monitor(monitor_id, {'task': task})


async def _run_countdown_monitor(guild: discord.Guild, server_data: dict, event_key: str, monitor_id: str) -> None:
    iteration_count = 0
    try:
        while True:
            await asyncio.sleep(1)
            iteration_count += 1
            try:
                fresh_guild_data = await get_guild_data(str(guild.id))
                if not fresh_guild_data or not fresh_guild_data.get('servers'):
                    state_manager.remove_monitor(monitor_id); return
                fresh_server_data = next((s for s in fresh_guild_data['servers'] if s.get('serverId') == server_data.get('serverId')), None)
                if not fresh_server_data:
                    state_manager.remove_monitor(monitor_id); return
                # Restore RCON credentials stripped by guild_data reload
                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if _k in server_data:
                        fresh_server_data[_k] = server_data[_k]
                fresh_nuketown_event = fresh_server_data.get('nuketownEvents', {}).get(event_key)
                if not fresh_nuketown_event:
                    state_manager.remove_monitor(monitor_id); return
                if not fresh_nuketown_event.get('countdownActive') or not fresh_nuketown_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return

                # Use wall clock for accuracy — DB overhead causes drift if we decrement by 1/iter
                event_start_time = fresh_nuketown_event.get('eventStartTime', 0)
                remaining = max(0, event_start_time - int(time.time()))
                fresh_nuketown_event['countdownRemaining'] = remaining

                countdown_steps = [180, 60, 30, 20, 10]
                steps_triggered = fresh_nuketown_event.get('countdownStepsTriggered', [])
                # Catch any steps that were passed (loop may be slow due to DB I/O)
                for step in countdown_steps:
                    if remaining <= step and step not in steps_triggered:
                        steps_triggered.append(step)
                        fresh_nuketown_event['countdownStepsTriggered'] = steps_triggered
                        fresh_server_data['guildId'] = str(guild.id)
                        try:
                            await NuketownRconHelper.announce(fresh_server_data, f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color> <size=35>Event starting in {format_time(step)}!</size>')
                        except Exception:
                            pass

                should_update_embed = remaining % 5 == 0 or remaining <= 15

                server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                if server_index == -1:
                    state_manager.remove_monitor(monitor_id); return
                fresh_guild_data['servers'][server_index].setdefault('nuketownEvents', {})[event_key] = fresh_nuketown_event
                await set_guild_data(str(guild.id), fresh_guild_data, False)

                if should_update_embed:
                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_nuketown_embed(guild, fresh_server_data, fresh_nuketown_event)
                    except Exception as e:
                        logger.error(f"[Nuketown Countdown] Embed update error: {e}")

                if remaining <= 0:
                    # ---- Not-enough-teams guard ------------------------------------------------
                    _joining_clans = get_participating_clans(fresh_nuketown_event)
                    if len(_joining_clans) < 2:
                        logger.warn(
                            f"[Nuketown Countdown] Not enough teams ({len(_joining_clans)}/2 required) — cancelling event."
                        )
                        fresh_nuketown_event['countdownActive'] = False
                        _ti_c = next(
                            (i for i, s in enumerate(fresh_guild_data['servers'])
                             if s.get('serverId') == server_data.get('serverId')), -1
                        )
                        if _ti_c != -1:
                            fresh_guild_data['servers'][_ti_c].setdefault('nuketownEvents', {})[event_key] = fresh_nuketown_event
                            await set_guild_data(str(guild.id), fresh_guild_data, False)
                        fresh_server_data['guildId'] = str(guild.id)
                        # Announce in-game
                        try:
                            await NuketownRconHelper.announce(
                                fresh_server_data,
                                '<color=yellow><b><size=40>[NUKETOWN]</size></b></color> <size=35>Event cancelled — not enough teams joined!</size>'
                            )
                        except Exception:
                            pass
                        # Kill all participants that had already joined
                        for _ep in fresh_nuketown_event.get('participants', []):
                            _egt = _ep.get('gamertag')
                            if _egt:
                                try:
                                    await NuketownRconHelper.kill_player(fresh_server_data, _egt)
                                    await asyncio.sleep(0.25)
                                except Exception:
                                    pass
                        # Post cancellation embed in announcement / embed channel
                        try:
                            _cch_id = (fresh_nuketown_event.get('embedChannelId')
                                       or fresh_nuketown_event.get('setupData', {}).get('announcementChannelId'))
                            if _cch_id:
                                _cch = await _resolve_channel(guild, int(_cch_id))
                                if _cch:
                                    await _cch.send(embed=discord.Embed(
                                        title='☢️ Nuketown Event Cancelled',
                                        description=(
                                            f'The **{_event_display(_event_number_from_key(event_key))}** event on **{fresh_server_data.get("serverName", "")}** '
                                            f'was cancelled — fewer than 2 teams joined.'
                                        ),
                                        color=0xFF0000,
                                        timestamp=datetime.now(timezone.utc)
                                    ))
                        except Exception as _ce:
                            logger.error(f"[Nuketown Countdown] Cancel embed error: {_ce}")
                        # End the event (clears state; interval monitor is preserved by stop_event_monitors)
                        await _end_event(guild, fresh_server_data, fresh_nuketown_event)
                        # If interval was enabled but the interval monitor is no longer running
                        # (e.g. was stopped externally), schedule the next event manually.
                        _icfg = fresh_nuketown_event.get('intervalConfig', {})
                        if _icfg.get('active') and _icfg.get('duration'):
                            _ikey = f"{guild.id}_{server_data.get('serverId')}_interval"
                            if not state_manager.get_monitor(_ikey):
                                _ims_s = int(_icfg['duration']) * 60
                                # Capture variables for the closure
                                _cap_sd = {k: v for k, v in fresh_server_data.items()}
                                _cap_ek = event_key
                                _cap_icfg = dict(_icfg)
                                async def _reschedule_after_cancel(
                                    _sd=_cap_sd, _ek=_cap_ek, _icf=_cap_icfg, _sleep=_ims_s
                                ):
                                    await asyncio.sleep(_sleep)
                                    try:
                                        _rg2 = await get_guild_data(str(guild.id))
                                        _rs2 = next(
                                            (s for s in _rg2.get('servers', [])
                                             if s.get('serverId') == _sd.get('serverId')), None
                                        )
                                        if not _rs2:
                                            return
                                        _rev2 = _rs2.get('nuketownEvents', {}).get(_ek, {})
                                        if _rev2.get('active'):
                                            return  # Another event already started
                                        for _rk in ('rcon_host', 'rcon_port', 'rcon_password'):
                                            if _rk in _sd:
                                                _rs2[_rk] = _sd[_rk]
                                        _rs2['guildId'] = str(guild.id)

                                        class _MockIA:
                                            pass
                                        _mi = _MockIA()
                                        _mi.guild = guild
                                        _mi.guild_id = int(str(guild.id))
                                        _mi.user = type('U', (), {
                                            'id': 0, 'roles': [],
                                            'guild_permissions': type('P', (), {'administrator': True})()
                                        })()
                                        _mi.client = None
                                        _mi.edit_original_response = lambda **kw: asyncio.sleep(0)
                                        await _start_internal(
                                            _mi, _rg2, _rs2,
                                            _rev2.get('teamLimit'), False, None,
                                            _rev2.get('kit', 'NUKETOWN'), _ek
                                        )
                                    except Exception as _rce:
                                        logger.error(f"[Nuketown Reschedule] Error restarting after cancel: {_rce}")
                                asyncio.create_task(_reschedule_after_cancel())
                        state_manager.remove_monitor(monitor_id)
                        return
                    # ---- End not-enough-teams guard ---------------------------------------------

                    # NOTE: remove_monitor is deferred to just before return.
                    # Calling it here would cancel this task on the next await,
                    # silently aborting the gate-open, announce, and monitor start.
                    fresh_nuketown_event['countdownActive'] = False
                    fresh_nuketown_event['eventStartTime'] = int(time.time())
                    ti = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if ti != -1:
                        fresh_guild_data['servers'][ti]['nuketownEvents'][event_key] = fresh_nuketown_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)

                    fresh_server_data['guildId'] = str(guild.id)
                    gate_frequency = fresh_nuketown_event.get('setupData', {}).get('gateFrequency') or 2500
                    # Close any existing broadcaster first (KOTH pattern), then open
                    try:
                        await NuketownRconHelper.remove_broadcaster(fresh_server_data)
                    except Exception:
                        pass
                    await asyncio.sleep(1)
                    try:
                        spawn_result = await NuketownRconHelper.spawn_broadcaster(fresh_server_data, gate_frequency)
                        fresh_nuketown_event['broadcasterSpawned'] = True
                        logger.log(f"[Nuketown] Gates opened at frequency {gate_frequency}: {spawn_result}")
                        _sd = fresh_server_data
                        _gf = gate_frequency
                        async def _close_gates_after_delay():
                            try:
                                await asyncio.sleep(NUKETOWN_GATE_OPEN_SECONDS)
                                await NuketownRconHelper.remove_broadcaster(_sd)
                            except Exception:
                                pass
                        asyncio.create_task(_close_gates_after_delay())
                    except Exception as e:
                        logger.error(f"[Nuketown Countdown] Gate open error: {e}")

                    try:
                        await NuketownRconHelper.announce(fresh_server_data, '<color=yellow><b><size=40>[NUKETOWN]</size></b></color> <size=35>The battle has begun! Fight for your clan!</size>')
                    except Exception:
                        pass

                    # Lock down the event zone: radiation on, no building, pvp allowed
                    try:
                        await NuketownRconHelper.edit_zone(fresh_server_data, event_key, 'radiationdamage', 999)
                        await NuketownRconHelper.edit_zone(fresh_server_data, event_key, 'allowbuilding', 0)
                        await NuketownRconHelper.edit_zone(fresh_server_data, event_key, 'allowpvpdamage', 1)
                    except Exception as _ze:
                        logger.error(f"[Nuketown Countdown] Zone lockdown error: {_ze}")

                    async def _start_delayed_offline_monitor():
                        await asyncio.sleep(30)
                        try:
                            delayed_guild_data = await get_guild_data(str(guild.id))
                            delayed_server_data = next((s for s in delayed_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
                            delayed_event = delayed_server_data.get('nuketownEvents', {}).get(event_key) if delayed_server_data else None
                            if delayed_event and delayed_event.get('active') and not delayed_event.get('countdownActive'):
                                delayed_server_data['guildId'] = str(guild.id)
                                _start_offline_monitor(guild, delayed_server_data, event_key)
                        except Exception as e:
                            logger.error(f"[Nuketown Countdown] Error starting delayed offline monitoring: {e}")

                    asyncio.create_task(_start_delayed_offline_monitor())

                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_nuketown_embed(guild, fresh_server_data, fresh_nuketown_event)
                    except Exception as e:
                        logger.error(f"[Nuketown Countdown] Embed update error: {e}")

                    _start_main_event_monitor(guild, fresh_server_data, event_key)
                    state_manager.remove_monitor(monitor_id)  # After all awaits — safe to cancel now
                    return

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Nuketown Countdown] ERROR in iteration: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Main event monitor ----

def _start_main_event_monitor(guild: discord.Guild, server_data: dict, event_key: str = NUKETOWN_EVENT_NAME) -> None:
    monitor_id = f"{guild.id}_main_{server_data.get('serverId')}"
    task = asyncio.create_task(_run_main_event_monitor(guild, server_data, event_key, monitor_id))
    state_manager.add_monitor(monitor_id, {'task': task})


async def _run_main_event_monitor(guild: discord.Guild, server_data: dict, event_key: str, monitor_id: str) -> None:
    try:
        while True:
            await asyncio.sleep(5)
            try:
                fresh_guild_data = await get_guild_data(str(guild.id))
                if not fresh_guild_data or not fresh_guild_data.get('servers'):
                    state_manager.remove_monitor(monitor_id); return
                fresh_server_data = next((s for s in fresh_guild_data['servers'] if s.get('serverId') == server_data.get('serverId')), None)
                if not fresh_server_data:
                    state_manager.remove_monitor(monitor_id); return
                # Restore RCON credentials stripped by guild_data reload
                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if _k in server_data:
                        fresh_server_data[_k] = server_data[_k]
                fresh_nuketown_event = fresh_server_data.get('nuketownEvents', {}).get(event_key)
                if not fresh_nuketown_event or not fresh_nuketown_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return
                if fresh_nuketown_event.get('countdownActive'):
                    continue
                # Don't interfere while the loot-time monitor owns the flow.
                # Without this guard, should_event_end fires on the winning clan
                # (only survivors left), _handle_round_win -> _end_event clears
                # lootTimeActive in the DB, and the loot monitor exits on its next
                # tick without ever teleporting winners home.
                if fresh_nuketown_event.get('lootTimeActive'):
                    continue
                bo3 = fresh_nuketown_event.get('bestOfThree', {})
                if bo3.get('isMatchComplete'):
                    state_manager.remove_monitor(monitor_id); return
                if should_event_end(fresh_nuketown_event):
                    alive_clans = get_alive_clans(fresh_nuketown_event)
                    winning_clan = next(iter(alive_clans))
                    offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
                    if state_manager.get_monitor(offline_monitor_id):
                        state_manager.remove_monitor(offline_monitor_id)
                    if fresh_nuketown_event.get('offlineTracker'):
                        fresh_nuketown_event['offlineTracker']['monitoringActive'] = False
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['nuketownEvents'][event_key] = fresh_nuketown_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                    fresh_server_data['guildId'] = str(guild.id)
                    await _handle_round_win(guild, fresh_server_data, fresh_nuketown_event, winning_clan)
                    # Do NOT remove the monitor here when the match continues.
                    # _start_next_round (called inside _handle_round_win on a non-final
                    # round) no longer creates a second monitor — this loop is reused.
                    # If the match is now complete the top-of-loop isMatchComplete check
                    # will exit on the very next iteration.
                    continue
                # Live event with no win yet — keep the embed fresh so kills/deaths
                # show up on the event feed in real time.
                try:
                    fresh_server_data['guildId'] = str(guild.id)
                    await update_nuketown_embed(guild, fresh_server_data, fresh_nuketown_event)
                except Exception as _ue:
                    logger.error(f"[Nuketown Main Monitor] Embed update error: {_ue}")
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Nuketown Main Monitor] Error: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Offline monitor ----

def _start_offline_monitor(guild: discord.Guild, server_data: dict, event_key: str = NUKETOWN_EVENT_NAME) -> None:
    monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
    task = asyncio.create_task(_run_offline_monitor(guild, server_data, event_key, monitor_id))
    state_manager.add_monitor(monitor_id, {'task': task})


async def _run_offline_monitor(guild: discord.Guild, server_data: dict, event_key: str, monitor_id: str) -> None:
    try:
        while True:
            await asyncio.sleep(10)
            try:
                fresh_guild_data = await get_guild_data(str(guild.id))
                fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
                if fresh_server_data:
                    for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                        if _k in server_data:
                            fresh_server_data[_k] = server_data[_k]
                fresh_nuketown_event = fresh_server_data.get('nuketownEvents', {}).get(event_key) if fresh_server_data else None
                if not fresh_nuketown_event or not fresh_nuketown_event.get('active') or fresh_nuketown_event.get('countdownActive'):
                    state_manager.remove_monitor(monitor_id); return

                try:
                    online_result = await get_online_players(str(guild.id), server_data.get('serverId'), 8000)
                except NotImplementedError:
                    logger.error(f"[Nuketown Offline] get_online_players not implemented — skipping")
                    continue

                if not online_result.get('success'):
                    continue

                online_players_set = {name.lower().strip() for name in online_result.get('players', [])}

                # Sleeping detection is best-effort — depends on the server panel's
                # playerlist exposing a sleeping flag (see helpers/whos_online.py).
                # If it can't tell us, this set is just empty and only the
                # disconnect path fires, same as before.
                sleeping_players_set = set()
                try:
                    sleeping_result = await get_sleeping_players(str(guild.id), server_data.get('serverId'), 8000)
                    if sleeping_result.get('success'):
                        sleeping_players_set = {name.lower().strip() for name in sleeping_result.get('players', [])}
                except Exception as _sleep_exc:
                    logger.debug(f"[Nuketown Offline] get_sleeping_players error: {_sleep_exc}")

                if not fresh_nuketown_event.get('offlineTracker'):
                    fresh_nuketown_event['offlineTracker'] = {'trackedPlayers': {}, 'lastCheckTime': time.time() * 1000, 'monitoringActive': True}
                if not fresh_nuketown_event['offlineTracker'].get('strikeTracking'):
                    fresh_nuketown_event['offlineTracker']['strikeTracking'] = {}

                needs_update = False
                participants = fresh_nuketown_event.get('participants', [])
                remove_indexes = []

                for idx, participant in enumerate(participants):
                    if participant.get('isDead'):
                        continue
                    gamertag = participant.get('gamertag', '').lower().strip()
                    if not gamertag:
                        continue
                    is_online = gamertag in online_players_set
                    is_sleeping = is_online and gamertag in sleeping_players_set
                    strike_key = f"{participant.get('clan', '')}_{gamertag}"
                    strike_tracking = fresh_nuketown_event['offlineTracker']['strikeTracking']

                    if not is_online or is_sleeping:
                        new_strikes = strike_tracking.get(strike_key, 0) + 1
                        strike_tracking[strike_key] = new_strikes
                        if new_strikes >= 3:
                            reason = 'sleeping' if is_sleeping else 'offline_disconnect'

                            # Actually kill them in-game (not just flag them dead in
                            # our data) so a sleeper/disconnector doesn't linger as a
                            # live body on the field.
                            try:
                                fresh_server_data['guildId'] = str(guild.id)
                                await NuketownRconHelper.kill_player(fresh_server_data, participant.get('gamertag'))
                            except Exception as _kill_exc:
                                logger.error(f"[Nuketown Offline] Failed to kill {participant.get('gamertag')}: {_kill_exc}")

                            # Remove ONLY this player from the active participant
                            # list (their teammates are untouched) and remember
                            # them as reconnect-eligible so they — and only they —
                            # can use /nuketown join again mid-match to come back in.
                            remove_indexes.append(idx)
                            fresh_nuketown_event.setdefault('reconnectEligible', {})[participant.get('discordId')] = {
                                'gamertag': participant.get('gamertag'),
                                'clan': participant.get('clan'),
                                'removedAt': time.time() * 1000,
                                'reason': reason,
                            }
                            needs_update = True
                            strike_tracking.pop(strike_key, None)

                            try:
                                fresh_server_data['guildId'] = str(guild.id)
                                verb = 'going AFK/asleep' if reason == 'sleeping' else 'disconnecting'
                                await NuketownRconHelper.announce(
                                    fresh_server_data,
                                    f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color> {participant.get("gamertag")} was eliminated for {verb}. They can rejoin with /nuketown join!'
                                )
                            except Exception:
                                pass
                        else:
                            needs_update = True
                    else:
                        if strike_key in strike_tracking:
                            del strike_tracking[strike_key]
                            needs_update = True

                if remove_indexes:
                    for idx in sorted(remove_indexes, reverse=True):
                        participants.pop(idx)
                    fresh_nuketown_event['participants'] = participants

                fresh_nuketown_event['offlineTracker']['lastCheckTime'] = time.time() * 1000
                fresh_nuketown_event['offlineTracker']['monitoringActive'] = True

                if needs_update:
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['nuketownEvents'][event_key] = fresh_nuketown_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                        try:
                            fresh_server_data['guildId'] = str(guild.id)
                            await update_nuketown_embed(guild, fresh_server_data, fresh_nuketown_event)
                        except Exception as e:
                            logger.error(f"[Nuketown Offline] Embed update error: {e}")

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Nuketown Offline] Error: {e}")
    except asyncio.CancelledError:
        pass


# ---- Single-round last-team-standing win ----

async def _record_event_win(guild_id: str, server_id: str, event_type: str, event_name: str, winning_clan: str) -> None:
    """
    Upsert a clan win into the event_leaderboard SQLite table.
    The deploy_leaderboard_panel cog reads from this table.
    gamer_tag stores the clan tag; one row per (guild, server, event_type, event_name, clan).
    """
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            await _db.execute('''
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
            ''')
            await _db.execute('''
                INSERT INTO event_leaderboard
                    (guild_id, server_id, event_type, event_name, gamer_tag, points, wins, participations)
                VALUES (?, ?, ?, ?, ?, 1, 1, 1)
                ON CONFLICT(guild_id, server_id, event_type, event_name, gamer_tag)
                DO UPDATE SET points = points + 1, wins = wins + 1, participations = participations + 1
            ''', (int(guild_id), server_id, event_type, event_name, winning_clan))
            await _db.commit()
        logger.log(f"[Leaderboard] Recorded win for {winning_clan} ({event_type}/{event_name})")
    except Exception as e:
        logger.error(f"[Leaderboard] Error recording win: {e}")



async def _record_event_participation(guild_id: str, server_id: str, event_type: str, event_name: str, clan_name: str) -> None:
    """Record a participation (no win/points) for a clan in the event_leaderboard table."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            await _db.execute('''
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
            ''')
            await _db.execute('''
                INSERT INTO event_leaderboard
                    (guild_id, server_id, event_type, event_name, gamer_tag, points, wins, participations)
                VALUES (?, ?, ?, ?, ?, 0, 0, 1)
                ON CONFLICT(guild_id, server_id, event_type, event_name, gamer_tag)
                DO UPDATE SET participations = participations + 1
            ''', (int(guild_id), server_id, event_type, event_name, clan_name))
            await _db.commit()
    except Exception as e:
        logger.error(f"[Leaderboard] Error recording participation for {clan_name}: {e}")

async def _handle_round_win(guild: discord.Guild, server_data: dict, nuketown_event: dict, winning_clan: str) -> None:
    """
    Bo3 first-to-2 round handler.

    • If the winning clan now has 2+ round wins  → match complete → loot time.
    • Otherwise                                  → announce round result, reset
                                                   dead/alive state, start next round.
    """
    try:
        bo3 = nuketown_event.setdefault('bestOfThree', {
            'scores': {}, 'currentRound': 1, 'maxRounds': 3,
            'roundHistory': [], 'isMatchComplete': False,
        })
        # Guarantee maxRounds is 3 even for events created before this fix.
        bo3['maxRounds'] = 3

        bo3['scores'].setdefault(winning_clan, 0)
        bo3['scores'][winning_clan] += 1
        current_round = bo3.get('currentRound', 1)
        bo3.setdefault('roundHistory', []).append({'round': current_round, 'winner': winning_clan})

        winning_score = bo3['scores'][winning_clan]
        match_complete = winning_score >= 2  # first to 2 wins

        score_parts = [f"{c}: {s}" for c, s in bo3['scores'].items()]
        score_str   = ' | '.join(score_parts)

        if match_complete:
            bo3['isMatchComplete'] = True
        else:
            bo3['isMatchComplete'] = False
            bo3['currentRound']    = current_round + 1

        # Persist updated state before any further async work
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['nuketownEvents'][nuketown_event['eventKey']] = nuketown_event
            await set_guild_data(str(guild.id), guild_data, False)

        if match_complete:
            # ── Full match won ──────────────────────────────────────────────
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    f' <size=35>{winning_clan} wins the Bo3! CONGRATULATIONS!'
                    f' Final score: {score_str}</size>'
                )
            except Exception:
                pass
            try:
                embed_channel_id = nuketown_event.get('embedChannelId')
                if embed_channel_id:
                    channel = await _resolve_channel(guild, int(embed_channel_id))
                    if channel:
                        clan_stats = calculate_clan_stats(nuketown_event)
                        await channel.send(embed=create_results_embed(
                            nuketown_event, server_data.get('serverName', ''), winning_clan, clan_stats
                        ))
                        nuketown_event['winMessageSent'] = True
            except Exception as e:
                logger.error(f"[Nuketown] Error sending results embed: {e}")
            try:
                await _record_event_win(
                    str(guild.id), server_data.get('serverId', ''),
                    'nuketown', nuketown_event.get('eventKey', 'nuketown'), winning_clan
                )
                for _clan in get_participating_clans(nuketown_event):
                    if _clan != winning_clan:
                        await _record_event_participation(
                            str(guild.id), server_data.get('serverId', ''),
                            'nuketown', nuketown_event.get('eventKey', 'nuketown'), _clan
                        )
            except Exception as e:
                logger.error(f"[Nuketown] Error recording leaderboard win: {e}")
            try:
                await _add_nuketown_event_point(guild, server_data, winning_clan)
            except Exception as e:
                logger.error(f"[Nuketown] Error adding legacy event point: {e}")
            await _start_loot_time_system(guild, server_data, nuketown_event, winning_clan)

        else:
            # ── Round won, match continues ──────────────────────────────────
            next_round = current_round + 1
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[NUKETOWN (Bo3)]</size></b></color>'
                    f' <size=35>{winning_clan} wins Round {current_round}!'
                    f' Score: {score_str}. Round {next_round} starting soon...</size>'
                )
            except Exception:
                pass
            try:
                embed_channel_id = nuketown_event.get('embedChannelId')
                if embed_channel_id:
                    channel = await _resolve_channel(guild, int(embed_channel_id))
                    if channel:
                        round_embed = discord.Embed(
                            title=f"☢️ Nuketown Bo3 — Round {current_round} Complete",
                            description=(
                                f"**{winning_clan}** wins Round {current_round}!\n\n"
                                f"Score: `{score_str}`\n\n"
                                f"Round {next_round} starting soon…"
                            ),
                            color=0x00FFFF,
                            timestamp=datetime.now(timezone.utc),
                        )
                        await channel.send(embed=round_embed)
            except Exception as e:
                logger.error(f"[Nuketown] Error sending round win embed: {e}")

            # Brief pause so players can see the announcement, then next round
            await asyncio.sleep(5)
            await _reset_round_state(guild, server_data, nuketown_event)
            await _start_next_round(guild, server_data, nuketown_event)

    except Exception as e:
        logger.error(f"[Nuketown] Error handling round win: {e}")
        logger.error(traceback.format_exc())


async def _reset_round_state(guild: discord.Guild, server_data: dict, nuketown_event: dict) -> None:
    try:
        for participant in nuketown_event.get('participants', []):
            participant['isDead'] = False
            participant['deathTime'] = None
            participant['deathReason'] = None
        if nuketown_event.get('offlineTracker', {}).get('strikeTracking'):
            nuketown_event['offlineTracker']['strikeTracking'].clear()
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['nuketownEvents'][nuketown_event['eventKey']] = nuketown_event
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Nuketown] Error resetting round state: {e}")


async def _start_next_round(guild: discord.Guild, server_data: dict, nuketown_event: dict) -> None:
    try:
        current_round = nuketown_event['bestOfThree']['currentRound']
        spawn_points = nuketown_event.get('spawnPoints', [])
        participants_by_spawn: dict = {}
        for participant in nuketown_event.get('participants', []):
            if participant.get('assignedSpawn') is not None and not participant.get('isDead'):
                participants_by_spawn.setdefault(participant['assignedSpawn'], []).append(participant)
        for spawn_index, participants in participants_by_spawn.items():
            if spawn_index < len(spawn_points) and spawn_points[spawn_index]:
                gamertags = [p['gamertag'] for p in participants]
                await NuketownRconHelper.batch_teleport_players(server_data, gamertags, spawn_points[spawn_index]['coordinates'], 1000)
                kit_to_give = nuketown_event.get('kit', 'KOTH')
                for participant in participants:
                    try:
                        await NuketownRconHelper.give_kit(server_data, participant['gamertag'], kit_to_give)
                        await asyncio.sleep(0.5)
                    except Exception as e:
                        logger.error(f"[Nuketown] Failed to give kit to {participant['gamertag']}: {e}")
        try:
            await NuketownRconHelper.announce(server_data, f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color> <size=35>Round {current_round} starting in 10 seconds!</size>')
        except Exception:
            pass
        await asyncio.sleep(10)
        gate_frequency = nuketown_event.get('setupData', {}).get('gateFrequency') or 2500
        spawn_result = await NuketownRconHelper.spawn_broadcaster(server_data, gate_frequency)
        try:
            await NuketownRconHelper.announce(server_data, f'<color=yellow><b><size=40>[NUKETOWN (Bo3)]</size></b></color> <size=35>Round {current_round} begins NOW!</size>')
        except Exception:
            pass
        if spawn_result['success']:
            async def _remove():
                await asyncio.sleep(NUKETOWN_GATE_OPEN_SECONDS)
                await NuketownRconHelper.remove_broadcaster(server_data)
            asyncio.create_task(_remove())
        server_data['guildId'] = str(guild.id)
        await update_nuketown_embed(guild, server_data, nuketown_event)
        # Do NOT call _start_main_event_monitor here — the existing monitor loop
        # (in _run_main_event_monitor) continues running after _handle_round_win
        # returns, so starting a second one would register a replacement under the
        # same monitor_id and then the old loop's post-return cleanup would kill it.
        _start_offline_monitor(guild, server_data, nuketown_event['eventKey'])
    except Exception as e:
        logger.error(f"[Nuketown Bo3] Error starting next round: {e}")


# ---- Loot time system ----

async def _start_loot_time_system(guild: discord.Guild, server_data: dict, nuketown_event: dict, winning_clan: str) -> None:
    """
    Run the full loot-time flow inline — no separate monitor task.

    Flow:
      1. TP winners to middle (if configured)
      2. Announce loot start
      3. Sleep through the loot period with milestone announcements:
           60 s remaining → "1 minute remaining!"
           30 s remaining → "30 seconds remaining!"
            0 s remaining → 10-second tick-by-tick countdown
      4. Announce end, TP winners to clan home, end event.

    Running inline means nothing can cancel this via stop_event_monitors.
    The main event monitor skips its loop body while lootTimeActive is True.
    """
    try:
        middle_coordinates = nuketown_event.get('setupData', {}).get('middleCoordinates')

        winning_participants = _get_all_winning_team_participants(nuketown_event, winning_clan)
        if not winning_participants:
            await _end_event(guild, server_data, nuketown_event)
            return

        nuketown_event['lootTimeActive'] = True
        nuketown_event['lootTimeStarted'] = True
        nuketown_event['lootTimeEndTime'] = int(time.time()) + NUKETOWN_LOOT_TIME_SECONDS

        # Stop the offline monitor — loot phase doesn't need it
        offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
        if state_manager.get_monitor(offline_monitor_id):
            state_manager.remove_monitor(offline_monitor_id)

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['nuketownEvents'][nuketown_event['eventKey']] = nuketown_event
            await set_guild_data(str(guild.id), guild_data, False)

        server_data['guildId'] = str(guild.id)
        loot_secs = NUKETOWN_LOOT_TIME_SECONDS

        # ── Phase 1: TP to middle (or stay in place) + loot-start announcement ──
        if middle_coordinates:
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    f' <size=35>Winners have {loot_secs // 60} minutes to loot!'
                    f' Teleporting to middle...</size>'
                )
            except Exception:
                pass
            winner_gamertags = [p['gamertag'] for p in winning_participants]
            teleport_result = await NuketownRconHelper.batch_teleport_players(
                server_data, winner_gamertags, middle_coordinates, 1000
            )
            if teleport_result.get('successCount', 0) > 0:
                try:
                    await NuketownRconHelper.announce(
                        server_data,
                        f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                        f' {teleport_result["successCount"]} winners teleported to middle!'
                        f' Loot time: {loot_secs // 60} minutes!'
                    )
                except Exception:
                    pass
        # Brief pause so players finish loading before we announce start
        await asyncio.sleep(5)
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                f' <size=35>Loot time has started! {loot_secs // 60} minutes to loot!</size>'
            )
        except Exception:
            pass

        # ── Phase 2: Inline countdown — milestones then tick-by-tick at 10 s ───
        # Budget after the 5 s sleep above.
        budget = loot_secs - 5

        # Sleep until 60 s remaining
        if budget > 70:
            await asyncio.sleep(budget - 70)
            budget = 70
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    ' <size=35>Loot time: 1 minute remaining!</size>'
                )
            except Exception:
                pass

        # Sleep until 30 s remaining
        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    ' <size=35>Loot time: 30 seconds remaining!</size>'
                )
            except Exception:
                pass

        # Sleep until 10 s remaining
        if budget > 10:
            await asyncio.sleep(budget - 10)

        # 10-second tick-by-tick countdown
        for secs in range(10, 0, -1):
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    f' <size=35>Loot time ending in {secs}...</size>'
                )
            except Exception:
                pass
            await asyncio.sleep(1)

        # ── Phase 3: Teleport winners home, end event ─────────────────────────
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {winning_clan} back to clan home!</size>'
            )
        except Exception:
            pass
        await asyncio.sleep(2)
        await _teleport_winners_back(
            guild, server_data, winning_participants,
            nuketown_event.get('eventKey', NUKETOWN_EVENT_NAME)
        )
        await _end_event(guild, server_data, nuketown_event)

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Nuketown Loot] Error in loot time system: {e}")
        logger.error(traceback.format_exc())
        await _end_event(guild, server_data, nuketown_event)


def _get_all_winning_team_participants(nuketown_event: dict, winning_clan: str) -> list:
    return [
        p for p in nuketown_event.get('participants', [])
        if (p.get('clan') == winning_clan and p.get('gamertag') and not p.get('isTemporary'))
    ]


async def _teleport_winners_back(guild: discord.Guild, server_data: dict, winning_participants: list, event_key: str = NUKETOWN_EVENT_NAME) -> None:
    try:
        if not winning_participants:
            return
        fresh_guild_data = await get_guild_data(str(guild.id))
        fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
        if fresh_server_data:
            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                if _k in server_data:
                    fresh_server_data[_k] = server_data[_k]
        fresh_nuketown_event = fresh_server_data.get('nuketownEvents', {}).get(event_key) if fresh_server_data else None
        if not fresh_nuketown_event:
            return

        winning_clan = winning_participants[0].get('clan')
        # Look up home from koth_clan_homes SQLite table (sethome cog)
        home_coords = None
        if winning_clan and fresh_server_data:
            _home_server_id = fresh_server_data.get('serverId')
            if _home_server_id:
                home_coords = await _db_get_clan_home(guild.id, _home_server_id, winning_clan)
        # Legacy fallback — clanHomes stored in guild_data JSON
        if not home_coords and fresh_server_data and winning_clan:
            _legacy = fresh_server_data.get('clanHomes', {}).get(winning_clan)
            if _legacy:
                home_coords = _legacy.get('coordinates')

        if not home_coords:
            logger.warning(f"[Nuketown Return] No home coords found for clan '{winning_clan}' "
                           f"(guild={guild.id}, server={server_data.get('serverId')}). "
                           f"Falling back to originalPosition per participant.")
        success_count = 0
        for i, participant in enumerate(winning_participants):
            coords = home_coords or participant.get('originalPosition')
            if not coords:
                logger.warning(f"[Nuketown Return] No coords for {participant.get('gamertag')} — skipping.")
                continue
            result = await NuketownRconHelper.teleport_player(server_data, participant['gamertag'], coords)
            if result['success']:
                success_count += 1
            if i < len(winning_participants) - 1:
                await asyncio.sleep(1)

        server_data['guildId'] = str(guild.id)
        try:
            await NuketownRconHelper.announce(server_data, f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color> {success_count} winners from {winning_clan} returned to their clan home! Event complete!')
        except Exception:
            pass
    except Exception as e:
        logger.error(f"[Nuketown Return] Error teleporting winners back: {e}")


# ---- Event end ----

async def _end_event(guild: discord.Guild, server_data: dict, nuketown_event: dict) -> None:
    try:
        event_key = nuketown_event.get('eventKey', NUKETOWN_EVENT_NAME)
        # Restore any zorp zones that were purpled when clans joined this event
        try:
            await _zorp_restore_all_zones(server_data, nuketown_event)
        except Exception as _ze:
            logger.error(f"[Nuketown Zorp] Error restoring zones on end: {_ze}")
        nuketown_event['active'] = False
        nuketown_event['countdownActive'] = False
        nuketown_event['lootTimeActive'] = False
        nuketown_event['spawnReservations'] = {}
        nuketown_event['zorpPurpledClans'] = []
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['nuketownEvents'][event_key] = nuketown_event
            await set_guild_data(str(guild.id), guild_data, False)
        state_manager.stop_event_monitors(str(guild.id), server_data.get('serverId'))
        state_manager.clear_join_queue(str(guild.id))
        # Clear in-memory spawn claims so the next event starts with a clean slate
        _nt_clear_keys = [k for k in state_manager.claimed_spawns if k.startswith(f"{server_data.get('serverId')}:")]
        for _nt_k in _nt_clear_keys:
            state_manager.claimed_spawns.pop(_nt_k, None)
    except Exception as e:
        logger.error(f"[Nuketown] Error ending event: {e}")


# ---- Leaderboard ----

async def _add_nuketown_event_point(guild: discord.Guild, server_data: dict, winning_clan: str) -> dict:
    try:
        if not server_data.get('leaderboard') or not server_data['leaderboard'].get('events'):
            return {'success': False, 'reason': 'No event leaderboard configured'}
        nuketown_event_entry = next(
            (e for e in server_data['leaderboard']['events'].values() if e.get('name') == 'Nuketown'),
            None
        )
        if not nuketown_event_entry:
            return {'success': False, 'reason': 'Nuketown event not configured in leaderboard'}
        if not server_data.get('clans') or not server_data['clans'].get(winning_clan):
            return {'success': False, 'reason': 'Winning clan not found'}
        clan_data = server_data['clans'][winning_clan]
        if not clan_data.get('roleId'):
            return {'success': False, 'reason': 'Winning clan has no role'}
        clan_role = guild.get_role(int(clan_data['roleId']))
        if not clan_role:
            return {'success': False, 'reason': 'Clan role not found in guild'}
        role_id = str(clan_role.id)
        nuketown_event_entry.setdefault('points', {})
        nuketown_event_entry['points'].setdefault(role_id, 0)
        nuketown_event_entry['points'][role_id] += 1
        new_total = nuketown_event_entry['points'][role_id]
        await _update_nuketown_event_embed(guild, server_data, nuketown_event_entry)
        return {'success': True, 'clanName': winning_clan, 'roleName': clan_role.name, 'newTotal': new_total}
    except Exception as e:
        logger.error(f"[Nuketown Event Points] Error adding point for clan {winning_clan}: {e}")
        return {'success': False, 'reason': str(e)}


async def _update_nuketown_event_embed(guild: discord.Guild, server_data: dict, event_entry: dict) -> None:
    try:
        leaderboard_channel_id = server_data.get('leaderboard', {}).get('leaderboardChannelId')
        if not leaderboard_channel_id:
            return
        leaderboard_channel = await _resolve_channel(guild, int(leaderboard_channel_id))
        if not leaderboard_channel or not isinstance(leaderboard_channel, discord.abc.Messageable):
            return
        if not event_entry.get('embedMessageId'):
            return
        try:
            existing_message = await leaderboard_channel.fetch_message(int(event_entry['embedMessageId']))
            roles_points = sorted(
                [{'roleId': rid, 'points': pts} for rid, pts in (event_entry.get('points') or {}).items()],
                key=lambda x: x['points'], reverse=True
            )
            if not roles_points:
                description = f"Welcome to the **{event_entry.get('name', 'Nuketown')}** leaderboard!\n\nNo points awarded yet."
            else:
                description = f"Current standings for **{event_entry.get('name', 'Nuketown')}**:\n\n"
                for i, rp in enumerate(roles_points):
                    medal = ('🥇' if i == 0 else '🥈' if i == 1 else '🥉' if i == 2 else f"{i + 1}.")
                    description += f"{medal} <@&{rp['roleId']}> - **{rp['points']}** points\n"
            embed = discord.Embed(
                title=f"🏆 {event_entry.get('name', 'Nuketown')} Leaderboard",
                description=description,
                color=0xFF0000,
                timestamp=datetime.now(timezone.utc)
            )
            embed.set_thumbnail(url='https://i.imgur.com/Ldc7r85.png')
            embed.set_footer(
                text=f"{server_data.get('serverName', '')} - Last Updated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}",
                icon_url=guild.icon.url if guild.icon else ''
            )
            await existing_message.edit(embed=embed)
        except Exception as e:
            logger.error(f"[Nuketown Event Points] Failed to update leaderboard embed: {e}")
    except Exception as e:
        logger.error(f"[Nuketown Event Points] Error updating embed: {e}")


# ---- Interval ----

async def _start_nuketown_interval(
    interaction: discord.Interaction,
    guild_data: dict,
    target_server_data: dict,
    interval_config: dict,
    event_name: str = NUKETOWN_EVENT_NAME
) -> bool:
    try:
        guild_id = str(interaction.guild_id)
        server_id = target_server_data.get('serverId')
        interval_key = f"{guild_id}_{server_id}_interval"
        interval_ms = interval_config['duration'] * 60 * 1000

        existing = state_manager.get_monitor(interval_key)
        if existing:
            state_manager.remove_monitor(interval_key)

        if not interval_config.get('duration') or not (1 <= interval_config['duration'] <= 480):
            raise ValueError(f"Invalid interval duration: {interval_config.get('duration')}")

        event_count = 0
        successful_events = 0
        failed_events = 0

        async def schedule_loop():
            nonlocal event_count, successful_events, failed_events
            while True:
                await asyncio.sleep(interval_ms / 1000)
                event_count += 1
                try:
                    fresh_guild = await interaction.client.fetch_guild(int(guild_id))
                    fresh_guild_data = await get_guild_data(guild_id)
                    if not fresh_guild_data or not fresh_guild_data.get('servers'):
                        state_manager.remove_monitor(interval_key); return
                    fresh_server_data = next((s for s in fresh_guild_data['servers'] if s.get('serverId') == server_id), None)
                    fresh_nuketown_event = fresh_server_data.get('nuketownEvents', {}).get(event_name) if fresh_server_data else None
                    if not fresh_nuketown_event or not fresh_nuketown_event.get('intervalConfig', {}).get('active'):
                        state_manager.remove_monitor(interval_key); return
                    if fresh_nuketown_event.get('active') or fresh_nuketown_event.get('countdownActive'):
                        continue

                    class MockInteraction:
                        def __init__(self, _guild, _guild_id, _client):
                            self.guild = _guild
                            self.guild_id = int(_guild_id)
                            self.user = type('User', (), {
                                'id': _client.user.id,
                                'roles': [],
                                'guild_permissions': type('Perms', (), {'administrator': True})()
                            })()
                            self.client = _client

                        async def edit_original_response(self, **kwargs):
                            pass

                    mock = MockInteraction(fresh_guild, guild_id, interaction.client)
                    fresh_server_data['guildId'] = guild_id
                    await _start_internal(mock, fresh_guild_data, fresh_server_data, fresh_nuketown_event.get('teamLimit'), False, None, fresh_nuketown_event.get('kit', 'NUKETOWN'), event_name)
                    successful_events += 1

                    stats_guild_data = await get_guild_data(guild_id)
                    stats_server_data = next((s for s in stats_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
                    stats_event = stats_server_data.get('nuketownEvents', {}).get(event_name) if stats_server_data else None
                    if stats_event and stats_event.get('intervalConfig'):
                        stats_event['intervalConfig'].update({
                            'totalEventsRun': event_count,
                            'successfulEvents': successful_events,
                            'failedEvents': failed_events,
                            'nextEventTime': (time.time() * 1000) + interval_ms,
                            'lastEventTime': time.time() * 1000
                        })
                        si = next((i for i, s in enumerate(stats_guild_data['servers']) if s.get('serverId') == server_id), -1)
                        if si != -1:
                            stats_guild_data['servers'][si]['nuketownEvents'][event_name] = stats_event
                            await set_guild_data(guild_id, stats_guild_data, False)

                except asyncio.CancelledError:
                    return
                except Exception as e:
                    failed_events += 1
                    logger.error(f"[Nuketown Interval] Error in automated event: {e}")

        task = asyncio.create_task(schedule_loop())
        state_manager.add_monitor(interval_key, {'task': task, 'config': interval_config, 'started_at': time.time() * 1000, 'interval_ms': interval_ms})

        db_guild_data = await get_guild_data(guild_id)
        db_server_data = next((s for s in db_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
        if db_server_data and db_server_data.get('nuketownEvents', {}).get(event_name):
            db_server_data['nuketownEvents'][event_name]['intervalConfig'] = {
                **interval_config, 'active': True, 'startedAt': time.time() * 1000,
                'nextEventTime': (time.time() * 1000) + interval_ms,
                'totalEventsRun': 0, 'successfulEvents': 0, 'failedEvents': 0, 'monitorKey': interval_key
            }
            si = next((i for i, s in enumerate(db_guild_data['servers']) if s.get('serverId') == server_id), -1)
            if si != -1:
                db_guild_data['servers'][si] = db_server_data
                await set_guild_data(guild_id, db_guild_data, False)

        return True
    except Exception as e:
        logger.error(f"[Nuketown Interval] CRITICAL ERROR starting interval: {e}")
        interval_key = f"{interaction.guild_id}_{target_server_data.get('serverId')}_interval"
        if state_manager.get_monitor(interval_key):
            state_manager.remove_monitor(interval_key)
        raise


# ---------------------------------------------------------------------------
# /nuketown join
# ---------------------------------------------------------------------------

JOIN_TIMEOUT_MS = 60000
# RCE servers can take tens of seconds to process a kill and respawn.
JOIN_RESPAWN_TIMEOUT_SECONDS = 90


async def _background_nuketown_join(
    interaction: discord.Interaction,
    guild: discord.Guild,
    server_data: dict,
    gamertag: str,
    clan: str,
    event_name: str,
    assigned_spawn: int,
    spawn_coords: dict,
    kit_name: str,
    user_id: str,
    is_new_clan: bool,
) -> None:
    """Run kill/respawn/teleport/kit work after the Discord join is committed."""
    guild_id = str(guild.id)
    server_id = server_data.get('serverId')
    resp_future = asyncio.get_running_loop().create_future()
    async def _resp_timeout_handler():
        await asyncio.sleep(JOIN_RESPAWN_TIMEOUT_SECONDS)
        if not resp_future.done():
            resp_future.set_result(False)
    resp_task = asyncio.create_task(_resp_timeout_handler())
    state_manager.add_respawn_listener(server_id, {
        'gamertag': gamertag.lower().strip(),
        'originalGamertag': gamertag,
        'future': resp_future,
        'timeout_task': resp_task,
        'userId': user_id,
        'createdAt': time.time() * 1000,
    })
    teleport_result = {'success': False, 'error': 'Player did not complete the respawn sequence'}
    kit_result = None
    try:
        kill_result = await NuketownRconHelper.kill_player(server_data, gamertag)
        if not kill_result.get('success'):
            error = kill_result.get('error') or 'The server did not accept a kill command.'
            logger.error(f"[Nuketown Join BG] Failed to kill {gamertag}: {error}")
            try:
                await interaction.edit_original_response(embed=discord.Embed(
                    title='❌ Nuketown Join Failed',
                    description=f"Could not start your respawn sequence for **{gamertag}**.\n`{error}`",
                    color=0xFF0000,
                ))
            except Exception as edit_error:
                logger.error(f"[Nuketown Join BG] Could not update Discord status: {edit_error}")
        else:
            # The listener is registered before the kill command, so a fast
            # respawn event cannot be missed. Tell the player what is happening
            # rather than announcing success before teleport + kit complete.
            try:
                await interaction.edit_original_response(embed=discord.Embed(
                    title='⏳ Waiting for Player to Respawn',
                    description=(
                        f"**{gamertag}** was sent into the respawn sequence.\n\n"
                        "Waiting for the server to confirm the respawn. "
                        "Once confirmed, I’ll teleport you to your assigned spawn and give your kit."
                    ),
                    color=0xFFFF00,
                ))
            except Exception as edit_error:
                logger.error(f"[Nuketown Join BG] Could not update waiting status: {edit_error}")

            try:
                respawned = await asyncio.wait_for(
                    asyncio.shield(resp_future),
                    timeout=JOIN_RESPAWN_TIMEOUT_SECONDS + 1,
                )
            except asyncio.TimeoutError:
                respawned = False

            if not respawned:
                teleport_result = {
                    'success': False,
                    'error': f'Respawn was not confirmed within {JOIN_RESPAWN_TIMEOUT_SECONDS}s',
                }
                logger.error(
                    f"[Nuketown Join BG] Respawn was not confirmed for {gamertag} "
                    f"within {JOIN_RESPAWN_TIMEOUT_SECONDS}s; skipping teleport and kit."
                )
                try:
                    await interaction.edit_original_response(embed=discord.Embed(
                        title='❌ Respawn Not Detected',
                        description=(
                            f"The server did not confirm **{gamertag}** respawning within "
                            f"{JOIN_RESPAWN_TIMEOUT_SECONDS} seconds.\n"
                            "You have not been marked as successfully joined, and the bot did not give the kit. "
                            "Please try again or ask an event admin to check the server logs."
                        ),
                        color=0xFF0000,
                    ))
                except Exception as edit_error:
                    logger.error(f"[Nuketown Join BG] Could not update respawn timeout: {edit_error}")
            else:
                logger.log(f"[Nuketown Join BG] Respawn confirmed; teleporting {gamertag} to spawn {assigned_spawn + 1}")
                try:
                    await interaction.edit_original_response(embed=discord.Embed(
                        title='📍 Respawn Confirmed — Teleporting',
                        description=f"**{gamertag}** respawned. Teleporting you to **Spawn {assigned_spawn + 1}** now...",
                        color=0x3498DB,
                    ))
                except Exception as edit_error:
                    logger.error(f"[Nuketown Join BG] Could not update teleport status: {edit_error}")

                teleport_result = await NuketownRconHelper.teleport_player(server_data, gamertag, spawn_coords)
                if not teleport_result.get('success'):
                    error = teleport_result.get('error') or 'The server did not confirm the teleport.'
                    logger.error(f"[Nuketown Join BG] Teleport failed for {gamertag}: {error}")
                    try:
                        await interaction.edit_original_response(embed=discord.Embed(
                            title='❌ Teleport Failed',
                            description=(
                                f"**{gamertag}** respawned, but the server did not confirm the teleport to "
                                f"**Spawn {assigned_spawn + 1}**.\n`{error}`\n\n"
                                "You have not been marked as successfully joined."
                            ),
                            color=0xFF0000,
                        ))
                    except Exception as edit_error:
                        logger.error(f"[Nuketown Join BG] Could not update teleport failure: {edit_error}")
                else:
                    await asyncio.sleep(0.5)
                    kit_result = await NuketownRconHelper.give_kit(server_data, gamertag, kit_name)
                    if not kit_result.get('success'):
                        error = kit_result.get('error') or 'The server did not confirm the kit command.'
                        logger.error(f"[Nuketown Join BG] Kit failed for {gamertag}: {error}")
                        try:
                            await interaction.edit_original_response(embed=discord.Embed(
                                title='⚠️ Teleported — Kit Failed',
                                description=(
                                    f"**{gamertag}** was teleported to **Spawn {assigned_spawn + 1}**, "
                                    f"but kit **{kit_name}** was not confirmed.\n`{error}`\n\n"
                                    "Please ask an event admin to give the kit."
                                ),
                                color=0xE67E22,
                            ))
                        except Exception as edit_error:
                            logger.error(f"[Nuketown Join BG] Could not update kit failure: {edit_error}")
                    else:
                        # Only this branch is allowed to publish the successful
                        # joined message: both teleport and kit were accepted.
                        display = _event_display(_event_number_from_key(event_name))
                        try:
                            await interaction.edit_original_response(embed=discord.Embed(
                                title=f'☢️ Joined {display}!',
                                description=(
                                    f'✅ **{gamertag}** has successfully joined!\n\n'
                                    f'**Clan:** {clan}\n'
                                    f'**Spawn:** {assigned_spawn + 1}\n'
                                    f'**Kit:** {kit_name}\n\n'
                                    'Good luck! 🔫'
                                ),
                                color=0x00FF00,
                            ))
                        except Exception as edit_error:
                            logger.error(f"[Nuketown Join BG] Could not publish final success message: {edit_error}")

        if is_new_clan:
            try:
                zone = await _zorp_get_clan_zone(int(guild_id), server_id, clan)
                if zone:
                    await _zorp_set_purple(server_data, clan)
                    data = await get_guild_data(guild_id, True, False)
                    server_index = next((i for i, item in enumerate(data.get('servers', [])) if item.get('serverId') == server_id), -1)
                    if server_index != -1:
                        event_data = data['servers'][server_index].get('nuketownEvents', {}).get(event_name, {})
                        purpled = event_data.setdefault('zorpPurpledClans', [])
                        if not any(_clan_key(name) == _clan_key(clan) for name in purpled):
                            purpled.append(clan)
                        data['servers'][server_index]['nuketownEvents'][event_name] = event_data
                        await set_guild_data(guild_id, data, False)
            except Exception as exc:
                logger.error(f"[Nuketown Zorp] Error on background join for {clan}: {exc}")

        if teleport_result.get('success') and kit_result and kit_result.get('success'):
            try:
                server_data['guildId'] = guild_id
                display = _event_display(_event_number_from_key(event_name))
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[{display}]</size></b></color> <size=35>{gamertag} ({clan}) has joined {display}!</size>',
                )
            except Exception as exc:
                logger.error(f"[Nuketown Join BG] In-game announcement failed: {exc}")

        try:
            fresh_data = await get_guild_data(guild_id, True, False)
            final_server = next((item for item in fresh_data.get('servers', []) if item.get('serverId') == server_id), None)
            if final_server:
                for key in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if key in server_data:
                        final_server[key] = server_data[key]
                final_server['guildId'] = guild_id
                final_event = final_server.get('nuketownEvents', {}).get(event_name)
                if final_event:
                    for participant in final_event.get('participants', []):
                        if (
                            str(participant.get('discordId', '')) == str(user_id)
                            or participant.get('gamertag', '').casefold() == gamertag.casefold()
                        ):
                            participant['teleported'] = bool(teleport_result.get('success'))
                            participant['teleportStatus'] = (
                                'complete' if teleport_result.get('success') else 'failed'
                            )
                            participant['teleportError'] = (
                                None if teleport_result.get('success') else teleport_result.get('error')
                            )
                            participant['teleportedAt'] = time.time() * 1000 if teleport_result.get('success') else None
                            participant['kitStatus'] = (
                                'complete' if kit_result and kit_result.get('success') else
                                ('failed' if teleport_result.get('success') else 'not_attempted')
                            )
                            participant['joinStatus'] = (
                                'complete' if teleport_result.get('success') and kit_result and kit_result.get('success')
                                else 'failed'
                            )
                            break
                    final_server['nuketownEvents'][event_name] = final_event
                    await set_guild_data(guild_id, fresh_data, False)
                    await update_nuketown_embed(guild, final_server, final_event)
        except Exception as exc:
            logger.error(f"[Nuketown Join BG] Embed update failed: {exc}")
    except Exception as exc:
        logger.error(f"[Nuketown Join BG] Unhandled error for {gamertag}: {exc}")
        logger.error(traceback.format_exc())
    finally:
        resp_task.cancel()
        state_manager.remove_respawn_listener(server_id, gamertag)


async def _join_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')
        user_id = str(interaction.user.id)

        cooldown = state_manager.check_global_cooldown('nuketown_join', 5000, user_id, server_id)
        if not cooldown['canUse']:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Please wait {cooldown['remaining'] / 1000:.1f}s before joining again.", color=0xFF0000))
            return

        if is_user_event_blacklisted(interaction.user.roles, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You are blacklisted from participating in events!", color=0xFF0000))
            return
        if is_user_server_blacklisted(interaction.user.roles, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You are blacklisted from this server's events!", color=0xFF0000))
            return

        # Auto-detect the right event: find the first active event this user can join.
        # Supports multiple concurrent Nuketown slots (1-3). Players never need to
        # specify an event number — they just run /nuketown join and get sent to
        # whichever slot still has a free spawn or allows their reconnect.
        all_events = server_data.get('nuketownEvents', {})
        event_name = None
        nuketown_event = None
        for _ek, _ev in all_events.items():
            if not _ev.get('active'):
                continue
            _is_rc = user_id in (_ev.get('reconnectEligible') or {})
            if not _ev.get('countdownActive') and not _is_rc:
                continue
            event_name = _ek
            nuketown_event = _ev
            break

        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(
                title="☢️ No Events Available",
                description=(
                    f"No Nuketown events are currently open on **{server_data.get('serverName', 'this server')}**.\n\n"
                    "**Possible reasons:**\n"
                    "• No event is currently active\n"
                    "• All active events have already started (countdown phase has ended)\n"
                    "• All spawn slots are taken by other clans\n"
                    "• The event isn't fully set up yet (missing spawns or middle coordinates)\n"
                    "• You're already registered for this event"
                ),
                color=0xFF0000,
            ))
            return
        is_reconnect = user_id in (nuketown_event.get('reconnectEligible') or {})

        gamertag = get_user_gamertag(server_data, user_id)
        if not gamertag:
            gamertag = await _db_get_gamertag(int(guild_id), int(user_id), server_id or "")
        if not gamertag:
            await interaction.edit_original_response(embed=discord.Embed(
                description=(
                    "You don't have a gamertag linked on this server!\n"
                    "Use `/link` to link your gamertag before joining events."
                ),
                color=0xFF0000,
            ))
            return

        clan = get_user_clan(server_data, user_id)
        if not clan:
            clan = await _db_get_user_clan(int(guild_id), int(user_id), server_id)
        if not clan:
            await interaction.edit_original_response(embed=discord.Embed(description="You must be in a clan to join Nuketown! Join or create a clan first.", color=0xFF0000))
            return

        # Require sethome — clan must have a home set on this server
        clan_home_coords = await _db_get_clan_home(int(guild_id), server_id, clan)
        if not clan_home_coords:
            await interaction.edit_original_response(embed=discord.Embed(
                description=(
                    f"Your clan **{clan}** has not set a home on this server yet!\n"
                    "A clan leader or officer must run `/sethome` at your base before your clan can join events."
                ),
                color=0xFF0000,
            ))
            return

        already_in = any(
            p.get('discordId') == user_id or (p.get('gamertag', '').lower() == gamertag.lower())
            for p in nuketown_event.get('participants', [])
        )
        # Re-joining is allowed during the countdown phase (re-TPs to spawn with fresh kit)
        if already_in and not nuketown_event.get('countdownActive'):
            await interaction.edit_original_response(embed=discord.Embed(description=f"You are already registered for this event as `{gamertag}`! Re-joining is only allowed during the countdown phase.", color=0xFF0000))
            return

        spawn_points = nuketown_event.get('spawnPoints', [])
        if len(spawn_points) < 2:
            await interaction.edit_original_response(embed=discord.Embed(description="Event is not fully set up (missing spawn points)!", color=0xFF0000))
            return

        # ── Serialize spawn assignment through a per-server lock so two simultaneous
        # joins cannot read the same empty participant list and both land on spawn 0.
        join_lock = state_manager.get_join_lock(server_id)
        async with join_lock:
            # Re-fetch the event *inside* the lock to see any spawns already
            # assigned or reserved by concurrent joins that beat us here.
            _ld = await get_guild_data(guild_id, True, False)
            server_index = next((i for i, s in enumerate(_ld.get('servers', [])) if s.get('serverId') == server_id), -1)
            if server_index == -1:
                await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
                return

            _le = _ld['servers'][server_index].get('nuketownEvents', {}).get(event_name, {})

            # Re-check duplicate registration inside the lock
            _is_rejoin = any(p.get('discordId') == user_id or p.get('gamertag', '').lower() == gamertag.lower()
                             for p in _le.get('participants', []))
            if _is_rejoin:
                if not _le.get('countdownActive'):
                    await interaction.edit_original_response(embed=discord.Embed(description=f"You are already registered for this event as `{gamertag}`!", color=0xFF0000))
                    return
                # Re-join during countdown: remove old entry so they get a fresh TP + kit
                _le['participants'] = [
                    p for p in _le.get('participants', [])
                    if p.get('discordId') != user_id and p.get('gamertag', '').lower() != gamertag.lower()
                ]

            # Clear this user's old reservation before checking the team cap.
            _le.setdefault('spawnReservations', {}).pop(user_id, None)

            team_limit = _le.get('teamLimit')
            if team_limit:
                clan_count = _count_clan_members(_le, clan)
                if clan_count >= int(team_limit):
                    await interaction.edit_original_response(embed=discord.Embed(
                        description=f"Your clan **{clan}** already has {clan_count}/{team_limit} players. Team limit reached!",
                        color=0xFF0000,
                    ))
                    return

            existing_clans = {}
            for p in _le.get('participants', []):
                if p.get('clan') and p.get('assignedSpawn') is not None:
                    existing_clans[_clan_key(p['clan'])] = p['assignedSpawn']

            clan_key = _clan_key(clan)
            is_new_clan = clan_key not in existing_clans
            if clan_key in existing_clans:
                assigned_spawn = existing_clans[clan_key]
            else:
                # Count confirmed participants AND pending reservations as "used"
                used_spawns = set(existing_clans.values())
                for _res in _le.get('spawnReservations', {}).values():
                    _rspawn = _res.get('assignedSpawn')
                    if _rspawn is not None:
                        used_spawns.add(_rspawn)
                # Also include in-memory claims to handle stale DB cache under concurrent joins
                _nt_claim_key = f"{server_id}:{event_name}"
                used_spawns.update(state_manager.claimed_spawns.get(_nt_claim_key, set()))

                # Hard cap: nuketown is always 2 gates — reject a 3rd clan outright
                if len(used_spawns) >= len(spawn_points):
                    await interaction.edit_original_response(embed=discord.Embed(
                        description="❌ The event is full — both gates are already taken by other clans.",
                        color=0xFF0000
                    ))
                    return

                # Find a free spawn (a free slot is guaranteed at this point)
                assigned_spawn = next(
                    (i for i in range(len(spawn_points)) if i not in used_spawns),
                    0
                )

            spawn_point = spawn_points[assigned_spawn]
            if not spawn_point or not spawn_point.get('coordinates'):
                await interaction.edit_original_response(embed=discord.Embed(description="Spawn point coordinates not configured!", color=0xFF0000))
                return

            spawn_coords = spawn_point['coordinates']

            # Claim the spawn in-memory immediately (before DB write) so that
            # any concurrent joiner reading stale DB data still sees this spawn as taken.
            _nt_claim_key = f"{server_id}:{event_name}"
            if _nt_claim_key not in state_manager.claimed_spawns:
                state_manager.claimed_spawns[_nt_claim_key] = set()
            state_manager.claimed_spawns[_nt_claim_key].add(assigned_spawn)

            # Save the participant now, before any slow RCON operations. This
            # makes the join visible to the countdown/team checks immediately.
            participant_data = {
                'discordId': user_id, 'gamertag': gamertag, 'clan': clan,
                'assignedSpawn': assigned_spawn, 'spawnCoordinates': spawn_coords,
                'isDead': False, 'deathTime': None, 'deathReason': None,
                'teleported': False, 'teleportStatus': 'pending',
                'kills': 0, 'joinedAt': time.time() * 1000,
            }
            _le.setdefault('participants', []).append(participant_data)
            _le.setdefault('spawnReservations', {}).pop(user_id, None)
            _le.setdefault('reconnectEligible', {}).pop(user_id, None)
            _le.setdefault('bestOfThree', {}).setdefault('scores', {}).setdefault(clan, 0)
            _clans_ever = _le.setdefault('clansEverJoined', [])
            if not any(_clan_key(existing) == clan_key for existing in _clans_ever):
                _clans_ever.append(clan)
            _ld['servers'][server_index]['nuketownEvents'][event_name] = _le
            await set_guild_data(guild_id, _ld, False)

        kit_name = nuketown_event.get('kit', 'KOTH')
        _join_disp = _event_display(_event_number_from_key(event_name))
        await interaction.edit_original_response(
            embed=discord.Embed(
                title=f"⏳ Joining {_join_disp}...",
                description=(
                    f"**{gamertag}** has been registered for the join sequence.\n\n"
                    "The bot will start the respawn, wait for the server to detect you, "
                    "then teleport you and give your kit. This message will update when each step finishes.\n\n"
                    f"**Clan:** {clan}\n**Spawn:** {assigned_spawn + 1}\n**Kit:** {kit_name}"
                ),
                color=0xFFFF00,
            )
        )
        asyncio.create_task(_background_nuketown_join(
            interaction, guild, server_data, gamertag, clan, event_name, assigned_spawn,
            spawn_coords, kit_name, user_id, is_new_clan,
        ))


    except Exception as e:
        logger.error(f"[Nuketown Join] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while joining: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /nuketown view
# ---------------------------------------------------------------------------

async def _view_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = NUKETOWN_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        nuketown_event = server_data.get('nuketownEvents', {}).get(event_name)
        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Nuketown event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        has_started = not nuketown_event.get('countdownActive')
        participating_clans = get_participating_clans(nuketown_event)
        alive_clans = get_alive_clans(nuketown_event)
        alive_count = get_alive_teleported_participants(nuketown_event)
        total_count = get_total_teleported_participants(nuketown_event)
        bo3 = nuketown_event.get('bestOfThree', {})
        scores = bo3.get('scores', {})

        embed = discord.Embed(
            title=f"☢️ Nuketown Event Info - {server_data.get('serverName', '')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_thumbnail(url='https://i.imgur.com/RzsXOgu.png')

        status = '⏰ Countdown' if nuketown_event.get('countdownActive') else ('✅ Active' if nuketown_event.get('active') else '❌ Inactive')
        embed.add_field(name='Status', value=status, inline=True)
        embed.add_field(name='Event', value=_event_display(_event_number_from_key(event_name)), inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)

        if bo3:
            embed.add_field(name='Format', value='Best of 3', inline=True)
            embed.add_field(name='Round', value=f"{bo3.get('currentRound', 1)} / {bo3.get('maxRounds', 3)}", inline=True)
            if scores:
                clans = list(scores.keys())
                score_text = ' vs '.join(f"**{c}**: {scores[c]}" for c in clans) if clans else 'No scores yet'
                embed.add_field(name='Score', value=score_text, inline=True)

        embed.add_field(name='Participating Clans', value=', '.join(participating_clans) or 'None', inline=False)
        embed.add_field(name='Alive Clans', value=', '.join(alive_clans.keys()) if has_started else ', '.join(participating_clans), inline=False)
        embed.add_field(name='Participants', value=f"{alive_count if has_started else total_count} alive / {total_count} total", inline=True)
        if nuketown_event.get('teamLimit'):
            embed.add_field(name='Team Limit', value=str(nuketown_event['teamLimit']), inline=True)

        spawn_points = nuketown_event.get('spawnPoints', [])
        if spawn_points:
            spawn_text = ''
            for i, sp in enumerate(spawn_points, 1):
                coords = sp.get('coordinates', {}) if sp else {}
                spawn_text += f"Spawn {i}: ({coords.get('x', 0):.2f}, {coords.get('y', 0):.2f}, {coords.get('z', 0):.2f})\n"
            embed.add_field(name='Spawn Points', value=spawn_text.strip(), inline=False)

        setup_data = nuketown_event.get('setupData', {})
        mid = setup_data.get('middleCoordinates', {})
        if mid and isinstance(mid.get('x'), (int, float)):
            embed.add_field(name='Middle Coordinates', value=f"({mid.get('x', 0):.2f}, {mid.get('y', 0):.2f}, {mid.get('z', 0):.2f})", inline=True)
        if setup_data.get('gateFrequency') is not None:
            embed.add_field(name='Gate Frequency', value=str(setup_data['gateFrequency']), inline=True)
        if nuketown_event.get('kit'):
            embed.add_field(name='Kit', value=nuketown_event['kit'], inline=True)
        if nuketown_event.get('countdownActive') and nuketown_event.get('countdownRemaining') is not None:
            embed.add_field(name='Countdown', value=f"⏰ {format_time(nuketown_event['countdownRemaining'])} remaining", inline=True)
        if nuketown_event.get('eventStartTime'):
            embed.add_field(name='Event Started' if has_started else 'Event Starting', value=f"<t:{nuketown_event['eventStartTime']}:R>", inline=True)
        if nuketown_event.get('createdAt'):
            embed.add_field(name='Created', value=f"<t:{nuketown_event['createdAt']}:R>", inline=True)

        participants = nuketown_event.get('participants', [])
        if participants:
            for clan_name, clan_participants in group_participants_by_clan(participants).items():
                teleported = [p for p in clan_participants if p.get('gamertag')]
                if not teleported:
                    continue
                alive_members = [p for p in teleported if not p.get('isDead')]
                dead_members = [p for p in teleported if p.get('isDead')]
                clan_kills = sum(p.get('kills', 0) for p in teleported)
                clan_score = scores.get(clan_name, 0)
                field_name = f"> {clan_name} | Score: {clan_score} | Alive: {len(alive_members)} | K: {clan_kills}"
                lines = []
                for p in alive_members:
                    lines.append(f"⚔️ `{p['gamertag']}` (K: {p.get('kills', 0)})")
                for p in dead_members:
                    reason = p.get('deathReason', 'combat')
                    if reason == 'offline_disconnect':
                        lines.append(f"💀 `{p['gamertag']}` (offline - {p.get('offlineStrikes', 0)} strikes)")
                    else:
                        lines.append(f"💀 `{p['gamertag']}` (K: {p.get('kills', 0)})")
                field_value = '\n'.join(lines) or 'No participants'
                if len(field_value) > 1024:
                    field_value = field_value[:1020] + '...'
                embed.add_field(name=field_name, value=field_value, inline=False)

        offline_stats = get_offline_monitoring_stats(nuketown_event)
        offline_disconnects = get_offline_disconnect_count(nuketown_event)
        offline_info = [
            f"Monitoring: {'✅ Active' if offline_stats['active'] else '❌ Inactive'}",
            f"Strike tracking: {offline_stats.get('strikeTracking', 0)} players",
            f"Offline disconnects: {offline_disconnects}"
        ]
        if offline_stats.get('lastCheck'):
            offline_info.append(f"Last check: <t:{int(offline_stats['lastCheck'] / 1000)}:R>")
        embed.add_field(name='Offline Monitor', value='\n'.join(offline_info), inline=False)

        interval_config = nuketown_event.get('intervalConfig', {})
        if interval_config.get('active'):
            interval_key = f"{guild_id}_{server_data.get('serverId')}_interval"
            monitor = state_manager.get_monitor(interval_key)
            interval_info = [
                f"Active: ✅",
                f"Duration: {interval_config.get('duration', 0)} minutes",
                f"Events Run: {interval_config.get('totalEventsRun', 0)}",
                f"Successful: {interval_config.get('successfulEvents', 0)}",
                f"Failed: {interval_config.get('failedEvents', 0)}",
                f"Monitor: {'✅ Running' if monitor else '❌ Not Running'}"
            ]
            if interval_config.get('nextEventTime'):
                interval_info.append(f"Next Event: <t:{int(interval_config['nextEventTime'] / 1000)}:R>")
            embed.add_field(name='Auto-Interval', value='\n'.join(interval_info), inline=False)

        all_monitors = state_manager.get_all_monitors()
        server_monitors = [m for m in all_monitors if server_data.get('serverId', '') in m]
        if server_monitors:
            embed.add_field(name='Active Monitors', value='\n'.join(f"• `{m}`" for m in server_monitors), inline=False)

        embed.set_footer(text=f"Nuketown Event View • {server_data.get('serverName', '')}")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Nuketown View] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Error fetching view: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /nuketown stop
# ---------------------------------------------------------------------------

async def _stop_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = NUKETOWN_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')

        nuketown_event = server_data.get('nuketownEvents', {}).get(event_name)
        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Nuketown event found with the name `{event_name}` on this server.", color=0xFF0000))
            return
        if not nuketown_event.get('active'):
            await interaction.edit_original_response(embed=discord.Embed(description=f"The Nuketown event `{event_name}` is not currently active!", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to stop Nuketown events!", color=0xFF0000))
            return

        state_manager.stop_event_monitors(guild_id, server_id)
        # Release all in-memory spawn claims for this event
        _nt_clear_keys = [k for k in state_manager.claimed_spawns if k.startswith(f"{server_id}:")]
        for _nt_k in _nt_clear_keys:
            state_manager.claimed_spawns.pop(_nt_k, None)

        for monitor_id in [f"{guild_id}_{server_id}_loot_time", f"{guild_id}_main_{server_id}",
                            f"{guild_id}_{server_id}_countdown", f"{guild_id}_{server_id}_offline_monitor"]:
            if state_manager.get_monitor(monitor_id):
                state_manager.remove_monitor(monitor_id)

        state_manager.clear_coordinate_requests(server_id)
        state_manager.clear_respawn_listeners(server_id)
        state_manager.clear_join_queue(guild_id)

        fresh_guild_data = await get_guild_data(guild_id, True, False)
        server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
        if server_index == -1:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
            return

        fresh_server = fresh_guild_data['servers'][server_index]
        fresh_event = fresh_server.get('nuketownEvents', {}).get(event_name, {})
        # Restore zorp zones before clearing participants list
        try:
            await _zorp_restore_all_zones(server_data, fresh_event)
        except Exception as _ze:
            logger.error(f"[Nuketown Zorp] Error restoring zones on stop: {_ze}")
        fresh_event.update({
            'active': False, 'countdownActive': False, 'lootTimeActive': False,
            'stoppedAt': time.time(), 'participants': [], 'spawnReservations': {}, 'clanRestrictions': {}
        })
        if fresh_event.get('offlineTracker'):
            fresh_event['offlineTracker'].update({'monitoringActive': False, 'strikeTracking': {}, 'trackedPlayers': {}})
        if fresh_event.get('bestOfThree'):
            fresh_event['bestOfThree'].update({'isMatchComplete': False, 'currentRound': 1, 'scores': {}, 'roundHistory': []})

        fresh_server.setdefault('nuketownEvents', {})[event_name] = fresh_event
        await set_guild_data(guild_id, fresh_guild_data, False)

        try:
            _stop_disp = _event_display(_event_number_from_key(event_name))
            server_data['guildId'] = guild_id
            await NuketownRconHelper.announce(server_data, f'<color=yellow><b><size=40>[{_stop_disp}]</size></b></color> <size=35>The {_stop_disp} event has been stopped by an admin!</size>')
        except Exception as e:
            logger.error(f"[Nuketown Stop] Error sending RCON announcement: {e}")

        try:
            channel_id = fresh_event.get('embedChannelId')
            if channel_id:
                channel = await _resolve_channel(guild, int(channel_id))
                if channel:
                    await channel.send(embed=discord.Embed(
                        title=f"☢️ {_stop_disp} Stopped",
                        description=f"**{_stop_disp}** on **{server_data.get('serverName')}** has been stopped by an admin.",
                        color=0xFF0000
                    ))
        except Exception as e:
            logger.error(f"[Nuketown Stop] Error sending Discord announcement: {e}")

        embed = discord.Embed(
            title=f"☢️ {_stop_disp} Stopped",
            description=f"**{_stop_disp}** on **{server_data.get('serverName')}** has been stopped!\n\nAll monitors cleared, participants removed, and event reset.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=_stop_disp, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text=f"{_stop_disp} Stop • Use /nuketown start to restart the event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Nuketown Stop] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while stopping the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /nuketown remove
# ---------------------------------------------------------------------------

async def _remove_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                  event_name: str = NUKETOWN_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        nuketown_event = server_data.get('nuketownEvents', {}).get(event_name)
        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Nuketown event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_roles = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_roles for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to remove Nuketown events!", color=0xFF0000))
            return

        state_manager.stop_event_monitors(guild_id, server_id)
        interval_key = f"{guild_id}_{server_id}_interval"
        if state_manager.get_monitor(interval_key):
            state_manager.remove_monitor(interval_key)
        for monitor_id in [f"{guild_id}_{server_id}_loot_time", f"{guild_id}_main_{server_id}"]:
            if state_manager.get_monitor(monitor_id):
                state_manager.remove_monitor(monitor_id)

        state_manager.clear_coordinate_requests(server_id)
        state_manager.clear_respawn_listeners(server_id)
        state_manager.clear_join_queue(guild_id)

        fresh_guild_data = await get_guild_data(guild_id, True, False)
        server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
        if server_index == -1:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
            return

        nuketown_events_db = fresh_guild_data['servers'][server_index].get('nuketownEvents', {})
        if event_name in nuketown_events_db:
            del nuketown_events_db[event_name]
            fresh_guild_data['servers'][server_index]['nuketownEvents'] = nuketown_events_db
            await set_guild_data(guild_id, fresh_guild_data, False)

        _rem_disp = _event_display(_event_number_from_key(event_name))
        embed = discord.Embed(
            title=f"☢️ {_rem_disp} Removed",
            description=f"**{_rem_disp}** on **{server_data.get('serverName')}** has been removed!\n\nAll monitors stopped and data cleared.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=_rem_disp, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text=f"{_rem_disp} Removed • Use /nuketown setup to create a new event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Nuketown Remove] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while removing the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /nuketown interval
# ---------------------------------------------------------------------------

async def _interval_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                    disable: bool = False, event_name: str = NUKETOWN_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        nuketown_event = server_data.get('nuketownEvents', {}).get(event_name)
        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Nuketown event found with name `{event_name}` on this server.", color=0xFF0000))
            return

        interval_key = f"{guild_id}_{server_id}_interval"
        interval_monitor = state_manager.get_monitor(interval_key)
        interval_config = nuketown_event.get('intervalConfig', {})

        _int_disp = _event_display(_event_number_from_key(event_name))
        if disable:
            if not interval_config.get('active') and not interval_monitor:
                await interaction.edit_original_response(embed=discord.Embed(description=f"The auto-interval for **{_int_disp}** is not currently active.", color=0xFF0000))
                return
            if interval_monitor:
                state_manager.remove_monitor(interval_key)
            fresh_guild_data = await get_guild_data(guild_id, True, False)
            si = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si != -1:
                fresh_event = fresh_guild_data['servers'][si].get('nuketownEvents', {}).get(event_name, {})
                if fresh_event.get('intervalConfig'):
                    fresh_event['intervalConfig']['active'] = False
                    fresh_event['intervalConfig']['disabledAt'] = int(time.time())
                    fresh_guild_data['servers'][si]['nuketownEvents'][event_name] = fresh_event
                    await set_guild_data(guild_id, fresh_guild_data, False)
            embed = discord.Embed(
                title=f"☢️ {_int_disp} Auto-Interval Disabled",
                description=f"The auto-interval for **{_int_disp}** on **{server_data.get('serverName')}** has been disabled.",
                color=0xFF0000,
                timestamp=datetime.now(timezone.utc)
            )
            embed.add_field(name='Event', value=_int_disp, inline=True)
            embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
            embed.add_field(name='Status', value='❌ Disabled', inline=True)
            await interaction.edit_original_response(embed=embed)
            return

        embed = discord.Embed(
            title=f"☢️ {_int_disp} Auto-Interval — {server_data.get('serverName')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_thumbnail(url='https://i.imgur.com/RzsXOgu.png')

        if not interval_config:
            embed.description = f"No interval configured for **{_int_disp}**."
        else:
            embed.add_field(name='Status', value='✅ Active' if interval_config.get('active') else '❌ Inactive', inline=True)
            embed.add_field(name='Monitor Running', value='✅ Yes' if interval_monitor else '❌ No', inline=True)
            embed.add_field(name='Duration', value=f"{interval_config.get('duration', 0)} minutes", inline=True)
            total_run = interval_config.get('totalEventsRun', 0)
            successful = interval_config.get('successfulEvents', 0)
            failed = interval_config.get('failedEvents', 0)
            success_rate = (successful / total_run * 100) if total_run > 0 else 0
            embed.add_field(name='Events Run', value=str(total_run), inline=True)
            embed.add_field(name='Successful', value=str(successful), inline=True)
            embed.add_field(name='Failed', value=str(failed), inline=True)
            embed.add_field(name='Success Rate', value=f"{success_rate:.1f}%", inline=True)
            if interval_config.get('nextEventTime'):
                embed.add_field(name='Next Event', value=f"<t:{int(interval_config['nextEventTime'] / 1000)}:R>", inline=True)
            if interval_config.get('lastEventTime'):
                embed.add_field(name='Last Event', value=f"<t:{int(interval_config['lastEventTime'] / 1000)}:R>", inline=True)
            if interval_config.get('startedAt'):
                embed.add_field(name='Started', value=f"<t:{int(interval_config['startedAt'] / 1000)}:R>", inline=True)
            embed.add_field(name='Event', value=_int_disp, inline=True)
            embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)

        embed.set_footer(text="Nuketown Interval • Use /nuketown start with enable_interval to configure")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Nuketown Interval] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred: {e}", color=0xFF0000))
        except Exception:
            pass



# ---------------------------------------------------------------------------
# /nuketown test-gates
# ---------------------------------------------------------------------------

async def _run_test_loot(
    server_data: dict,
    gamertag: str,
    clan: str,
    home_coords: dict,
    duration: int,
) -> None:
    """
    Fire loot-time messages in-game and TP the player home at the end.
    Runs as a background task so the slash-command interaction can close.
    """
    try:
        loot_secs = duration

        # Start announcement
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN TEST]</size></b></color>'
                f' <size=35>Loot time test started! {loot_secs}s until teleport home.</size>'
            )
        except Exception:
            pass

        budget = loot_secs

        # ── 60 s milestone ────────────────────────────────────────────────────
        if budget > 70:
            await asyncio.sleep(budget - 70)
            budget = 70
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    ' <size=35>Loot time: 1 minute remaining!</size>'
                )
            except Exception:
                pass

        # ── 30 s milestone ────────────────────────────────────────────────────
        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    ' <size=35>Loot time: 30 seconds remaining!</size>'
                )
            except Exception:
                pass

        # ── Sleep to 10 s ─────────────────────────────────────────────────────
        if budget > 10:
            await asyncio.sleep(budget - 10)

        # ── 10-second tick-by-tick countdown ──────────────────────────────────
        for secs in range(10, 0, -1):
            try:
                await NuketownRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                    f' <size=35>Loot time ending in {secs}...</size>'
                )
            except Exception:
                pass
            await asyncio.sleep(1)

        # ── End of countdown — gap so next message isn't dropped ─────────────
        await asyncio.sleep(1)

        # ── Loot over announcement ────────────────────────────────────────────
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {clan} back to clan home!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(2)

        # ── 3-second warning before TP ────────────────────────────────────────
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                f' <size=35>Teleporting {clan} home in 3 seconds!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(3)

        result = await NuketownRconHelper.teleport_player(server_data, gamertag, home_coords)
        logger.info(f"[Nuketown Test Loot] TP {gamertag} → home: {result}")

        await asyncio.sleep(2)

        success_count = 1 if result.get('success') else 0
        try:
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN]</size></b></color>'
                f' <size=35>{success_count} winners from {clan} returned to their clan home! Event complete!</size>'
            )
        except Exception:
            pass

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Nuketown Test Loot] Error: {e}")


async def _test_gates_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    event_name: str = NUKETOWN_EVENT_NAME,
    frequency_override: Optional[int] = None,
    open_duration: int = 30
) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to test gates!", color=0xFF0000))
            return

        nuketown_event = server_data.get('nuketownEvents', {}).get(event_name)
        if not nuketown_event:
            await interaction.edit_original_response(embed=discord.Embed(
                description=f"No Nuketown event found with name `{event_name}`.\nRun `/nuketown setup` first so the gate frequency is saved.",
                color=0xFF0000
            ))
            return

        gate_frequency = frequency_override or nuketown_event.get('setupData', {}).get('gateFrequency') or 2500

        await interaction.edit_original_response(embed=discord.Embed(
            description=f"⏳ Testing gates on **{server_data.get('serverName')}** at frequency **{gate_frequency}**...\nChecking RCON connection...",
            color=0xFFFF00
        ))

        # Step 1 — close any stale broadcaster
        close_result = await NuketownRconHelper.remove_broadcaster(server_data)
        logger.log(f"[Test Gates] Remove existing broadcaster: {close_result}")
        await asyncio.sleep(1)

        # Step 2 — open gates
        open_result = await NuketownRconHelper.spawn_broadcaster(server_data, gate_frequency)
        logger.log(f"[Test Gates] Spawn broadcaster at freq {gate_frequency}: {open_result}")

        if not open_result.get('success'):
            await interaction.edit_original_response(embed=discord.Embed(
                title="❌ Gate Test Failed",
                description=(
                    f"RCON command failed: `{open_result.get('error', 'unknown error')}`\n\n"
                    f"**Server:** {server_data.get('serverName')}\n"
                    f"**Frequency:** {gate_frequency}\n\n"
                    "Check that the bot has a valid RCON connection and try again."
                ),
                color=0xFF0000
            ))
            return

        # Step 3 — auto-close after open_duration seconds
        _sd = dict(server_data)
        async def _auto_close():
            try:
                await asyncio.sleep(open_duration)
                r = await NuketownRconHelper.remove_broadcaster(_sd)
                logger.log(f"[Test Gates] Auto-close after {open_duration}s: {r}")
            except Exception as _e:
                logger.error(f"[Test Gates] Auto-close error: {_e}")
        asyncio.create_task(_auto_close())

        # Announce in-game
        try:
            server_data['guildId'] = guild_id
            await NuketownRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[NUKETOWN TEST]</size></b></color> <size=35>Gate test fired at frequency {gate_frequency}! Closing in {open_duration}s.</size>'
            )
        except Exception:
            pass

        embed = discord.Embed(
            title="✅ Gate Test Fired",
            description=(
                f"RF broadcaster spawned at frequency **{gate_frequency}**.\n"
                f"Gates will close automatically in **{open_duration} seconds**.\n\n"
                f"If gates did **not** open, check that your in-game **RF receivers** are set to frequency **{gate_frequency}**."
            ),
            color=0x00FF00
        )
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.add_field(name='Frequency', value=str(gate_frequency), inline=True)
        embed.add_field(name='Auto-close in', value=f"{open_duration}s", inline=True)
        embed.add_field(
            name='RCON Response',
            value=f"`{str(open_result.get('result', 'ok'))[:200]}`",
            inline=False
        )
        embed.set_footer(text="If gates opened ✅ — your setup is correct. If not ❌ — check RF receiver frequency.")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Test Gates] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred: {e}", color=0xFF0000))
        except Exception:
            pass


# ===========================================================================
# SHARED COMMAND HELPERS
# ===========================================================================

async def _validate_server_and_rcon(interaction: discord.Interaction, server_name: str, *, verify_rcon: bool = True) -> Optional[dict]:
    # Look up server credentials from game_servers SQLite
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
                (interaction.guild_id, server_name),
            )
            gs_row = await _cur.fetchone()
    except Exception as e:
        await interaction.edit_original_response(embed=discord.Embed(description=f"Database error: {e}", color=0xFF0000))
        return None

    if not gs_row:
        await interaction.edit_original_response(embed=discord.Embed(
            description=f"Server **{server_name}** not found. Add it with `/game-server add` first.",
            color=0xFF0000,
        ))
        return None

    server_data = {
        'serverName':    str(gs_row['name']),
        'serverId':      str(gs_row['server_id']),
        'guildId':       str(interaction.guild_id),
        'rcon_host':     str(gs_row['rcon_host']),
        'rcon_port':     int(gs_row['rcon_port']),
        'rcon_password': str(gs_row['rcon_password']),
    }

    # Setup/start commands still verify the endpoint. Join commands skip this
    # synchronous probe because registration is committed first and game actions
    # run asynchronously; a slow or rejecting probe must not block joining.
    if verify_rcon:
        verify = await NuketownRconHelper.verify_connection(server_data)
        if not verify['connected']:
            embed = discord.Embed(title="RCON Connection Required",
                                  description=f"Cannot reach the server via RCON: {verify.get('error')}",
                                  color=0xFF0000)
            embed.set_footer(text="RCON connection required for NUKETOWN events!")
            await interaction.edit_original_response(embed=embed)
            return None

    # Load guild_data for nuketownEvents storage; create server entry if missing
    try:
        guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
    except Exception:
        guild_data = {'servers': []}

    existing = next((s for s in guild_data.get('servers', []) if s.get('serverId') == server_data['serverId']), None)
    if existing:
        # Merge guild_data fields that commands read from server_data
        server_data['nuketownEvents'] = existing.get('nuketownEvents', {})
        server_data['roles'] = existing.get('roles', {})
    else:
        server_data['nuketownEvents'] = {}
        server_data['roles'] = {}
        guild_data.setdefault('servers', []).append({
            'serverName':     server_data['serverName'],
            'serverId':       server_data['serverId'],
            'nuketownEvents': {},
        })

    # Always overlay with roles from the server_roles SQLite table (/setuproles).
    # These take precedence over any legacy roles stored in the JSON guild_data.
    db_roles = await _get_server_roles_from_db(interaction.guild_id, server_data['serverId'])
    if db_roles:
        server_data['roles'].update(db_roles)

    return {'guild_data': guild_data, 'server': server_data}


async def _get_server_roles_from_db(guild_id: int, server_id: str) -> dict:
    """
    Load roles from the server_roles SQLite table (written by /setuproles in server_setup.py)
    and return them in the camelCase format nuketown permission checks expect.
    """
    _col_to_key = {
        'console_access_role': 'consoleAccessRole',
        'admin_role':          'adminRole',
        'moderator_role':      'modsRole',
        'owner_role':          'ownerRole',
        'vip_role':            'vipRole',
        'mvp_role':            'mvpRole',
        'linked_user_role':    'linkedUserRole',
    }
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT * FROM server_roles WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            row = await _cur.fetchone()
        if not row:
            return {}
        result = {}
        for col, key in _col_to_key.items():
            val = row[col] if col in row.keys() else None
            if val:
                result[key] = val
        return result
    except Exception:
        return {}


async def _get_server_names(guild_id: str) -> list:
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT name FROM game_servers WHERE guild_id=? ORDER BY name",
                (int(guild_id),),
            )
            rows = await _cur.fetchall()
        return [r['name'] for r in rows]
    except Exception:
        return []


# ===========================================================================
# AUTOCOMPLETE
# ===========================================================================
# Nuketown supports up to MAX_CONCURRENT_EVENTS (3) slots per server.
# Staff commands take an event_number (1-3) to target the right slot.
# /nuketown join is the only command with no event_number — it auto-detects.

async def _server_autocomplete(interaction: discord.Interaction, current: str) -> list:
    names = await _get_server_names(str(interaction.guild_id))
    return [app_commands.Choice(name=n, value=n) for n in names if current.lower() in n.lower()][:25]


# ===========================================================================
# COG
# ===========================================================================

class NuketownCog(commands.Cog):
    """Discord cog providing /nuketown slash commands."""

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.nuketown_group.error(self.nuketown_error)

    nuketown_group = app_commands.Group(
        name="nuketown",
        description="Manage Nuketown Best-of-3 events",
        guild_only=True
    )

    # ------------------------------------------------------------------
    # /nuketown setup
    # ------------------------------------------------------------------

    @nuketown_group.command(name="setup", description="Set up a Nuketown event slot (configures spawn points and middle via RCON)")
    @app_commands.describe(
        server="Server to configure",
        event_number="Which Nuketown slot to set up (1-3). Allows up to 3 concurrent events.",
        announcementchannel="Channel for event announcements and embed",
        spawn_points="Number of spawn points to configure (must be 2)",
        gate_frequency="Broadcaster gate frequency (0-9999)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_setup(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS],
        announcementchannel: discord.TextChannel,
        spawn_points: app_commands.Range[int, 2, 2] = 2,
        gate_frequency: app_commands.Range[int, 0, 9999] = 2500,
        ping_role: Optional[discord.Role] = None
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _setup_execute_command(interaction, result['guild_data'], result['server'],
                                     event_name=_event_key(event_number), announcement_channel=announcementchannel,
                                     gate_frequency=gate_frequency, spawn_points=spawn_points,
                                     ping_role=ping_role)

    # ------------------------------------------------------------------
    # /nuketown start
    # ------------------------------------------------------------------

    @nuketown_group.command(name="start", description="Start a Nuketown event slot with a 3-minute countdown")
    @app_commands.describe(
        server="Server to start the event on",
        event_number="Which Nuketown slot to start (1-3). Must match the slot you set up.",
        team_limit="Maximum players per clan (optional)",
        enable_interval="Enable auto-repeat interval",
        interval_duration="Interval duration in minutes (1-480)",
        kit="Kit to give participants"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_start(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS],
        team_limit: Optional[app_commands.Range[int, 1, 20]] = None,
        enable_interval: bool = False,
        interval_duration: Optional[app_commands.Range[int, 1, 480]] = None,
        kit: str = 'KOTH'
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _start_execute_command(interaction, result['guild_data'], result['server'],
                                     team_limit=team_limit, enable_interval=enable_interval,
                                     interval_duration=interval_duration, kit=kit, event_name=_event_key(event_number))

    # ------------------------------------------------------------------
    # /nuketown join
    # ------------------------------------------------------------------

    @nuketown_group.command(name="join", description="Join the active Nuketown event — automatically assigned to the right slot")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_join(
        self,
        interaction: discord.Interaction,
        server: str
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server, verify_rcon=False)
        if not result:
            return
        await _join_execute_command(interaction, result['guild_data'], result['server'])

    # ------------------------------------------------------------------
    # /nuketown view
    # ------------------------------------------------------------------

    @nuketown_group.command(name="view", description="View the current state of a Nuketown event slot")
    @app_commands.describe(server="Server to view the event on",
                           event_number="Which Nuketown slot to view (1-3)")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_view(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS] = 1
    ):
        await interaction.response.defer(ephemeral=True)
        try:
            guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
        except Exception as e:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Database error: {e}", color=0xFF0000))
            return
        server_data = next((s for s in guild_data.get('servers', []) if s.get('serverName') == server), None)
        if not server_data:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found!", color=0xFF0000))
            return
        server_data['guildId'] = str(interaction.guild_id)
        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to view Nuketown events!", color=0xFF0000))
            return
        await _view_execute_command(interaction, guild_data, server_data, event_name=_event_key(event_number))

    # ------------------------------------------------------------------
    # /nuketown stop
    # ------------------------------------------------------------------

    @nuketown_group.command(name="stop", description="Stop an active Nuketown event slot")
    @app_commands.describe(server="Server the event is on",
                           event_number="Which Nuketown slot to stop (1-3)")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_stop(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS] = 1
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _stop_execute_command(interaction, result['guild_data'], result['server'], event_name=_event_key(event_number))

    # ------------------------------------------------------------------
    # /nuketown remove
    # ------------------------------------------------------------------

    @nuketown_group.command(name="remove", description="Permanently remove a Nuketown event slot from the database")
    @app_commands.describe(server="Server the event is on",
                           event_number="Which Nuketown slot to remove (1-3)")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_remove(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS] = 1
    ):
        await interaction.response.defer(ephemeral=True)
        try:
            guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
        except Exception as e:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Database error: {e}", color=0xFF0000))
            return
        server_data = next((s for s in guild_data.get('servers', []) if s.get('serverName') == server), None)
        if not server_data:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found!", color=0xFF0000))
            return
        server_data['guildId'] = str(interaction.guild_id)
        await _remove_execute_command(interaction, guild_data, server_data, event_name=_event_key(event_number))

    # ------------------------------------------------------------------
    # /nuketown interval
    # ------------------------------------------------------------------

    @nuketown_group.command(name="interval", description="View or disable the Nuketown auto-interval system for a slot")
    @app_commands.describe(server="Server the event is on",
                           event_number="Which Nuketown slot (1-3)",
                           disable="Set to True to disable the auto-interval")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_interval(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS] = 1,
        disable: bool = False
    ):
        await interaction.response.defer(ephemeral=True)
        try:
            guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
        except Exception as e:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Database error: {e}", color=0xFF0000))
            return
        server_data = next((s for s in guild_data.get('servers', []) if s.get('serverName') == server), None)
        if not server_data:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found!", color=0xFF0000))
            return
        server_data['guildId'] = str(interaction.guild_id)
        await _interval_execute_command(interaction, guild_data, server_data, disable=disable, event_name=_event_key(event_number))


    # ------------------------------------------------------------------
    # /nuketown test-loot
    # ------------------------------------------------------------------

    @nuketown_group.command(name="test-loot", description="Simulate loot-time messages + clan home TP in-game (staff only)")
    @app_commands.describe(
        server="Server to run the test on",
        duration="Seconds to simulate (default 30 — enough to see 30s warning and 10s countdown)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.default_permissions(administrator=True)
    async def cmd_test_loot(
        self,
        interaction: discord.Interaction,
        server: str,
        duration: app_commands.Range[int, 15, 300] = 30
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return

        server_data = result['server']
        guild_id    = int(interaction.guild_id)
        user_id     = int(interaction.user.id)
        server_id   = server_data.get('serverId', '')

        # Gamertag lookup
        gamertag = await _db_get_gamertag(guild_id, user_id, server_id)
        if not gamertag:
            await interaction.edit_original_response(embed=discord.Embed(
                description="You don't have a gamertag linked on this server. Use `/link` first.",
                color=0xFF0000
            ))
            return

        # Clan lookup
        clan = await _db_get_user_clan(guild_id, user_id, server_id)
        if not clan:
            await interaction.edit_original_response(embed=discord.Embed(
                description="You're not in a clan. Join a clan before testing.",
                color=0xFF0000
            ))
            return

        # Home lookup — uses fallback so it finds the row even if server_id differs
        home_coords = await _db_get_clan_home(guild_id, server_id, clan)
        if not home_coords:
            await interaction.edit_original_response(embed=discord.Embed(
                description=(
                    f"Clan **{clan}** has no home set on this server.\n"
                    "Run `/sethome` at your base first."
                ),
                color=0xFF0000
            ))
            return

        hx, hy, hz = home_coords['x'], home_coords['y'], home_coords['z']
        await interaction.edit_original_response(embed=discord.Embed(
            title="🧪 Loot Time Test Started",
            description=(
                f"Running a **{duration}s** loot-time simulation for clan **{clan}**.\n\n"
                f"**Gamertag:** `{gamertag}`\n"
                f"**Home:** `{hx:.1f}, {hy:.1f}, {hz:.1f}`\n\n"
                "Watch in-game — you'll see the countdown messages then get teleported home."
            ),
            color=0x00FFAA
        ))

        asyncio.create_task(_run_test_loot(server_data, gamertag, clan, home_coords, duration))

    # ------------------------------------------------------------------
    # /nuketown test-gates
    # ------------------------------------------------------------------

    @nuketown_group.command(name="test-gates", description="Fire the gate-open RCON command immediately to verify your RF receiver setup")
    @app_commands.describe(
        server="Server to test on",
        event_number="Which Nuketown slot to pull the gate frequency from (1-3)",
        frequency="Override the frequency for this test only (optional)",
        open_duration="Seconds to keep gates open (default 30)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_test_gates(
        self,
        interaction: discord.Interaction,
        server: str,
        event_number: app_commands.Range[int, 1, MAX_CONCURRENT_EVENTS] = 1,
        frequency: Optional[app_commands.Range[int, 1, 9999]] = None,
        open_duration: app_commands.Range[int, 5, 120] = 30
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _test_gates_execute_command(
            interaction, result['guild_data'], result['server'],
            event_name=_event_key(event_number), frequency_override=frequency, open_duration=open_duration
        )

    # ------------------------------------------------------------------
    # Error handler
    # ------------------------------------------------------------------

    async def nuketown_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        logger.error(f"[Nuketown Command Error] {error}")
        logger.error(traceback.format_exc())
        try:
            embed = discord.Embed(description=f"An unexpected error occurred: {error}", color=0xFF0000)
            if interaction.response.is_done():
                await interaction.edit_original_response(embed=embed)
            else:
                await interaction.response.send_message(embed=embed, ephemeral=True)
        except Exception:
            pass


# ===========================================================================
# SETUP
# ===========================================================================

async def setup(bot: commands.Bot) -> None:
    """
    Load the cog.

    Usage:
        await bot.load_extension("nuketown")
    or:
        from nuketown import setup
        await setup(bot)
    """
    global _nuketown_bot
    _nuketown_bot = bot
    _initialize_coordinate_listener()
    await bot.add_cog(NuketownCog(bot))
    logger.log("[Nuketown] Cog loaded successfully")
