# koth.py - Complete Koth cog (single file)
# ===================================================
# Load with:  await bot.load_extension("koth")
# or:         await bot.add_cog(KothCog(bot))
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
KOTH_EVENT_NAME       = 'koth'
KOTH_LOOT_TIME_SECONDS = 240   # 4 minutes loot time
KOTH_COUNTDOWN_SECONDS = 900   # 15 minutes countdown
MIN_GATES             = 1      # Fewest gates an admin can configure
MAX_GATES             = 16     # Most gates an admin can configure
DEFAULT_GATES         = 4      # Default gate count if not specified at setup


# ===========================================================================
# LOGGER
# ===========================================================================

def _setup_logger():
    log_file_path = Path(__file__).parent / 'kothlogs.txt'
    if not log_file_path.exists():
        log_file_path.write_text(
            f"Koth Debug Log Initialized - {datetime.now().isoformat()}\n"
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

class KothStateManager:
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
        # In-memory slot reservations — guards against stale DB cache under
        # rapid concurrent joins.  Key: "{server_id}:{event_key}:{clan}"
        self.clan_slot_counts: Dict[str, int] = {}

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

    def handle_player_respawn(self, server_id: str, gamertag: str, message: str) -> bool:
        server_listeners = self.respawn_listeners.get(server_id, {})
        if not server_listeners:
            return False
        normalized = (gamertag.lower().strip()
                      .replace('* log: ', '').strip('" \''))
        listener = server_listeners.get(normalized)
        matched_key = normalized
        if not listener:
            for lkey, lobj in server_listeners.items():
                if self.gamertags_are_similar(normalized, lkey):
                    listener = lobj; matched_key = lkey; break
        if not listener:
            base = self.extract_base_gamertag(normalized)
            for lkey, lobj in server_listeners.items():
                if base == self.extract_base_gamertag(lkey):
                    listener = lobj; matched_key = lkey; break
        if not listener:
            return False
        lower_message = str(message or '').lower()
        is_respawn = any(
            kw in lower_message
            for kw in ('has entered the game', 'joined', 'connected', 'respawned', 'has spawned', ' spawned')
        )
        if not is_respawn:
            return False
        try:
            fut = listener.get('future')
            if fut and not fut.done():
                fut.set_result(True)
        except Exception as e:
            logger.error(f"[State Manager] Error resolving respawn listener for {gamertag}: {e}")
        self.remove_respawn_listener(server_id, matched_key)
        return True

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
state_manager = KothStateManager()


# ===========================================================================
# RCON HELPER
# ===========================================================================

class KothRconHelper:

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
        kill_commands = [
            f'global.killplayer "{clean}"',
            f'kill "{clean}"',
            f'hurt "{clean}" 200',
            f'teleportpos 0,-1000,0 "{clean}"'
        ]
        last_error = None
        for i, cmd in enumerate(kill_commands):
            try:
                result = await KothRconHelper.send_command(server_data, cmd, 2)
                if result['success']:
                    await asyncio.sleep(0.5)
                    return {'success': True, 'method': i + 1, 'command': cmd}
                else:
                    last_error = result.get('error')
            except Exception as e:
                last_error = str(e)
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
            result = await KothRconHelper.send_command(server_data, f'printpos "{gamertag}"', 2)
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
        return await KothRconHelper.send_command(server_data, f'teleportpos {x},{y},{z} "{gamertag}"', 2)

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
                result = await KothRconHelper.teleport_player(server_data, gt, coordinates)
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
        result = await KothRconHelper.send_command(server_data, cmd, 3)
        logger.log(f"[Koth Gate] spawn_broadcaster freq={frequency} → {result}")
        return result

    @staticmethod
    async def remove_broadcaster(server_data: dict) -> dict:
        """
        Close gates via rf.removefakeboardcaster.
        ✅ 'boardcaster' spelling (not 'broadcaster') is the actual Rust RCON command.
        """
        result = await KothRconHelper.send_command(server_data, 'rf.removefakeboardcaster "0"', 2)
        logger.log(f"[Koth Gate] remove_broadcaster → {result}")
        return result

    @staticmethod
    async def give_kit(server_data: dict, gamertag: str, kit_name: str = 'KOTH') -> dict:
        return await KothRconHelper.send_command(server_data, f'kit givetoplayer "{kit_name}" "{gamertag}" ', 2)

    @staticmethod
    async def create_zone(server_data: dict, zone_name: str, coords: dict, size: int = 1) -> dict:
        if not coords or not isinstance(coords.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates'}
        cmd = f'zones.createcustomzone "{zone_name}" {coords["x"]},{coords["y"]},{coords["z"]} 360 sphere {size} 1 1 999 1 0'
        return await KothRconHelper.send_command(server_data, cmd)

    @staticmethod
    async def edit_zone(server_data: dict, zone_name: str, property_name: str, value) -> dict:
        if not zone_name or not property_name:
            return {'success': False, 'error': 'Invalid zone name or property'}
        return await KothRconHelper.send_command(server_data, f'zones.editcustomzone "{zone_name}" {property_name} {value}', 2)

    @staticmethod
    async def delete_zone(server_data: dict, zone_name: str) -> dict:
        if not zone_name:
            return {'success': False, 'error': 'Invalid zone name'}
        return await KothRconHelper.send_command(server_data, f'zones.deletecustomzone "{zone_name}"')

    @staticmethod
    async def destroy_entities(server_data: dict, prefab: str) -> dict:
        """Destroy all entities of the given prefab type on the server."""
        result = await KothRconHelper.send_command(server_data, f'ent kill "{prefab}"', 2)
        logger.log(f"[Koth] destroy_entities {prefab} → {result}")
        return result

    async def announce(server_data: dict, message: str) -> dict:
        return await KothRconHelper.send_command(server_data, f'say {message}', 2)

    @staticmethod
    async def verify_connection(server_data: dict) -> dict:
        result = await KothRconHelper.send_command(server_data, 'serverinfo', 1)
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
            result = await KothRconHelper.send_command(server_data, command)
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
            await KothRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Koth Zorp] Zone for {clan_name} set to purple (build yes, destroy no, pvp yes, no radiation)")
    except Exception as e:
        logger.error(f"[Koth Zorp] Error setting purple zone for {clan_name}: {e}")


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
            await KothRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Koth Zorp] Zone for {clan_name} restored to green (event ended)")
    except Exception as e:
        logger.error(f"[Koth Zorp] Error restoring green zone for {clan_name}: {e}")


async def _zorp_restore_all_zones(server_data: dict, koth_event: dict) -> None:
    """Restore every clan whose zone was purpled during this event back to green."""
    for clan_name in koth_event.get('zorpPurpledClans', []):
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
    """Return {'x','y','z'} from koth_clan_homes (sethome cog), or None if not set."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as _db:
            _db.row_factory = aiosqlite.Row
            _cur = await _db.execute(
                "SELECT x, y, z FROM koth_clan_homes"
                " WHERE guild_id=? AND server_id=? AND clan_name=? LIMIT 1",
                (guild_id, server_id, clan_name),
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


def get_participating_clans(koth_event: dict) -> list:
    clans = {}
    for p in koth_event.get('participants', []):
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


def get_total_teleported_participants(koth_event: dict) -> int:
    seen = set()
    count = 0
    for p in koth_event.get('participants', []):
        if p.get('gamertag'):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_teleported_participants(koth_event: dict) -> int:
    seen = set()
    count = 0
    for p in koth_event.get('participants', []):
        if p.get('gamertag') and not p.get('isDead'):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_clans(koth_event: dict) -> dict:
    clans = {}
    processed = set()
    clan_groups = {}
    display_names = {}
    for p in koth_event.get('participants', []):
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


def should_event_end(koth_event: dict) -> bool:
    # clansEverJoined is the authoritative record of every clan that ever had a
    # participant in this event. We need it as a separate, persisted list
    # because disconnect/sleep-eliminated players are fully removed from
    # `participants` (so that specific player - and only that player - can
    # rejoin), which would otherwise make a fully-disconnected clan vanish
    # from this count and prevent the event from ever declaring a winner.
    total_clans = set(koth_event.get('clansEverJoined') or [])
    if not total_clans:
        # Fallback for events created before clansEverJoined tracking existed.
        for p in koth_event.get('participants', []):
            if p.get('clan') and p.get('gamertag'):
                total_clans.add(p['clan'])
    alive_clans = get_alive_clans(koth_event)
    return len(alive_clans) == 1 and len(total_clans) >= 2


def calculate_clan_stats(koth_event: dict) -> dict:
    stats = {}
    for p in koth_event.get('participants', []):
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


def get_winning_team_participants(koth_event: dict, winning_clan: str) -> list:
    return [
        p for p in koth_event.get('participants', [])
        if (p.get('clan') == winning_clan and not p.get('isDead')
            and p.get('originalPosition') and p.get('gamertag'))
    ]


def get_opponent_score(koth_event: dict, winning_clan: str) -> int:
    for clan, score in koth_event.get('bestOfThree', {}).get('scores', {}).items():
        if clan != winning_clan:
            return score
    return 0


def get_offline_monitoring_stats(koth_event: dict) -> dict:
    tracker = koth_event.get('offlineTracker')
    if not tracker:
        return {'active': False, 'lastCheck': None, 'trackedPlayers': 0, 'strikeTracking': 0}
    return {
        'active': tracker.get('monitoringActive', False),
        'lastCheck': tracker.get('lastCheckTime'),
        'trackedPlayers': len(tracker.get('trackedPlayers', {})),
        'strikeTracking': len(tracker.get('strikeTracking', {})),
        'totalStrikes': sum(tracker.get('strikeTracking', {}).values())
    }


def get_offline_disconnect_count(koth_event: dict) -> int:
    return sum(1 for p in koth_event.get('participants', [])
               if p.get('isDead') and p.get('deathReason') == 'offline_disconnect')


def create_koth_embed(koth_event: dict, server_name: str) -> discord.Embed:
    total = get_total_teleported_participants(koth_event)
    alive = get_alive_teleported_participants(koth_event)
    participating_clans = get_participating_clans(koth_event)
    has_started = not koth_event.get('countdownActive')
    alive_clans = participating_clans if not has_started else list(get_alive_clans(koth_event).keys())

    embed = discord.Embed(
        title=f"☢️ Koth Event - {server_name}",
        description=(
            f"A Koth event is ongoing in {server_name}!"
            if has_started else
            f"A Koth event is starting soon in {server_name}!"
        ),
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )
    if koth_event.get('teamLimit'):
        embed.add_field(name='Team Limit', value=f"{koth_event['teamLimit']} per clan", inline=True)
    embed.add_field(name='Participating Clans', value='\n'.join(participating_clans) or 'None', inline=True)
    embed.add_field(name='Alive Clans', value='\n'.join(alive_clans) or 'None', inline=True)
    embed.add_field(name='Alive Participants', value=str(alive if has_started else total), inline=True)
    embed.add_field(name='Total Participants', value=str(total), inline=True)

    for p in koth_event.get('participants', []):
        pass
    participants = koth_event.get('participants', [])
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

    bo3 = koth_event.get('bestOfThree', {})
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

    if koth_event.get('eventStartTime'):
        embed.add_field(
            name='Event Started' if has_started else 'Event Starting',
            value=f"<t:{koth_event['eventStartTime']}:R>",
            inline=False
        )
    return embed


def create_results_embed(koth_event: dict, server_name: str, winning_clan: str, clan_stats: dict) -> discord.Embed:
    description = f"🏆 **{winning_clan}** wins the Koth event!\n\n"

    if clan_stats:
        description += "**Event Statistics:**\n"
        for clan, stats in clan_stats.items():
            description += (
                f"**{clan}**: {stats.get('kills', 0)} kills | "
                f"{stats.get('deaths', 0)} eliminated | "
                f"best: {stats.get('bestPlayer') or '—'}\n"
            )

    embed = discord.Embed(
        title="🏆 Koth — Event Complete",
        description=description,
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )
    embed.add_field(name='Champion 🥇', value=f"**{winning_clan}**", inline=True)
    embed.add_field(name='Server', value=server_name, inline=True)
    embed.set_footer(text=f"Event completed • {server_name}", icon_url='https://i.imgur.com/RzsXOgu.png')
    return embed


async def update_koth_embed(guild: discord.Guild, server_data: dict, koth_event: dict) -> None:
    try:
        if koth_event.get('lootTimeActive'):
            return
        if not koth_event.get('active') and koth_event.get('winMessageSent'):
            return
        channel_id = koth_event.get('embedChannelId')
        channel = guild.get_channel(int(channel_id)) if channel_id else None
        if not channel or not isinstance(channel, discord.abc.Messageable):
            return
        koth_embed = create_koth_embed(koth_event, server_data.get('serverName', ''))
        if koth_event.get('embedMessageId'):
            try:
                message = await channel.fetch_message(int(koth_event['embedMessageId']))
                await message.edit(embed=koth_embed)
                return
            except Exception:
                pass
        new_message = await channel.send(embed=koth_embed)
        koth_event['embedMessageId'] = str(new_message.id)
        guild_data = await get_guild_data(str(guild.id))
        server_index = next(
            (i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')),
            -1
        )
        if server_index != -1:
            event_key = koth_event.get('eventKey', KOTH_EVENT_NAME)
            guild_data['servers'][server_index].setdefault('kothEvents', {})[event_key]['embedMessageId'] = str(new_message.id)
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Koth] Error updating embed: {e}")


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



async def _handle_death_event(guild_id: str, server_id: str, message: str) -> bool:
    """
    Parse a console message for Rust kill/death events and mark matching
    Koth participants as isDead=True.  Returns True if a participant was marked.

    Common Rust console patterns handled:
        "PlayerName" was killed by "..."
        PlayerName was killed by ...
        PlayerName died
        [DeathNotes] ... PlayerName was killed by ...
    """
    dead_gamertag: Optional[str] = None
    kill_patterns = [
        re.compile(r'"([^"]+)"\s+was\s+killed\s+by', re.IGNORECASE),
        re.compile(r'^([^\s"[].+?)\s+was\s+killed\s+by', re.IGNORECASE),
        re.compile(r'"([^"]+)"\s+died', re.IGNORECASE),
        re.compile(r'^([^\s"[].+?)\s+died(?:\s|$)', re.IGNORECASE),
    ]
    for pat in kill_patterns:
        m = pat.search(message)
        if m:
            candidate = m.group(1).strip().strip('"').strip()
            # Sanity: skip very short or clearly non-name strings
            if len(candidate) >= 2 and not candidate.lower().startswith('the '):
                dead_gamertag = candidate
                break

    if not dead_gamertag:
        return False

    try:
        guild_data = await get_guild_data(guild_id)
        if not guild_data:
            return False
        server_entry = next(
            (s for s in guild_data.get('servers', []) if s.get('serverId') == server_id),
            None
        )
        if not server_entry:
            return False

        server_index = next(
            (i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_id),
            -1
        )
        koth_events = server_entry.get('kothEvents', {})
        updated = False
        updated_event_key = None

        for event_key, koth_event in koth_events.items():
            if not koth_event.get('active') or koth_event.get('countdownActive'):
                continue
            for participant in koth_event.get('participants', []):
                if participant.get('isDead'):
                    continue
                gt = participant.get('gamertag', '')
                if state_manager.gamertags_are_similar(dead_gamertag.lower(), gt.lower()):
                    participant['isDead'] = True
                    participant['deathTime'] = time.time() * 1000
                    participant['deathReason'] = 'combat'
                    updated = True
                    updated_event_key = event_key
                    logger.log(
                        f"[Death Detection] Marked '{gt}' dead in event '{event_key}' "
                        f"(console matched '{dead_gamertag}')"
                    )
                    break
            if updated:
                break

        if updated and updated_event_key is not None and server_index != -1:
            guild_data['servers'][server_index]['kothEvents'][updated_event_key] = (
                koth_events[updated_event_key]
            )
            await set_guild_data(guild_id, guild_data, False)

        return updated
    except Exception as e:
        logger.error(f"[Death Detection] Error processing death event: {e}")
        return False


async def _handle_console_message(guild_id: str, server_id: str, message: str) -> None:
    try:
        # Resolve pending join respawns from player-entry console lines.
        # Capture the player name before bracketed platform/SteamID suffixes.
        _re_entered = re.compile(
            r'^"?([^"\[]+)"?(?:\[[\S]*\])?\s+(?:has entered the game|joined|connected)',
            re.IGNORECASE,
        )
        _m = _re_entered.match(message)
        if _m:
            state_manager.handle_player_respawn(server_id, _m.group(1).strip(), message)
        else:
            first_token = (message.split() or [''])[0].strip('"')
            state_manager.handle_player_respawn(server_id, first_token, message)

        # Check for kill/death events in every console message
        await _handle_death_event(guild_id, server_id, message)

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
        logger.error(f"[Coordinate Handler] Error processing console message: {e}")


def _initialize_coordinate_listener() -> None:
    register_console_listener(_handle_console_message)
    logger.log('[Coordinate Handler] Player-specific coordinate listener initialized')


# ===========================================================================
# SPAWN SETUP VIEW
# ===========================================================================

# Per (guild_id, server_id) lock so two staff clicking gate/middle buttons at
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


class GateSetupView(discord.ui.View):
    def __init__(self, server_data: dict, event_name: str, event_data: dict,
                 guild_id: str, guild: discord.Guild, setup_msg_ref: list,
                 gate_count: int = DEFAULT_GATES):
        super().__init__(timeout=1800)
        self.server_data = server_data
        self.event_name = event_name
        self.event_data = event_data
        self.guild_id = guild_id
        self.guild = guild
        self.setup_msg_ref = setup_msg_ref
        self.gate_count = max(MIN_GATES, min(MAX_GATES, gate_count))
        self.processed_spawns: set = set()
        self.spawn_coordinates: list = []
        self.user_cooldowns: dict = {}
        self.middle_coordinates_set = False
        self._update_buttons()

    def _update_buttons(self):
        self.clear_items()
        for i in range(1, self.gate_count + 1):
            configured = (i - 1) in self.processed_spawns
            btn = discord.ui.Button(
                label=f"Gate {i} {'✅' if configured else ''}",
                custom_id=f"koth_gate_{i}",
                emoji="✅" if configured else "📍",
                style=discord.ButtonStyle.success if configured else discord.ButtonStyle.secondary,
                disabled=configured,
                row=min((i - 1) // 5, 3)
            )
            btn.callback = self._make_spawn_callback(i)
            self.add_item(btn)
        mid_btn = discord.ui.Button(
            label="Set Middle Coordinates",
            custom_id="koth_set_middle",
            emoji="✅" if self.middle_coordinates_set else "📍",
            style=discord.ButtonStyle.success if self.middle_coordinates_set else discord.ButtonStyle.primary,
            disabled=self.middle_coordinates_set,
            row=4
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
                    embed=discord.Embed(description="Setup timed out. Please run `/koth setup` again.", color=0xFF0000),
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
                KothRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            saved = await self._save_spawn_to_db(spawn_index, coords)
            if not saved:
                err_desc = (
                    f"❌ Got the position for Spawn {spawn_number}, but the save to the database failed "
                    "(and was verified as not saved). Nothing changed — please try this gate again."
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
                f"✅ Gate {spawn_number} set to ({coords.get('x'):.2f}, {coords.get('y'):.2f}, {coords.get('z'):.2f})!\n\n"
                f"Configured: {len(self.processed_spawns)}/{self.gate_count} gates, Middle: {'✅' if self.middle_coordinates_set else '❌'}"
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
            logger.error(f"[Koth Setup] Spawn {spawn_number} position error: {e}")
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
                KothRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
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
                f"Configured: {len(self.processed_spawns)}/{self.gate_count} gates, Middle: ✅"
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
            logger.error(f"[Koth Setup] Middle position error: {e}")
            err_desc = f"❌ Failed to get middle coordinates: {e}\nMake sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
            # Panel (setup_msg) intentionally NOT edited on error — buttons stay visible

    async def _save_spawn_to_db(self, spawn_index: int, coords: dict) -> bool:
        """Persist one spawn/gate coordinate. Serialized per (guild, server) so two
        staff clicking different gate buttons at the same moment can't clobber each
        other's read-modify-write, and verified by re-reading after the write so a
        silently-dropped save is reported instead of shown as success."""
        lock = _get_setup_db_lock(self.guild_id, self.server_data.get('serverId'))
        async with lock:
            try:
                fresh_data = await get_guild_data(self.guild_id, True, False)
                si = next((i for i, s in enumerate(fresh_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if si == -1:
                    logger.error(f"[Koth Setup] Error saving spawn to DB: server {self.server_data.get('serverId')} not found in guild data")
                    return False
                event = fresh_data['servers'][si].get('kothEvents', {}).get(self.event_name, {})
                event.setdefault('spawnPoints', [])
                while len(event['spawnPoints']) <= spawn_index:
                    event['spawnPoints'].append(None)
                event['spawnPoints'][spawn_index] = {'coordinates': coords, 'spawnIndex': spawn_index, 'spawnNumber': spawn_index + 1, 'configuredAt': time.time() * 1000}
                fresh_data['servers'][si]['kothEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)

                # Verify: re-read and confirm this spawn actually landed in the DB.
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    logger.error("[Koth Setup] Spawn save verification failed: server missing after write")
                    return False
                saved_points = verify_data['servers'][vsi].get('kothEvents', {}).get(self.event_name, {}).get('spawnPoints', [])
                if spawn_index >= len(saved_points) or not saved_points[spawn_index]:
                    logger.error(f"[Koth Setup] Spawn {spawn_index} save verification failed: not present after write")
                    return False
                return True
            except Exception as e:
                logger.error(f"[Koth Setup] Error saving spawn to DB: {e}")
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
                    logger.error(f"[Koth Setup] Error saving middle coordinates to DB: server {self.server_data.get('serverId')} not found in guild data")
                    return False
                event = fresh_data['servers'][si].get('kothEvents', {}).get(self.event_name, {})
                event.setdefault('setupData', {})['middleCoordinates'] = coords
                fresh_data['servers'][si]['kothEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)

                # Verify: re-read and confirm the middle coordinates actually landed in the DB.
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    logger.error("[Koth Setup] Middle coordinates save verification failed: server missing after write")
                    return False
                saved_mid = verify_data['servers'][vsi].get('kothEvents', {}).get(self.event_name, {}).get('setupData', {}).get('middleCoordinates')
                if not saved_mid:
                    logger.error("[Koth Setup] Middle coordinates save verification failed: not present after write")
                    return False
                return True
            except Exception as e:
                logger.error(f"[Koth Setup] Error saving middle coordinates to DB: {e}")
                return False

    async def _check_if_complete(self, interaction: discord.Interaction):
        if len(self.processed_spawns) >= self.gate_count and self.middle_coordinates_set:
            self.stop()
            setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
            if setup_msg:
                embed = discord.Embed(
                    title="✅ Koth Complete!",
                    description=(
                        f"All {self.gate_count} gates and middle coordinates configured for **{self.event_name}**!\n\n"
                        "You can now use `/koth start` to begin the event."
                    ),
                    color=0x00FF00,
                    timestamp=datetime.now(timezone.utc)
                )
                spawn_summary = '\n'.join(
                    f"Gate {i + 1}: ({sp['coordinates'].get('x', 0):.2f}, {sp['coordinates'].get('y', 0):.2f}, {sp['coordinates'].get('z', 0):.2f})"
                    for i, sp in enumerate(self.spawn_coordinates) if sp
                )
                embed.add_field(name='Gate Points', value=spawn_summary or 'N/A', inline=False)
                mid = self.event_data.get('setupData', {}).get('middleCoordinates', {})
                if mid:
                    embed.add_field(name='Middle Coordinates', value=f"({mid.get('x', 0):.2f}, {mid.get('y', 0):.2f}, {mid.get('z', 0):.2f})", inline=False)
                await setup_msg.edit(embed=embed, view=None)


# ===========================================================================
# COMMAND IMPLEMENTATIONS
# ===========================================================================

# ---------------------------------------------------------------------------
# /koth setup
# ---------------------------------------------------------------------------

async def _setup_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    event_name: str,
    announcement_channel: discord.TextChannel,
    gate_frequency: int,
    gate_count: int = DEFAULT_GATES,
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
                embed=discord.Embed(description="You don't have permission to set up Koth events!", color=0xFF0000)
            )
            return

        existing_events = server_data.get('kothEvents', {})
        if event_name in existing_events and existing_events[event_name].get('setupData', {}).get('middleCoordinates'):
            existing = existing_events[event_name]
            middle_coords = existing['setupData']['middleCoordinates']
            spawn_pts = existing.get('spawnPoints', [])
            embed = discord.Embed(
                title="☢️ Koth Already Configured",
                description=(
                    f"The event **{event_name}** is already fully configured on **{server_data.get('serverName')}**.\n\n"
                    "To reconfigure, remove the event first with `/koth remove`."
                ),
                color=0xFF0000
            )
            embed.add_field(name='Middle', value=f"({middle_coords.get('x', 0):.2f}, {middle_coords.get('y', 0):.2f}, {middle_coords.get('z', 0):.2f})", inline=True)
            embed.add_field(name='Gates', value=str(len(spawn_pts)), inline=True)
            await interaction.edit_original_response(embed=embed)
            return

        verify = await KothRconHelper.verify_connection(server_data)
        if not verify['connected']:
            await interaction.edit_original_response(
                embed=discord.Embed(description=f"RCON connection issue: {verify.get('error')}", color=0xFF0000)
            )
            return

        gate_count = max(MIN_GATES, min(MAX_GATES, gate_count))

        event_data = {
            'active': False,
            'countdownActive': False,
            'eventKey': event_name,
            'setupData': {
                'gateFrequency': gate_frequency,
                'announcementChannelId': str(announcement_channel.id),
                'gateCount': gate_count,
                'pingRoleId': str(ping_role.id) if ping_role else None
            },
            'spawnPoints': [],
            'participants': [],
            'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 1, 'scores': {}, 'roundHistory': []},
            'createdAt': int(time.time()),
            'embedChannelId': str(announcement_channel.id)
        }

        fresh_guild_data = await get_guild_data(guild_id, True, False)
        server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
        if server_index == -1:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
            return

        fresh_guild_data['servers'][server_index].setdefault('kothEvents', {})[event_name] = event_data
        await set_guild_data(guild_id, fresh_guild_data, False)

        setup_msg_ref = [None]
        setup_embed = discord.Embed(
            title=f"☢️ Koth - {event_name}",
            description=(
                f"Setting up Koth event **{event_name}** on **{server_data.get('serverName')}**.\n\n"
                f"Click each button to capture gate coordinates via RCON `printpos`. "
                f"You have **30 minutes** to complete setup.\n\n"
                f"Progress: **0/{gate_count}** gates • Middle: **❌**"
            ),
            color=0x00FFFF,
            timestamp=datetime.now(timezone.utc)
        )
        setup_embed.add_field(name='Gate Frequency', value=str(gate_frequency), inline=True)
        setup_embed.add_field(name='Gate Count', value=str(gate_count), inline=True)
        setup_embed.add_field(name='Announcement Channel', value=announcement_channel.mention, inline=True)

        view = GateSetupView(server_data, event_name, event_data, guild_id, guild, setup_msg_ref, gate_count=gate_count)
        setup_message = await interaction.edit_original_response(embed=setup_embed, view=view)
        setup_msg_ref[0] = setup_message

    except Exception as e:
        logger.error(f"[Koth Setup] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred during setup: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /koth start  (monitors and single-round logic)
# ---------------------------------------------------------------------------

async def _start_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    team_limit: Optional[int] = None,
    enable_interval: bool = False,
    interval_duration: Optional[int] = None,
    kit: str = 'KOTH',
    event_name: str = KOTH_EVENT_NAME
) -> None:
    try:
        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to start Koth events!", color=0xFF0000))
            return
        await _start_internal(interaction, guild_data, server_data, team_limit, enable_interval, interval_duration, kit, event_name)
    except Exception as e:
        logger.error(f"[Koth Start] Error: {e}")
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
    event_name: str = KOTH_EVENT_NAME
) -> None:
    guild_id = str(interaction.guild_id)
    guild = interaction.guild
    server_id = server_data.get('serverId')

    koth_events = server_data.get('kothEvents', {})
    koth_event = koth_events.get(event_name)

    if not koth_event:
        await interaction.edit_original_response(
            embed=discord.Embed(
                description=f"No Koth event found with name `{event_name}` on **{server_data.get('serverName')}**.\nUse `/koth setup` first.",
                color=0xFF0000
            )
        )
        return

    setup_data = koth_event.get('setupData', {})
    spawn_points = koth_event.get('spawnPoints', [])
    required_gates = setup_data.get('gateCount', MIN_GATES)

    if not setup_data.get('middleCoordinates'):
        await interaction.edit_original_response(embed=discord.Embed(description="Setup incomplete! Middle coordinates not set. Run `/koth setup` first.", color=0xFF0000))
        return
    if len(spawn_points) < required_gates:
        await interaction.edit_original_response(embed=discord.Embed(description=f"Setup incomplete! Only {len(spawn_points)}/{required_gates} gates set. Run `/koth setup` first.", color=0xFF0000))
        return
    if koth_event.get('active'):
        await interaction.edit_original_response(embed=discord.Embed(description=f"A Koth event `{event_name}` is already active on **{server_data.get('serverName')}**!", color=0xFF0000))
        return

    verify = await KothRconHelper.verify_connection(server_data)
    if not verify['connected']:
        await interaction.edit_original_response(embed=discord.Embed(description=f"RCON connection issue: {verify.get('error')}", color=0xFF0000))
        return

    koth_event.update({
        'active': True, 'countdownActive': True, 'lootTimeActive': False, 'lootTimeStarted': False,
        'broadcasterSpawned': False, 'countdownRemaining': KOTH_COUNTDOWN_SECONDS,
        'countdownStepsTriggered': [], 'participants': [], 'spawnReservations': {},
        'clanRestrictions': {}, 'startedBy': str(interaction.user.id),
        'startedAt': int(time.time()), 'kit': kit, 'eventKey': event_name, 'winMessageSent': False,
        'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 1, 'scores': {}, 'roundHistory': []},
        'offlineTracker': {'trackedPlayers': {}, 'lastCheckTime': None, 'monitoringActive': False, 'strikeTracking': {}}
    })
    if team_limit:
        koth_event['teamLimit'] = team_limit

    fresh_guild_data = await get_guild_data(guild_id, True, False)
    server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
    if server_index == -1:
        await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
        return

    koth_event['eventStartTime'] = int(time.time()) + KOTH_COUNTDOWN_SECONDS
    fresh_guild_data['servers'][server_index].setdefault('kothEvents', {})[event_name] = koth_event
    await set_guild_data(guild_id, fresh_guild_data, False)

    state_manager.stop_event_monitors(guild_id, server_id)

    server_data['guildId'] = guild_id
    embed_channel_id = koth_event.get('embedChannelId') or setup_data.get('announcementChannelId')
    if embed_channel_id:
        channel = guild.get_channel(int(embed_channel_id))
        if channel:
            ping_role_id = setup_data.get('pingRoleId')
            role_content = f'<@&{ping_role_id}>' if ping_role_id else None
            embed_msg = await channel.send(content=role_content, embed=create_koth_embed(koth_event, server_data.get('serverName', '')))
            koth_event['embedMessageId'] = str(embed_msg.id)
            fresh_guild_data2 = await get_guild_data(guild_id, True, False)
            si2 = next((i for i, s in enumerate(fresh_guild_data2.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si2 != -1:
                fresh_guild_data2['servers'][si2]['kothEvents'][event_name]['embedMessageId'] = str(embed_msg.id)
                await set_guild_data(guild_id, fresh_guild_data2, False)

    try:
        await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>A Koth event is starting in {format_time(KOTH_COUNTDOWN_SECONDS)}! Use /koth join to participate!</size>')
    except Exception as e:
        logger.error(f"[Koth Start] RCON announce failed: {e}")

    await interaction.edit_original_response(
        embed=discord.Embed(
            title="☢️ Koth Event Starting!",
            description=(
                f"The **{event_name}** Koth event on **{server_data.get('serverName')}** is starting!\n\n"
                f"**Countdown:** {format_time(KOTH_COUNTDOWN_SECONDS)}\n**Kit:** {kit}\n"
                f"{'**Team Limit:** ' + str(team_limit) + ' per clan' if team_limit else ''}\n\nPlayers can join with `/koth join`!"
            ),
            color=0x00FF00,
            timestamp=datetime.now(timezone.utc)
        )
    )

    _start_countdown_monitor(guild, server_data, event_name)

    if enable_interval and interval_duration:
        koth_event['intervalConfig'] = {'active': True, 'duration': interval_duration, 'startedAt': time.time() * 1000}
        try:
            await _start_koth_interval(interaction, fresh_guild_data, server_data, koth_event['intervalConfig'], event_name)
        except Exception as e:
            logger.error(f"[Koth Start] Failed to start interval: {e}")


# ---- Countdown monitor ----

def _start_countdown_monitor(guild: discord.Guild, server_data: dict, event_key: str = KOTH_EVENT_NAME) -> None:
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
                fresh_koth_event = fresh_server_data.get('kothEvents', {}).get(event_key)
                if not fresh_koth_event:
                    state_manager.remove_monitor(monitor_id); return
                if not fresh_koth_event.get('countdownActive') or not fresh_koth_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return

                # Use wall clock for accuracy — DB overhead causes drift if we decrement by 1/iter
                event_start_time = fresh_koth_event.get('eventStartTime', 0)
                remaining = max(0, event_start_time - int(time.time()))
                fresh_koth_event['countdownRemaining'] = remaining

                countdown_steps = [180, 60, 30, 20, 10]
                steps_triggered = fresh_koth_event.get('countdownStepsTriggered', [])
                # Catch any steps that were passed (loop may be slow due to DB I/O)
                for step in countdown_steps:
                    if remaining <= step and step not in steps_triggered:
                        steps_triggered.append(step)
                        fresh_koth_event['countdownStepsTriggered'] = steps_triggered
                        fresh_server_data['guildId'] = str(guild.id)
                        try:
                            await KothRconHelper.announce(fresh_server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Event starting in {format_time(step)}!</size>')
                        except Exception:
                            pass

                should_update_embed = remaining % 5 == 0 or remaining <= 15

                server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                if server_index == -1:
                    state_manager.remove_monitor(monitor_id); return
                fresh_guild_data['servers'][server_index].setdefault('kothEvents', {})[event_key] = fresh_koth_event
                await set_guild_data(str(guild.id), fresh_guild_data, False)

                if should_update_embed:
                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_koth_embed(guild, fresh_server_data, fresh_koth_event)
                    except Exception as e:
                        logger.error(f"[Koth Countdown] Embed update error: {e}")

                if remaining <= 0:
                    # ---- Not-enough-teams guard ------------------------------------------------
                    _joining_clans = get_participating_clans(fresh_koth_event)
                    if len(_joining_clans) < 2:
                        logger.warn(
                            f"[Koth Countdown] Not enough teams ({len(_joining_clans)}/2 required) — cancelling event."
                        )
                        fresh_koth_event['countdownActive'] = False
                        _ti_c = next(
                            (i for i, s in enumerate(fresh_guild_data['servers'])
                             if s.get('serverId') == server_data.get('serverId')), -1
                        )
                        if _ti_c != -1:
                            fresh_guild_data['servers'][_ti_c].setdefault('kothEvents', {})[event_key] = fresh_koth_event
                            await set_guild_data(str(guild.id), fresh_guild_data, False)
                        fresh_server_data['guildId'] = str(guild.id)
                        # Announce in-game
                        try:
                            await KothRconHelper.announce(
                                fresh_server_data,
                                '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Event cancelled — not enough teams joined!</size>'
                            )
                        except Exception:
                            pass
                        # Kill all participants that had already joined
                        for _ep in fresh_koth_event.get('participants', []):
                            _egt = _ep.get('gamertag')
                            if _egt:
                                try:
                                    await KothRconHelper.kill_player(fresh_server_data, _egt)
                                    await asyncio.sleep(0.25)
                                except Exception:
                                    pass
                        # Post cancellation embed in announcement / embed channel
                        try:
                            _cch_id = (fresh_koth_event.get('embedChannelId')
                                       or fresh_koth_event.get('setupData', {}).get('announcementChannelId'))
                            if _cch_id:
                                _cch = guild.get_channel(int(_cch_id))
                                if _cch:
                                    await _cch.send(embed=discord.Embed(
                                        title='☢️ Koth Event Cancelled',
                                        description=(
                                            f'The **{event_key}** Koth event on **{fresh_server_data.get("serverName", "")}** '
                                            f'was cancelled — fewer than 2 teams joined.'
                                        ),
                                        color=0xFF0000,
                                        timestamp=datetime.now(timezone.utc)
                                    ))
                        except Exception as _ce:
                            logger.error(f"[Koth Countdown] Cancel embed error: {_ce}")
                        # End the event (clears state; interval monitor is preserved by stop_event_monitors)
                        await _end_event(guild, fresh_server_data, fresh_koth_event)
                        # If interval was enabled but the interval monitor is no longer running
                        # (e.g. was stopped externally), schedule the next event manually.
                        _icfg = fresh_koth_event.get('intervalConfig', {})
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
                                        _rev2 = _rs2.get('kothEvents', {}).get(_ek, {})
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
                                            _rev2.get('kit', 'KOTH'), _ek
                                        )
                                    except Exception as _rce:
                                        logger.error(f"[Koth Reschedule] Error restarting after cancel: {_rce}")
                                asyncio.create_task(_reschedule_after_cancel())
                        state_manager.remove_monitor(monitor_id)
                        return
                    # ---- End not-enough-teams guard ---------------------------------------------

                    # NOTE: remove_monitor is deferred to just before return.
                    # Calling it here would cancel this task on the next await,
                    # silently aborting the gate-open, announce, and monitor start.
                    fresh_koth_event['countdownActive'] = False
                    fresh_koth_event['eventStartTime'] = int(time.time())
                    ti = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if ti != -1:
                        fresh_guild_data['servers'][ti]['kothEvents'][event_key] = fresh_koth_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)

                    fresh_server_data['guildId'] = str(guild.id)
                    gate_frequency = fresh_koth_event.get('setupData', {}).get('gateFrequency') or 2500
                    # Close any stale broadcaster first
                    try:
                        await KothRconHelper.remove_broadcaster(fresh_server_data)
                    except Exception:
                        pass
                    # Wait for any last-second background TP tasks to settle before
                    # opening the gate, so players are at their spawn points first.
                    await asyncio.sleep(1)
                    try:
                        spawn_result = await KothRconHelper.spawn_broadcaster(fresh_server_data, gate_frequency)
                        fresh_koth_event['broadcasterSpawned'] = True
                        logger.log(f"[Koth] Gates opened at freq {gate_frequency}: {spawn_result}")

                        async def _close_gates_after_delay(_sdata=fresh_server_data):
                            try:
                                await asyncio.sleep(30)
                                await KothRconHelper.remove_broadcaster(_sdata)
                            except Exception:
                                pass
                        asyncio.create_task(_close_gates_after_delay())
                    except Exception as _ge:
                        logger.error(f"[Koth Countdown] Gate open error: {_ge}")

                    try:
                        await KothRconHelper.announce(fresh_server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>The battle has begun! Fight for your clan!</size>')
                    except Exception:
                        pass

                    # Lock down the event zone: radiation on, no building, pvp allowed
                    try:
                        await KothRconHelper.edit_zone(fresh_server_data, event_key, 'radiationdamage', 999)
                        await KothRconHelper.edit_zone(fresh_server_data, event_key, 'allowbuilding', 0)
                        await KothRconHelper.edit_zone(fresh_server_data, event_key, 'allowpvpdamage', 1)
                    except Exception as _ze:
                        logger.error(f"[Koth Countdown] Zone lockdown error: {_ze}")

                    async def _start_delayed_offline_monitor():
                        await asyncio.sleep(30)
                        try:
                            delayed_guild_data = await get_guild_data(str(guild.id))
                            delayed_server_data = next((s for s in delayed_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
                            delayed_event = delayed_server_data.get('kothEvents', {}).get(event_key) if delayed_server_data else None
                            if delayed_event and delayed_event.get('active') and not delayed_event.get('countdownActive'):
                                delayed_server_data['guildId'] = str(guild.id)
                                _start_offline_monitor(guild, delayed_server_data, event_key)
                        except Exception as e:
                            logger.error(f"[Koth Countdown] Error starting delayed offline monitoring: {e}")

                    asyncio.create_task(_start_delayed_offline_monitor())

                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_koth_embed(guild, fresh_server_data, fresh_koth_event)
                    except Exception as e:
                        logger.error(f"[Koth Countdown] Embed update error: {e}")

                    _start_main_event_monitor(guild, fresh_server_data, event_key)
                    state_manager.remove_monitor(monitor_id)  # After all awaits — safe to cancel now
                    return

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Koth Countdown] ERROR in iteration: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Main event monitor ----

def _start_main_event_monitor(guild: discord.Guild, server_data: dict, event_key: str = KOTH_EVENT_NAME) -> None:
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
                fresh_koth_event = fresh_server_data.get('kothEvents', {}).get(event_key)
                if not fresh_koth_event or not fresh_koth_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return
                if fresh_koth_event.get('countdownActive'):
                    continue
                # Don't interfere while loot time is running — that flow owns cleanup.
                if fresh_koth_event.get('lootTimeActive'):
                    continue
                bo3 = fresh_koth_event.get('bestOfThree', {})
                if bo3.get('isMatchComplete'):
                    state_manager.remove_monitor(monitor_id); return
                if should_event_end(fresh_koth_event):
                    alive_clans = get_alive_clans(fresh_koth_event)
                    winning_clan = next(iter(alive_clans))
                    offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
                    if state_manager.get_monitor(offline_monitor_id):
                        state_manager.remove_monitor(offline_monitor_id)
                    if fresh_koth_event.get('offlineTracker'):
                        fresh_koth_event['offlineTracker']['monitoringActive'] = False
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['kothEvents'][event_key] = fresh_koth_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                    fresh_server_data['guildId'] = str(guild.id)
                    await _handle_round_win(guild, fresh_server_data, fresh_koth_event, winning_clan)
                    state_manager.remove_monitor(monitor_id)  # After _handle_round_win — safe to cancel now
                    return
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Koth Main Monitor] Error: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Offline monitor ----

def _start_offline_monitor(guild: discord.Guild, server_data: dict, event_key: str = KOTH_EVENT_NAME) -> None:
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
                fresh_koth_event = fresh_server_data.get('kothEvents', {}).get(event_key) if fresh_server_data else None
                if not fresh_koth_event or not fresh_koth_event.get('active') or fresh_koth_event.get('countdownActive'):
                    state_manager.remove_monitor(monitor_id); return

                try:
                    online_result = await get_online_players(str(guild.id), server_data.get('serverId'), 8000)
                except NotImplementedError:
                    logger.error(f"[Koth Offline] get_online_players not implemented — skipping")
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
                    logger.debug(f"[Koth Offline] get_sleeping_players error: {_sleep_exc}")

                if not fresh_koth_event.get('offlineTracker'):
                    fresh_koth_event['offlineTracker'] = {'trackedPlayers': {}, 'lastCheckTime': time.time() * 1000, 'monitoringActive': True}
                if not fresh_koth_event['offlineTracker'].get('strikeTracking'):
                    fresh_koth_event['offlineTracker']['strikeTracking'] = {}

                needs_update = False
                participants = fresh_koth_event.get('participants', [])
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
                    strike_tracking = fresh_koth_event['offlineTracker']['strikeTracking']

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
                                await KothRconHelper.kill_player(fresh_server_data, participant.get('gamertag'))
                            except Exception as _kill_exc:
                                logger.error(f"[Koth Offline] Failed to kill {participant.get('gamertag')}: {_kill_exc}")

                            # Remove ONLY this player from the active participant
                            # list (their teammates are untouched) and remember
                            # them as reconnect-eligible so they — and only they —
                            # can use /koth join again mid-match to come back in.
                            remove_indexes.append(idx)
                            fresh_koth_event.setdefault('reconnectEligible', {})[participant.get('discordId')] = {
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
                                await KothRconHelper.announce(
                                    fresh_server_data,
                                    f'<color=yellow><b><size=40>[KOTH]</size></b></color> {participant.get("gamertag")} was eliminated for {verb}. They can rejoin with /koth join!'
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
                    fresh_koth_event['participants'] = participants

                fresh_koth_event['offlineTracker']['lastCheckTime'] = time.time() * 1000
                fresh_koth_event['offlineTracker']['monitoringActive'] = True

                if needs_update:
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['kothEvents'][event_key] = fresh_koth_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                        try:
                            fresh_server_data['guildId'] = str(guild.id)
                            await update_koth_embed(guild, fresh_server_data, fresh_koth_event)
                        except Exception as e:
                            logger.error(f"[Koth Offline] Embed update error: {e}")

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Koth Offline] Error: {e}")
    except asyncio.CancelledError:
        pass


# ---- Loot time monitor (removed — replaced by inline _start_loot_time_system) ----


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

async def _handle_round_win(guild: discord.Guild, server_data: dict, koth_event: dict, winning_clan: str) -> None:
    """Single-round last-team-standing — winning clan goes straight to loot time, no respawns."""
    try:
        bo3 = koth_event.setdefault('bestOfThree', {'scores': {}, 'currentRound': 1, 'maxRounds': 1, 'roundHistory': [], 'isMatchComplete': False})
        bo3['scores'].setdefault(winning_clan, 0)
        bo3['scores'][winning_clan] += 1
        bo3['isMatchComplete'] = True

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['kothEvents'][koth_event['eventKey']] = koth_event
            await set_guild_data(str(guild.id), guild_data, False)
        try:
            await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>{winning_clan} wins the Koth event! CONGRATULATIONS!</size>')
        except Exception:
            pass
        try:
            embed_channel_id = koth_event.get('embedChannelId')
            if embed_channel_id:
                channel = guild.get_channel(int(embed_channel_id))
                if channel:
                    clan_stats = calculate_clan_stats(koth_event)
                    await channel.send(embed=create_results_embed(koth_event, server_data.get('serverName', ''), winning_clan, clan_stats))
                    koth_event['winMessageSent'] = True
        except Exception as e:
            logger.error(f"[Koth] Error sending results embed: {e}")
        try:
            await _record_event_win(str(guild.id), server_data.get('serverId', ''), 'koth', koth_event.get('eventKey', 'koth'), winning_clan)
            for _clan in get_participating_clans(koth_event):
                if _clan != winning_clan:
                    await _record_event_participation(str(guild.id), server_data.get('serverId', ''), 'koth', koth_event.get('eventKey', 'koth'), _clan)
        except Exception as e:
            logger.error(f"[Koth] Error recording leaderboard win: {e}")
        try:
            await _add_koth_event_point(guild, server_data, winning_clan)
        except Exception as e:
            logger.error(f"[Koth] Error adding legacy event point: {e}")
        await _start_loot_time_system(guild, server_data, koth_event, winning_clan)
    except Exception as e:
        logger.error(f"[Koth] Error handling round win: {e}")
        logger.error(traceback.format_exc())


async def _reset_round_state(guild: discord.Guild, server_data: dict, koth_event: dict) -> None:
    try:
        for participant in koth_event.get('participants', []):
            participant['isDead'] = False
            participant['deathTime'] = None
            participant['deathReason'] = None
        if koth_event.get('offlineTracker', {}).get('strikeTracking'):
            koth_event['offlineTracker']['strikeTracking'].clear()
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['kothEvents'][koth_event['eventKey']] = koth_event
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Koth] Error resetting round state: {e}")


async def _start_next_round(guild: discord.Guild, server_data: dict, koth_event: dict) -> None:
    try:
        current_round = koth_event['bestOfThree']['currentRound']
        spawn_points = koth_event.get('spawnPoints', [])
        participants_by_spawn: dict = {}
        for participant in koth_event.get('participants', []):
            if participant.get('assignedSpawn') is not None and not participant.get('isDead'):
                participants_by_spawn.setdefault(participant['assignedSpawn'], []).append(participant)
        for spawn_index, participants in participants_by_spawn.items():
            if spawn_index < len(spawn_points) and spawn_points[spawn_index]:
                gamertags = [p['gamertag'] for p in participants]
                await KothRconHelper.batch_teleport_players(server_data, gamertags, spawn_points[spawn_index]['coordinates'], 1000)
                kit_to_give = koth_event.get('kit', 'KOTH')
                for participant in participants:
                    try:
                        await KothRconHelper.give_kit(server_data, participant['gamertag'], kit_to_give)
                        await asyncio.sleep(0.5)
                    except Exception as e:
                        logger.error(f"[Koth] Failed to give kit to {participant['gamertag']}: {e}")
        try:
            await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Round {current_round} starting in 10 seconds!</size>')
        except Exception:
            pass
        await asyncio.sleep(10)
        gate_frequency = koth_event.get('setupData', {}).get('gateFrequency') or 2500
        spawn_result = await KothRconHelper.spawn_broadcaster(server_data, gate_frequency)
        try:
            await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Round {current_round} begins NOW!</size>')
        except Exception:
            pass
        if spawn_result['success']:
            async def _remove():
                await asyncio.sleep(10)
                await KothRconHelper.remove_broadcaster(server_data)
            asyncio.create_task(_remove())
        server_data['guildId'] = str(guild.id)
        await update_koth_embed(guild, server_data, koth_event)
        _start_main_event_monitor(guild, server_data, koth_event['eventKey'])
        _start_offline_monitor(guild, server_data, koth_event['eventKey'])
    except Exception as e:
        logger.error(f"[Koth] Error starting next round: {e}")


# ---- Loot time system ----

async def _start_loot_time_system(guild: discord.Guild, server_data: dict, koth_event: dict, winning_clan: str) -> None:
    """
    Run the full loot-time flow inline — no separate monitor task.

    Flow:
      1. TP winners to middle (if configured), otherwise announce in place
      2. Destroy barricade.cover.wood_double so loot room is fully accessible
      3. Announce loot start
      4. Sleep through loot period with milestone announcements
      5. Announce end, TP winners to clan home, end event.

    Running inline means stop_event_monitors cannot cancel this coroutine.
    The main event monitor skips its loop body while lootTimeActive is True.
    """
    try:
        middle_coordinates = koth_event.get('setupData', {}).get('middleCoordinates')

        winning_participants = _get_all_winning_team_participants(koth_event, winning_clan)
        if not winning_participants:
            await _end_event(guild, server_data, koth_event)
            return

        koth_event['lootTimeActive'] = True
        koth_event['lootTimeStarted'] = True
        koth_event['lootTimeEndTime'] = int(time.time()) + KOTH_LOOT_TIME_SECONDS

        # Stop the offline monitor — loot phase doesn't need it
        offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
        if state_manager.get_monitor(offline_monitor_id):
            state_manager.remove_monitor(offline_monitor_id)

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['kothEvents'][koth_event['eventKey']] = koth_event
            await set_guild_data(str(guild.id), guild_data, False)

        server_data['guildId'] = str(guild.id)
        loot_secs = KOTH_LOOT_TIME_SECONDS

        # ── Phase 1: TP to middle + loot-start announcement ──────────────────
        if middle_coordinates:
            try:
                await KothRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                    f' <size=35>Winners have {loot_secs // 60} minutes to loot!'
                    f' Teleporting to middle...</size>'
                )
            except Exception:
                pass
            winner_gamertags = [p['gamertag'] for p in winning_participants]
            teleport_result = await KothRconHelper.batch_teleport_players(
                server_data, winner_gamertags, middle_coordinates, 1000
            )
            if teleport_result.get('successCount', 0) > 0:
                try:
                    await KothRconHelper.announce(
                        server_data,
                        f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                        f' {teleport_result["successCount"]} winners teleported to middle!'
                        f' Loot time: {loot_secs // 60} minutes!'
                    )
                except Exception:
                    pass
        else:
            try:
                await KothRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                    f' <size=35>Winners have {loot_secs // 60} minutes to loot!</size>'
                )
            except Exception:
                pass

        # Destroy all wooden barricades so the loot room is fully accessible
        try:
            await KothRconHelper.destroy_entities(server_data, 'barricade.cover.wood_double')
            logger.log("[Koth Loot] barricade.cover.wood_double entities destroyed")
        except Exception as _be:
            logger.error(f"[Koth Loot] Failed to destroy barricades: {_be}")

        # Brief pause so players finish loading before we announce start
        await asyncio.sleep(5)
        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>Loot time has started! {loot_secs // 60} minutes to loot!</size>'
            )
        except Exception:
            pass

        # ── Phase 2: Inline countdown with milestones ─────────────────────────
        budget = loot_secs - 5

        # 3 min milestone
        if budget > 190:
            await asyncio.sleep(budget - 190)
            budget = 190
            try:
                await KothRconHelper.announce(server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Loot time: 3 minutes remaining!</size>')
            except Exception:
                pass

        # 2 min milestone
        if budget > 130:
            await asyncio.sleep(budget - 130)
            budget = 130
            try:
                await KothRconHelper.announce(server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Loot time: 2 minutes remaining!</size>')
            except Exception:
                pass

        # 1 min milestone
        if budget > 70:
            await asyncio.sleep(budget - 70)
            budget = 70
            try:
                await KothRconHelper.announce(server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Loot time: 1 minute remaining!</size>')
            except Exception:
                pass

        # 30 s milestone
        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await KothRconHelper.announce(server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Loot time: 30 seconds remaining!</size>')
            except Exception:
                pass

        # Sleep to 10 s remaining
        if budget > 10:
            await asyncio.sleep(budget - 10)

        # 10-second tick-by-tick countdown
        for secs in range(10, 0, -1):
            try:
                await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>Loot time ending in {secs}...</size>')
            except Exception:
                pass
            await asyncio.sleep(1)

        # ── Phase 3: Teleport winners home, end event ─────────────────────────
        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {winning_clan} back to clan home!</size>'
            )
        except Exception:
            pass
        await asyncio.sleep(2)
        await _teleport_winners_back(
            guild, server_data, winning_participants,
            koth_event.get('eventKey', KOTH_EVENT_NAME)
        )
        await _end_event(guild, server_data, koth_event)

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Koth Loot] Error in loot time system: {e}")
        logger.error(traceback.format_exc())
        await _end_event(guild, server_data, koth_event)


def _get_all_winning_team_participants(koth_event: dict, winning_clan: str) -> list:
    return [
        p for p in koth_event.get('participants', [])
        if (p.get('clan') == winning_clan and p.get('gamertag') and not p.get('isTemporary'))
    ]


async def _teleport_winners_back(guild: discord.Guild, server_data: dict, winning_participants: list, event_key: str = KOTH_EVENT_NAME) -> None:
    try:
        if not winning_participants:
            return
        fresh_guild_data = await get_guild_data(str(guild.id))
        fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
        if fresh_server_data:
            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                if _k in server_data:
                    fresh_server_data[_k] = server_data[_k]
        fresh_koth_event = fresh_server_data.get('kothEvents', {}).get(event_key) if fresh_server_data else None
        if not fresh_koth_event:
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

        success_count = 0
        for i, participant in enumerate(winning_participants):
            coords = home_coords or participant.get('originalPosition')
            if not coords:
                continue
            result = await KothRconHelper.teleport_player(server_data, participant['gamertag'], coords)
            if result['success']:
                success_count += 1
            if i < len(winning_participants) - 1:
                await asyncio.sleep(1)

        server_data['guildId'] = str(guild.id)
        try:
            await KothRconHelper.announce(server_data, f'<color=yellow><b><size=40>[KOTH]</size></b></color> {success_count} winners from {winning_clan} returned to their clan home! Event complete!')
        except Exception:
            pass
    except Exception as e:
        logger.error(f"[Koth Return] Error teleporting winners back: {e}")


# ---- Event end ----

async def _end_event(guild: discord.Guild, server_data: dict, koth_event: dict) -> None:
    try:
        event_key = koth_event.get('eventKey', KOTH_EVENT_NAME)
        # Restore any zorp zones that were purpled when clans joined this event
        try:
            await _zorp_restore_all_zones(server_data, koth_event)
        except Exception as _ze:
            logger.error(f"[Koth Zorp] Error restoring zones on end: {_ze}")
        koth_event['active'] = False
        koth_event['countdownActive'] = False
        koth_event['lootTimeActive'] = False
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['kothEvents'][event_key] = koth_event
            await set_guild_data(str(guild.id), guild_data, False)
        state_manager.stop_event_monitors(str(guild.id), server_data.get('serverId'))
        state_manager.clear_join_queue(str(guild.id))
    except Exception as e:
        logger.error(f"[Koth] Error ending event: {e}")


# ---- Leaderboard ----

async def _add_koth_event_point(guild: discord.Guild, server_data: dict, winning_clan: str) -> dict:
    try:
        if not server_data.get('leaderboard') or not server_data['leaderboard'].get('events'):
            return {'success': False, 'reason': 'No event leaderboard configured'}
        koth_event_entry = next(
            (e for e in server_data['leaderboard']['events'].values() if e.get('name') == 'Koth'),
            None
        )
        if not koth_event_entry:
            return {'success': False, 'reason': 'Koth event not configured in leaderboard'}
        if not server_data.get('clans') or not server_data['clans'].get(winning_clan):
            return {'success': False, 'reason': 'Winning clan not found'}
        clan_data = server_data['clans'][winning_clan]
        if not clan_data.get('roleId'):
            return {'success': False, 'reason': 'Winning clan has no role'}
        clan_role = guild.get_role(int(clan_data['roleId']))
        if not clan_role:
            return {'success': False, 'reason': 'Clan role not found in guild'}
        role_id = str(clan_role.id)
        koth_event_entry.setdefault('points', {})
        koth_event_entry['points'].setdefault(role_id, 0)
        koth_event_entry['points'][role_id] += 1
        new_total = koth_event_entry['points'][role_id]
        await _update_koth_event_embed(guild, server_data, koth_event_entry)
        return {'success': True, 'clanName': winning_clan, 'roleName': clan_role.name, 'newTotal': new_total}
    except Exception as e:
        logger.error(f"[Koth Event Points] Error adding point for clan {winning_clan}: {e}")
        return {'success': False, 'reason': str(e)}


async def _update_koth_event_embed(guild: discord.Guild, server_data: dict, event_entry: dict) -> None:
    try:
        leaderboard_channel_id = server_data.get('leaderboard', {}).get('leaderboardChannelId')
        if not leaderboard_channel_id:
            return
        leaderboard_channel = guild.get_channel(int(leaderboard_channel_id))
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
                description = f"Welcome to the **{event_entry.get('name', 'Koth')}** leaderboard!\n\nNo points awarded yet."
            else:
                description = f"Current standings for **{event_entry.get('name', 'Koth')}**:\n\n"
                for i, rp in enumerate(roles_points):
                    medal = ('🥇' if i == 0 else '🥈' if i == 1 else '🥉' if i == 2 else f"{i + 1}.")
                    description += f"{medal} <@&{rp['roleId']}> - **{rp['points']}** points\n"
            embed = discord.Embed(
                title=f"🏆 {event_entry.get('name', 'Koth')} Leaderboard",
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
            logger.error(f"[Koth Event Points] Failed to update leaderboard embed: {e}")
    except Exception as e:
        logger.error(f"[Koth Event Points] Error updating embed: {e}")


# ---- Interval ----

async def _start_koth_interval(
    interaction: discord.Interaction,
    guild_data: dict,
    target_server_data: dict,
    interval_config: dict,
    event_name: str = KOTH_EVENT_NAME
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
                    # get_guild() returns the cached Guild (channels populated).
                    # fetch_guild() hits the API and returns a bare object with an
                    # empty ._channels dict, so guild.get_channel() always returns
                    # None — silently preventing the announcement embed from sending.
                    fresh_guild = (interaction.client.get_guild(int(guild_id))
                                   or await interaction.client.fetch_guild(int(guild_id)))
                    fresh_guild_data = await get_guild_data(guild_id)
                    if not fresh_guild_data or not fresh_guild_data.get('servers'):
                        state_manager.remove_monitor(interval_key); return
                    fresh_server_data = next((s for s in fresh_guild_data['servers'] if s.get('serverId') == server_id), None)
                    fresh_koth_event = fresh_server_data.get('kothEvents', {}).get(event_name) if fresh_server_data else None
                    if not fresh_koth_event or not fresh_koth_event.get('intervalConfig', {}).get('active'):
                        state_manager.remove_monitor(interval_key); return
                    if fresh_koth_event.get('active') or fresh_koth_event.get('countdownActive'):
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
                    await _start_internal(mock, fresh_guild_data, fresh_server_data, fresh_koth_event.get('teamLimit'), False, None, fresh_koth_event.get('kit', 'KOTH'), event_name)
                    successful_events += 1

                    stats_guild_data = await get_guild_data(guild_id)
                    stats_server_data = next((s for s in stats_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
                    stats_event = stats_server_data.get('kothEvents', {}).get(event_name) if stats_server_data else None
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
                            stats_guild_data['servers'][si]['kothEvents'][event_name] = stats_event
                            await set_guild_data(guild_id, stats_guild_data, False)

                except asyncio.CancelledError:
                    return
                except Exception as e:
                    failed_events += 1
                    logger.error(f"[Koth Interval] Error in automated event: {e}")

        task = asyncio.create_task(schedule_loop())
        state_manager.add_monitor(interval_key, {'task': task, 'config': interval_config, 'started_at': time.time() * 1000, 'interval_ms': interval_ms})

        db_guild_data = await get_guild_data(guild_id)
        db_server_data = next((s for s in db_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
        if db_server_data and db_server_data.get('kothEvents', {}).get(event_name):
            db_server_data['kothEvents'][event_name]['intervalConfig'] = {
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
        logger.error(f"[Koth Interval] CRITICAL ERROR starting interval: {e}")
        interval_key = f"{interaction.guild_id}_{target_server_data.get('serverId')}_interval"
        if state_manager.get_monitor(interval_key):
            state_manager.remove_monitor(interval_key)
        raise


# ---------------------------------------------------------------------------
# /koth join
# ---------------------------------------------------------------------------

JOIN_TIMEOUT_MS = 60000
JOIN_GRACE_PERIOD_MS = 3000



# ---------------------------------------------------------------------------
# Background join teleport (kill → respawn wait → TP → kit → DB → announce)
# ---------------------------------------------------------------------------

async def _background_join_teleport(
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
    """Perform slow game-server actions after the participant is already saved.
    /koth join can therefore acknowledge and register the player immediately."""
    guild_id = str(guild.id)
    server_id = server_data.get('serverId')

    async def _set_status(title: str, description: str, color: int) -> None:
        try:
            await interaction.edit_original_response(
                embed=discord.Embed(title=title, description=description, color=color)
            )
        except Exception as status_error:
            logger.error(f"[Koth BG TP] Could not update join status: {status_error}")

    try:
        # Register before killing so a fast server event cannot be missed.
        _resp_future = asyncio.get_running_loop().create_future()
        state_manager.add_respawn_listener(server_id, {
            'gamertag': gamertag.lower().strip(),
            'originalGamertag': gamertag,
            'future': _resp_future,
            'userId': user_id,
            'createdAt': time.time() * 1000,
        })
        try:
            kill_result = await KothRconHelper.kill_player(server_data, gamertag)
            if not kill_result.get('success'):
                error = kill_result.get('error') or 'The server did not accept the kill command.'
                logger.error(f"[Koth BG TP] Kill failed for {gamertag}: {error}")
                await _set_status(
                    "❌ Respawn Sequence Failed",
                    f"Could not start the respawn sequence for **{gamertag}**.\n`{error}`",
                    0xFF0000,
                )
                return

            await _set_status(
                "⏳ Waiting for Player to Respawn",
                f"**{gamertag}** was sent into the respawn sequence. "
                "Once the server confirms your respawn, I’ll teleport you to your assigned spawn and give your kit.",
                0xFFFF00,
            )
            try:
                respawned = await asyncio.wait_for(
                    asyncio.shield(_resp_future),
                    timeout=90.0,
                )
            except asyncio.TimeoutError:
                respawned = False

            if not respawned:
                logger.error(f"[Koth BG TP] Respawn was not confirmed for {gamertag} within 90s")
                await _set_status(
                    "❌ Respawn Not Detected",
                    f"The server did not confirm **{gamertag}** respawning within 90 seconds. "
                    "Teleport and kit were skipped; please try joining again.",
                    0xFF0000,
                )
                return
        finally:
            state_manager.remove_respawn_listener(server_id, gamertag)

        await _set_status(
            "📍 Respawn Confirmed — Teleporting",
            f"**{gamertag}** respawned. Teleporting you to **Spawn {assigned_spawn + 1}** now...",
            0x3498DB,
        )
        tp_result = await KothRconHelper.teleport_player(server_data, gamertag, spawn_coords)
        if not tp_result.get('success'):
            error = tp_result.get('error') or 'The server did not confirm the teleport.'
            logger.error(f"[Koth BG TP] Teleport failed for {gamertag}: {error}")
            await _set_status(
                "❌ Teleport Failed",
                f"**{gamertag}** respawned, but teleport to **Spawn {assigned_spawn + 1}** failed.\n`{error}`",
                0xFF0000,
            )
            return

        await _set_status(
            "🎒 Teleported — Giving Kit",
            f"**{gamertag}** reached Spawn {assigned_spawn + 1}. Giving **{kit_name}** now...",
            0x3498DB,
        )
        await asyncio.sleep(0.5)
        kit_result = await KothRconHelper.give_kit(server_data, gamertag, kit_name)
        if not kit_result.get('success'):
            error = kit_result.get('error') or 'The server did not confirm the kit command.'
            logger.error(f"[Koth BG TP] Kit failed for {gamertag}: {error}")
            await _set_status(
                "⚠️ Teleported — Kit Failed",
                f"**{gamertag}** was teleported to **Spawn {assigned_spawn + 1}**, "
                f"but kit **{kit_name}** failed.\n`{error}`",
                0xE67E22,
            )
            return

        await _set_status(
            "✅ Joined KOTH!",
            f"**{gamertag}** has joined!\n\n**Clan:** {clan}\n**Spawn:** {assigned_spawn + 1}\n"
            f"**Kit:** {kit_name}\n\nGood luck!",
            0x00FF00,
        )
        try:
            await interaction.followup.send(
                embed=discord.Embed(
                    description=f"☢️ **{gamertag}** ({clan}) joined **Koth**! Spawn: **{assigned_spawn + 1}**",
                    color=0x00FF00,
                ),
                ephemeral=False,
            )
        except Exception as _fa:
            logger.error(f"[Koth Join] Public announcement failed: {_fa}")
            try:
                await interaction.channel.send(
                    embed=discord.Embed(
                        description=f"☢️ **{gamertag}** ({clan}) joined **Koth**! Spawn: **{assigned_spawn + 1}**",
                        color=0x00FF00,
                    )
                )
            except Exception as _fa2:
                logger.error(f"[Koth Join] Fallback channel announce also failed: {_fa2}")

        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>{gamertag} ({clan}) has joined Koth!</size>'
            )
        except Exception as _announce_error:
            logger.error(f"[Koth BG TP] In-game join announce failed: {_announce_error}")

        # Zorp: first clan member to join turns their zone purple
        if is_new_clan:
            try:
                _zorp_zone = await _zorp_get_clan_zone(int(guild_id), server_id, clan)
                if _zorp_zone:
                    await _zorp_set_purple(server_data, clan)
                    _zd = await get_guild_data(guild_id, True, False)
                    _zi = next((i for i, s in enumerate(_zd.get('servers', [])) if s.get('serverId') == server_id), -1)
                    if _zi != -1:
                        _ze = _zd['servers'][_zi].get('kothEvents', {}).get(event_name, {})
                        _purpled = _ze.setdefault('zorpPurpledClans', [])
                        if clan not in _purpled:
                            _purpled.append(clan)
                        _zd['servers'][_zi]['kothEvents'][event_name] = _ze
                        await set_guild_data(guild_id, _zd, False)
            except Exception as _ze2:
                logger.error(f"[Koth Zorp] Error on BG join purple: {_ze2}")

        # Update embed
        try:
            final_data = await get_guild_data(guild_id, True, False)
            final_server = next((s for s in final_data.get('servers', []) if s.get('serverId') == server_id), None)
            if final_server:
                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if _k in server_data:
                        final_server[_k] = server_data[_k]
                final_server['guildId'] = guild_id
                final_event = final_server.get('kothEvents', {}).get(event_name)
                if final_event:
                    await update_koth_embed(guild, final_server, final_event)
        except Exception as _ee:
            logger.error(f"[Koth BG TP] Embed update error for {gamertag}: {_ee}")

    except Exception as _e:
        logger.error(f"[Koth BG TP] Unhandled error for {gamertag}: {_e}")
        logger.error(traceback.format_exc())
        await _set_status(
            "❌ KOTH Join Failed",
            f"The join sequence failed for **{gamertag}**.\n`{_e}`",
            0xFF0000,
        )

async def _join_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = KOTH_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')
        user_id = str(interaction.user.id)

        cooldown = state_manager.check_global_cooldown('koth_join', 5000, user_id, server_id)
        if not cooldown['canUse']:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Please wait {cooldown['remaining'] / 1000:.1f}s before joining again.", color=0xFF0000))
            return

        if is_user_event_blacklisted(interaction.user.roles, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You are blacklisted from participating in events!", color=0xFF0000))
            return
        if is_user_server_blacklisted(interaction.user.roles, server_data):
            await interaction.edit_original_response(embed=discord.Embed(description="You are blacklisted from this server's events!", color=0xFF0000))
            return

        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event or not koth_event.get('active'):
            await interaction.edit_original_response(embed=discord.Embed(
                title="☢️ No Events Available",
                description=(
                    f"No Koth events are currently available to join on **{server_data.get('serverName', 'this server')}**.\n\n"
                    "**Possible reasons:**\n"
                    "• No event is currently active\n"
                    "• The event has already started (countdown phase has ended)\n"
                    "• Your clan has reached the team limit for this event\n"
                    "• The event isn't fully set up yet (missing gates or middle coordinates)\n"
                    "• You're already registered for this event"
                ),
                color=0xFF0000,
            ))
            return

        # A player who was individually killed+removed for disconnecting/sleeping
        # may rejoin mid-match — but only that specific player, not their whole
        # team, and not anyone who never joined. Everyone else still has to wait
        # for the countdown phase like normal.
        is_reconnect = user_id in (koth_event.get('reconnectEligible') or {})
        if not koth_event.get('countdownActive') and not is_reconnect:
            await interaction.edit_original_response(embed=discord.Embed(description="The event has already started! You can only join during the countdown phase.", color=0xFF0000))
            return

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
            await interaction.edit_original_response(embed=discord.Embed(description="You must be in a clan to join Koth! Join or create a clan first.", color=0xFF0000))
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
            for p in koth_event.get('participants', [])
        )
        if already_in:
            # During the countdown (join phase), allow the player to rejoin —
            # just re-kill and re-teleport them to their assigned spawn.
            if koth_event.get('countdownActive'):
                existing_p = next(
                    (p for p in koth_event.get('participants', [])
                     if p.get('discordId') == user_id or p.get('gamertag', '').lower() == gamertag.lower()),
                    None
                )
                if existing_p and existing_p.get('spawnCoordinates'):
                    await interaction.edit_original_response(embed=discord.Embed(
                        title="⏳ Rejoining KOTH...",
                        description=(
                            f"**{gamertag}** is starting the respawn sequence. "
                            "I’ll wait for the server to confirm your respawn before teleporting you and giving your kit."
                        ),
                        color=0xFFFF00,
                    ))
                    asyncio.create_task(_background_join_teleport(
                        interaction, guild, server_data, gamertag, clan, event_name,
                        existing_p.get('assignedSpawn', 0), existing_p['spawnCoordinates'],
                        koth_event.get('kit', 'KOTH'), user_id, False,
                    ))
                    return
            await interaction.edit_original_response(embed=discord.Embed(description=f"You are already registered for this event as `{gamertag}`!", color=0xFF0000))
            return

        spawn_points = koth_event.get('spawnPoints', [])
        required_gates = koth_event.get('setupData', {}).get('gateCount', MIN_GATES)
        if len(spawn_points) < required_gates:
            await interaction.edit_original_response(embed=discord.Embed(description="Event is not fully set up (missing gates)!", color=0xFF0000))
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

            _le = _ld['servers'][server_index].get('kothEvents', {}).get(event_name, {})

            # Re-check duplicate registration inside the lock
            if any(p.get('discordId') == user_id or p.get('gamertag', '').lower() == gamertag.lower()
                   for p in _le.get('participants', [])):
                await interaction.edit_original_response(embed=discord.Embed(description=f"You are already registered for this event as `{gamertag}`!", color=0xFF0000))
                return

            if _le.get('spawnReservations', {}).get(user_id):
                await interaction.edit_original_response(embed=discord.Embed(description="You already have a spawn reservation!", color=0xFF0000))
                return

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
                # Existing reservations also protect a spawn from a concurrent
                # join that was created by an earlier bot process/version.
                # Safe fallback: first free spawn not used by any confirmed clan
                assigned_spawn = next(
                    (i for i in range(len(spawn_points)) if i not in used_spawns),
                    next(
                        (i for i in range(len(spawn_points)) if i not in set(existing_clans.values())),
                        0
                    )
                )

            spawn_point = spawn_points[assigned_spawn]
            if not spawn_point or not spawn_point.get('coordinates'):
                await interaction.edit_original_response(embed=discord.Embed(description="Spawn point coordinates not configured!", color=0xFF0000))
                return

            spawn_coords = spawn_point['coordinates']

            # Commit the participant before any RCON work. The countdown monitor
            # and team checks must see this join even if the game server is slow.
            participant_data = {
                'discordId': user_id, 'gamertag': gamertag, 'clan': clan,
                'assignedSpawn': assigned_spawn, 'spawnCoordinates': spawn_coords,
                'isDead': False, 'deathTime': None, 'deathReason': None,
                'kills': 0, 'joinedAt': time.time() * 1000,
            }
            _le.setdefault('participants', []).append(participant_data)
            _le.setdefault('spawnReservations', {}).pop(user_id, None)
            _le.setdefault('reconnectEligible', {}).pop(user_id, None)
            _le.setdefault('bestOfThree', {}).setdefault('scores', {}).setdefault(clan, 0)
            _clans_ever = _le.setdefault('clansEverJoined', [])
            if not any(_clan_key(existing) == clan_key for existing in _clans_ever):
                _clans_ever.append(clan)
            _ld['servers'][server_index]['kothEvents'][event_name] = _le
            await set_guild_data(guild_id, _ld, False)

        # ── Respond before starting the slow kill/respawn/RCON sequence ────────
        kit_name = koth_event.get('kit', 'KOTH')
        waiting_embed = discord.Embed(
            title="⏳ Joining KOTH...",
            description=(
                f"**{gamertag}** is registered. Starting the respawn sequence now; "
                "I’ll wait for the server to confirm your respawn before teleporting you and giving your kit.\n\n"
                f"**Clan:** {clan}\n**Spawn:** {assigned_spawn + 1}\n**Kit:** {kit_name}"
            ),
            color=0xFFFF00,
        )
        await interaction.edit_original_response(embed=waiting_embed)

        # Background: kill → confirmed respawn → teleport → kit → announce → embed.
        asyncio.create_task(
            _background_join_teleport(
                interaction, guild, server_data, gamertag, clan, event_name,
                assigned_spawn, spawn_coords, kit_name, user_id,
                is_new_clan
            )
        )

    except Exception as e:
        logger.error(f"[Koth Join] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while joining: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /koth view
# ---------------------------------------------------------------------------

async def _view_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = KOTH_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Koth event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        has_started = not koth_event.get('countdownActive')
        participating_clans = get_participating_clans(koth_event)
        alive_clans = get_alive_clans(koth_event)
        alive_count = get_alive_teleported_participants(koth_event)
        total_count = get_total_teleported_participants(koth_event)
        bo3 = koth_event.get('bestOfThree', {})
        scores = bo3.get('scores', {})

        embed = discord.Embed(
            title=f"☢️ Koth Event Info - {server_data.get('serverName', '')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_thumbnail(url='https://i.imgur.com/RzsXOgu.png')

        status = '⏰ Countdown' if koth_event.get('countdownActive') else ('✅ Active' if koth_event.get('active') else '❌ Inactive')
        embed.add_field(name='Status', value=status, inline=True)
        embed.add_field(name='Event Name', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)

        if bo3:
            if scores:
                clans = list(scores.keys())
                score_text = ' vs '.join(f"**{c}**: {scores[c]}" for c in clans) if clans else 'No scores yet'
                embed.add_field(name='Score', value=score_text, inline=True)

        embed.add_field(name='Participating Clans', value=', '.join(participating_clans) or 'None', inline=False)
        embed.add_field(name='Alive Clans', value=', '.join(alive_clans.keys()) if has_started else ', '.join(participating_clans), inline=False)
        embed.add_field(name='Participants', value=f"{alive_count if has_started else total_count} alive / {total_count} total", inline=True)
        if koth_event.get('teamLimit'):
            embed.add_field(name='Team Limit', value=str(koth_event['teamLimit']), inline=True)

        spawn_points = koth_event.get('spawnPoints', [])
        if spawn_points:
            spawn_text = ''
            for i, sp in enumerate(spawn_points, 1):
                coords = sp.get('coordinates', {}) if sp else {}
                spawn_text += f"Spawn {i}: ({coords.get('x', 0):.2f}, {coords.get('y', 0):.2f}, {coords.get('z', 0):.2f})\n"
            embed.add_field(name='Spawn Points', value=spawn_text.strip(), inline=False)

        setup_data = koth_event.get('setupData', {})
        mid = setup_data.get('middleCoordinates', {})
        if mid and isinstance(mid.get('x'), (int, float)):
            embed.add_field(name='Middle Coordinates', value=f"({mid.get('x', 0):.2f}, {mid.get('y', 0):.2f}, {mid.get('z', 0):.2f})", inline=True)
        if setup_data.get('gateFrequency') is not None:
            embed.add_field(name='Gate Frequency', value=str(setup_data['gateFrequency']), inline=True)
        if koth_event.get('kit'):
            embed.add_field(name='Kit', value=koth_event['kit'], inline=True)
        if koth_event.get('countdownActive') and koth_event.get('countdownRemaining') is not None:
            embed.add_field(name='Countdown', value=f"⏰ {format_time(koth_event['countdownRemaining'])} remaining", inline=True)
        if koth_event.get('eventStartTime'):
            embed.add_field(name='Event Started' if has_started else 'Event Starting', value=f"<t:{koth_event['eventStartTime']}:R>", inline=True)
        if koth_event.get('createdAt'):
            embed.add_field(name='Created', value=f"<t:{koth_event['createdAt']}:R>", inline=True)

        participants = koth_event.get('participants', [])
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

        offline_stats = get_offline_monitoring_stats(koth_event)
        offline_disconnects = get_offline_disconnect_count(koth_event)
        offline_info = [
            f"Monitoring: {'✅ Active' if offline_stats['active'] else '❌ Inactive'}",
            f"Strike tracking: {offline_stats.get('strikeTracking', 0)} players",
            f"Offline disconnects: {offline_disconnects}"
        ]
        if offline_stats.get('lastCheck'):
            offline_info.append(f"Last check: <t:{int(offline_stats['lastCheck'] / 1000)}:R>")
        embed.add_field(name='Offline Monitor', value='\n'.join(offline_info), inline=False)

        interval_config = koth_event.get('intervalConfig', {})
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

        embed.set_footer(text=f"Koth Event View • {server_data.get('serverName', '')}")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Koth View] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Error fetching view: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /koth stop
# ---------------------------------------------------------------------------

async def _stop_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = KOTH_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')

        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Koth event found with the name `{event_name}` on this server.", color=0xFF0000))
            return
        if not koth_event.get('active'):
            await interaction.edit_original_response(embed=discord.Embed(description=f"The Koth event `{event_name}` is not currently active!", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to stop Koth events!", color=0xFF0000))
            return

        state_manager.stop_event_monitors(guild_id, server_id)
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
        fresh_event = fresh_server.get('kothEvents', {}).get(event_name, {})
        # Restore zorp zones before clearing participants list
        try:
            await _zorp_restore_all_zones(server_data, fresh_event)
        except Exception as _ze:
            logger.error(f"[Koth Zorp] Error restoring zones on stop: {_ze}")
        fresh_event.update({
            'active': False, 'countdownActive': False, 'lootTimeActive': False,
            'stoppedAt': time.time(), 'participants': [], 'spawnReservations': {}, 'clanRestrictions': {}
        })
        if fresh_event.get('offlineTracker'):
            fresh_event['offlineTracker'].update({'monitoringActive': False, 'strikeTracking': {}, 'trackedPlayers': {}})
        if fresh_event.get('bestOfThree'):
            fresh_event['bestOfThree'].update({'isMatchComplete': False, 'currentRound': 1, 'scores': {}, 'roundHistory': []})

        fresh_server.setdefault('kothEvents', {})[event_name] = fresh_event
        await set_guild_data(guild_id, fresh_guild_data, False)

        try:
            server_data['guildId'] = guild_id
            await KothRconHelper.announce(server_data, '<color=yellow><b><size=40>[KOTH]</size></b></color> <size=35>The Koth event has been stopped by an admin!</size>')
        except Exception as e:
            logger.error(f"[Koth Stop] Error sending RCON announcement: {e}")

        try:
            channel_id = fresh_event.get('embedChannelId')
            if channel_id:
                channel = guild.get_channel(int(channel_id))
                if channel:
                    await channel.send(embed=discord.Embed(
                        title="☢️ Koth Event Stopped",
                        description=f"The **{event_name}** Koth event on **{server_data.get('serverName')}** has been stopped by an admin.",
                        color=0xFF0000
                    ))
        except Exception as e:
            logger.error(f"[Koth Stop] Error sending Discord announcement: {e}")

        embed = discord.Embed(
            title="☢️ Koth Event Stopped",
            description=f"The **{event_name}** Koth event on **{server_data.get('serverName')}** has been stopped!\n\nAll monitors cleared, participants removed, and event reset.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text="Koth Stop • Use /koth start to restart the event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Koth Stop] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while stopping the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /koth remove
# ---------------------------------------------------------------------------

async def _remove_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                  event_name: str = KOTH_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Koth event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_roles = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_roles for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to remove Koth events!", color=0xFF0000))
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

        koth_events_db = fresh_guild_data['servers'][server_index].get('kothEvents', {})
        if event_name in koth_events_db:
            del koth_events_db[event_name]
            fresh_guild_data['servers'][server_index]['kothEvents'] = koth_events_db
            await set_guild_data(guild_id, fresh_guild_data, False)

        embed = discord.Embed(
            title="☢️ Koth Event Removed",
            description=f"The **{event_name}** Koth event on **{server_data.get('serverName')}** has been removed!\n\nAll monitors stopped and data cleared.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text="Koth Remove • Use /koth setup to create a new event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Koth Remove] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while removing the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /koth interval
# ---------------------------------------------------------------------------

async def _interval_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                    disable: bool = False, event_name: str = KOTH_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Koth event found with name `{event_name}` on this server.", color=0xFF0000))
            return

        interval_key = f"{guild_id}_{server_id}_interval"
        interval_monitor = state_manager.get_monitor(interval_key)
        interval_config = koth_event.get('intervalConfig', {})

        if disable:
            if not interval_config.get('active') and not interval_monitor:
                await interaction.edit_original_response(embed=discord.Embed(description=f"The auto-interval for `{event_name}` is not currently active.", color=0xFF0000))
                return
            if interval_monitor:
                state_manager.remove_monitor(interval_key)
            fresh_guild_data = await get_guild_data(guild_id, True, False)
            si = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si != -1:
                fresh_event = fresh_guild_data['servers'][si].get('kothEvents', {}).get(event_name, {})
                if fresh_event.get('intervalConfig'):
                    fresh_event['intervalConfig']['active'] = False
                    fresh_event['intervalConfig']['disabledAt'] = int(time.time())
                    fresh_guild_data['servers'][si]['kothEvents'][event_name] = fresh_event
                    await set_guild_data(guild_id, fresh_guild_data, False)
            embed = discord.Embed(
                title="☢️ Koth Auto-Interval Disabled",
                description=f"The auto-interval for **{event_name}** on **{server_data.get('serverName')}** has been disabled.",
                color=0xFF0000,
                timestamp=datetime.now(timezone.utc)
            )
            embed.add_field(name='Event', value=event_name, inline=True)
            embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
            embed.add_field(name='Status', value='❌ Disabled', inline=True)
            await interaction.edit_original_response(embed=embed)
            return

        embed = discord.Embed(
            title=f"☢️ Koth Auto-Interval - {server_data.get('serverName')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_thumbnail(url='https://i.imgur.com/RzsXOgu.png')

        if not interval_config:
            embed.description = f"No interval configured for event `{event_name}`."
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
            embed.add_field(name='Event', value=event_name, inline=True)
            embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)

        embed.set_footer(text="Koth Interval • Use /koth start with enable_interval to configure")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Koth Interval] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred: {e}", color=0xFF0000))
        except Exception:
            pass




# ---------------------------------------------------------------------------
# /koth test-loot
# ---------------------------------------------------------------------------

async def _run_test_loot_koth(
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

        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH TEST]</size></b></color>'
                f' <size=35>Loot time test started! {loot_secs}s until teleport home.</size>'
            )
        except Exception:
            pass

        budget = loot_secs

        if budget > 70:
            await asyncio.sleep(budget - 70)
            budget = 70
            try:
                await KothRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[KOTH]</size></b></color>'
                    ' <size=35>Loot time: 1 minute remaining!</size>'
                )
            except Exception:
                pass

        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await KothRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[KOTH]</size></b></color>'
                    ' <size=35>Loot time: 30 seconds remaining!</size>'
                )
            except Exception:
                pass

        if budget > 10:
            await asyncio.sleep(budget - 10)

        for secs in range(10, 0, -1):
            try:
                await KothRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                    f' <size=35>Loot time ending in {secs}...</size>'
                )
            except Exception:
                pass
            await asyncio.sleep(1)

        await asyncio.sleep(1)

        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {clan} back to clan home!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(2)

        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>Teleporting {clan} home in 3 seconds!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(3)

        result = await KothRconHelper.teleport_player(server_data, gamertag, home_coords)
        logger.info(f"[Koth Test Loot] TP {gamertag} → home: {result}")

        await asyncio.sleep(2)

        success_count = 1 if result.get('success') else 0
        try:
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH]</size></b></color>'
                f' <size=35>{success_count} winners from {clan} returned to their clan home! Event complete!</size>'
            )
        except Exception:
            pass

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Koth Test Loot] Error: {e}")


# ---------------------------------------------------------------------------
# /koth test-gates
# ---------------------------------------------------------------------------

async def _test_gates_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    event_name: str = KOTH_EVENT_NAME,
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

        koth_event = server_data.get('kothEvents', {}).get(event_name)
        if not koth_event:
            await interaction.edit_original_response(embed=discord.Embed(
                description=f"No Koth event found with name `{event_name}`.\nRun `/koth setup` first so the gate frequency is saved.",
                color=0xFF0000
            ))
            return

        gate_frequency = frequency_override or koth_event.get('setupData', {}).get('gateFrequency') or 2500

        await interaction.edit_original_response(embed=discord.Embed(
            description=f"⏳ Testing gates on **{server_data.get('serverName')}** at frequency **{gate_frequency}**...\nChecking RCON connection...",
            color=0xFFFF00
        ))

        # Step 1 — close any stale broadcaster
        close_result = await KothRconHelper.remove_broadcaster(server_data)
        logger.log(f"[Test Gates] Remove existing broadcaster: {close_result}")
        await asyncio.sleep(1)

        # Step 2 — open gates
        open_result = await KothRconHelper.spawn_broadcaster(server_data, gate_frequency)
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
                r = await KothRconHelper.remove_broadcaster(_sd)
                logger.log(f"[Test Gates] Auto-close after {open_duration}s: {r}")
            except Exception as _e:
                logger.error(f"[Test Gates] Auto-close error: {_e}")
        asyncio.create_task(_auto_close())

        # Announce in-game
        try:
            server_data['guildId'] = guild_id
            await KothRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[KOTH TEST]</size></b></color> <size=35>Gate test fired at frequency {gate_frequency}! Closing in {open_duration}s.</size>'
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
        verify = await KothRconHelper.verify_connection(server_data)
        if not verify['connected']:
            embed = discord.Embed(title="RCON Connection Required",
                                  description=f"Cannot reach the server via RCON: {verify.get('error')}",
                                  color=0xFF0000)
            embed.set_footer(text="RCON connection required for KOTH events!")
            await interaction.edit_original_response(embed=embed)
            return None

    # Load guild_data for kothEvents storage; create server entry if missing
    try:
        guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
    except Exception:
        guild_data = {'servers': []}

    existing = next((s for s in guild_data.get('servers', []) if s.get('serverId') == server_data['serverId']), None)
    if existing:
        # Merge guild_data fields that commands read from server_data
        server_data['kothEvents'] = existing.get('kothEvents', {})
        server_data['roles'] = existing.get('roles', {})
    else:
        server_data['kothEvents'] = {}
        server_data['roles'] = {}
        guild_data.setdefault('servers', []).append({
            'serverName':     server_data['serverName'],
            'serverId':       server_data['serverId'],
            'kothEvents': {},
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
    and return them in the camelCase format koth permission checks expect.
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
# Note: Koth only ever has one event per server (KOTH_EVENT_NAME), so there is
# no event-name autocomplete anymore — every command just targets it directly.

async def _server_autocomplete(interaction: discord.Interaction, current: str) -> list:
    names = await _get_server_names(str(interaction.guild_id))
    return [app_commands.Choice(name=n, value=n) for n in names if current.lower() in n.lower()][:25]


# ===========================================================================
# COG
# ===========================================================================

class KothCog(commands.Cog):
    """Discord cog providing /koth slash commands."""

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.koth_group.error(self.koth_error)

    koth_group = app_commands.Group(
        name="koth",
        description="Manage Koth Best-of-3 events",
        guild_only=True
    )

    # ------------------------------------------------------------------
    # /koth setup
    # ------------------------------------------------------------------

    @koth_group.command(name="setup", description="Set up the Koth event (configures gates and middle via RCON)")
    @app_commands.describe(
        server="Server to configure",
        announcementchannel="Channel for event announcements and embed",
        gate_count="Number of gates to configure (1-16)",
        gate_frequency="Broadcaster gate frequency (0-9999)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_setup(
        self,
        interaction: discord.Interaction,
        server: str,
        announcementchannel: discord.TextChannel,
        gate_count: app_commands.Range[int, MIN_GATES, MAX_GATES] = DEFAULT_GATES,
        gate_frequency: app_commands.Range[int, 0, 9999] = 2500,
        ping_role: Optional[discord.Role] = None
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _setup_execute_command(interaction, result['guild_data'], result['server'],
                                     event_name=KOTH_EVENT_NAME, announcement_channel=announcementchannel,
                                     gate_frequency=gate_frequency, gate_count=gate_count,
                                     ping_role=ping_role)

    # ------------------------------------------------------------------
    # /koth start
    # ------------------------------------------------------------------

    @koth_group.command(name="start", description="Start the Koth event with a 15-minute countdown")
    @app_commands.describe(
        server="Server to start the event on",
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
                                     interval_duration=interval_duration, kit=kit, event_name=KOTH_EVENT_NAME)

    # ------------------------------------------------------------------
    # /koth join
    # ------------------------------------------------------------------

    @koth_group.command(name="join", description="Join the active Koth countdown event")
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
        await _join_execute_command(interaction, result['guild_data'], result['server'], event_name=KOTH_EVENT_NAME)

    # ------------------------------------------------------------------
    # /koth view
    # ------------------------------------------------------------------

    @koth_group.command(name="view", description="View the current state of the Koth event")
    @app_commands.describe(server="Server to view the event on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_view(
        self,
        interaction: discord.Interaction,
        server: str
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
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to view Koth events!", color=0xFF0000))
            return
        await _view_execute_command(interaction, guild_data, server_data, event_name=KOTH_EVENT_NAME)

    # ------------------------------------------------------------------
    # /koth stop
    # ------------------------------------------------------------------

    @koth_group.command(name="stop", description="Stop the active Koth event")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_stop(
        self,
        interaction: discord.Interaction,
        server: str
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _stop_execute_command(interaction, result['guild_data'], result['server'], event_name=KOTH_EVENT_NAME)

    # ------------------------------------------------------------------
    # /koth remove
    # ------------------------------------------------------------------

    @koth_group.command(name="remove", description="Permanently remove the Koth event from the database")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_remove(
        self,
        interaction: discord.Interaction,
        server: str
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
        await _remove_execute_command(interaction, guild_data, server_data, event_name=KOTH_EVENT_NAME)

    # ------------------------------------------------------------------
    # /koth interval
    # ------------------------------------------------------------------

    @koth_group.command(name="interval", description="View or disable the Koth auto-interval system")
    @app_commands.describe(server="Server the event is on", disable="Set to True to disable the auto-interval")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_interval(
        self,
        interaction: discord.Interaction,
        server: str,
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
        await _interval_execute_command(interaction, guild_data, server_data, disable=disable, event_name=KOTH_EVENT_NAME)


    # ------------------------------------------------------------------
    # /koth test-loot
    # ------------------------------------------------------------------

    @koth_group.command(name="test-loot", description="Simulate loot-time messages + clan home TP in-game (staff only)")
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

        gamertag = await _db_get_gamertag(guild_id, user_id, server_id)
        if not gamertag:
            await interaction.edit_original_response(embed=discord.Embed(
                description="You don't have a gamertag linked on this server. Use `/link` first.",
                color=0xFF0000
            ))
            return

        clan = await _db_get_user_clan(guild_id, user_id, server_id)
        if not clan:
            await interaction.edit_original_response(embed=discord.Embed(
                description="You're not in a clan. Join a clan before testing.",
                color=0xFF0000
            ))
            return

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

        asyncio.create_task(_run_test_loot_koth(server_data, gamertag, clan, home_coords, duration))

    # ------------------------------------------------------------------
    # /koth test-gates
    # ------------------------------------------------------------------

    @koth_group.command(name="test-gates", description="Fire the gate-open RCON command immediately to verify your RF receiver setup")
    @app_commands.describe(
        server="Server to test on",
        frequency="Override the frequency for this test only (optional)",
        open_duration="Seconds to keep gates open (default 30)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_test_gates(
        self,
        interaction: discord.Interaction,
        server: str,
        frequency: Optional[app_commands.Range[int, 1, 9999]] = None,
        open_duration: app_commands.Range[int, 5, 120] = 30
    ):
        await interaction.response.defer(ephemeral=True)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _test_gates_execute_command(
            interaction, result['guild_data'], result['server'],
            event_name=KOTH_EVENT_NAME, frequency_override=frequency, open_duration=open_duration
        )

    # ------------------------------------------------------------------
    # Error handler
    # ------------------------------------------------------------------

    async def koth_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        logger.error(f"[Koth Command Error] {error}")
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
        await bot.load_extension("koth")
    or:
        from koth import setup
        await setup(bot)
    """
    _initialize_coordinate_listener()
    await bot.add_cog(KothCog(bot))
    logger.log("[Koth] Cog loaded successfully")
