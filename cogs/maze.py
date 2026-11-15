# maze.py — Maze Best-of-3 cog (single file, modelled on nuketown.py)
# ===========================================================================
# Load with:  await bot.load_extension("maze")
# or:         await bot.add_cog(MazeCog(bot))
# ===========================================================================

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
from typing import Any, Dict, List, Optional

import discord
from discord import app_commands
from discord.ext import commands

import aiosqlite
from helpers.database import get_guild_data, set_guild_data
from helpers.rcon import register_console_listener, is_nitrado_rce_mode
from helpers.whos_online import get_online_players, is_player_online
from db import DB_PATH as _GS_DB_PATH

# ---------------------------------------------------------------------------
# CONSTANTS
# ---------------------------------------------------------------------------
MAZE_EVENT_NAME        = 'maze'
MAZE_LOOT_TIME_SECONDS = 60    # 1 minute loot time
MAZE_COUNTDOWN_SECONDS = 180   # 3 minutes countdown
TOTAL_SPAWNS           = 2     # Always 2 spawn points (one per clan)
JOIN_CUTOFF_SECONDS    = 30    # No joining in last 30 s of countdown


# ===========================================================================
# LOGGER
# ===========================================================================

def _setup_logger():
    log_file_path = Path(__file__).parent / 'mazelogs.txt'
    if not log_file_path.exists():
        log_file_path.write_text(
            f"Maze Debug Log Initialized - {datetime.now().isoformat()}\n"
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

class MazeStateManager:
    def __init__(self):
        self.events: Dict[str, Any] = {}
        self.monitors: Dict[str, Any] = {}
        self.coordinate_requests: Dict[str, Dict[str, Any]] = {}
        self.coordinate_locks: Dict[str, set] = {}
        self.global_cooldowns: Dict[str, float] = {}
        self.join_queues: Dict[str, list] = {}
        self.join_locks: Dict[str, asyncio.Lock] = {}
        self.monitor_debug_info: Dict[str, Any] = {}
        self.respawn_listeners: Dict[str, Dict[str, Any]] = {}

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
            'createdAt': time.time() * 1000
        }

    def get_all_coordinate_requests(self, server_id: str) -> dict:
        return self.coordinate_requests.get(server_id, {})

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
        if server_requests is not None and len(server_requests) == 0:
            self.coordinate_requests.pop(server_id, None)
        if server_locks is not None and len(server_locks) == 0:
            self.coordinate_locks.pop(server_id, None)
        return removed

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
            return False
        lower_message = str(message or '').lower()
        is_respawn = any(kw in lower_message for kw in ('has entered the game', 'joined', 'connected'))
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
            except Exception:
                pass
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
            self.remove_monitor(monitor_id)
        self.monitor_debug_info[monitor_id] = {
            'createdAt': time.time(),
            'type': 'task' if monitor.get('task') else 'other',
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

    def clear_join_queue(self, guild_id: str) -> None:
        self.join_queues.pop(guild_id, None)

    def get_join_lock(self, server_id: str) -> asyncio.Lock:
        if server_id not in self.join_locks:
            self.join_locks[server_id] = asyncio.Lock()
        return self.join_locks[server_id]


# Singleton
state_manager = MazeStateManager()


# ===========================================================================
# RCON HELPER
# ===========================================================================

class MazeRconHelper:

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
                result = await MazeRconHelper.send_command(server_data, cmd, 2)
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
    async def teleport_player(server_data: dict, gamertag: str, coordinates: dict) -> dict:
        if not coordinates or not isinstance(coordinates.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates'}
        x, y, z = coordinates.get('x'), coordinates.get('y'), coordinates.get('z')
        if x != x or y != y or z != z or abs(x) > 10000 or abs(z) > 10000:
            return {'success': False, 'error': 'Invalid coordinate values'}
        return await MazeRconHelper.send_command(server_data, f'teleportpos {x},{y},{z} "{gamertag}"', 2)

    @staticmethod
    async def batch_teleport_players(server_data: dict, gamertags: list, coordinates: dict, delay_ms: int = 1000) -> dict:
        if not coordinates or not isinstance(coordinates.get('x'), (int, float)):
            return {'success': False, 'error': 'Invalid coordinates', 'results': []}
        if not gamertags:
            return {'success': False, 'error': 'No gamertags provided', 'results': []}
        results = []
        success_count = 0
        for i, gt in enumerate(gamertags):
            try:
                result = await MazeRconHelper.teleport_player(server_data, gt, coordinates)
                results.append({'gamertag': gt, **result})
                if result['success']:
                    success_count += 1
            except Exception as e:
                results.append({'gamertag': gt, 'success': False, 'error': str(e)})
            if i < len(gamertags) - 1 and delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000)
        return {'success': success_count > 0, 'successCount': success_count,
                'totalCount': len(gamertags), 'results': results}

    @staticmethod
    async def spawn_broadcaster(server_data: dict, frequency) -> dict:
        """
        Open gates via Rf.spawnfakebroadcaster.
        Range 10000 matches the live working Nuketown/Maze setup.
        """
        if frequency is None or not isinstance(frequency, (int, float)):
            return {'success': False, 'error': 'Invalid frequency'}
        cmd = f'Rf.spawnfakebroadcaster "{int(frequency)}" "10000"'
        result = await MazeRconHelper.send_command(server_data, cmd, 3)
        logger.log(f"[Maze Gate] spawn_broadcaster freq={frequency} → {result}")
        return result

    @staticmethod
    async def remove_broadcaster(server_data: dict) -> dict:
        """
        Close gates via rf.removefakeboardcaster.
        Note: 'boardcaster' (not 'broadcaster') is the actual Rust RCON command.
        """
        result = await MazeRconHelper.send_command(server_data, 'rf.removefakeboardcaster "0"', 2)
        logger.log(f"[Maze Gate] remove_broadcaster → {result}")
        return result

    @staticmethod
    async def give_kit(server_data: dict, gamertag: str, kit_name: str = 'KOTH') -> dict:
        return await MazeRconHelper.send_command(server_data, f'kit givetoplayer "{kit_name}" "{gamertag}" ', 2)

    @staticmethod
    async def announce(server_data: dict, message: str) -> dict:
        return await MazeRconHelper.send_command(server_data, f'say {message}', 2)

    @staticmethod
    async def verify_connection(server_data: dict) -> dict:
        # Match the known-working Nuketown/KOTH connectivity probe.
        result = await MazeRconHelper.send_command(server_data, 'serverinfo', 1)
        return {'connected': result['success'], 'error': None if result['success'] else result.get('error')}

    @staticmethod
    async def get_position_direct(server_data: dict, gamertag: str, timeout: float = 12.0) -> dict:
        """
        Get a player's position directly — multi-strategy chain identical to nuketown.py.
        Returns {'x', 'y', 'z'}. Raises TimeoutError on failure.
        """
        import re as _re, json as _json
        from cogs.game_servers import send_rcon_command as _gs_rcon

        host     = str(server_data.get('rcon_host', ''))
        port     = int(server_data.get('rcon_port', 0))
        password = str(server_data.get('rcon_password', ''))
        name     = gamertag.replace('"', '').strip()

        def _parse_xyz(text):
            if not text: return None
            nums = _re.findall(r'-?\d+\.?\d*', text)
            if len(nums) >= 3:
                try: return (float(nums[0]), float(nums[1]), float(nums[2]))
                except ValueError: pass
            return None

        def _names_match(a, b):
            a = a.strip().lower(); b = b.strip().lower()
            ac = _re.sub(r'\[.*?\]', '', a).strip()
            bc = _re.sub(r'\[.*?\]', '', b).strip()
            return a == b or ac == bc or ac in bc or bc in ac

        _per_cmd_timeout = 5.0

        async def _rcon(cmd):
            try:
                resp = await asyncio.wait_for(
                    _gs_rcon(host, port, password, cmd, min(_per_cmd_timeout, 5.0)),
                    timeout=_per_cmd_timeout,
                )
                return str(resp) if resp else None
            except Exception:
                return None

        # 1. global.printpos (retried up to 6x)
        for _ in range(6):
            raw = await _rcon(f'global.printpos "{name}"')
            if raw:
                if 'stand' in raw.lower() and 'still' in raw.lower():
                    await asyncio.sleep(1.0)
                    continue
                v = _parse_xyz(raw)
                if v: return {'x': v[0], 'y': v[1], 'z': v[2]}
            await asyncio.sleep(0.5)

        # 2. playerlist JSON
        raw = await _rcon('playerlist')
        if raw:
            try:
                for p in _json.loads(raw):
                    if _names_match(p.get('DisplayName', ''), name):
                        pos = p.get('Position')
                        if isinstance(pos, dict):
                            return {'x': float(pos['x']), 'y': float(pos['y']), 'z': float(pos['z'])}
                        if isinstance(pos, str) and pos:
                            v = _parse_xyz(pos)
                            if v: return {'x': v[0], 'y': v[1], 'z': v[2]}
            except Exception:
                pass

        # 3. global.players semicolon table
        raw = await _rcon('global.players')
        if raw:
            for line in raw.splitlines():
                parts = [p.strip() for p in line.split(';')]
                if len(parts) >= 6 and _names_match(parts[1], name):
                    v = _parse_xyz(parts[5])
                    if v: return {'x': v[0], 'y': v[1], 'z': v[2]}

        # 4. Additional fallbacks
        for cmd in (f'printpos {name}', f'getpos {name}', f'o.pos {name}',
                    f'teleportpos {name}', f'location {name}', f'pos {name}'):
            raw = await _rcon(cmd)
            if raw:
                v = _parse_xyz(raw)
                if v: return {'x': v[0], 'y': v[1], 'z': v[2]}

        raise TimeoutError(
            f"Could not get position for **{gamertag}**.\n"
            "Make sure you are **online in-game**, standing still, and try again."
        )


# ===========================================================================
# DB-BACKED HELPERS
# ===========================================================================

async def _db_get_gamertag(guild_id: int, user_id: int, server_id: str = '') -> Optional[str]:
    """Gamertag lookup from player_links (link cog), with legacy fallback."""
    if server_id:
        try:
            async with aiosqlite.connect(_GS_DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                cur = await db.execute(
                    'SELECT gamer_tag FROM player_links'
                    ' WHERE guild_id=? AND server_id=? AND discord_id=? LIMIT 1',
                    (guild_id, server_id, user_id),
                )
                row = await cur.fetchone()
            if row:
                return row['gamer_tag']
        except Exception:
            pass
    # Guild-wide fallback
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                'SELECT gamer_tag FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1',
                (guild_id, user_id),
            )
            row = await cur.fetchone()
        if row:
            return row['gamer_tag']
    except Exception:
        pass
    # Legacy linked_accounts
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                'SELECT account_name FROM linked_accounts WHERE discord_user_id=? LIMIT 1',
                (user_id,),
            )
            row = await cur.fetchone()
        if row:
            return row['account_name']
    except Exception:
        pass
    return None


async def _db_get_user_clan(guild_id: int, user_id: int, server_id: str) -> Optional[str]:
    """Clan lookup from clans-cog SQLite tables, server-scoped then guild-wide fallback."""
    for extra, params in [
        ('AND c.server_id = ?', (guild_id, user_id, server_id)),
        ('', (guild_id, user_id)),
    ]:
        try:
            async with aiosqlite.connect(_GS_DB_PATH) as db:
                db.row_factory = aiosqlite.Row
                cur = await db.execute(
                    f"""
                    SELECT c.name FROM clans c
                    JOIN clan_members cm ON cm.clan_id = c.id
                    WHERE c.guild_id = ? AND cm.user_id = ? {extra}
                    LIMIT 1
                    """,
                    params,
                )
                row = await cur.fetchone()
            if row:
                return row['name']
        except Exception:
            pass
    return None


async def _db_get_clan_home(guild_id: int, server_id: str, clan_name: str) -> Optional[dict]:
    """Return {'x','y','z'} from koth_clan_homes (sethome cog), or None if not set."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                'SELECT x, y, z FROM koth_clan_homes'
                ' WHERE guild_id=? AND server_id=? AND clan_name=? LIMIT 1',
                (guild_id, server_id, clan_name),
            )
            row = await cur.fetchone()
        if row:
            return {'x': float(row['x']), 'y': float(row['y']), 'z': float(row['z'])}
    except Exception:
        pass
    return None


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


def group_participants_by_clan(participants: list) -> dict:
    groups = {}
    for p in participants:
        if not p.get('clan') or not p.get('gamertag'):
            continue
        groups.setdefault(p['clan'], []).append(p)
    return groups


def get_participating_clans(maze_event: dict) -> list:
    clans = set()
    for p in maze_event.get('participants', []):
        if p.get('clan') and p.get('gamertag'):
            clans.add(p['clan'])
    return list(clans)


def get_total_teleported_participants(maze_event: dict) -> int:
    seen = set()
    count = 0
    for p in maze_event.get('participants', []):
        if p.get('gamertag'):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_teleported_participants(maze_event: dict) -> int:
    seen = set()
    count = 0
    for p in maze_event.get('participants', []):
        if p.get('gamertag') and not p.get('isDead'):
            n = p['gamertag'].lower().strip()
            if n not in seen:
                seen.add(n); count += 1
    return count


def get_alive_clans(maze_event: dict) -> dict:
    clans = {}
    processed = set()
    clan_groups = {}
    for p in maze_event.get('participants', []):
        if not p.get('clan') or not p.get('gamertag'):
            continue
        n = p['gamertag'].lower().strip()
        if n in processed:
            continue
        processed.add(n)
        clan_groups.setdefault(p['clan'], []).append(p)
    for clan_name, members in clan_groups.items():
        alive = [p for p in members if not p.get('isDead')]
        if alive:
            clans[clan_name] = {
                'aliveCount': len(alive),
                'participants': alive,
                'totalParticipants': len(members),
                'deadParticipants': len(members) - len(alive)
            }
    return clans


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
    Turn a clan's zorp zone purple — in-event state:
      - building IS allowed (teammates can build inside during the event)
      - building CANNOT be destroyed (bases protected from raiding)
      - PvP IS allowed (that's the point of the event)
      - no radiation while the event is live
    """
    try:
        for cmd in (
            f'zones.editcustomzone "{clan_name}" color "(128,0,128)"',
            f'zones.editcustomzone "{clan_name}" radiationdamage 0',
            f'zones.editcustomzone "{clan_name}" allowbuilding 1',
            f'zones.editcustomzone "{clan_name}" allowbuildingdamage 0',
            f'zones.editcustomzone "{clan_name}" allowpvpdamage 1',
        ):
            await MazeRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Maze Zorp] Zone for {clan_name} set to purple")
    except Exception as e:
        logger.error(f"[Maze Zorp] Error setting purple zone for {clan_name}: {e}")


async def _zorp_set_green(server_data: dict, clan_name: str) -> None:
    """Restore a clan's zorp zone to green (event ended)."""
    try:
        for cmd in (
            f'zones.editcustomzone "{clan_name}" color "(0,255,0)"',
            f'zones.editcustomzone "{clan_name}" radiationdamage 0',
            f'zones.editcustomzone "{clan_name}" allowbuilding 1',
            f'zones.editcustomzone "{clan_name}" allowbuildingdamage 1',
            f'zones.editcustomzone "{clan_name}" allowpvpdamage 0',
        ):
            await MazeRconHelper.send_command(server_data, cmd, 2)
        logger.log(f"[Maze Zorp] Zone for {clan_name} restored to green")
    except Exception as e:
        logger.error(f"[Maze Zorp] Error restoring green zone for {clan_name}: {e}")


async def _zorp_restore_all_zones(server_data: dict, maze_event: dict) -> None:
    """Restore every clan whose zone was purpled during this event back to green."""
    for clan_name in maze_event.get('zorpPurpledClans', []):
        await _zorp_set_green(server_data, clan_name)


def should_event_end(maze_event: dict) -> bool:
    total_clans = set(maze_event.get('clansEverJoined') or [])
    if not total_clans:
        for p in maze_event.get('participants', []):
            if p.get('clan') and p.get('gamertag'):
                total_clans.add(p['clan'])
    alive_clans = get_alive_clans(maze_event)
    return len(alive_clans) == 1 and len(total_clans) >= 2


def calculate_clan_stats(maze_event: dict) -> dict:
    stats = {}
    for p in maze_event.get('participants', []):
        if not p.get('clan') or not p.get('gamertag'):
            continue
        clan = p['clan']
        if clan not in stats:
            stats[clan] = {'kills': 0, 'deaths': 0, 'bestPlayer': None, 'bestKills': 0,
                           'offlineDisconnects': 0, 'participants': 0}
        stats[clan]['participants'] += 1
        stats[clan]['kills'] += p.get('kills', 0)
        if p.get('isDead'):
            stats[clan]['deaths'] += 1
            if p.get('deathReason') == 'offline_disconnect':
                stats[clan]['offlineDisconnects'] += 1
        if p.get('kills', 0) > stats[clan]['bestKills']:
            stats[clan]['bestKills'] = p['kills']
            stats[clan]['bestPlayer'] = p.get('gamertag')
    return stats


def get_opponent_score(maze_event: dict, winning_clan: str) -> int:
    for clan, score in maze_event.get('bestOfThree', {}).get('scores', {}).items():
        if clan != winning_clan:
            return score
    return 0


def get_offline_monitoring_stats(maze_event: dict) -> dict:
    tracker = maze_event.get('offlineTracker')
    if not tracker:
        return {'active': False, 'lastCheck': None, 'trackedPlayers': 0, 'strikeTracking': 0}
    return {
        'active': tracker.get('monitoringActive', False),
        'lastCheck': tracker.get('lastCheckTime'),
        'trackedPlayers': len(tracker.get('trackedPlayers', {})),
        'strikeTracking': len(tracker.get('strikeTracking', {})),
        'totalStrikes': sum(tracker.get('strikeTracking', {}).values())
    }


def get_offline_disconnect_count(maze_event: dict) -> int:
    return sum(1 for p in maze_event.get('participants', [])
               if p.get('isDead') and p.get('deathReason') == 'offline_disconnect')


def _get_all_winning_team_participants(maze_event: dict, winning_clan: str) -> list:
    return [
        p for p in maze_event.get('participants', [])
        if (p.get('clan') == winning_clan and p.get('gamertag') and not p.get('isTemporary'))
    ]


# ===========================================================================
# EMBED BUILDERS
# ===========================================================================

def create_maze_embed(maze_event: dict, server_name: str) -> discord.Embed:
    total = get_total_teleported_participants(maze_event)
    alive = get_alive_teleported_participants(maze_event)
    participating_clans = get_participating_clans(maze_event)
    has_started = not maze_event.get('countdownActive')
    alive_clans = participating_clans if not has_started else list(get_alive_clans(maze_event).keys())

    embed = discord.Embed(
        title=f"🌀 Maze - {server_name}",
        description=(
            f"A Maze event is ongoing in {server_name}!"
            if has_started else
            f"A Maze event is starting soon in {server_name}!"
        ),
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )

    if maze_event.get('teamLimit'):
        embed.add_field(name='Team Limit', value=f"{maze_event['teamLimit']} per clan", inline=True)

    embed.add_field(name='Participating Clans', value='\n'.join(participating_clans) or 'None', inline=True)
    embed.add_field(name='Alive Clans', value='\n'.join(alive_clans) or 'None', inline=True)
    embed.add_field(name='Alive Participants', value=str(alive if has_started else total), inline=True)
    embed.add_field(name='Total Participants', value=str(total), inline=True)

    participants = maze_event.get('participants', [])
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

    bo3 = maze_event.get('bestOfThree', {})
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

    if maze_event.get('eventStartTime'):
        embed.add_field(
            name='Event Started' if has_started else 'Event Starting',
            value=f"<t:{maze_event['eventStartTime']}:R>",
            inline=False
        )
    return embed


def create_results_embed(maze_event: dict, server_name: str, winning_clan: str, clan_stats: dict) -> discord.Embed:
    description = f"🏆 **{winning_clan}** wins the Maze event!\n\n"
    if clan_stats:
        description += "**Event Statistics:**\n"
        for clan, stats in clan_stats.items():
            description += (
                f"**{clan}**: {stats.get('kills', 0)} kills | "
                f"{stats.get('deaths', 0)} eliminated | "
                f"best: {stats.get('bestPlayer') or '—'}\n"
            )
    embed = discord.Embed(
        title="🏆 Maze — Event Complete",
        description=description,
        color=0x00FFFF,
        timestamp=datetime.now(timezone.utc)
    )
    embed.add_field(name='Champion 🥇', value=f"**{winning_clan}**", inline=True)
    embed.add_field(name='Server', value=server_name, inline=True)
    embed.set_footer(text=f"Event completed • {server_name}")
    return embed


async def update_maze_embed(guild: discord.Guild, server_data: dict, maze_event: dict) -> None:
    try:
        if maze_event.get('lootTimeActive'):
            return
        if not maze_event.get('active') and maze_event.get('winMessageSent'):
            return
        channel_id = maze_event.get('embedChannelId')
        channel = guild.get_channel(int(channel_id)) if channel_id else None
        if not channel or not isinstance(channel, discord.abc.Messageable):
            return
        maze_embed = create_maze_embed(maze_event, server_data.get('serverName', ''))
        if maze_event.get('embedMessageId'):
            try:
                message = await channel.fetch_message(int(maze_event['embedMessageId']))
                await message.edit(embed=maze_embed)
                return
            except Exception:
                pass
        new_message = await channel.send(embed=maze_embed)
        maze_event['embedMessageId'] = str(new_message.id)
        guild_data = await get_guild_data(str(guild.id))
        server_index = next(
            (i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')),
            -1
        )
        if server_index != -1:
            guild_data['servers'][server_index].setdefault('mazeEvents', {})[MAZE_EVENT_NAME]['embedMessageId'] = str(new_message.id)
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Maze] Error updating embed: {e}")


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


# Module-level bot reference set in setup()
_maze_bot: Optional[commands.Bot] = None


async def _get_killfeed_channel_id(guild_id: int, server_id: str) -> Optional[str]:
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                'SELECT killfeed_channel FROM server_channels WHERE guild_id=? AND server_id=?',
                (guild_id, server_id),
            )
            row = await cur.fetchone()
        return str(row['killfeed_channel']) if row and row['killfeed_channel'] else None
    except Exception:
        return None


async def _handle_death_event(guild_id: str, server_id: str, message: str) -> bool:
    """
    Parse a console message for kill/death events in any active Maze event on this server.
    Marks the victim isDead=True and credits the killer +1 kill.
    """
    dead_gamertag: Optional[str] = None
    killer_gamertag: Optional[str] = None

    for pat in [
        # Rust bracket-steamid: "Name"[73/steamid] was killed by "Name2"[73/steamid]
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
        maze_events = server_entry.get('mazeEvents', {})
        updated = False
        updated_event_key = None
        dead_p: Optional[dict] = None
        killer_p: Optional[dict] = None

        for event_key, maze_event in maze_events.items():
            if not maze_event.get('active') or maze_event.get('countdownActive'):
                continue
            if maze_event.get('lootTimeActive'):
                continue
            for participant in maze_event.get('participants', []):
                if participant.get('isDead'):
                    continue
                gt = participant.get('gamertag', '')
                if state_manager.gamertags_are_similar(dead_gamertag.lower(), gt.lower()):
                    participant['isDead'] = True
                    participant['deathTime'] = time.time() * 1000
                    participant['deathReason'] = 'combat'
                    updated = True
                    updated_event_key = event_key
                    dead_p = participant
                    logger.log(f"[Maze Death] Marked '{gt}' dead in '{event_key}' (matched '{dead_gamertag}')")
                    break
            if updated and killer_gamertag:
                for participant in maze_event.get('participants', []):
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
            guild_data['servers'][server_index]['mazeEvents'][updated_event_key] = maze_events[updated_event_key]
            await set_guild_data(guild_id, guild_data, False)

            # Post to killfeed channel if configured
            if _maze_bot and dead_p:
                try:
                    kf_ch_id = await _get_killfeed_channel_id(int(guild_id), server_id)
                    if kf_ch_id:
                        ch = _maze_bot.get_channel(int(kf_ch_id))
                        if ch:
                            dc = dead_p.get('clan', '?')
                            victim_kills  = dead_p.get('kills', 0)
                            if killer_p:
                                kc = killer_p.get('clan', '?')
                                killer_kills = killer_p.get('kills', 0)
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills}) eliminated by '
                                    f'**{killer_p["gamertag"]}** `[{kc}]` '
                                    f'(K:{killer_kills})'
                                )
                            elif killer_gamertag:
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills}) eliminated by **{killer_gamertag}**'
                                )
                            else:
                                kf = (
                                    f'💀 **{dead_p["gamertag"]}** `[{dc}]` '
                                    f'(K:{victim_kills}) was eliminated'
                                )
                            await ch.send(kf)
                except Exception as _ce:
                    logger.error(f'[Maze Killfeed] {_ce}')

            # Refresh the event embed so the death appears immediately
            if _maze_bot and updated_event_key:
                try:
                    _guild_obj = _maze_bot.get_guild(int(guild_id))
                    if _guild_obj:
                        _fresh_gd2 = await get_guild_data(guild_id)
                        _fresh_srv2 = next(
                            (s for s in _fresh_gd2.get('servers', []) if s.get('serverId') == server_id), None
                        )
                        if _fresh_srv2:
                            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                                if _k in server_data:
                                    _fresh_srv2[_k] = server_data[_k]
                            _fresh_ev2 = _fresh_srv2.get('mazeEvents', {}).get(updated_event_key)
                            if _fresh_ev2:
                                await update_maze_embed(_guild_obj, _fresh_srv2, _fresh_ev2)
                except Exception as _emb_e:
                    logger.error(f'[Maze Death] Embed update error: {_emb_e}')

        return updated
    except Exception as e:
        logger.error(f"[Maze Death Detection] Error: {e}")
        return False


async def _handle_console_message(guild_id: str, server_id: str, message: str) -> None:
    try:
        # 1. Player online notification (resolves respawn futures).
        # Try to extract a full name from "Name"[steamid] format first so that
        # players with spaces in their name are matched correctly.
        _re_entered = re.compile(
            r'^"?([^"\[]+)"?(?:\[[\S]*\])?\s+(?:has entered the game|joined|connected)',
            re.IGNORECASE,
        )
        _m = _re_entered.match(message)
        if _m:
            state_manager.handle_player_respawn(server_id, _m.group(1).strip(), message)
        else:
            first_token = (message.split() or [''])[0]
            state_manager.handle_player_respawn(server_id, first_token, message)

        # 2. Kill/death detection
        await _handle_death_event(guild_id, server_id, message)

        # 3. Coordinate replies (for spawn setup)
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
        logger.error(f'[Maze Console Handler] Error: {e}')


def _initialize_coordinate_listener() -> None:
    register_console_listener(_handle_console_message)
    logger.log('[Maze] Console listener initialized (respawn + kill detection + coordinates)')


# ===========================================================================
# SPAWN SETUP VIEW
# ===========================================================================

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
                 guild_id: str, guild: discord.Guild, setup_msg_ref: list,
                 num_gates: int = 2):
        super().__init__(timeout=1800)
        self.server_data = server_data
        self.event_name = event_name
        self.event_data = event_data
        self.guild_id = guild_id
        self.guild = guild
        self.setup_msg_ref = setup_msg_ref
        self.num_gates = num_gates
        self.processed_spawns: set = set()
        self.spawn_coordinates: list = []
        self.user_cooldowns: dict = {}
        self.middle_coordinates_set = False
        self._update_buttons()

    def _update_buttons(self):
        self.clear_items()
        for i in range(1, self.num_gates + 1):
            configured = (i - 1) in self.processed_spawns
            btn = discord.ui.Button(
                label=f"Spawn {i} {'✅' if configured else ''}",
                custom_id=f"maze_spawn_{i}",
                emoji="✅" if configured else "📍",
                style=discord.ButtonStyle.success if configured else discord.ButtonStyle.secondary,
                disabled=configured,
                row=0
            )
            btn.callback = self._make_spawn_callback(i)
            self.add_item(btn)
        mid_btn = discord.ui.Button(
            label="Set Middle Coordinates",
            custom_id="maze_set_middle",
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
                    embed=discord.Embed(description="Setup timed out. Please run `/maze setup` again.", color=0xFF0000),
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
        status_msg = None
        try:
            status_msg = await interaction.channel.send(
                embed=discord.Embed(description=f"⏳ Getting position for Spawn {spawn_number} (`{gamertag}`)...", color=0xFFFF00)
            )
        except Exception:
            pass
        try:
            coords = await asyncio.wait_for(
                MazeRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            saved = await self._save_spawn_to_db(spawn_index, coords)
            if not saved:
                err_desc = (
                    f"❌ Got the position for Spawn {spawn_number}, but the save to the database failed. "
                    "Nothing changed — please try this spawn again."
                )
                if status_msg:
                    try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                    except Exception: pass
                return
            spawn_data = {'spawnIndex': spawn_index, 'spawnNumber': spawn_number, 'coordinates': coords, 'configuredAt': time.time() * 1000}
            if len(self.spawn_coordinates) <= spawn_index:
                self.spawn_coordinates.extend([None] * (spawn_index + 1 - len(self.spawn_coordinates)))
            self.spawn_coordinates[spawn_index] = spawn_data
            self.processed_spawns.add(spawn_index)
            self._update_buttons()
            success_desc = (
                f"✅ Spawn {spawn_number} set to ({coords.get('x'):.2f}, {coords.get('y'):.2f}, {coords.get('z'):.2f})!\n\n"
                f"Configured: {len(self.processed_spawns)}/{self.num_gates} spawns, Middle: {'✅' if self.middle_coordinates_set else '❌'}"
            )
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00))
                except Exception: pass
            if setup_msg:
                await setup_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00), view=self)
            await self._check_if_complete(interaction)
        except asyncio.TimeoutError:
            err_desc = f"❌ Timed out waiting for Spawn {spawn_number} coordinates. Make sure you are **online** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
        except Exception as e:
            logger.error(f"[Maze Setup] Spawn {spawn_number} position error: {e}")
            err_desc = f"❌ Failed to get position: {e}\nMake sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass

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
        status_msg = None
        try:
            status_msg = await interaction.channel.send(
                embed=discord.Embed(description=f"⏳ Getting middle position (`{gamertag}`)...", color=0xFFFF00)
            )
        except Exception:
            pass
        try:
            coords = await asyncio.wait_for(
                MazeRconHelper.get_position_direct(self.server_data, gamertag, timeout=12),
                timeout=15,
            )
            saved = await self._save_middle_to_db(coords)
            if not saved:
                err_desc = "❌ Got the middle position, but the save to the database failed. Nothing changed — please try again."
                if status_msg:
                    try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                    except Exception: pass
                return
            self.middle_coordinates_set = True
            self.event_data.setdefault('setupData', {})['middleCoordinates'] = coords
            self._update_buttons()
            success_desc = (
                f"✅ Middle coordinates set to ({coords.get('x'):.2f}, {coords.get('y'):.2f}, {coords.get('z'):.2f})!\n\n"
                f"Configured: {len(self.processed_spawns)}/{self.num_gates} spawns, Middle: ✅"
            )
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00))
                except Exception: pass
            if setup_msg:
                await setup_msg.edit(embed=discord.Embed(description=success_desc, color=0x00FF00), view=self)
            await self._check_if_complete(interaction)
        except asyncio.TimeoutError:
            err_desc = "❌ Timed out. Make sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass
        except Exception as e:
            logger.error(f"[Maze Setup] Middle position error: {e}")
            err_desc = f"❌ Failed to get middle coordinates: {e}\nMake sure you are **online in-game** and try again."
            if status_msg:
                try: await status_msg.edit(embed=discord.Embed(description=err_desc, color=0xFF0000))
                except Exception: pass

    async def _save_spawn_to_db(self, spawn_index: int, coords: dict) -> bool:
        lock = _get_setup_db_lock(self.guild_id, self.server_data.get('serverId'))
        async with lock:
            try:
                fresh_data = await get_guild_data(self.guild_id, True, False)
                si = next((i for i, s in enumerate(fresh_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if si == -1:
                    return False
                event = fresh_data['servers'][si].get('mazeEvents', {}).get(self.event_name, {})
                event.setdefault('spawnPoints', [])
                while len(event['spawnPoints']) <= spawn_index:
                    event['spawnPoints'].append(None)
                event['spawnPoints'][spawn_index] = {
                    'coordinates': coords, 'spawnIndex': spawn_index,
                    'spawnNumber': spawn_index + 1, 'configuredAt': time.time() * 1000
                }
                fresh_data['servers'][si]['mazeEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)
                # Verify
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    return False
                saved_points = verify_data['servers'][vsi].get('mazeEvents', {}).get(self.event_name, {}).get('spawnPoints', [])
                if spawn_index >= len(saved_points) or not saved_points[spawn_index]:
                    return False
                return True
            except Exception as e:
                logger.error(f"[Maze Setup] Error saving spawn to DB: {e}")
                return False

    async def _save_middle_to_db(self, coords: dict) -> bool:
        lock = _get_setup_db_lock(self.guild_id, self.server_data.get('serverId'))
        async with lock:
            try:
                fresh_data = await get_guild_data(self.guild_id, True, False)
                si = next((i for i, s in enumerate(fresh_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if si == -1:
                    return False
                event = fresh_data['servers'][si].get('mazeEvents', {}).get(self.event_name, {})
                event.setdefault('setupData', {})['middleCoordinates'] = coords
                fresh_data['servers'][si]['mazeEvents'][self.event_name] = event
                await set_guild_data(self.guild_id, fresh_data, False)
                # Verify
                verify_data = await get_guild_data(self.guild_id, True, False) or {}
                vsi = next((i for i, s in enumerate(verify_data.get('servers', [])) if s.get('serverId') == self.server_data['serverId']), -1)
                if vsi == -1:
                    return False
                saved_mid = verify_data['servers'][vsi].get('mazeEvents', {}).get(self.event_name, {}).get('setupData', {}).get('middleCoordinates')
                if not saved_mid:
                    return False
                return True
            except Exception as e:
                logger.error(f"[Maze Setup] Error saving middle coordinates to DB: {e}")
                return False

    async def _check_if_complete(self, interaction: discord.Interaction):
        if len(self.processed_spawns) >= self.num_gates and self.middle_coordinates_set:
            self.stop()
            setup_msg = self.setup_msg_ref[0] if self.setup_msg_ref else None
            if setup_msg:
                embed = discord.Embed(
                    title="✅ Maze Setup Complete!",
                    description=(
                        f"All {self.num_gates} spawn points and middle coordinates configured for **{self.event_name}**!\n\n"
                        "You can now use `/maze start` to begin the event."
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
# /maze setup
# ---------------------------------------------------------------------------

async def _setup_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    event_name: str,
    announcement_channel: discord.TextChannel,
    gate_frequency: int,
    num_gates: int = 2,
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
                embed=discord.Embed(description="You don't have permission to set up Maze events!", color=0xFF0000)
            )
            return

        existing_events = server_data.get('mazeEvents', {})
        if event_name in existing_events and existing_events[event_name].get('setupData', {}).get('middleCoordinates'):
            existing = existing_events[event_name]
            middle_coords = existing['setupData']['middleCoordinates']
            spawn_pts = existing.get('spawnPoints', [])
            embed = discord.Embed(
                title="🌀 Maze Already Configured",
                description=(
                    f"The event **{event_name}** is already fully configured on **{server_data.get('serverName')}**.\n\n"
                    "To reconfigure, remove the event first with `/maze remove`."
                ),
                color=0xFF0000
            )
            embed.add_field(name='Middle', value=f"({middle_coords.get('x', 0):.2f}, {middle_coords.get('y', 0):.2f}, {middle_coords.get('z', 0):.2f})", inline=True)
            embed.add_field(name='Spawns', value=str(len(spawn_pts)), inline=True)
            await interaction.edit_original_response(embed=embed)
            return

        verify = await MazeRconHelper.verify_connection(server_data)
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
                'numGates': num_gates,
                'announcementChannelId': str(announcement_channel.id),
                'pingRoleId': str(ping_role.id) if ping_role else None
            },
            'spawnPoints': [],
            'participants': [],
            'spawnReservations': {},
            'clansEverJoined': [],
            'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 1, 'scores': {}, 'roundHistory': []},
            'createdAt': int(time.time()),
            'embedChannelId': str(announcement_channel.id)
        }

        fresh_guild_data = await get_guild_data(guild_id, True, False)
        server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
        if server_index == -1:
            await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
            return

        fresh_guild_data['servers'][server_index].setdefault('mazeEvents', {})[event_name] = event_data
        await set_guild_data(guild_id, fresh_guild_data, False)

        setup_msg_ref = [None]
        setup_embed = discord.Embed(
            title=f"🌀 Maze Setup - {event_name}",
            description=(
                f"Setting up Maze event **{event_name}** on **{server_data.get('serverName')}**.\n\n"
                f"Click each button to capture spawn coordinates via RCON `printpos`. "
                f"You have **30 minutes** to complete setup.\n\n"
                f"Progress: **0/{num_gates}** spawns • Middle: **❌**"
            ),
            color=0x00FFFF,
            timestamp=datetime.now(timezone.utc)
        )
        setup_embed.add_field(name='Gate Frequency', value=str(gate_frequency), inline=True)
        setup_embed.add_field(name='Gate Count', value=str(num_gates), inline=True)
        setup_embed.add_field(name='Announcement Channel', value=announcement_channel.mention, inline=True)

        view = SpawnSetupView(server_data, event_name, event_data, guild_id, guild, setup_msg_ref, num_gates=num_gates)
        setup_message = await interaction.edit_original_response(embed=setup_embed, view=view)
        setup_msg_ref[0] = setup_message

    except Exception as e:
        logger.error(f"[Maze Setup] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred during setup: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /maze start  (countdown + all monitors)
# ---------------------------------------------------------------------------

async def _start_execute_command(
    interaction: discord.Interaction,
    guild_data: dict,
    server_data: dict,
    team_limit: Optional[int] = None,
    enable_interval: bool = False,
    interval_duration: Optional[int] = None,
    kit: str = 'KOTH',
    event_name: str = MAZE_EVENT_NAME
) -> None:
    try:
        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole', 'consoleAccessRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to start Maze events!", color=0xFF0000))
            return
        await _start_internal(interaction, guild_data, server_data, team_limit, enable_interval, interval_duration, kit, event_name)
    except Exception as e:
        logger.error(f"[Maze Start] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred starting the event: {e}", color=0xFF0000))
        except Exception:
            pass


async def _start_internal(
    interaction,
    guild_data: dict,
    server_data: dict,
    team_limit: Optional[int],
    enable_interval: bool,
    interval_duration: Optional[int],
    kit: str,
    event_name: str = MAZE_EVENT_NAME
) -> None:
    guild_id = str(interaction.guild_id)
    guild = interaction.guild
    server_id = server_data.get('serverId')

    maze_events = server_data.get('mazeEvents', {})
    maze_event = maze_events.get(event_name)

    if not maze_event:
        await interaction.edit_original_response(
            embed=discord.Embed(
                description=f"No Maze event found with name `{event_name}` on **{server_data.get('serverName')}**.\nUse `/maze setup` first.",
                color=0xFF0000
            )
        )
        return

    setup_data = maze_event.get('setupData', {})
    spawn_points = maze_event.get('spawnPoints', [])

    if not setup_data.get('middleCoordinates'):
        await interaction.edit_original_response(embed=discord.Embed(description="Setup incomplete! Middle coordinates not set. Run `/maze setup` first.", color=0xFF0000))
        return
    required_spawns = setup_data.get('numGates', 2)
    if len(spawn_points) < required_spawns:
        await interaction.edit_original_response(embed=discord.Embed(description=f"Setup incomplete! Only {len(spawn_points)}/{required_spawns} spawn points set. Run `/maze setup` first.", color=0xFF0000))
        return
    if maze_event.get('active'):
        await interaction.edit_original_response(embed=discord.Embed(description=f"A Maze event `{event_name}` is already active on **{server_data.get('serverName')}**!", color=0xFF0000))
        return

    verify = await MazeRconHelper.verify_connection(server_data)
    if not verify['connected']:
        await interaction.edit_original_response(embed=discord.Embed(description=f"RCON connection issue: {verify.get('error')}", color=0xFF0000))
        return

    maze_event.update({
        'active': True, 'countdownActive': True, 'lootTimeActive': False, 'lootTimeStarted': False,
        'broadcasterSpawned': False, 'countdownRemaining': MAZE_COUNTDOWN_SECONDS,
        'countdownStepsTriggered': [], 'participants': [], 'spawnReservations': {},
        'clansEverJoined': [], 'startedBy': str(interaction.user.id),
        'startedAt': int(time.time()), 'kit': kit, 'eventKey': event_name, 'winMessageSent': False,
        'bestOfThree': {'isMatchComplete': False, 'currentRound': 1, 'maxRounds': 1, 'scores': {}, 'roundHistory': []},
        'offlineTracker': {'trackedPlayers': {}, 'lastCheckTime': None, 'monitoringActive': False, 'strikeTracking': {}}
    })
    if team_limit:
        maze_event['teamLimit'] = team_limit

    fresh_guild_data = await get_guild_data(guild_id, True, False)
    server_index = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
    if server_index == -1:
        await interaction.edit_original_response(embed=discord.Embed(description="Server not found in database!", color=0xFF0000))
        return

    maze_event['eventStartTime'] = int(time.time()) + MAZE_COUNTDOWN_SECONDS
    fresh_guild_data['servers'][server_index].setdefault('mazeEvents', {})[event_name] = maze_event
    await set_guild_data(guild_id, fresh_guild_data, False)

    state_manager.stop_event_monitors(guild_id, server_id)

    server_data['guildId'] = guild_id
    embed_channel_id = maze_event.get('embedChannelId') or setup_data.get('announcementChannelId')
    if embed_channel_id:
        channel = guild.get_channel(int(embed_channel_id))
        if channel:
            ping_role_id = setup_data.get('pingRoleId')
            role_content = f'<@&{ping_role_id}>' if ping_role_id else None
            embed_msg = await channel.send(
                content=role_content,
                embed=create_maze_embed(maze_event, server_data.get('serverName', ''))
            )
            maze_event['embedMessageId'] = str(embed_msg.id)
            fresh_guild_data2 = await get_guild_data(guild_id, True, False)
            si2 = next((i for i, s in enumerate(fresh_guild_data2.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si2 != -1:
                fresh_guild_data2['servers'][si2]['mazeEvents'][event_name]['embedMessageId'] = str(embed_msg.id)
                await set_guild_data(guild_id, fresh_guild_data2, False)

    try:
        await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>A Maze event is starting in {format_time(MAZE_COUNTDOWN_SECONDS)}! Use /maze join to participate!</size>')
    except Exception as e:
        logger.error(f"[Maze Start] RCON announce failed: {e}")

    await interaction.edit_original_response(
        embed=discord.Embed(
            title="🌀 Maze Event Starting!",
            description=(
                f"The **{event_name}** Maze event on **{server_data.get('serverName')}** is starting!\n\n"
                f"**Countdown:** {format_time(MAZE_COUNTDOWN_SECONDS)}\n**Kit:** {kit}\n"
                f"{'**Team Limit:** ' + str(team_limit) + ' per clan' if team_limit else ''}\n\nPlayers can join with `/maze join`!"
            ),
            color=0x00FF00,
            timestamp=datetime.now(timezone.utc)
        )
    )

    _start_countdown_monitor(guild, server_data, event_name)

    if enable_interval and interval_duration:
        maze_event['intervalConfig'] = {'active': True, 'duration': interval_duration, 'startedAt': time.time() * 1000}
        try:
            await _start_maze_interval(interaction, fresh_guild_data, server_data, maze_event['intervalConfig'], event_name)
        except Exception as e:
            logger.error(f"[Maze Start] Failed to start interval: {e}")


# ---- Countdown monitor ----

def _start_countdown_monitor(guild: discord.Guild, server_data: dict, event_key: str = MAZE_EVENT_NAME) -> None:
    monitor_id = f"{guild.id}_{server_data.get('serverId')}_countdown"
    task = asyncio.create_task(_run_countdown_monitor(guild, server_data, event_key, monitor_id))
    state_manager.add_monitor(monitor_id, {'task': task})


async def _run_countdown_monitor(guild: discord.Guild, server_data: dict, event_key: str, monitor_id: str) -> None:
    try:
        while True:
            await asyncio.sleep(1)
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
                fresh_maze_event = fresh_server_data.get('mazeEvents', {}).get(event_key)
                if not fresh_maze_event:
                    state_manager.remove_monitor(monitor_id); return
                if not fresh_maze_event.get('countdownActive') or not fresh_maze_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return

                # Wall-clock accuracy
                event_start_time = fresh_maze_event.get('eventStartTime', 0)
                remaining = max(0, event_start_time - int(time.time()))
                fresh_maze_event['countdownRemaining'] = remaining

                countdown_steps = [180, 60, 30, 20, 10]
                steps_triggered = fresh_maze_event.get('countdownStepsTriggered', [])
                for step in countdown_steps:
                    if remaining <= step and step not in steps_triggered:
                        steps_triggered.append(step)
                        fresh_maze_event['countdownStepsTriggered'] = steps_triggered
                        fresh_server_data['guildId'] = str(guild.id)
                        try:
                            await MazeRconHelper.announce(fresh_server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Event starting in {format_time(step)}!</size>')
                        except Exception:
                            pass

                should_update_embed = remaining % 5 == 0 or remaining <= 15

                server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                if server_index == -1:
                    state_manager.remove_monitor(monitor_id); return
                fresh_guild_data['servers'][server_index].setdefault('mazeEvents', {})[event_key] = fresh_maze_event
                await set_guild_data(str(guild.id), fresh_guild_data, False)

                if should_update_embed:
                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_maze_embed(guild, fresh_server_data, fresh_maze_event)
                    except Exception as e:
                        logger.error(f"[Maze Countdown] Embed update error: {e}")

                if remaining <= 0:
                    # Not-enough-teams guard
                    _joining_clans = get_participating_clans(fresh_maze_event)
                    if len(_joining_clans) < 2:
                        logger.warn(f"[Maze Countdown] Not enough teams ({len(_joining_clans)}/2) — cancelling event.")
                        fresh_maze_event['countdownActive'] = False
                        fresh_maze_event['active'] = False
                        _ti_c = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                        if _ti_c != -1:
                            fresh_guild_data['servers'][_ti_c].setdefault('mazeEvents', {})[event_key] = fresh_maze_event
                            await set_guild_data(str(guild.id), fresh_guild_data, False)
                        fresh_server_data['guildId'] = str(guild.id)
                        try:
                            await MazeRconHelper.announce(fresh_server_data, '<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Event cancelled — not enough teams joined!</size>')
                        except Exception:
                            pass
                        # Kill all who joined
                        for _ep in fresh_maze_event.get('participants', []):
                            _egt = _ep.get('gamertag')
                            if _egt:
                                try:
                                    await MazeRconHelper.kill_player(fresh_server_data, _egt)
                                    await asyncio.sleep(0.25)
                                except Exception:
                                    pass
                        # Post cancellation embed
                        try:
                            _cch_id = (fresh_maze_event.get('embedChannelId')
                                       or fresh_maze_event.get('setupData', {}).get('announcementChannelId'))
                            if _cch_id:
                                _cch = guild.get_channel(int(_cch_id))
                                if _cch:
                                    await _cch.send(embed=discord.Embed(
                                        title='🌀 Maze Event Cancelled',
                                        description=(
                                            f'The **{event_key}** Maze event on **{fresh_server_data.get("serverName", "")}** '
                                            f'was cancelled — fewer than 2 teams joined.'
                                        ),
                                        color=0xFF0000,
                                        timestamp=datetime.now(timezone.utc)
                                    ))
                        except Exception as _ce:
                            logger.error(f"[Maze Countdown] Cancel embed error: {_ce}")
                        await _end_event(guild, fresh_server_data, fresh_maze_event)
                        state_manager.remove_monitor(monitor_id)
                        return

                    fresh_maze_event['countdownActive'] = False
                    fresh_maze_event['eventStartTime'] = int(time.time())
                    ti = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if ti != -1:
                        fresh_guild_data['servers'][ti]['mazeEvents'][event_key] = fresh_maze_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)

                    fresh_server_data['guildId'] = str(guild.id)
                    gate_frequency = fresh_maze_event.get('setupData', {}).get('gateFrequency') or 2500
                    # Close any stale broadcaster first, then open
                    try:
                        await MazeRconHelper.remove_broadcaster(fresh_server_data)
                    except Exception:
                        pass
                    await asyncio.sleep(1)
                    try:
                        spawn_result = await MazeRconHelper.spawn_broadcaster(fresh_server_data, gate_frequency)
                        fresh_maze_event['broadcasterSpawned'] = True
                        logger.log(f"[Maze] Gates opened at frequency {gate_frequency}: {spawn_result}")
                        _sd = fresh_server_data

                        async def _close_gates_after_delay():
                            try:
                                await asyncio.sleep(10)
                                await MazeRconHelper.remove_broadcaster(_sd)
                            except Exception:
                                pass
                        asyncio.create_task(_close_gates_after_delay())
                    except Exception as e:
                        logger.error(f"[Maze Countdown] Gate open error: {e}")

                    try:
                        await MazeRconHelper.announce(fresh_server_data, '<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>The battle has begun! Fight for your clan!</size>')
                    except Exception:
                        pass

                    # Lock down the event zone: radiation on, no building, pvp allowed
                    try:
                        await MazeRconHelper.edit_zone(fresh_server_data, event_key, 'radiationdamage', 999)
                        await MazeRconHelper.edit_zone(fresh_server_data, event_key, 'allowbuilding', 0)
                        await MazeRconHelper.edit_zone(fresh_server_data, event_key, 'allowpvpdamage', 1)
                    except Exception as _ze:
                        logger.error(f"[Maze Countdown] Zone lockdown error: {_ze}")

                    async def _start_delayed_offline_monitor():
                        await asyncio.sleep(30)
                        try:
                            delayed_guild_data = await get_guild_data(str(guild.id))
                            delayed_server_data = next((s for s in delayed_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
                            delayed_event = delayed_server_data.get('mazeEvents', {}).get(event_key) if delayed_server_data else None
                            if delayed_event and delayed_event.get('active') and not delayed_event.get('countdownActive'):
                                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                                    if _k in server_data:
                                        delayed_server_data[_k] = server_data[_k]
                                delayed_server_data['guildId'] = str(guild.id)
                                _start_offline_monitor(guild, delayed_server_data, event_key)
                        except Exception as e:
                            logger.error(f"[Maze Countdown] Error starting delayed offline monitoring: {e}")

                    asyncio.create_task(_start_delayed_offline_monitor())

                    try:
                        fresh_server_data['guildId'] = str(guild.id)
                        await update_maze_embed(guild, fresh_server_data, fresh_maze_event)
                    except Exception as e:
                        logger.error(f"[Maze Countdown] Embed update error: {e}")

                    _start_main_event_monitor(guild, fresh_server_data, event_key)
                    state_manager.remove_monitor(monitor_id)
                    return

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Maze Countdown] ERROR in iteration: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Main event monitor ----

def _start_main_event_monitor(guild: discord.Guild, server_data: dict, event_key: str = MAZE_EVENT_NAME) -> None:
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
                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if _k in server_data:
                        fresh_server_data[_k] = server_data[_k]
                fresh_maze_event = fresh_server_data.get('mazeEvents', {}).get(event_key)
                if not fresh_maze_event or not fresh_maze_event.get('active'):
                    state_manager.remove_monitor(monitor_id); return
                if fresh_maze_event.get('countdownActive'):
                    continue
                bo3 = fresh_maze_event.get('bestOfThree', {})
                if bo3.get('isMatchComplete'):
                    state_manager.remove_monitor(monitor_id); return
                if should_event_end(fresh_maze_event):
                    alive_clans = get_alive_clans(fresh_maze_event)
                    winning_clan = next(iter(alive_clans))
                    offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
                    if state_manager.get_monitor(offline_monitor_id):
                        state_manager.remove_monitor(offline_monitor_id)
                    if fresh_maze_event.get('offlineTracker'):
                        fresh_maze_event['offlineTracker']['monitoringActive'] = False
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['mazeEvents'][event_key] = fresh_maze_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                    fresh_server_data['guildId'] = str(guild.id)
                    await _handle_round_win(guild, fresh_server_data, fresh_maze_event, winning_clan)
                    state_manager.remove_monitor(monitor_id)
                    return
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Maze Main Monitor] Error: {e}")
                logger.error(traceback.format_exc())
    except asyncio.CancelledError:
        pass


# ---- Offline monitor ----

def _start_offline_monitor(guild: discord.Guild, server_data: dict, event_key: str = MAZE_EVENT_NAME) -> None:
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
                fresh_maze_event = fresh_server_data.get('mazeEvents', {}).get(event_key) if fresh_server_data else None
                if not fresh_maze_event or not fresh_maze_event.get('active') or fresh_maze_event.get('countdownActive'):
                    state_manager.remove_monitor(monitor_id); return

                try:
                    online_result = await get_online_players(str(guild.id), server_data.get('serverId'), 8000)
                except NotImplementedError:
                    logger.error(f"[Maze Offline] get_online_players not implemented — skipping")
                    continue

                if not online_result.get('success'):
                    continue

                online_players_set = {name.lower().strip() for name in online_result.get('players', [])}

                if not fresh_maze_event.get('offlineTracker'):
                    fresh_maze_event['offlineTracker'] = {'trackedPlayers': {}, 'lastCheckTime': time.time() * 1000, 'monitoringActive': True, 'strikeTracking': {}}
                if not fresh_maze_event['offlineTracker'].get('strikeTracking'):
                    fresh_maze_event['offlineTracker']['strikeTracking'] = {}

                needs_update = False
                players_marked_offline = 0
                strike_tracking = fresh_maze_event['offlineTracker']['strikeTracking']
                fresh_server_data['guildId'] = str(guild.id)

                for participant in fresh_maze_event.get('participants', []):
                    if participant.get('isDead'):
                        continue
                    gamertag = participant.get('gamertag', '').lower().strip()
                    if not gamertag:
                        continue
                    strike_key = f"{participant.get('clan', '')}_{gamertag}"
                    is_online = gamertag in online_players_set

                    if not is_online:
                        current_strikes = strike_tracking.get(strike_key, 0)
                        new_strikes = current_strikes + 1
                        strike_tracking[strike_key] = new_strikes
                        needs_update = True

                        if new_strikes >= 3:
                            participant['isDead'] = True
                            participant['deathTime'] = time.time() * 1000
                            participant['deathReason'] = 'offline_disconnect'
                            participant['offlineStrikes'] = new_strikes
                            players_marked_offline += 1
                            del strike_tracking[strike_key]
                            try:
                                await MazeRconHelper.announce(fresh_server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> {participant["gamertag"]} has been eliminated for disconnecting!')
                            except Exception:
                                pass
                    else:
                        if strike_key in strike_tracking:
                            del strike_tracking[strike_key]
                            needs_update = True

                fresh_maze_event['offlineTracker']['lastCheckTime'] = time.time() * 1000
                fresh_maze_event['offlineTracker']['monitoringActive'] = True

                if needs_update:
                    server_index = next((i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_data.get('serverId')), -1)
                    if server_index != -1:
                        fresh_guild_data['servers'][server_index]['mazeEvents'][event_key] = fresh_maze_event
                        await set_guild_data(str(guild.id), fresh_guild_data, False)
                        try:
                            await update_maze_embed(guild, fresh_server_data, fresh_maze_event)
                        except Exception:
                            pass

            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[Maze Offline Monitor] Error: {e}")
    except asyncio.CancelledError:
        pass


# ---- Bo3 Round win ----

async def _handle_round_win(guild: discord.Guild, server_data: dict, maze_event: dict, winning_clan: str) -> None:
    """Bo3 round win: increment score, check if match won, else start next round."""
    try:
        bo3 = maze_event.setdefault('bestOfThree', {
            'scores': {}, 'currentRound': 1, 'maxRounds': 3, 'roundHistory': [], 'isMatchComplete': False
        })
        bo3['scores'].setdefault(winning_clan, 0)
        bo3['scores'][winning_clan] += 1
        bo3['roundHistory'].append({
            'round': bo3.get('currentRound', 1),
            'winner': winning_clan,
            'timestamp': int(time.time())
        })

        current_score = bo3['scores'][winning_clan]
        score_to_win = (bo3.get('maxRounds', 3) + 1) // 2  # ceil(3/2) = 2
        opponent_score = get_opponent_score(maze_event, winning_clan)

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['mazeEvents'][maze_event['eventKey']] = maze_event
            await set_guild_data(str(guild.id), guild_data, False)

        if current_score >= score_to_win:
            # MATCH WON
            bo3['isMatchComplete'] = True
            bo3['matchWinner'] = winning_clan

            try:
                await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>{winning_clan} WINS THE MATCH {current_score}-{opponent_score}! CONGRATULATIONS!</size>')
            except Exception:
                pass

            # Results embed
            try:
                embed_channel_id = maze_event.get('embedChannelId')
                if embed_channel_id:
                    channel = guild.get_channel(int(embed_channel_id))
                    if channel:
                        clan_stats = calculate_clan_stats(maze_event)
                        await channel.send(embed=create_results_embed(maze_event, server_data.get('serverName', ''), winning_clan, clan_stats))
                        maze_event['winMessageSent'] = True
            except Exception as e:
                logger.error(f"[Maze] Error sending results embed: {e}")

            # Record leaderboard (SQLite event_leaderboard table)
            try:
                await _record_event_win(str(guild.id), server_data.get('serverId', ''), 'maze', maze_event.get('eventKey', 'maze'), winning_clan)
                for _clan in get_participating_clans(maze_event):
                    if _clan != winning_clan:
                        await _record_event_participation(str(guild.id), server_data.get('serverId', ''), 'maze', maze_event.get('eventKey', 'maze'), _clan)
            except Exception as e:
                logger.error(f"[Maze] Error recording leaderboard: {e}")

            # Legacy JSON leaderboard point
            try:
                await _add_maze_event_point(guild, server_data, winning_clan)
            except Exception as e:
                logger.error(f"[Maze] Error adding legacy event point: {e}")

            # Loot time
            await _start_loot_time_system(guild, server_data, maze_event, winning_clan)

        else:
            # ROUND WON, match continues
            bo3['currentRound'] = bo3.get('currentRound', 1) + 1
            try:
                await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Round {bo3["currentRound"] - 1} won by {winning_clan}! Score: {current_score}-{opponent_score}</size>')
            except Exception:
                pass
            await asyncio.sleep(3)
            try:
                await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Round {bo3["currentRound"]} starting in 10 seconds!</size>')
            except Exception:
                pass
            await _reset_round_state(guild, server_data, maze_event)
            await asyncio.sleep(10)
            await _start_next_round(guild, server_data, maze_event)

    except Exception as e:
        logger.error(f"[Maze] Error handling round win: {e}")
        logger.error(traceback.format_exc())


async def _reset_round_state(guild: discord.Guild, server_data: dict, maze_event: dict) -> None:
    try:
        for participant in maze_event.get('participants', []):
            participant['isDead'] = False
            participant['deathTime'] = None
            participant['deathReason'] = None
        if maze_event.get('offlineTracker', {}).get('strikeTracking'):
            maze_event['offlineTracker']['strikeTracking'].clear()
        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['mazeEvents'][maze_event['eventKey']] = maze_event
            await set_guild_data(str(guild.id), guild_data, False)
    except Exception as e:
        logger.error(f"[Maze] Error resetting round state: {e}")


async def _start_next_round(guild: discord.Guild, server_data: dict, maze_event: dict) -> None:
    try:
        current_round = maze_event['bestOfThree']['currentRound']
        spawn_points = maze_event.get('spawnPoints', [])
        participants_by_spawn: dict = {}
        for participant in maze_event.get('participants', []):
            spawn_idx = participant.get('assignedSpawn')
            if spawn_idx is not None and not participant.get('isDead'):
                participants_by_spawn.setdefault(spawn_idx, []).append(participant)

        kit_to_give = maze_event.get('kit', 'KOTH')
        _server_id  = server_data.get('serverId')
        for spawn_index, participants in participants_by_spawn.items():
            if spawn_index < len(spawn_points) and spawn_points[spawn_index]:
                spawn_coords = spawn_points[spawn_index]['coordinates']
                # Kill each player, wait for their individual respawn, then teleport.
                # This mirrors the background_join_teleport pattern and is far more
                # reliable than a fixed sleep, especially for sleeping-bag respawns.
                for participant in participants:
                    _gt = participant['gamertag']
                    try:
                        _fut: asyncio.Future = asyncio.get_event_loop().create_future()
                        state_manager.add_respawn_listener(_server_id, {
                            'gamertag': _gt,
                            'future':   _fut,
                        })
                        await MazeRconHelper.kill_player(server_data, _gt)
                        try:
                            await asyncio.wait_for(asyncio.shield(_fut), timeout=10.0)
                            await asyncio.sleep(0.75)
                        except asyncio.TimeoutError:
                            await asyncio.sleep(2.0)
                        finally:
                            state_manager.remove_respawn_listener(_server_id, _gt)
                    except Exception:
                        await asyncio.sleep(2.0)

                    # Teleport — retry once on failure
                    _tp = await MazeRconHelper.teleport_player(server_data, _gt, spawn_coords)
                    if not _tp['success']:
                        await asyncio.sleep(1.5)
                        await MazeRconHelper.teleport_player(server_data, _gt, spawn_coords)

                    # Give kit
                    try:
                        await asyncio.sleep(0.5)
                        await MazeRconHelper.give_kit(server_data, _gt, kit_to_give)
                    except Exception as e:
                        logger.error(f"[Maze] Failed to give kit to {_gt}: {e}")

        try:
            await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Round {current_round} starting in 10 seconds!</size>')
        except Exception:
            pass
        await asyncio.sleep(10)

        gate_frequency = maze_event.get('setupData', {}).get('gateFrequency') or 2500
        spawn_result = await MazeRconHelper.spawn_broadcaster(server_data, gate_frequency)
        try:
            await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>Round {current_round} begins NOW!</size>')
        except Exception:
            pass
        if spawn_result['success']:
            async def _remove():
                await asyncio.sleep(10)
                await MazeRconHelper.remove_broadcaster(server_data)
            asyncio.create_task(_remove())

        server_data['guildId'] = str(guild.id)
        await update_maze_embed(guild, server_data, maze_event)
        _start_main_event_monitor(guild, server_data, maze_event['eventKey'])
        _start_offline_monitor(guild, server_data, maze_event['eventKey'])

    except Exception as e:
        logger.error(f"[Maze] Error starting next round: {e}")


# ---- Loot time system ----

async def _start_loot_time_system(guild: discord.Guild, server_data: dict, maze_event: dict, winning_clan: str) -> None:
    """
    Run the full loot-time flow inline — no separate monitor task.

    Flow:
      1. TP winners to middle (if configured)
      2. Announce loot start
      3. Sleep through the loot period with milestone announcements:
           30 s remaining → "30 seconds remaining!"
            0 s remaining → 10-second tick-by-tick countdown
      4. Announce end, TP winners to clan home, end event.

    Running inline means nothing can cancel this via stop_event_monitors.
    The main event monitor skips its loop body while lootTimeActive is True.
    """
    try:
        middle_coordinates = maze_event.get('setupData', {}).get('middleCoordinates')

        winning_participants = _get_all_winning_team_participants(maze_event, winning_clan)
        if not winning_participants:
            await _end_event(guild, server_data, maze_event)
            return

        maze_event['lootTimeActive'] = True
        maze_event['lootTimeStarted'] = True
        maze_event['lootTimeEndTime'] = int(time.time()) + MAZE_LOOT_TIME_SECONDS

        # Stop the offline monitor — loot phase doesn't need it
        offline_monitor_id = f"{guild.id}_{server_data.get('serverId')}_offline_monitor"
        if state_manager.get_monitor(offline_monitor_id):
            state_manager.remove_monitor(offline_monitor_id)

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['mazeEvents'][maze_event['eventKey']] = maze_event
            await set_guild_data(str(guild.id), guild_data, False)

        server_data['guildId'] = str(guild.id)
        loot_secs = MAZE_LOOT_TIME_SECONDS

        # ── Phase 1: TP to middle (if configured) + loot-start announcement ──
        if middle_coordinates:
            try:
                await MazeRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                    f' <size=35>Winners have {loot_secs // 60} minute to loot!'
                    f' Teleporting to middle...</size>'
                )
            except Exception:
                pass
            winner_gamertags = [p['gamertag'] for p in winning_participants]
            teleport_result = await MazeRconHelper.batch_teleport_players(
                server_data, winner_gamertags, middle_coordinates, 1000
            )
            if teleport_result.get('successCount', 0) > 0:
                try:
                    await MazeRconHelper.announce(
                        server_data,
                        f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                        f' {teleport_result["successCount"]} winners teleported to middle!'
                        f' Loot time: {loot_secs // 60} minute!'
                    )
                except Exception:
                    pass
        # Brief pause so players finish loading before loot-start announcement
        await asyncio.sleep(5)
        try:
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                f' <size=35>Loot time has started! {loot_secs // 60} minute to loot!</size>'
            )
        except Exception:
            pass

        # ── Phase 2: Inline countdown — milestones then tick-by-tick at 10 s ───
        # Budget after the 5 s sleep above.
        budget = loot_secs - 5

        # Sleep until 30 s remaining
        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await MazeRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[MAZE]</size></b></color>'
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
                await MazeRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                    f' <size=35>Loot time ending in {secs}...</size>'
                )
            except Exception:
                pass
            await asyncio.sleep(1)

        # ── Phase 3: Teleport winners home, end event ─────────────────────────
        try:
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {winning_clan} back to clan home!</size>'
            )
        except Exception:
            pass
        await asyncio.sleep(2)
        await _teleport_winners_back(
            guild, server_data, winning_participants,
            maze_event.get('eventKey', MAZE_EVENT_NAME)
        )
        await _end_event(guild, server_data, maze_event)

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Maze Loot] Error in loot time system: {e}")
        logger.error(traceback.format_exc())
        await _end_event(guild, server_data, maze_event)


async def _teleport_winners_back(guild: discord.Guild, server_data: dict, winning_participants: list, event_key: str = MAZE_EVENT_NAME) -> None:
    try:
        if not winning_participants:
            return
        fresh_guild_data = await get_guild_data(str(guild.id))
        fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
        if fresh_server_data:
            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                if _k in server_data:
                    fresh_server_data[_k] = server_data[_k]
        fresh_maze_event = fresh_server_data.get('mazeEvents', {}).get(event_key) if fresh_server_data else None
        if not fresh_maze_event:
            return

        winning_clan = winning_participants[0].get('clan')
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
            result = await MazeRconHelper.teleport_player(server_data, participant['gamertag'], coords)
            if result['success']:
                success_count += 1
            if i < len(winning_participants) - 1:
                await asyncio.sleep(1)

        server_data['guildId'] = str(guild.id)
        try:
            await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE]</size></b></color> {success_count} winners from {winning_clan} returned to their clan home! Event complete!')
        except Exception:
            pass
    except Exception as e:
        logger.error(f"[Maze Return] Error teleporting winners back: {e}")


# ---- Event end ----

async def _end_event(guild: discord.Guild, server_data: dict, maze_event: dict) -> None:
    try:
        event_key = maze_event.get('eventKey', MAZE_EVENT_NAME)
        interval_config = maze_event.get('intervalConfig')
        should_restart_interval = interval_config and interval_config.get('active')

        maze_event['active'] = False
        maze_event['countdownActive'] = False
        maze_event['lootTimeActive'] = False
        maze_event['participants'] = []
        maze_event['spawnReservations'] = {}

        guild_data = await get_guild_data(str(guild.id))
        si = next((i for i, s in enumerate(guild_data.get('servers', [])) if s.get('serverId') == server_data.get('serverId')), -1)
        if si != -1:
            guild_data['servers'][si]['mazeEvents'][event_key] = maze_event
            await set_guild_data(str(guild.id), guild_data, False)

        state_manager.stop_event_monitors(str(guild.id), server_data.get('serverId'))
        state_manager.clear_join_queue(str(guild.id))

        # Restore any zorp zones that were purpled when clans joined this event
        try:
            await _zorp_restore_all_zones(server_data, maze_event)
        except Exception as _zre:
            logger.error(f"[Maze End] Zorp restore error: {_zre}")

        if should_restart_interval:
            fresh_guild_data = await get_guild_data(str(guild.id))
            fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_data.get('serverId')), None)
            if fresh_server_data:
                for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                    if _k in server_data:
                        fresh_server_data[_k] = server_data[_k]
                await _restart_maze_interval_system(guild, fresh_server_data, interval_config)
    except Exception as e:
        logger.error(f"[Maze End Event] Error: {e}")


# ---- Leaderboard ----

async def _record_event_win(guild_id: str, server_id: str, event_type: str, event_name: str, winning_clan: str) -> None:
    """
    Upsert a clan win into the event_leaderboard SQLite table.
    The deploy_leaderboard_panel cog reads from this table.
    Add ("Maze", "maze", "🌀") to EVENT_TYPES in deploy_leaderboard_panel.py to show it.
    """
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            await db.execute('''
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
            await db.execute('''
                INSERT INTO event_leaderboard
                    (guild_id, server_id, event_type, event_name, gamer_tag, points, wins, participations)
                VALUES (?, ?, ?, ?, ?, 1, 1, 1)
                ON CONFLICT(guild_id, server_id, event_type, event_name, gamer_tag)
                DO UPDATE SET points = points + 1, wins = wins + 1, participations = participations + 1
            ''', (int(guild_id), server_id, event_type, event_name, winning_clan))
            await db.commit()
        logger.log(f"[Maze Leaderboard] Recorded win for {winning_clan} ({event_type}/{event_name})")
    except Exception as e:
        logger.error(f"[Maze Leaderboard] Error recording win: {e}")


async def _record_event_participation(guild_id: str, server_id: str, event_type: str, event_name: str, clan_name: str) -> None:
    """Record a participation (no win) for a clan in the event_leaderboard table."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            await db.execute('''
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
            await db.execute('''
                INSERT INTO event_leaderboard
                    (guild_id, server_id, event_type, event_name, gamer_tag, points, wins, participations)
                VALUES (?, ?, ?, ?, ?, 0, 0, 1)
                ON CONFLICT(guild_id, server_id, event_type, event_name, gamer_tag)
                DO UPDATE SET participations = participations + 1
            ''', (int(guild_id), server_id, event_type, event_name, clan_name))
            await db.commit()
    except Exception as e:
        logger.error(f"[Maze Leaderboard] Error recording participation for {clan_name}: {e}")


async def _add_maze_event_point(guild: discord.Guild, server_data: dict, winning_clan: str) -> dict:
    """Legacy JSON leaderboard point — matches old JS addMazeEventPoint behaviour."""
    try:
        if not server_data.get('leaderboard') or not server_data['leaderboard'].get('events'):
            return {'success': False, 'reason': 'No event leaderboard configured'}
        maze_event_entry = next(
            (e for e in server_data['leaderboard']['events'].values() if e.get('name') == 'Maze'),
            None
        )
        if not maze_event_entry:
            return {'success': False, 'reason': 'Maze event not configured in leaderboard'}
        if not server_data.get('clans') or not server_data['clans'].get(winning_clan):
            return {'success': False, 'reason': 'Winning clan not found'}
        clan_data = server_data['clans'][winning_clan]
        if not clan_data.get('roleId'):
            return {'success': False, 'reason': 'Winning clan has no role'}
        clan_role = guild.get_role(int(clan_data['roleId']))
        if not clan_role:
            return {'success': False, 'reason': 'Clan role not found in guild'}
        role_id = str(clan_role.id)
        maze_event_entry.setdefault('points', {})
        maze_event_entry['points'].setdefault(role_id, 0)
        maze_event_entry['points'][role_id] += 1
        new_total = maze_event_entry['points'][role_id]
        await _update_maze_event_embed(guild, server_data, maze_event_entry)
        return {'success': True, 'clanName': winning_clan, 'roleName': clan_role.name, 'newTotal': new_total}
    except Exception as e:
        logger.error(f"[Maze Event Points] Error adding point for clan {winning_clan}: {e}")
        return {'success': False, 'reason': str(e)}


async def _update_maze_event_embed(guild: discord.Guild, server_data: dict, event_entry: dict) -> None:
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
                description = f"Welcome to the **{event_entry.get('name', 'Maze')}** leaderboard!\n\nNo points awarded yet."
            else:
                description = f"Current standings for **{event_entry.get('name', 'Maze')}**:\n\n"
                for i, rp in enumerate(roles_points):
                    medal = ('🥇' if i == 0 else '🥈' if i == 1 else '🥉' if i == 2 else f"{i + 1}.")
                    description += f"{medal} <@&{rp['roleId']}> - **{rp['points']}** points\n"
            embed = discord.Embed(
                title=f"🏆 {event_entry.get('name', 'Maze')} Leaderboard",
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
            logger.error(f"[Maze Event Points] Failed to update leaderboard embed: {e}")
    except Exception as e:
        logger.error(f"[Maze Event Points] Error updating embed: {e}")


# ---- Interval ----

async def _start_maze_interval(
    interaction,
    guild_data: dict,
    target_server_data: dict,
    interval_config: dict,
    event_name: str = MAZE_EVENT_NAME
) -> bool:
    try:
        guild_id = str(interaction.guild_id)
        server_id = target_server_data.get('serverId')
        interval_key = f"{guild_id}_{server_id}_interval"
        interval_seconds = interval_config['duration'] * 60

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
                await asyncio.sleep(interval_seconds)
                event_count += 1
                try:
                    fresh_guild = await interaction.client.fetch_guild(int(guild_id))
                    fresh_guild_data = await get_guild_data(guild_id)
                    if not fresh_guild_data or not fresh_guild_data.get('servers'):
                        state_manager.remove_monitor(interval_key); return
                    fresh_server_data = next((s for s in fresh_guild_data['servers'] if s.get('serverId') == server_id), None)
                    fresh_maze_event = fresh_server_data.get('mazeEvents', {}).get(event_name) if fresh_server_data else None
                    if not fresh_maze_event or not fresh_maze_event.get('intervalConfig', {}).get('active'):
                        state_manager.remove_monitor(interval_key); return
                    if fresh_maze_event.get('active') or fresh_maze_event.get('countdownActive'):
                        continue
                    for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                        if _k in target_server_data:
                            fresh_server_data[_k] = target_server_data[_k]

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
                    await _start_internal(mock, fresh_guild_data, fresh_server_data,
                                         fresh_maze_event.get('teamLimit'), False, None,
                                         fresh_maze_event.get('kit', 'KOTH'), event_name)
                    successful_events += 1

                    stats_guild_data = await get_guild_data(guild_id)
                    stats_server_data = next((s for s in stats_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
                    stats_event = stats_server_data.get('mazeEvents', {}).get(event_name) if stats_server_data else None
                    if stats_event and stats_event.get('intervalConfig'):
                        stats_event['intervalConfig'].update({
                            'totalEventsRun': event_count,
                            'successfulEvents': successful_events,
                            'failedEvents': failed_events,
                            'nextEventTime': (time.time() * 1000) + (interval_seconds * 1000),
                            'lastEventTime': time.time() * 1000
                        })
                        si = next((i for i, s in enumerate(stats_guild_data['servers']) if s.get('serverId') == server_id), -1)
                        if si != -1:
                            stats_guild_data['servers'][si]['mazeEvents'][event_name] = stats_event
                            await set_guild_data(guild_id, stats_guild_data, False)

                except asyncio.CancelledError:
                    return
                except Exception as e:
                    failed_events += 1
                    logger.error(f"[Maze Interval] Error in automated event: {e}")

        task = asyncio.create_task(schedule_loop())
        state_manager.add_monitor(interval_key, {
            'task': task, 'config': interval_config,
            'started_at': time.time() * 1000, 'interval_seconds': interval_seconds
        })

        db_guild_data = await get_guild_data(guild_id)
        db_server_data = next((s for s in db_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
        if db_server_data and db_server_data.get('mazeEvents', {}).get(event_name):
            db_server_data['mazeEvents'][event_name]['intervalConfig'] = {
                **interval_config, 'active': True, 'startedAt': time.time() * 1000,
                'nextEventTime': (time.time() * 1000) + (interval_seconds * 1000),
                'totalEventsRun': 0, 'successfulEvents': 0, 'failedEvents': 0, 'monitorKey': interval_key
            }
            si = next((i for i, s in enumerate(db_guild_data['servers']) if s.get('serverId') == server_id), -1)
            if si != -1:
                db_guild_data['servers'][si] = db_server_data
                await set_guild_data(guild_id, db_guild_data, False)

        return True
    except Exception as e:
        logger.error(f"[Maze Interval] CRITICAL ERROR starting interval: {e}")
        interval_key = f"{interaction.guild_id}_{target_server_data.get('serverId')}_interval"
        if state_manager.get_monitor(interval_key):
            state_manager.remove_monitor(interval_key)
        raise


async def _restart_maze_interval_system(guild: discord.Guild, server_data: dict, interval_config: dict) -> None:
    """Re-attach the interval scheduler after an event ends (if interval was active)."""
    try:
        guild_id = str(guild.id)
        server_id = server_data.get('serverId')
        interval_key = f"{guild_id}_{server_id}_interval"
        interval_seconds = interval_config.get('duration', 60) * 60

        async def schedule_loop():
            while True:
                await asyncio.sleep(interval_seconds)
                try:
                    fresh_guild_data = await get_guild_data(guild_id)
                    fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
                    if not fresh_server_data:
                        state_manager.remove_monitor(interval_key); return
                    fresh_event = fresh_server_data.get('mazeEvents', {}).get(MAZE_EVENT_NAME, {})
                    if not fresh_event.get('intervalConfig', {}).get('active'):
                        state_manager.remove_monitor(interval_key); return
                    if fresh_event.get('active') or fresh_event.get('countdownActive'):
                        continue
                    for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                        if _k in server_data:
                            fresh_server_data[_k] = server_data[_k]
                    fresh_server_data['guildId'] = guild_id

                    class _Mock:
                        guild_id = int(guild_id)
                        guild = guild
                        user = type('U', (), {'id': 0, 'roles': [], 'guild_permissions': type('P', (), {'administrator': True})()})()
                        client = None
                        async def edit_original_response(self, **kw): pass

                    await _start_internal(_Mock(), fresh_guild_data, fresh_server_data,
                                          fresh_event.get('teamLimit'), False, None,
                                          fresh_event.get('kit', 'KOTH'), MAZE_EVENT_NAME)
                except asyncio.CancelledError:
                    return
                except Exception as e:
                    logger.error(f"[Maze Interval Restart] Error: {e}")

        task = asyncio.create_task(schedule_loop())
        state_manager.add_monitor(interval_key, {'task': task, 'config': interval_config})
    except Exception as e:
        logger.error(f"[Maze Interval Restart] Failed to restart: {e}")


# ---------------------------------------------------------------------------
# Background teleport helper (used by /maze join)
# ---------------------------------------------------------------------------

async def _background_maze_join_zorp(
    guild_id: str,
    server_id: str,
    clan: str,
    event_name: str,
    server_data: dict,
) -> None:
    """Apply the optional first-clan-member zone effect without delaying /maze join."""
    try:
        zone = await _zorp_get_clan_zone(int(guild_id), server_id, clan)
        if not zone:
            return
        await _zorp_set_purple(server_data, clan)
        data = await get_guild_data(guild_id, True, False)
        server_index = next(
            (i for i, item in enumerate(data.get('servers', [])) if item.get('serverId') == server_id),
            -1,
        )
        if server_index == -1:
            return
        event_data = data['servers'][server_index].get('mazeEvents', {}).get(event_name, {})
        purpled = event_data.setdefault('zorpPurpledClans', [])
        if clan not in purpled:
            purpled.append(clan)
        data['servers'][server_index]['mazeEvents'][event_name] = event_data
        await set_guild_data(guild_id, data, False)
    except Exception as exc:
        logger.error(f'[Maze Zorp] Error on background join for {clan}: {exc}')


async def _background_join_teleport(
    guild: discord.Guild,
    server_data: dict,
    gamertag: str,
    event_name: str,
    assigned_spawn: dict,
    kit_name: str,
    interaction: Optional[discord.Interaction] = None,
) -> None:
    """Kill → wait for respawn event → teleport → give kit, all in a background task.
    Decouples the heavy RCON sequence from the Discord interaction so /maze join
    responds instantly while the actual teleport happens reliably."""

    async def _set_status(title: str, description: str, color: int) -> None:
        if interaction is None:
            return
        try:
            await interaction.edit_original_response(
                embed=discord.Embed(title=title, description=description, color=color)
            )
        except Exception as status_error:
            logger.error(f'[Maze Join BG] Could not update join status: {status_error}')

    try:
        server_id = server_data.get('serverId')
        guild_id  = str(guild.id)
        spawn_coords = assigned_spawn['coordinates']

        # Register the respawn listener BEFORE killing so we never miss the event.
        respawn_future: asyncio.Future = asyncio.get_event_loop().create_future()
        state_manager.add_respawn_listener(server_id, {
            'gamertag': gamertag,
            'future':   respawn_future,
        })

        try:
            kill_result = await MazeRconHelper.kill_player(server_data, gamertag)
            logger.log(f'[Maze Join BG] Kill {gamertag}: success={kill_result.get("success")}')
            if not kill_result.get('success'):
                error = kill_result.get('error') or 'The server did not accept the kill command.'
                await _set_status(
                    '❌ Respawn Sequence Failed',
                    f'Could not start the respawn sequence for **{gamertag}**.\n`{error}`',
                    0xFF0000,
                )
                return

            await _set_status(
                '⏳ Waiting for Player to Respawn',
                f'**{gamertag}** was sent into the respawn sequence. '
                'I’ll teleport you to your assigned spawn and give your kit after the server confirms your respawn.',
                0xFFFF00,
            )
            try:
                await asyncio.wait_for(asyncio.shield(respawn_future), timeout=12.0)
                await _set_status(
                    '📍 Respawn Confirmed — Teleporting',
                    f'**{gamertag}** respawned. Teleporting you to your assigned spawn now...',
                    0x3498DB,
                )
                await asyncio.sleep(1.0)
            except asyncio.TimeoutError:
                # Sleeping-bag respawns can omit the console event; keep the existing fallback.
                await _set_status(
                    '⏳ Respawn Not Confirmed Yet',
                    'The server has not sent a respawn line yet. I’m continuing the existing fallback and will try the teleport.',
                    0xE67E22,
                )
                await asyncio.sleep(2.0)
        finally:
            state_manager.remove_respawn_listener(server_id, gamertag)

        # Teleport — retry once on failure.
        tp_result = await MazeRconHelper.teleport_player(server_data, gamertag, spawn_coords)
        if not tp_result['success']:
            await asyncio.sleep(2.0)
            tp_result = await MazeRconHelper.teleport_player(server_data, gamertag, spawn_coords)
        logger.log(f'[Maze Join BG] TP {gamertag}: success={tp_result.get("success")}')

        if not tp_result.get('success'):
            error = tp_result.get('error') or 'The server did not confirm the teleport.'
            await _set_status(
                '❌ Teleport Failed',
                f'Could not teleport **{gamertag}** to the assigned spawn.\n`{error}`',
                0xFF0000,
            )
        else:
            await _set_status(
                '🎒 Teleported — Giving Kit',
                f'**{gamertag}** reached the assigned spawn. Giving **{kit_name}** now...',
                0x3498DB,
            )
            await asyncio.sleep(0.5)
            kit_result = await MazeRconHelper.give_kit(server_data, gamertag, kit_name)
            if kit_result.get('success'):
                await _set_status(
                    '✅ Joined Maze!',
                    f'**{gamertag}** has joined the Maze event and received **{kit_name}**.',
                    0x00FF00,
                )
            else:
                error = kit_result.get('error') or 'The server did not confirm the kit command.'
                await _set_status(
                    '⚠️ Teleported — Kit Failed',
                    f'**{gamertag}** was teleported, but kit **{kit_name}** failed.\n`{error}`',
                    0xE67E22,
                )

        # Refresh state and update the embed.
        try:
            fresh_gd = await get_guild_data(guild_id)
            fresh_sd = next(
                (s for s in fresh_gd.get('servers', []) if s.get('serverId') == server_id),
                server_data,
            )
            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                if _k in server_data:
                    fresh_sd[_k] = server_data[_k]
            fresh_sd['guildId'] = guild_id
            fresh_me = fresh_sd.get('mazeEvents', {}).get(event_name)
            if fresh_me:
                await update_maze_embed(guild, fresh_sd, fresh_me)
        except Exception as _e:
            logger.error(f'[Maze Join BG] Embed update error: {_e}')

    except asyncio.CancelledError:
        pass
    except Exception as exc:
        logger.error(f'[Maze Join BG] Error for {gamertag}: {exc}')
        await _set_status(
            '❌ Maze Join Failed',
            f'The join sequence failed for **{gamertag}**.\n`{exc}`',
            0xFF0000,
        )


# ---------------------------------------------------------------------------
# /maze join
# ---------------------------------------------------------------------------

async def _join_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = MAZE_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')
        user_id = str(interaction.user.id)

        cooldown = state_manager.check_global_cooldown('maze_join', 5000, user_id, server_id)
        if not cooldown['canUse']:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Please wait {cooldown['remaining'] / 1000:.1f}s before joining again.", color=0xFF0000))
            return

        async with state_manager.get_join_lock(server_id):
            # Reload fresh data inside lock
            fresh_guild_data = await get_guild_data(guild_id, True, False)
            fresh_server_data = next((s for s in fresh_guild_data.get('servers', []) if s.get('serverId') == server_id), None)
            if not fresh_server_data:
                await interaction.edit_original_response(embed=discord.Embed(description="Server not found!", color=0xFF0000))
                return
            for _k in ('rcon_host', 'rcon_port', 'rcon_password'):
                if _k in server_data:
                    fresh_server_data[_k] = server_data[_k]
            fresh_server_data['guildId'] = guild_id

            maze_event = fresh_server_data.get('mazeEvents', {}).get(event_name)

            if not maze_event or not maze_event.get('active'):
                await interaction.edit_original_response(embed=discord.Embed(description="No active Maze event found on this server.", color=0xFF0000))
                return

            if not maze_event.get('countdownActive'):
                await interaction.edit_original_response(embed=discord.Embed(description="The join phase is over — the event has already started!", color=0xFF0000))
                return

            countdown_remaining = maze_event.get('countdownRemaining', 0)
            if countdown_remaining <= JOIN_CUTOFF_SECONDS:
                await interaction.edit_original_response(embed=discord.Embed(
                    description=f"The join phase has ended! You cannot join when there are {format_time(countdown_remaining)} or less remaining.",
                    color=0xFF0000
                ))
                return

            if is_user_event_blacklisted(interaction.user.roles, fresh_server_data):
                await interaction.edit_original_response(embed=discord.Embed(description="You are banned from joining this event!", color=0xFF0000))
                return

            # Gamertag
            gamertag = (
                get_user_gamertag(fresh_server_data, user_id)
                or await _db_get_gamertag(int(guild_id), int(user_id), server_id)
            )
            if not gamertag:
                await interaction.edit_original_response(embed=discord.Embed(
                    description="You do not have a linked gamertag. Please link it with `/link` before joining.",
                    color=0xFF0000
                ))
                return

            # Clan
            clan = (
                get_user_clan(fresh_server_data, user_id)
                or await _db_get_user_clan(int(guild_id), int(user_id), server_id)
            )
            if not clan:
                await interaction.edit_original_response(embed=discord.Embed(
                    description="You must be in a clan to participate in Maze events.",
                    color=0xFF0000
                ))
                return

            # Clan home check
            clan_home = (
                await _db_get_clan_home(guild.id, server_id, clan)
                or (fresh_server_data.get('clanHomes', {}).get(clan, {}).get('coordinates'))
            )
            if not clan_home:
                await interaction.edit_original_response(embed=discord.Embed(
                    title="🏠 Home Not Set",
                    description=f"Your clan **{clan}** must set a home before joining Maze!\n\nUse `/sethome` to set your clan's home coordinates.",
                    color=0xFF0000
                ))
                return

            # ── Duplicate / re-join check ────────────────────────────────────────
            normalized_gamertag = gamertag.lower().strip()
            spawn_points = maze_event.get('spawnPoints', [])
            existing_participant = next(
                (p for p in maze_event.get('participants', [])
                 if p.get('userId') == user_id
                 or (p.get('gamertag') and p['gamertag'].lower().strip() == normalized_gamertag)),
                None,
            )
            if existing_participant is not None:
                if maze_event.get('countdownActive'):
                    # Re-join during countdown: just re-teleport to their existing spawn.
                    re_idx   = existing_participant.get('assignedSpawn', 0)
                    re_spawn = spawn_points[re_idx] if re_idx < len(spawn_points) else None
                    kit_name = maze_event.get('kit', 'KOTH')
                    await interaction.edit_original_response(embed=discord.Embed(
                        title="⏳ Rejoining Maze...",
                        description=(
                            f"**{gamertag}** is starting the respawn sequence. "
                            "I’ll wait for the server to confirm your respawn before teleporting you and giving your kit."
                        ),
                        color=0xFFFF00,
                    ))
                    if re_spawn and re_spawn.get('coordinates'):
                        asyncio.create_task(
                            _background_join_teleport(
                                guild, fresh_server_data, gamertag, event_name, re_spawn, kit_name,
                                interaction=interaction,
                            )
                        )
                    return
                else:
                    await interaction.edit_original_response(embed=discord.Embed(
                        description="You are already in this event!", color=0xFF0000
                    ))
                    return

            # ── Spawn assignment — clan gets a fixed slot, new clan gets next free ──
            spawn_reservations = maze_event.setdefault('spawnReservations', {})

            if clan in spawn_reservations:
                assigned_spawn_index = spawn_reservations[clan]
            else:
                # Belt-and-suspenders: treat BOTH reservations AND existing
                # participant records as used so a stale cache read can never
                # cause two different clans to land in the same gate.
                used_spawn_indices = set(spawn_reservations.values())
                used_spawn_indices.update(
                    p['assignedSpawn'] for p in maze_event.get('participants', [])
                    if p.get('assignedSpawn') is not None and p.get('clan') != clan
                )
                assigned_spawn_index = None
                for i, sp in enumerate(spawn_points):
                    if i not in used_spawn_indices and sp:
                        assigned_spawn_index = i
                        break
                if assigned_spawn_index is None:
                    await interaction.edit_original_response(embed=discord.Embed(
                        description="No spawn points available. All spawns are taken.",
                        color=0xFF0000
                    ))
                    return
                spawn_reservations[clan] = assigned_spawn_index

            assigned_spawn = spawn_points[assigned_spawn_index]
            if not assigned_spawn or not assigned_spawn.get('coordinates'):
                await interaction.edit_original_response(embed=discord.Embed(
                    description=f"Spawn point {assigned_spawn_index + 1} is not configured.",
                    color=0xFF0000
                ))
                return

            # ── Team limit check ────────────────────────────────────────────────
            if maze_event.get('teamLimit'):
                clan_participants = [
                    p for p in maze_event.get('participants', [])
                    if p.get('clan') == clan and p.get('gamertag')
                ]
                if len(clan_participants) >= maze_event['teamLimit']:
                    await interaction.edit_original_response(embed=discord.Embed(
                        description=(
                            f"Your clan **{clan}** has reached the maximum limit of "
                            f"**{maze_event['teamLimit']}** players."
                        ),
                        color=0xFF0000
                    ))
                    return

            # ── Register participant + save INSIDE the lock so the Discord response
            #    is instant. Kill → respawn wait → teleport → kit happen in a
            #    background task after the lock is released. ─────────────────────
            kit_name = maze_event.get('kit', 'KOTH')
            participant_data = {
                'userId':              user_id,
                'gamertag':            gamertag,
                'normalizedGamertag':  normalized_gamertag,
                'clan':                clan,
                'assignedSpawn':       assigned_spawn_index,
                'isDead':              False,
                'kills':               0,
                'hasTeleported':       False,
                'teleportCount':       0,
                'originalPosition':    None,
                'joinTimestamp':       int(time.time() * 1000),
                'deathTime':           None,
                'deathReason':         None,
            }
            if not maze_event.get('participants'):
                maze_event['participants'] = []
            is_new_clan = clan not in get_participating_clans(maze_event)
            maze_event['participants'].append(participant_data)

            clans_ever_joined = maze_event.setdefault('clansEverJoined', [])
            if clan not in clans_ever_joined:
                clans_ever_joined.append(clan)

            if not maze_event.get('offlineTracker'):
                maze_event['offlineTracker'] = {
                    'trackedPlayers': {}, 'lastCheckTime': None,
                    'monitoringActive': False, 'strikeTracking': {},
                }
            maze_event['offlineTracker']['trackedPlayers'][normalized_gamertag] = {
                'userId': user_id, 'gamertag': gamertag,
                'isOnline': True,
                'lastSeenTime': int(time.time() * 1000),
                'joinTime':     int(time.time() * 1000),
            }

            server_index = next(
                (i for i, s in enumerate(fresh_guild_data['servers']) if s.get('serverId') == server_id), -1
            )
            if server_index == -1:
                await interaction.edit_original_response(embed=discord.Embed(
                    description="Save error — server not found.", color=0xFF0000
                ))
                return
            fresh_guild_data['servers'][server_index].setdefault('mazeEvents', {})[event_name] = maze_event
            await set_guild_data(guild_id, fresh_guild_data, False)
            logger.log(f"[Maze Join] {user_id} ({gamertag}) registered at spawn {assigned_spawn_index + 1}")

        # Apply the optional zone effect after the Discord response, not on the join path.
        if is_new_clan:
            asyncio.create_task(
                _background_maze_join_zorp(guild_id, server_id, clan, event_name, fresh_server_data)
            )

        # ── Lock released — report immediately, then finish the game work in background ──
        waiting_embed = discord.Embed(
            title="⏳ Joining Maze...",
            description=(
                f"**{gamertag}** is registered. Starting the respawn sequence now; "
                "I’ll wait for the server to confirm your respawn before teleporting you and giving your kit."
            ),
            color=0xFFFF00,
            timestamp=datetime.now(timezone.utc),
        )
        waiting_embed.add_field(name='Clan',        value=clan,                        inline=True)
        waiting_embed.add_field(name='Spawn Point', value=str(assigned_spawn_index + 1), inline=True)
        waiting_embed.add_field(name='Kit',         value=kit_name,                    inline=True)
        waiting_embed.add_field(name='Status',      value='Waiting for respawn',        inline=True)
        if maze_event.get('teamLimit'):
            clan_count = len([
                p for p in maze_event['participants']
                if p.get('clan') == clan and p.get('gamertag')
            ])
            waiting_embed.add_field(
                name='Team Status',
                value=f"{clan_count}/{maze_event['teamLimit']} players",
                inline=True,
            )
        await interaction.edit_original_response(embed=waiting_embed)

        # Background: kill → respawn wait → tp → kit → embed update.
        asyncio.create_task(
            _background_join_teleport(
                guild, fresh_server_data, gamertag, event_name, assigned_spawn, kit_name,
                interaction=interaction,
            )
        )

    except Exception as e:
        logger.error(f"[Maze Join] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while joining: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /maze view
# ---------------------------------------------------------------------------

async def _view_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = MAZE_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        maze_event = server_data.get('mazeEvents', {}).get(event_name)
        if not maze_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Maze event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        has_started = not maze_event.get('countdownActive')
        participating_clans = get_participating_clans(maze_event)
        alive_clans = get_alive_clans(maze_event)
        alive_count = get_alive_teleported_participants(maze_event)
        total_count = get_total_teleported_participants(maze_event)
        bo3 = maze_event.get('bestOfThree', {})
        scores = bo3.get('scores', {})

        embed = discord.Embed(
            title=f"🌀 Maze Event Info - {server_data.get('serverName', '')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )

        status = '⏰ Countdown' if maze_event.get('countdownActive') else ('✅ Active' if maze_event.get('active') else '❌ Inactive')
        embed.add_field(name='Status', value=status, inline=True)
        embed.add_field(name='Event Name', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)

        if bo3:
            embed.add_field(name='Format', value='Maze', inline=True)
            embed.add_field(name='Round', value=f"{bo3.get('currentRound', 1)} / {bo3.get('maxRounds', 3)}", inline=True)
            if scores:
                clans = list(scores.keys())
                score_text = ' vs '.join(f"**{c}**: {scores[c]}" for c in clans) if clans else 'No scores yet'
                embed.add_field(name='Score', value=score_text, inline=True)

        embed.add_field(name='Participating Clans', value=', '.join(participating_clans) or 'None', inline=False)
        embed.add_field(name='Alive Clans', value=', '.join(alive_clans.keys()) if has_started else ', '.join(participating_clans), inline=False)
        embed.add_field(name='Participants', value=f"{alive_count if has_started else total_count} alive / {total_count} total", inline=True)
        if maze_event.get('teamLimit'):
            embed.add_field(name='Team Limit', value=str(maze_event['teamLimit']), inline=True)

        spawn_points = maze_event.get('spawnPoints', [])
        if spawn_points:
            spawn_text = ''
            for i, sp in enumerate(spawn_points, 1):
                coords = sp.get('coordinates', {}) if sp else {}
                spawn_text += f"Spawn {i}: ({coords.get('x', 0):.2f}, {coords.get('y', 0):.2f}, {coords.get('z', 0):.2f})\n"
            embed.add_field(name='Spawn Points', value=spawn_text.strip(), inline=False)

        setup_data = maze_event.get('setupData', {})
        mid = setup_data.get('middleCoordinates', {})
        if mid and isinstance(mid.get('x'), (int, float)):
            embed.add_field(name='Middle Coordinates', value=f"({mid.get('x', 0):.2f}, {mid.get('y', 0):.2f}, {mid.get('z', 0):.2f})", inline=True)
        if setup_data.get('gateFrequency') is not None:
            embed.add_field(name='Gate Frequency', value=str(setup_data['gateFrequency']), inline=True)
        if maze_event.get('kit'):
            embed.add_field(name='Kit', value=maze_event['kit'], inline=True)
        if maze_event.get('countdownActive') and maze_event.get('countdownRemaining') is not None:
            embed.add_field(name='Countdown', value=f"⏰ {format_time(maze_event['countdownRemaining'])} remaining", inline=True)
        if maze_event.get('eventStartTime'):
            embed.add_field(name='Event Started' if has_started else 'Event Starting', value=f"<t:{maze_event['eventStartTime']}:R>", inline=True)

        participants = maze_event.get('participants', [])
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

        offline_stats = get_offline_monitoring_stats(maze_event)
        offline_disconnects = get_offline_disconnect_count(maze_event)
        offline_info = [
            f"Monitoring: {'✅ Active' if offline_stats['active'] else '❌ Inactive'}",
            f"Strike tracking: {offline_stats.get('strikeTracking', 0)} players",
            f"Offline disconnects: {offline_disconnects}"
        ]
        embed.add_field(name='Offline Monitor', value='\n'.join(offline_info), inline=False)

        interval_config = maze_event.get('intervalConfig', {})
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

        embed.set_footer(text=f"Maze Event View • {server_data.get('serverName', '')}")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Maze View] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"Error fetching view: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /maze stop
# ---------------------------------------------------------------------------

async def _stop_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                event_name: str = MAZE_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        guild = interaction.guild
        server_id = server_data.get('serverId')

        maze_event = server_data.get('mazeEvents', {}).get(event_name)
        if not maze_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Maze event found with the name `{event_name}` on this server.", color=0xFF0000))
            return
        if not maze_event.get('active'):
            await interaction.edit_original_response(embed=discord.Embed(description=f"The Maze event `{event_name}` is not currently active!", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_role_ids = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_role_ids for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to stop Maze events!", color=0xFF0000))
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

        fresh_event = fresh_guild_data['servers'][server_index].get('mazeEvents', {}).get(event_name, {})
        # Restore zorp zones BEFORE wiping zorpPurpledClans from the event
        try:
            server_data['guildId'] = guild_id
            await _zorp_restore_all_zones(server_data, fresh_event)
        except Exception as _zre:
            logger.error(f"[Maze Stop] Zorp restore error: {_zre}")

        fresh_event.update({
            'active': False, 'countdownActive': False, 'lootTimeActive': False,
            'stoppedAt': time.time(), 'participants': [], 'spawnReservations': {},
            'clansEverJoined': [], 'zorpPurpledClans': []
        })
        if fresh_event.get('offlineTracker'):
            fresh_event['offlineTracker'].update({'monitoringActive': False, 'strikeTracking': {}, 'trackedPlayers': {}})
        if fresh_event.get('bestOfThree'):
            fresh_event['bestOfThree'].update({'isMatchComplete': False, 'currentRound': 1, 'scores': {}, 'roundHistory': []})

        fresh_guild_data['servers'][server_index].setdefault('mazeEvents', {})[event_name] = fresh_event
        await set_guild_data(guild_id, fresh_guild_data, False)

        try:
            await MazeRconHelper.announce(server_data, '<color=yellow><b><size=40>[MAZE]</size></b></color> <size=35>The Maze event has been stopped by an admin!</size>')
        except Exception as e:
            logger.error(f"[Maze Stop] Error sending RCON announcement: {e}")

        try:
            channel_id = fresh_event.get('embedChannelId')
            if channel_id:
                channel = guild.get_channel(int(channel_id))
                if channel:
                    await channel.send(embed=discord.Embed(
                        title="🌀 Maze Event Stopped",
                        description=f"The **{event_name}** Maze event on **{server_data.get('serverName')}** has been stopped by an admin.",
                        color=0xFF0000
                    ))
        except Exception as e:
            logger.error(f"[Maze Stop] Error sending Discord announcement: {e}")

        embed = discord.Embed(
            title="🌀 Maze Event Stopped",
            description=f"The **{event_name}** Maze event on **{server_data.get('serverName')}** has been stopped!\n\nAll monitors cleared, participants removed, and event reset.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text="Maze Stop • Use /maze start to restart the event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Maze Stop] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while stopping the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /maze remove
# ---------------------------------------------------------------------------

async def _remove_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                  event_name: str = MAZE_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        maze_event = server_data.get('mazeEvents', {}).get(event_name)
        if not maze_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Maze event found with the name `{event_name}` on this server.", color=0xFF0000))
            return

        server_roles = server_data.get('roles', {})
        allowed_roles = [v for k, v in server_roles.items() if k in ('adminRole', 'modsRole', 'ownerRole') and v]
        has_permission = (
            interaction.user.guild_permissions.administrator
            or any(str(r.id) in allowed_roles for r in interaction.user.roles)
        )
        if not has_permission:
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to remove Maze events!", color=0xFF0000))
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

        maze_events_db = fresh_guild_data['servers'][server_index].get('mazeEvents', {})
        if event_name in maze_events_db:
            del maze_events_db[event_name]
            fresh_guild_data['servers'][server_index]['mazeEvents'] = maze_events_db
            await set_guild_data(guild_id, fresh_guild_data, False)

        embed = discord.Embed(
            title="🌀 Maze Event Removed",
            description=f"The **{event_name}** Maze event on **{server_data.get('serverName')}** has been removed!\n\nAll monitors stopped and data cleared.",
            color=0x00FF00
        )
        embed.add_field(name='Event', value=event_name, inline=True)
        embed.add_field(name='Server', value=server_data.get('serverName', 'Unknown'), inline=True)
        embed.set_footer(text="Maze Remove • Use /maze setup to create a new event")
        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Maze Remove] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred while removing the event: {e}", color=0xFF0000))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# /maze interval
# ---------------------------------------------------------------------------

async def _interval_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                    disable: bool = False, event_name: str = MAZE_EVENT_NAME) -> None:
    try:
        guild_id = str(interaction.guild_id)
        server_id = server_data.get('serverId')

        maze_event = server_data.get('mazeEvents', {}).get(event_name)
        if not maze_event:
            await interaction.edit_original_response(embed=discord.Embed(description=f"No Maze event found with name `{event_name}` on this server.", color=0xFF0000))
            return

        interval_key = f"{guild_id}_{server_id}_interval"
        interval_monitor = state_manager.get_monitor(interval_key)
        interval_config = maze_event.get('intervalConfig', {})

        if disable:
            if not interval_config.get('active') and not interval_monitor:
                await interaction.edit_original_response(embed=discord.Embed(description=f"The auto-interval for `{event_name}` is not currently active.", color=0xFF0000))
                return
            if interval_monitor:
                state_manager.remove_monitor(interval_key)
            fresh_guild_data = await get_guild_data(guild_id, True, False)
            si = next((i for i, s in enumerate(fresh_guild_data.get('servers', [])) if s.get('serverId') == server_id), -1)
            if si != -1:
                fresh_event = fresh_guild_data['servers'][si].get('mazeEvents', {}).get(event_name, {})
                if fresh_event.get('intervalConfig'):
                    fresh_event['intervalConfig']['active'] = False
                    fresh_event['intervalConfig']['disabledAt'] = int(time.time())
                    fresh_guild_data['servers'][si]['mazeEvents'][event_name] = fresh_event
                    await set_guild_data(guild_id, fresh_guild_data, False)
            embed = discord.Embed(
                title="🌀 Maze Auto-Interval Disabled",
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
            title=f"🌀 Maze Auto-Interval - {server_data.get('serverName')}",
            color=0xFF0000,
            timestamp=datetime.now(timezone.utc)
        )

        if not interval_config:
            embed.description = f"No interval configured for event `{event_name}`."
        else:
            embed.add_field(name='Status', value='✅ Active' if interval_config.get('active') else '❌ Inactive', inline=True)
            embed.add_field(name='Monitor Running', value='✅ Yes' if interval_monitor else '❌ No', inline=True)
            embed.add_field(name='Duration', value=f"{interval_config.get('duration', 0)} minutes", inline=True)
            embed.add_field(name='Total Events Run', value=str(interval_config.get('totalEventsRun', 0)), inline=True)
            embed.add_field(name='Successful', value=str(interval_config.get('successfulEvents', 0)), inline=True)
            embed.add_field(name='Failed', value=str(interval_config.get('failedEvents', 0)), inline=True)
            if interval_config.get('nextEventTime'):
                embed.add_field(name='Next Event', value=f"<t:{int(interval_config['nextEventTime'] / 1000)}:R>", inline=False)

        await interaction.edit_original_response(embed=embed)

    except Exception as e:
        logger.error(f"[Maze Interval] Error: {e}")
        logger.error(traceback.format_exc())
        try:
            await interaction.edit_original_response(embed=discord.Embed(description=f"An error occurred: {e}", color=0xFF0000))
        except Exception:
            pass



# ---------------------------------------------------------------------------
# /maze test-loot
# ---------------------------------------------------------------------------

async def _run_test_loot_maze(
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
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE TEST]</size></b></color>'
                f' <size=35>Loot time test started! {loot_secs}s until teleport home.</size>'
            )
        except Exception:
            pass

        budget = loot_secs

        if budget > 70:
            await asyncio.sleep(budget - 70)
            budget = 70
            try:
                await MazeRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[MAZE]</size></b></color>'
                    ' <size=35>Loot time: 1 minute remaining!</size>'
                )
            except Exception:
                pass

        if budget > 40:
            await asyncio.sleep(budget - 40)
            budget = 40
            try:
                await MazeRconHelper.announce(
                    server_data,
                    '<color=yellow><b><size=40>[MAZE]</size></b></color>'
                    ' <size=35>Loot time: 30 seconds remaining!</size>'
                )
            except Exception:
                pass

        if budget > 10:
            await asyncio.sleep(budget - 10)

        for secs in range(10, 0, -1):
            try:
                await MazeRconHelper.announce(
                    server_data,
                    f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                    f' <size=35>Loot time ending in {secs}...</size>'
                )
            except Exception:
                pass
            await asyncio.sleep(1)

        await asyncio.sleep(1)

        try:
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                f' <size=35>Loot time over! Teleporting {clan} back to clan home!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(2)

        try:
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                f' <size=35>Teleporting {clan} home in 3 seconds!</size>'
            )
        except Exception:
            pass

        await asyncio.sleep(3)

        result = await MazeRconHelper.teleport_player(server_data, gamertag, home_coords)
        logger.info(f"[Maze Test Loot] TP {gamertag} → home: {result}")

        await asyncio.sleep(2)

        success_count = 1 if result.get('success') else 0
        try:
            await MazeRconHelper.announce(
                server_data,
                f'<color=yellow><b><size=40>[MAZE]</size></b></color>'
                f' <size=35>{success_count} winners from {clan} returned to their clan home! Event complete!</size>'
            )
        except Exception:
            pass

    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"[Maze Test Loot] Error: {e}")


# ---------------------------------------------------------------------------
# /maze test-gates
# ---------------------------------------------------------------------------

async def _test_gates_execute_command(interaction: discord.Interaction, guild_data: dict, server_data: dict,
                                      event_name: str = MAZE_EVENT_NAME, frequency_override: Optional[int] = None,
                                      open_duration: int = 30) -> None:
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

        maze_event = server_data.get('mazeEvents', {}).get(event_name, {})
        gate_frequency = frequency_override or maze_event.get('setupData', {}).get('gateFrequency') or 2500

        server_data['guildId'] = guild_id
        try:
            await MazeRconHelper.remove_broadcaster(server_data)
        except Exception:
            pass
        await asyncio.sleep(0.5)

        open_result = await MazeRconHelper.spawn_broadcaster(server_data, gate_frequency)
        if not open_result['success']:
            await interaction.edit_original_response(embed=discord.Embed(
                title="❌ Gate Test Failed",
                description=f"RCON command failed: `{open_result.get('error', 'unknown error')}`\n\n**Frequency:** {gate_frequency}",
                color=0xFF0000
            ))
            return

        _sd = dict(server_data)
        async def _auto_close():
            try:
                await asyncio.sleep(open_duration)
                await MazeRconHelper.remove_broadcaster(_sd)
            except Exception as _e:
                logger.error(f"[Test Gates] Auto-close error: {_e}")
        asyncio.create_task(_auto_close())

        try:
            server_data['guildId'] = guild_id
            await MazeRconHelper.announce(server_data, f'<color=yellow><b><size=40>[MAZE TEST]</size></b></color> <size=35>Gate test fired at frequency {gate_frequency}! Closing in {open_duration}s.</size>')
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

async def _validate_server_and_rcon(interaction: discord.Interaction, server_name: str) -> Optional[dict]:
    """Look up server from game_servers SQLite, verify RCON, load guild_data."""
    try:
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
                (interaction.guild_id, server_name),
            )
            gs_row = await cur.fetchone()
    except Exception as e:
        await interaction.edit_original_response(embed=discord.Embed(description=f"Database error: {e}", color=0xFF0000))
        return None

    if not gs_row:
        await interaction.edit_original_response(embed=discord.Embed(
            description=f"Server **{server_name}** not found. Add it with `/game-server add` first.",
            color=0x00FFFF,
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

    verify = await MazeRconHelper.verify_connection(server_data)
    if not verify['connected']:
        embed = discord.Embed(title="RCON Connection Required",
                              description=f"Cannot reach the server via RCON: {verify.get('error')}",
                              color=0xFF0000)
        embed.set_footer(text="RCON connection required for Maze events!")
        await interaction.edit_original_response(embed=embed)
        return None

    try:
        guild_data = await get_guild_data(str(interaction.guild_id), True, False) or {'servers': []}
    except Exception:
        guild_data = {'servers': []}

    existing = next((s for s in guild_data.get('servers', []) if s.get('serverId') == server_data['serverId']), None)
    if existing:
        server_data['mazeEvents'] = existing.get('mazeEvents', {})
        server_data['roles'] = existing.get('roles', {})
        server_data['clans'] = existing.get('clans', {})
        server_data['links'] = existing.get('links', {})
        server_data['leaderboard'] = existing.get('leaderboard', {})
        server_data['clanHomes'] = existing.get('clanHomes', {})
    else:
        server_data['mazeEvents'] = {}
        server_data['roles'] = {}
        server_data['clans'] = {}
        server_data['links'] = {}
        server_data['leaderboard'] = {}
        server_data['clanHomes'] = {}
        guild_data.setdefault('servers', []).append({
            'serverName': server_data['serverName'],
            'serverId':   server_data['serverId'],
            'mazeEvents': {},
        })

    # Overlay with roles from server_roles SQLite table (/setuproles)
    db_roles = await _get_server_roles_from_db(interaction.guild_id, server_data['serverId'])
    if db_roles:
        server_data['roles'].update(db_roles)

    return {'guild_data': guild_data, 'server': server_data}


async def _get_server_roles_from_db(guild_id: int, server_id: str) -> dict:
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
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM server_roles WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            row = await cur.fetchone()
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
        async with aiosqlite.connect(_GS_DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT name FROM game_servers WHERE guild_id=? ORDER BY name",
                (int(guild_id),),
            )
            rows = await cur.fetchall()
        return [r['name'] for r in rows]
    except Exception:
        return []


# ===========================================================================
# AUTOCOMPLETE
# ===========================================================================

async def _server_autocomplete(interaction: discord.Interaction, current: str) -> list:
    names = await _get_server_names(str(interaction.guild_id))
    return [app_commands.Choice(name=n, value=n) for n in names if current.lower() in n.lower()][:25]


# ===========================================================================
# COG
# ===========================================================================

class MazeCog(commands.Cog):
    """Discord cog providing /maze slash commands."""

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.maze_group.error(self.maze_error)

    maze_group = app_commands.Group(
        name="maze",
        description="Manage Maze Best-of-3 events",
        guild_only=True
    )

    # ------------------------------------------------------------------
    # /maze setup
    # ------------------------------------------------------------------

    @maze_group.command(name="setup", description="Set up the Maze event (configures spawn points and middle via RCON)")
    @app_commands.describe(
        server="Server to configure",
        announcementchannel="Channel for event announcements and embed",
        gate_frequency="Broadcaster gate frequency (0-9999)",
        num_gates="Number of gate spawn points (1-4, default 2)",
        ping_role="Role to ping when the event starts (optional)"
    )
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_setup(
        self,
        interaction: discord.Interaction,
        server: str,
        announcementchannel: discord.TextChannel,
        gate_frequency: app_commands.Range[int, 0, 9999] = 2500,
        num_gates: app_commands.Range[int, 1, 4] = 2,
        ping_role: Optional[discord.Role] = None
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _setup_execute_command(interaction, result['guild_data'], result['server'],
                                     event_name=MAZE_EVENT_NAME, announcement_channel=announcementchannel,
                                     gate_frequency=gate_frequency, num_gates=num_gates, ping_role=ping_role)

    # ------------------------------------------------------------------
    # /maze start
    # ------------------------------------------------------------------

    @maze_group.command(name="start", description="Start the Maze event with a 3-minute countdown")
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
                                     interval_duration=interval_duration, kit=kit, event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze join
    # ------------------------------------------------------------------

    @maze_group.command(name="join", description="Join the active Maze countdown event")
    @app_commands.describe(server="Server the event is on")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def cmd_join(
        self,
        interaction: discord.Interaction,
        server: str
    ):
        await interaction.response.defer(ephemeral=False)
        result = await _validate_server_and_rcon(interaction, server)
        if not result:
            return
        await _join_execute_command(interaction, result['guild_data'], result['server'], event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze view
    # ------------------------------------------------------------------

    @maze_group.command(name="view", description="View the current state of the Maze event")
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
            await interaction.edit_original_response(embed=discord.Embed(description="You don't have permission to view Maze events!", color=0xFF0000))
            return
        await _view_execute_command(interaction, guild_data, server_data, event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze stop
    # ------------------------------------------------------------------

    @maze_group.command(name="stop", description="Stop the active Maze event")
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
        await _stop_execute_command(interaction, result['guild_data'], result['server'], event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze remove
    # ------------------------------------------------------------------

    @maze_group.command(name="remove", description="Permanently remove the Maze event from the database")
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
        await _remove_execute_command(interaction, guild_data, server_data, event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze interval
    # ------------------------------------------------------------------

    @maze_group.command(name="interval", description="View or disable the Maze auto-interval system")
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
        await _interval_execute_command(interaction, guild_data, server_data, disable=disable, event_name=MAZE_EVENT_NAME)

    # ------------------------------------------------------------------
    # /maze test-loot
    # ------------------------------------------------------------------

    @maze_group.command(name="test-loot", description="Simulate loot-time messages + clan home TP in-game (staff only)")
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

        asyncio.create_task(_run_test_loot_maze(server_data, gamertag, clan, home_coords, duration))

    # ------------------------------------------------------------------
    # /maze test-gates
    # ------------------------------------------------------------------

    @maze_group.command(name="test-gates", description="Fire the gate-open RCON command immediately to verify RF receiver setup")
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
            event_name=MAZE_EVENT_NAME, frequency_override=frequency, open_duration=open_duration
        )

    # ------------------------------------------------------------------
    # Error handler
    # ------------------------------------------------------------------

    async def maze_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        logger.error(f"[Maze Command Error] {error}")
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
        await bot.load_extension("maze")
    or:
        from maze import setup
        await setup(bot)

    NOTE: Add ("Maze", "maze", "🌀") to EVENT_TYPES in deploy_leaderboard_panel.py
    so the leaderboard panel picks up maze event wins automatically.
    """
    global _maze_bot
    _maze_bot = bot
    _initialize_coordinate_listener()
    await bot.add_cog(MazeCog(bot))
    logger.log("[Maze] Cog loaded successfully")
