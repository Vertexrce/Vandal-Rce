# bot.py — Vandal Bot (SINGLE-SERVER RCON + stable guild sync + settings_cache)
# Requires: discord.py 2.x, python-dotenv, aiosqlite
# Project expects:
# - db.py with DB_PATH
# - services/rcon.py with RconClient (fallback)
# - rcon.py (or rcon package) with connect_rcon, send_server_message, give_kit_to_player
# - cogs: any .py file placed in the cogs/ folder is loaded automatically
# All configuration from .env via config.py

import asyncio
import logging
import logging.handlers
from typing import Dict, List, Callable, Optional
import time
import sys
import os
import datetime

import discord
from discord.ext import commands, tasks
from dotenv import load_dotenv
import aiosqlite

from db import DB_PATH, ensure_db_dirs, init_db, ensure_link_db

# Load environment variables
load_dotenv()

# Import all config from centralized config module
from config import (
    SERVER_NAME,
    SERVER_SLUG,
    DISCORD_TOKEN,
    GUILD_ID,
    RCON_HOST,
    RCON_PORT,
    RCON_PASSWORD,
    RCON_PROTO,
    LOG_LEVEL,
    THEME_COLOR,
    THUMBNAIL_URL,
)

# Inject branding into builtins so every cog can use them without importing
import builtins
builtins.THUMBNAIL_URL = THUMBNAIL_URL
builtins.THEME_COLOR   = THEME_COLOR

# ✅ GLOBAL EXCEPTION HANDLER - Register early before any logging
def handle_unhandled_exception(exc_type, exc_value, exc_traceback):
    """Handle unhandled exceptions globally."""
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc_value, exc_traceback)
        return
    try:
        logger = logging.getLogger(f"{SERVER_SLUG}Bot")
        logger.critical("❌ Unhandled exception:", exc_info=(exc_type, exc_value, exc_traceback))
    except:
        sys.__excepthook__(exc_type, exc_value, exc_traceback)

sys.excepthook = handle_unhandled_exception

# ✅ EVENT EMITTER SYSTEM
class EventEmitter:
    """Simple event emitter for publishing/subscribing to events."""
    def __init__(self):
        self._listeners: Dict[str, List[Callable]] = {}

    def on(self, event_name: str, callback: Callable) -> None:
        """Register event listener."""
        if event_name not in self._listeners:
            self._listeners[event_name] = []
        self._listeners[event_name].append(callback)

    def off(self, event_name: str, callback: Callable) -> None:
        """Unregister event listener."""
        if event_name in self._listeners:
            self._listeners[event_name] = [
                cb for cb in self._listeners[event_name] if cb != callback
            ]

    async def emit(self, event_name: str, *args, **kwargs) -> None:
        """Trigger event and call all listeners."""
        if event_name in self._listeners:
            for callback in self._listeners[event_name]:
                try:
                    if asyncio.iscoroutinefunction(callback):
                        await callback(*args, **kwargs)
                    else:
                        callback(*args, **kwargs)
                except Exception as e:
                    logger = logging.getLogger(f"{SERVER_SLUG}Bot")
                    logger.exception(f"Error in event listener for '{event_name}': {e}")

# ✅ DATABASE HEALTH MONITOR
class DatabaseHealthMonitor:
    """Monitor database health and track performance metrics."""
    def __init__(self):
        self.healthy: bool = True
        self.last_health_check: datetime.datetime = datetime.datetime.now()
        self.active_writes: int = 0
        self.cache_size: int = 0
        self.last_error: Optional[str] = None
        self.check_count: int = 0
        self.failed_checks: int = 0

    async def check_health(self) -> bool:
        """Run periodic health check on database."""
        logger = logging.getLogger(f"{SERVER_SLUG}Bot")
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute("SELECT 1")
                await db.commit()
            self.healthy = True
            self.last_health_check = datetime.datetime.now()
            self.last_error = None
            self.check_count += 1
            logger.debug(f"📊 Database health check #{self.check_count}: OK")
            return True
        except Exception as e:
            self.healthy = False
            self.last_error = str(e)
            self.check_count += 1
            self.failed_checks += 1
            logger.warning(f"⚠️ Database health check failed: {e}")
            return False

    def get_status(self) -> Dict:
        """Get current database status."""
        return {
            "healthy": self.healthy,
            "last_check": self.last_health_check.isoformat(),
            "active_writes": self.active_writes,
            "cache_size": self.cache_size,
            "last_error": self.last_error,
            "total_checks": self.check_count,
            "failed_checks": self.failed_checks,
        }

# ✅ SETUP ASYNC ERROR HANDLERS
def setup_async_error_handlers():
    """Setup handlers for unhandled async errors."""
    logger = logging.getLogger(f"{SERVER_SLUG}Bot")
    loop = asyncio.get_event_loop()
    def exception_handler(loop, context):
        exception = context.get('exception')
        if exception:
            logger.critical(f"❌ Unhandled async exception: {exception}", exc_info=exception)
        else:
            logger.critical(f"❌ Unhandled async error: {context}")
    loop.set_exception_handler(exception_handler)
    logger.info("✅ Async error handlers configured")

# ✅ FILE-BASED LOGGING CONFIGURATION
def setup_file_logging():
    """Configure file-based logging with rotation."""
    log_dir = os.path.join(os.path.dirname(__file__), 'logs')
    os.makedirs(log_dir, exist_ok=True)
    file_handler = logging.handlers.TimedRotatingFileHandler(
        os.path.join(log_dir, 'bot.log'),
        when='midnight',
        interval=1,
        backupCount=7,
        encoding='utf-8'
    )
    file_handler.setFormatter(logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    ))
    bot_logger = logging.getLogger(f"{SERVER_SLUG}Bot")
    bot_logger.addHandler(file_handler)
    return file_handler

# ✅ TIMEOUT WRAPPER
async def with_timeout(coroutine, timeout_seconds=2.5):
    """Execute a coroutine with timeout protection."""
    try:
        return await asyncio.wait_for(coroutine, timeout=timeout_seconds)
    except asyncio.TimeoutError:
        raise TimeoutError(f"Operation timed out after {timeout_seconds}s")
    except Exception as e:
        raise e

# ✅ LOGGING CONFIGURATION
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
)
log = logging.getLogger(f"{SERVER_SLUG}Bot")

# Setup file logging
try:
    setup_file_logging()
    log.info("✅ File logging configured")
except Exception as e:
    log.warning(f"⚠️ Failed to setup file logging: {e}")


# -----------------------------
# SQLITE HELPERS
# -----------------------------
def _patch_aiosqlite():
    if getattr(aiosqlite, "_patched_connect", False):
        return
    _orig_connect = aiosqlite.connect

    def _connect(*args, **kwargs):
        kwargs.setdefault("timeout", 30)
        return _orig_connect(*args, **kwargs)

    aiosqlite.connect = _connect  # type: ignore[assignment]
    aiosqlite._patched_connect = True  # type: ignore[attr-defined]


async def _configure_sqlite():
    ensure_db_dirs()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute("PRAGMA busy_timeout=5000;")
        await db.commit()


async def _rcon_health_check(bot: "ServerBot"):
    # Best-effort: verify we can send a command shortly after startup.
    await asyncio.sleep(5)
    if not getattr(bot, "rcon", None):
        log.warning("RCON health check skipped: no client attached")
        return
    try:
        await bot.rcon.send_command("status", timeout=8.0)
        log.info("RCON health check OK")
    except Exception as e:
        log.warning("RCON health check failed: %r", e)


# -----------------------------
# DB HELPERS (settings cache)
# -----------------------------
async def ensure_settings_table():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                guild_id INTEGER NOT NULL,
                key TEXT NOT NULL,
                value TEXT NOT NULL,
                PRIMARY KEY (guild_id, key)
            )
            """
        )
        await db.commit()


async def load_settings_cache(guild_id: int) -> Dict[str, str]:
    await ensure_settings_table()
    cache: Dict[str, str] = {}
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT key, value FROM settings WHERE guild_id=?", (guild_id,))
        rows = await cur.fetchall()
        for r in rows:
            cache[str(r["key"])] = str(r["value"])
    return cache


async def _resolve_server_id(guild_id: int, server_name: str, fallback: str) -> str:
    """
    Look up the server_id stored in the game_servers table for this guild + name.
    This is the same server_id that cogs/link.py writes into player_links,
    so RCON player lookups will match linked accounts correctly.
    Falls back to `fallback` (SERVER_SLUG) if the table doesn't exist or no row is found.
    """
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT server_id FROM game_servers WHERE guild_id=? AND name=? LIMIT 1",
                (guild_id, server_name),
            )
            row = await cur.fetchone()
            if row and row["server_id"]:
                resolved = str(row["server_id"])
                log.info("✅ Resolved server_id from game_servers: %s", resolved)
                return resolved
    except Exception as e:
        log.warning("⚠️ Could not resolve server_id from game_servers: %r — using fallback %r", e, fallback)
    return fallback


# ─────────────────────────────────────────────────────────────────────────────
# LINK GATE — blocks unlinked users from using any bot command
# ─────────────────────────────────────────────────────────────────────────────

_LINK_EXEMPT_SLASH: set = {
    "link",
    "unlink",
    "help",
    "game-server",
    "orp",
}

_LINK_EXEMPT_PREFIX: set = {
    "link",
    "unlink",
    "help",
}


async def _has_linked_role(guild: discord.Guild, member: discord.Member) -> bool:
    """
    Returns True if the member holds the linked_user_role for ANY server
    registered in this guild, falling back to checking player_links directly.
    """
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row

            cur = await db.execute(
                "SELECT linked_user_role FROM server_roles "
                "WHERE guild_id=? AND linked_user_role IS NOT NULL",
                (guild.id,),
            )
            role_rows = await cur.fetchall()

            if role_rows:
                member_role_ids = {str(r.id) for r in member.roles}
                for row in role_rows:
                    if str(row["linked_user_role"]) in member_role_ids:
                        return True
                return False

            cur = await db.execute(
                "SELECT 1 FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
                (guild.id, member.id),
            )
            return await cur.fetchone() is not None
    except Exception:
        return True  # Fail open so users aren't locked out if DB is unavailable


def _is_privileged(member: discord.Member, guild: discord.Guild) -> bool:
    """Admins, guild owner, and OWNER_ID env var always bypass the link gate."""
    owner_id = os.getenv("OWNER_ID", "")
    if owner_id and str(member.id) == owner_id:
        return True
    if guild.owner_id == member.id:
        return True
    if member.guild_permissions.administrator:
        return True
    return False


# THUMBNAIL_URL is imported from config above


def _not_linked_embed() -> discord.Embed:
    e = discord.Embed(
        title="❌ Not Linked",
        description=(
            "You need to link your gamer-tag before using bot commands.\n\n"
            "Use **/link** or the link panel to get started."
        ),
        color=THEME_COLOR,
    )
    e.set_thumbnail(url=THUMBNAIL_URL)
    e.timestamp = discord.utils.utcnow()
    return e


# ─────────────────────────────────────────────────────────────────────────────
# COG AUTO-DISCOVERY
# ─────────────────────────────────────────────────────────────────────────────

# Filename suffixes that are pure helper/utility modules — not loadable extensions.
# Add to this tuple if you add more shared-helper files to cogs/.
_SKIP_SUFFIXES = ("_rcon", "_utils")


def _discover_cogs() -> List[str]:
    """
    Scan the cogs/ directory and return a sorted list of extension strings
    (e.g. ["cogs.arena", "cogs.bounty", ...]) for every .py file found.

    Files starting with _ are skipped (e.g. __init__.py, _base.py).
    Files whose base name ends with a suffix in _SKIP_SUFFIXES are also skipped
    (e.g. koth_rcon.py, koth_utils.py, nuketown_rcon.py, nuketown_utils.py).
    The list is sorted alphabetically so load order is deterministic.
    """
    cogs_dir = os.path.join(os.path.dirname(__file__), "cogs")
    if not os.path.isdir(cogs_dir):
        log.warning("⚠️ cogs/ directory not found at %s — no cogs will be loaded", cogs_dir)
        return []

    extensions: List[str] = []
    for filename in sorted(os.listdir(cogs_dir)):
        if not filename.endswith(".py"):
            continue
        if filename.startswith("_"):
            continue
        module_name = filename[:-3]  # strip .py
        if any(module_name.endswith(suffix) for suffix in _SKIP_SUFFIXES):
            log.debug("⏭️ Skipping helper module: cogs.%s", module_name)
            continue
        extensions.append(f"cogs.{module_name}")

    log.info("🔍 Discovered %d cog(s) in cogs/: %s", len(extensions), extensions)
    return extensions


# ─────────────────────────────────────────────────────────────────────────────
# RECRUIT COMMAND DETECTION
# ─────────────────────────────────────────────────────────────────────────────

def _is_recruit_command(cmd: discord.app_commands.Command | discord.app_commands.Group) -> bool:
    """
    Return True if this top-level command/group IS or CONTAINS the clan-recruit
    command.

    The recruit command is registered as /clan recruit — so the top-level entry
    in the tree is a Group named "clan", not "recruit".  We must therefore check
    both the group's own name AND each of its subcommands' names (and cog class
    names) to catch it correctly.
    """
    def _name_or_cog_matches(c) -> bool:
        if "recruit" in c.name.lower():
            return True
        binding = getattr(c, "binding", None)
        if binding and "recruit" in type(binding).__name__.lower():
            return True
        return False

    # Check the top-level command itself
    if _name_or_cog_matches(cmd):
        return True

    # Check subcommands (handles Groups like /clan that contain /clan recruit)
    children = getattr(cmd, "commands", None)
    if children:
        for child in children:
            if _name_or_cog_matches(child):
                return True
            # One level deeper (sub-sub-commands, just in case)
            grandchildren = getattr(child, "commands", None)
            if grandchildren:
                for grandchild in grandchildren:
                    if _name_or_cog_matches(grandchild):
                        return True

    return False


# -----------------------------
# BOT
# -----------------------------
INTENTS = discord.Intents.default()
INTENTS.guilds = True
INTENTS.members = True
INTENTS.message_content = True


class ServerBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix="!", intents=INTENTS)

        self.rcon = None  # set in setup_hook
        self.settings_cache: Dict[str, str] = {}

        self.send_server_message = None
        self.give_kit_to_player = None

        self.cooldowns: Dict[str, float] = {}
        self.cooldown_duration = 1.0

        self.event_emitter = EventEmitter()
        self.db_health = DatabaseHealthMonitor()
        self.startup_results: Dict[str, bool] = {}

    async def _init_database(self) -> bool:
        """Initialize database tables and configuration."""
        _patch_aiosqlite()
        ensure_db_dirs()
        try:
            await _configure_sqlite()
            await init_db()
            await ensure_link_db()
            self.db_health.cache_size = 1
            return True
        except Exception as e:
            log.exception("Database initialization failed: %s", e)
            return False

    async def _load_settings_cache(self) -> bool:
        """Load settings cache from database."""
        if not GUILD_ID:
            return True
        try:
            self.settings_cache = await with_timeout(
                load_settings_cache(GUILD_ID),
                timeout_seconds=3.0
            )
            log.info("✅ Settings cache loaded (%d keys)", len(self.settings_cache))
            return True
        except TimeoutError:
            log.warning("⚠️ Settings cache load timed out, using empty cache")
            self.settings_cache = {}
            return False
        except Exception as e:
            log.exception("Failed to load settings cache: %s", e)
            self.settings_cache = {}
            return False

    async def _init_rcon(self) -> bool:
        """
        Initialize RCON using connect_rcon from the rcon module.
        Falls back to services.rcon.RconClient if the rcon module is unavailable.
        """
        try:
            from rcon import connect_rcon, send_server_message, give_kit_to_player

            if not RCON_HOST:
                log.warning(
                    "[RCON] RCON_HOST is not set — skipping connect_rcon. "
                    "Cogs will use their WebSocket fallback for RCON commands."
                )
                return False

            log.info("ℹ️ Initializing RCON via connect_rcon...")

            guild_id = str(GUILD_ID) if GUILD_ID else ""

            resolved_server_id = SERVER_SLUG
            if GUILD_ID and SERVER_NAME:
                resolved_server_id = await _resolve_server_id(
                    int(GUILD_ID), SERVER_NAME, fallback=SERVER_SLUG
                )

            server_cfg = {
                "serverId": resolved_server_id,
                "serverName": SERVER_NAME,
                "rconHost": RCON_HOST,
                "rconPort": RCON_PORT,
                "rconPassword": RCON_PASSWORD,
                "logChannels": {
                    "killfeedChannel": self.settings_cache.get("killfeed_channel", ""),
                    "consoleChannel": self.settings_cache.get("console_channel", ""),
                },
            }

            conn = await connect_rcon(
                guild_id=guild_id,
                server_data=server_cfg,
                discord_client=self,
            )

            self.rcon = conn
            self.send_server_message = send_server_message
            self.give_kit_to_player = give_kit_to_player

            log.info(
                "✅ RCON connected via connect_rcon: %s:%s (server_id=%s)",
                RCON_HOST, RCON_PORT, resolved_server_id,
            )
            return True

        except ImportError:
            log.warning(
                "⚠️ rcon module not found — falling back to services.rcon.RconClient. "
                "Install or place the rcon module alongside bot.py to use connect_rcon."
            )

        except Exception as e:
            log.exception("RCON init via connect_rcon failed: %s", e)
            return False

        try:
            from services.rcon import RconClient
            log.info(
                "ℹ️ Using fallback RCON class from services/rcon.py: %s",
                getattr(RconClient, "__name__", "RconClient"),
            )

            rcon_cfg = {
                "host": RCON_HOST,
                "port": RCON_PORT,
                "password": RCON_PASSWORD,
                "proto": RCON_PROTO,
            }

            self.rcon = RconClient(rcon_cfg)
            log.info("✅ RCON init OK (fallback): %s:%s (%s)", RCON_HOST, RCON_PORT, RCON_PROTO)

            for m in ("start", "connect", "open"):
                fn = getattr(self.rcon, m, None)
                if callable(fn):
                    try:
                        res = fn()
                        if asyncio.iscoroutine(res):
                            asyncio.create_task(res)
                        log.info("✅ RCON background start via method: %s()", m)
                    except Exception:
                        pass
                    break

            try:
                if hasattr(self.rcon, "add_listener") and callable(getattr(self.rcon, "add_listener")):
                    gid_for_logs = GUILD_ID or (self.guilds[0].id if self.guilds else 0)
                    self.rcon.add_listener(
                        lambda line: self.dispatch("rcon_line", int(gid_for_logs), line)
                    )
                    log.info("✅ RCON listener bridge enabled")
            except Exception as e:
                log.warning("⚠️ Failed to attach RCON listener bridge: %r", e)

            asyncio.create_task(_rcon_health_check(self))
            return True

        except Exception as e:
            log.exception("RCON fallback init failed: %s", e)
            self.rcon = None
            return False

    async def _load_extensions(self) -> bool:
        """
        Auto-discover and load all cog extensions from the cogs/ folder.

        Any .py file placed in cogs/ is loaded automatically — no need to
        edit this file. Files beginning with _ are skipped, as are helper
        modules whose names end with _rcon or _utils.
        """
        extensions = _discover_cogs()

        if not extensions:
            log.warning("⚠️ No cogs discovered — is the cogs/ folder empty?")
            return True

        loaded, failed = 0, 0
        for ext in extensions:
            try:
                await self.load_extension(ext)
                log.info("✅ Loaded extension: %s", ext)
                loaded += 1
            except Exception as e:
                log.exception("❌ Failed to load extension %s: %s", ext, e)
                failed += 1

        log.info("📊 Extension loading: %d loaded, %d failed", loaded, failed)
        return failed == 0

    async def _sync_slash_commands(self) -> bool:
        """Sync slash commands with Discord.

        Strategy
        --------
        - All commands are guild-synced to GUILD_ID so they only appear
          inside the home server.
        - The clan group (which contains /clan recruit) is also registered
          globally so it pops up in every server the bot is invited to.
        - Non-recruit commands are NOT in the global registry, so they are
          invisible outside the home guild.
        """
        try:
            if GUILD_ID:
                guild_obj = discord.Object(id=int(GUILD_ID))

                # Copy all global commands to the guild slot, then sync.
                # This makes every command available in the home server.
                self.tree.copy_global_to(guild=guild_obj)
                await with_timeout(
                    self.tree.sync(guild=guild_obj), timeout_seconds=30.0
                )
                log.info("✅ All commands synced to home guild %s", GUILD_ID)

            # ── Global sync: /clan recruit ONLY ─────────────────────────────
            # The recruit cog registers /clan recruit as a subcommand of the
            # "clan" group.  That group may also contain other clan commands
            # (e.g. /clan list, /clan info) that must NOT appear in other servers.
            #
            # Strategy:
            #   1. Find the "clan" group in the global tree.
            #   2. Pull out ONLY the "recruit" subcommand from it.
            #   3. Build a brand-new, empty "clan" group and add just "recruit".
            #   4. Clear the global tree and register that stripped group.
            #   5. Sync globally — other servers see /clan recruit and nothing else.

            self.tree.clear_commands(guild=None)

            recruit_subcmd = None
            all_global = self.tree.get_commands()  # empty after clear — use guild copy
            # Re-fetch from the guild-synced copy so we still have the command objects
            if GUILD_ID:
                all_cmds = self.tree.get_commands(guild=discord.Object(id=int(GUILD_ID)))
            else:
                all_cmds = []

            for cmd in all_cmds:
                if not isinstance(cmd, discord.app_commands.Group):
                    continue
                children = getattr(cmd, "commands", [])
                for child in children:
                    if child.name.lower() == "recruit":
                        recruit_subcmd = child
                        break
                if recruit_subcmd:
                    break

            if recruit_subcmd:
                global_clan = discord.app_commands.Group(
                    name="clan",
                    description="Clan operations",
                )
                global_clan.add_command(recruit_subcmd)
                self.tree.add_command(global_clan)
                await with_timeout(self.tree.sync(), timeout_seconds=30.0)
                log.info("✅ Global sync: /clan recruit registered globally")
            else:
                await with_timeout(self.tree.sync(), timeout_seconds=30.0)
                log.warning(
                    "⚠️ Global sync: /clan recruit not found — "
                    "is cogs/recruit.py loaded and does it register under 'clan'?"
                )

            return True

        except TimeoutError:
            log.warning("⚠️ Slash command sync timed out")
            return False
        except Exception as e:
            log.exception("Slash sync failed: %s", e)
            return False

    async def _run_startup_tasks(self) -> None:
        """Execute all startup tasks with individual error handling."""
        tasks_list = [
            ("Database",       self._init_database,       30.0),
            ("Settings Cache", self._load_settings_cache,  5.0),
            ("RCON",           self._init_rcon,            15.0),
            ("Extensions",     self._load_extensions,      30.0),
            ("Slash Commands", self._sync_slash_commands,  15.0),
        ]

        for task_name, task_fn, timeout in tasks_list:
            try:
                log.info(f"🔄 Initializing {task_name}...")
                result = await asyncio.wait_for(task_fn(), timeout=timeout)
                self.startup_results[task_name] = result
                if result:
                    log.info(f"✅ {task_name} initialized successfully")
                else:
                    log.warning(f"⚠️ {task_name} completed but returned False")
            except asyncio.TimeoutError:
                log.warning(f"⏱️ {task_name} timed out after {timeout}s")
                self.startup_results[task_name] = False
            except Exception as e:
                log.exception(f"❌ {task_name} failed: {e}")
                self.startup_results[task_name] = False

        await self.event_emitter.emit('startup_complete', self.startup_results)
        log.info(f"📋 Startup results: {self.startup_results}")

    async def setup_hook(self):
        """Setup hook called before bot connects to Discord."""
        log.info("=" * 60)
        log.info("🚀 Bot initialization starting...")
        log.info("🗄️ Resolved DB path: %s", DB_PATH)
        log.info("=" * 60)

        await self._run_startup_tasks()

        async def _slash_link_gate(interaction: discord.Interaction) -> bool:
            if not interaction.guild:
                return True

            cmd_name = ""
            if interaction.command:
                root = getattr(interaction.command, "parent", None) or interaction.command
                cmd_name = getattr(root, "name", "").lower()

            # ── Guild lock ────────────────────────────────────────────────────
            # All cogs are restricted to GUILD_ID.  The recruit cog is the only
            # exception — it runs in any server the bot is invited to.
            #
            # Recruit is registered as /clan recruit, so we check both the root
            # command name ("clan") AND the subcommand name ("recruit") to let it
            # through in other servers.
            if GUILD_ID and interaction.guild.id != int(GUILD_ID):
                cog = getattr(interaction.command, "binding", None)
                cog_name = type(cog).__name__.lower() if cog else ""
                sub_name = getattr(interaction.command, "name", "").lower()
                is_recruit = (
                    "recruit" in cog_name
                    or cmd_name == "recruit"
                    or sub_name == "recruit"
                    or cmd_name == "clan"   # /clan group only contains recruit in other servers
                )
                if not is_recruit:
                    try:
                        await interaction.response.send_message(
                            "❌ This bot is not available in this server.",
                            ephemeral=True,
                        )
                    except Exception:
                        pass
                    return False
            # ─────────────────────────────────────────────────────────────────

            if cmd_name in _LINK_EXEMPT_SLASH:
                return True

            member = interaction.user
            if not isinstance(member, discord.Member):
                return True

            if _is_privileged(member, interaction.guild):
                return True

            if await _has_linked_role(interaction.guild, member):
                return True

            try:
                if interaction.response.is_done():
                    await interaction.followup.send(embed=_not_linked_embed(), ephemeral=True)
                else:
                    await interaction.response.send_message(embed=_not_linked_embed(), ephemeral=True)
            except Exception:
                pass
            return False

        self.tree.interaction_check = _slash_link_gate  # type: ignore[method-assign]
        log.info("✅ Link gate registered for slash commands")

        async def _tree_error_handler(interaction: discord.Interaction, error: discord.app_commands.AppCommandError) -> None:
            await self.on_app_command_error(interaction, error)

        self.tree.on_error = _tree_error_handler  # type: ignore[method-assign]
        log.info("✅ Tree error handler registered (fixes persistent thinking state)")

        async def _prefix_link_gate(ctx: commands.Context) -> bool:
            if not ctx.guild:
                return True

            cmd_name = ctx.command.name.lower() if ctx.command else ""
            if cmd_name in _LINK_EXEMPT_PREFIX:
                return True

            member = ctx.author
            if not isinstance(member, discord.Member):
                return True

            if _is_privileged(member, ctx.guild):
                return True

            if await _has_linked_role(ctx.guild, member):
                return True

            await ctx.send(embed=_not_linked_embed())
            return False

        self.add_check(_prefix_link_gate)
        log.info("✅ Link gate registered for prefix commands")

        if not self.db_health_check_loop.is_running():
            self.db_health_check_loop.start()
        if not self.presence_update_loop.is_running():
            self.presence_update_loop.start()
            log.info("✅ Presence update loop started")
            log.info("✅ Database health check loop started")

        @self.command(name="refreshstatus", aliases=["rstat"])
        @commands.has_permissions(administrator=True)
        async def cmd_refreshstatus(ctx: commands.Context):
            """Admin: instantly refresh bot presence."""
            await self._do_presence_update()
            await ctx.send("✅ Status refreshed.")

        _LINK_EXEMPT_PREFIX.add("refreshstatus")
        _LINK_EXEMPT_PREFIX.add("rstat")

        log.info("✅ Bot ready and waiting for events")
        log.info("=" * 60)

    async def on_ready(self):
        """Start the presence update loop on ready."""
        if not self.presence_update_loop.is_running():
            self.presence_update_loop.start()
        log.info("✅ Presence update loop started")

    async def on_app_command_error(self, interaction: discord.Interaction, error: discord.app_commands.AppCommandError) -> None:
        """Handle app command errors with comprehensive logging."""
        command_name = interaction.command.name if interaction.command else "unknown"
        user_tag = f"{interaction.user.name}#{interaction.user.discriminator}" if interaction.user else "unknown"
        guild_name = interaction.guild.name if interaction.guild else "DM"

        db_status = "healthy" if self.db_health.healthy else "unhealthy"
        log.error(
            f"❌ Error in command '{command_name}' from {user_tag} in {guild_name} (DB: {db_status})",
            exc_info=error
        )

        await self.event_emitter.emit('command_error', command_name, error)

        error_msg = "An error occurred while executing this command."
        if isinstance(error, discord.app_commands.CommandOnCooldown):
            error_msg = f"You're on cooldown. Try again in {error.retry_after:.1f} seconds."
        elif isinstance(error, discord.app_commands.CheckFailure):
            error_msg = "You don't have permission to use this command."
        elif isinstance(error, discord.app_commands.MissingRole):
            error_msg = f"You need the {error.missing_role} role to use this command."
        elif isinstance(error, TimeoutError):
            error_msg = "Command is taking too long to respond. Server connectivity issue."

        if not self.db_health.healthy:
            error_msg += "\n\n⚠️ Database connectivity issue detected."

        try:
            if interaction.response.is_done():
                await interaction.followup.send(f"⚠️ {error_msg}", ephemeral=True)
            else:
                await interaction.response.send_message(f"⚠️ {error_msg}", ephemeral=True)
        except Exception as send_error:
            log.error(f"❌ Failed to send error message: {send_error}")

    async def check_cooldown(self, interaction: discord.Interaction) -> bool:
        """Check if user is on cooldown."""
        cooldown_key = f"{interaction.user.id}_{interaction.command.name}"
        now = time.time()

        if cooldown_key in self.cooldowns:
            cooldown_time = self.cooldowns[cooldown_key]
            if now < cooldown_time:
                remaining = cooldown_time - now
                raise discord.app_commands.CommandOnCooldown(
                    discord.app_commands.Cooldown(1, remaining)
                )

        self.cooldowns[cooldown_key] = now + self.cooldown_duration
        return True

    @tasks.loop(minutes=1)
    async def db_health_check_loop(self):
        """Monitor database health every minute."""
        try:
            is_healthy = await self.db_health.check_health()
            if not is_healthy:
                log.warning(f"⚠️ Database health check failed: {self.db_health.last_error}")
            else:
                log.debug("📊 Database health: OK")
        except Exception as e:
            log.warning(f"⚠️ Database health check error: {e}")

    @db_health_check_loop.before_loop
    async def before_db_health_check(self):
        await self.wait_until_ready()
        log.info("✅ Database health check loop ready")


    async def _do_presence_update(self) -> None:
        """Clear bot presence — no activity shown."""
        try:
            await self.change_presence(activity=None)
        except Exception as e:
            log.warning("Presence update failed: %r", e)

    @tasks.loop(seconds=300)
    async def presence_update_loop(self):
        """Background loop — refreshes presence every 5 minutes."""
        await self._do_presence_update()

    @presence_update_loop.before_loop
    async def before_presence_update(self):
        await self.wait_until_ready()

async def main():
    if not DISCORD_TOKEN:
        raise RuntimeError("DISCORD_TOKEN is missing in .env")

    setup_async_error_handlers()

    bot = ServerBot()
    from web_api import start_web_api, stop_web_api
    web_api_runner = None
    try:
        web_api_runner = await start_web_api(bot)
    except Exception as e:
        log.exception("Website bridge failed to start; the Discord bot will continue: %s", e)

    async def on_startup_complete(results):
        if all(results.values()):
            log.info("🎉 All startup tasks completed successfully!")
        else:
            failed = [k for k, v in results.items() if not v]
            log.warning(f"⚠️ Some startup tasks failed: {failed}")

    bot.event_emitter.on('startup_complete', on_startup_complete)

    try:
        log.info(f"🔐 Connecting to Discord...")
        await bot.start(DISCORD_TOKEN)
    except KeyboardInterrupt:
        log.info("⏹️ Bot shutdown requested by user")
    except Exception as e:
        log.critical(f"❌ Fatal error: {e}", exc_info=e)
    finally:
        await stop_web_api(web_api_runner)
        log.info("🛑 Bot cleanup complete")


if __name__ == "__main__":
    asyncio.run(main())
