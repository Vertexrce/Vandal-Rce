"""
Ride Service Discord cog.

This is a discord.py 2.x conversion of the original JavaScript module.

The cog expects the bot (or an object passed as ``rce=``) to expose:

    async send_command(server_id: str, command: str) -> object

It can also use these optional bot hooks:

    list_servers() -> list[dict] | list[object]
    send_configured_log(guild_id, server_id, category, payload)
    send_entity_spawn_log(payload)

The RCE object may additionally expose one of these event APIs:

    rce.add_listener("QuickChat", callback)
    rce.on("QuickChat", callback)
    rce.on_quick_chat(callback)

If your RCE client uses a different event API, call
``await cog.handle_quick_chat(payload)`` from its QuickChat handler.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import random
import re
import os
import shutil
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

import discord
from discord import app_commands
from discord.ext import commands

try:
    # logs.py owns the persistent WebRCON connection and forwards each
    # console line through this registry.  DAR must subscribe here instead of
    # opening a second RCON connection.
    from helpers.rcon import register_console_listener
except ImportError:
    register_console_listener = None

try:
    # The uploaded game-server cog exposes these helpers.  Support both common
    # layouts so this DAR cog works in projects with either:
    #   cogs/game_servers.py
    #   game_servers.py
    from cogs.game_servers import (  # type: ignore
        _fetchall as _game_server_fetchall,
        _fetchone as _game_server_fetchone,
        _execute as _game_server_execute,
        get_event_server_creds as _get_event_server_creds,
        send_guild_rcon as _send_guild_rcon,
    )
except ImportError:
    try:
        from game_servers import (  # type: ignore
            _fetchall as _game_server_fetchall,
            _fetchone as _game_server_fetchone,
            _execute as _game_server_execute,
            get_event_server_creds as _get_event_server_creds,
            send_guild_rcon as _send_guild_rcon,
        )
    except ImportError:
        _game_server_fetchall = None
        _game_server_fetchone = None
        _game_server_execute = None
        _get_event_server_creds = None
        _send_guild_rcon = None

try:
    # Direct fallback for projects that load DAR before game_servers.py.
    # This uses the same DB_PATH from the uploaded db.py.
    import aiosqlite  # type: ignore
    from db import DB_PATH  # type: ignore
except ImportError:
    aiosqlite = None
    DB_PATH = None


async def _local_db_fetchone(query: str, params: tuple[Any, ...] = ()) -> Any:
    if aiosqlite is None or not DB_PATH:
        return None
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(query, params)
        return await cursor.fetchone()


async def _local_db_fetchall(query: str, params: tuple[Any, ...] = ()) -> list[Any]:
    if aiosqlite is None or not DB_PATH:
        return []
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(query, params)
        return await cursor.fetchall()


async def _local_db_execute(query: str, params: tuple[Any, ...] = ()) -> None:
    if aiosqlite is None or not DB_PATH:
        raise RuntimeError("db.py / aiosqlite is unavailable")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(query, params)
        await db.commit()


async def _local_send_guild_rcon(
    guild_id: int,
    event_type: str,
    command: str,
    timeout: float = 12.0,
) -> str:
    """Small DB-backed RCON fallback when game_servers.py is not importable."""
    row = await _local_db_fetchone(
        """
        SELECT s.rcon_host, s.rcon_port, s.rcon_password
          FROM guild_event_servers AS l
          JOIN game_servers AS s
            ON s.guild_id=l.guild_id AND s.name=l.server_name
         WHERE l.guild_id=? AND l.event_type=?
        """,
        (guild_id, event_type.lower()),
    )
    if not row:
        raise RuntimeError(
            f"No {event_type.upper()} server linked for this guild. "
            "Use /dar-link after adding a server with /game-server add."
        )

    try:
        import websockets  # type: ignore
    except ImportError as error:
        raise RuntimeError("`websockets` package is not installed.") from error

    host, port, password = str(row["rcon_host"]), int(row["rcon_port"]), str(row["rcon_password"])
    password = password.replace("/", "%2F")
    urls = (
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/{password}",
        f"ws://{host}:{port}/?password={password}",
        f"ws://{host}:{port}/ws",
        f"ws://{host}:{port}/ws/{password}",
    )
    last_error = "Could not connect to RCON."
    for url in urls:
        try:
            async with asyncio.timeout(timeout):
                async with websockets.connect(
                    url, open_timeout=8, close_timeout=4, ping_interval=None
                ) as websocket:
                    identifier = random.randint(1000, 9999)
                    await websocket.send(json.dumps({
                        "Identifier": identifier,
                        "Message": command,
                        "Name": "WebRcon",
                    }))
                    deadline = time.monotonic() + max(1.0, timeout - 2.0)
                    while time.monotonic() < deadline:
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=3.0)
                        except asyncio.TimeoutError:
                            break
                        try:
                            response = json.loads(raw)
                            if response.get("Identifier") == identifier:
                                return str(response.get("Message", ""))
                            return str(response.get("Message", raw))
                        except Exception:
                            return str(raw)
                    return ""
        except Exception as error:
            last_error = str(error)
    raise RuntimeError(f"RCON connection failed: {last_error}")


if _game_server_fetchall is None:
    _game_server_fetchall = _local_db_fetchall
if _game_server_fetchone is None:
    _game_server_fetchone = _local_db_fetchone
if _game_server_execute is None:
    _game_server_execute = _local_db_execute
if _send_guild_rcon is None and DB_PATH:
    _send_guild_rcon = _local_send_guild_rcon


VEHICLES = (
    {"shortname": "minicopter.entity", "label": "Minicopter"},
    {"shortname": "motorbike", "label": "Motorbike"},
    {"shortname": "rhib", "label": "RHIB"},
    {"shortname": "testridablehorse", "label": "Rideable Horse"},
    {"shortname": "scraptransporthelicopter", "label": "Scrap Transport Helicopter"},
    {"shortname": "rowboat", "label": "Rowboat"},
)

GAME_VEHICLE_BINDS = (
    {"label": "No", "value": "d11_quick_chat_responses_slot_1", "shortname": "minicopter.entity"},
    {"label": "Go away", "value": "d11_quick_chat_orders_slot_1", "shortname": "motorbike"},
    {"label": "Goodbye", "value": "d11_quick_chat_responses_slot_6", "shortname": "rhib"},
    {"label": "Yes", "value": "d11_quick_chat_responses_slot_0", "shortname": "testridablehorse"},
    {"label": "OK", "value": "d11_quick_chat_responses_slot_2", "shortname": "scraptransporthelicopter"},
    {"label": "Hurry up!", "value": "d11_quick_chat_orders_slot_7", "shortname": "rowboat"},
)

TRIGGER = "d11_quick_chat_orders_slot_5"
REQUEST_TIMEOUT_SECONDS = 20
SELECTION_RESPONSE_DELAY_SECONDS = 3.0
CONFIG_FILE = Path("data") / "dar_config.json"
COOLDOWN_FILE = Path("data") / "dar_cooldowns.json"
ROLES_FILE = Path("data") / "roles.json"


def persistent_data_dir(bot: Any, module_file: str) -> Path:
    """Choose one stable data directory instead of depending on cwd."""
    configured = getattr(bot, "data_dir", None) or os.getenv("BOT_DATA_DIR")
    if configured:
        return Path(configured).expanduser().resolve()

    module_path = Path(module_file).resolve()
    for root in (module_path.parent, *module_path.parents):
        if (root / "db.py").exists() or (root / "cogs").is_dir():
            return (root / "data").resolve()
    return (Path.cwd() / "data").resolve()


def migrate_legacy_data_file(data_dir: Path, filename: Path) -> None:
    """Move a pre-fix cwd-relative JSON file into the stable data folder."""
    target = data_dir / filename.name
    legacy = (Path.cwd() / filename).resolve()
    if target.exists() or legacy == target or not legacy.exists():
        return
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(legacy, target)
        print(f"[dar] Migrated {legacy} to {target}")
    except OSError as error:
        print(f"[dar] Could not migrate {legacy}: {error}")


def _maybe_await(value: Any) -> Awaitable[Any] | Any:
    return value if inspect.isawaitable(value) else value


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def norm(value: Any) -> str:
    # RCE providers do not all return the same apostrophe or punctuation.
    # Normalize those differences once so "Let's go!", "Lets go", and
    # "Let’s go" are treated as the same quick-chat message.
    text = str(value or "").replace("\u2018", "'").replace("\u2019", "'")
    text = text.replace("\u0060", "'").replace("\u00a0", " ")
    return re.sub(r"\s+", " ", text.strip()).lower()


def safe(value: Any, maximum: int = 100) -> str:
    result = str(value or "").strip()[:maximum]
    return result or "Unknown"


def escape_quotes(value: Any) -> str:
    return str(value or "").replace("\\", "\\\\").replace('"', '\\"')


def quick_chat_matches(value: Any, expected: str) -> bool:
    incoming = norm(value).rstrip("!")
    target = norm(expected).rstrip("!")
    if incoming == target:
        return True

    # A console line often contains a prefix such as "QuickChat: " before
    # the internal token.  Keep this match boundary-aware; a plain
    # ``endswith("no")`` would incorrectly classify "unknown" as "No".
    if target.startswith("d11_quick_chat_") and re.search(
        rf"(?<![a-z0-9_]){re.escape(target)}$", incoming
    ):
        return True

    # Some RCON bridges expose the localized quick-chat phrase instead of the
    # d11_quick_chat_* identifier.
    aliases = {
        TRIGGER: {"let's go", "lets go"},
        "d11_quick_chat_responses_slot_1": {"no"},
        "d11_quick_chat_orders_slot_1": {"go away"},
        "d11_quick_chat_responses_slot_6": {"goodbye", "bye"},
        "d11_quick_chat_responses_slot_0": {"yes"},
        "d11_quick_chat_responses_slot_2": {"ok", "okay"},
        "d11_quick_chat_orders_slot_7": {"hurry up"},
    }
    return incoming in aliases.get(expected, set())


def format_coord(value: float) -> str:
    rendered = f"{value:.2f}"
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


def format_duration(milliseconds: float) -> str:
    total_seconds = max(0, math.ceil(milliseconds / 1000))
    minutes, seconds = divmod(total_seconds, 60)
    return f"{minutes}m {seconds}s" if minutes else f"{seconds}s"


def default_config() -> dict[str, Any]:
    return {
        "enabled": True,
        "cooldownMinutes": 60,
        "spawnRadius": 6,
        "vehicles": {vehicle["shortname"]: True for vehicle in VEHICLES},
    }


def normalize_config(value: Any) -> dict[str, Any]:
    saved = value if isinstance(value, dict) else {}
    defaults = default_config()
    saved_vehicles = saved.get("vehicles", {})
    if not isinstance(saved_vehicles, dict):
        saved_vehicles = {}

    try:
        cooldown = float(saved.get("cooldownMinutes", defaults["cooldownMinutes"]))
    except (TypeError, ValueError):
        cooldown = defaults["cooldownMinutes"]
    try:
        radius = float(saved.get("spawnRadius", defaults["spawnRadius"]))
    except (TypeError, ValueError):
        radius = defaults["spawnRadius"]

    return {
        "enabled": saved.get("enabled") is not False,
        "cooldownMinutes": max(0, min(10080, int(cooldown or 0))),
        "spawnRadius": max(4, min(30, radius or defaults["spawnRadius"])),
        "vehicles": {
            vehicle["shortname"]: saved_vehicles.get(vehicle["shortname"]) is not False
            for vehicle in VEHICLES
        },
    }


@dataclass
class PendingRequest:
    token: str
    guild_id: int
    server_id: str
    server_name: str
    player_name: str
    spawn_radius: float
    vehicles: list[dict[str, str]]
    expires_at: float
    resolving: bool = False


class DARConfigModal(discord.ui.Modal, title="DAR Timer & Distance"):
    cooldown = discord.ui.TextInput(
        label="Cooldown in minutes",
        style=discord.TextStyle.short,
        required=True,
        max_length=5,
    )
    radius = discord.ui.TextInput(
        label="Spawn distance in meters (4-30)",
        style=discord.TextStyle.short,
        required=True,
        max_length=4,
    )

    def __init__(self, cog: "DialARide", owner_id: int, server_id: str, config: dict[str, Any]):
        super().__init__()
        self.cog = cog
        self.owner_id = owner_id
        self.server_id = server_id
        self.cooldown.default = str(config["cooldownMinutes"])
        self.radius.default = str(config["spawnRadius"])

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await self.cog.can_edit_panel(interaction, self.owner_id):
            await interaction.response.send_message(
                "You cannot edit this DAR panel.", ephemeral=True
            )
            return

        try:
            cooldown = float(str(self.cooldown))
            radius = float(str(self.radius))
        except ValueError:
            await interaction.response.send_message(
                "Cooldown must be 0-10080 minutes and distance must be 4-30 meters.",
                ephemeral=True,
            )
            return

        if (
            not math.isfinite(cooldown)
            or cooldown < 0
            or cooldown > 10080
            or not math.isfinite(radius)
            or radius < 4
            or radius > 30
        ):
            await interaction.response.send_message(
                "Cooldown must be 0-10080 minutes and distance must be 4-30 meters.",
                ephemeral=True,
            )
            return

        config = self.cog.get_config(interaction.guild_id, self.server_id)
        config["cooldownMinutes"] = math.floor(cooldown)
        config["spawnRadius"] = round(radius, 1)
        self.cog.save_config(interaction.guild_id, self.server_id, config)
        await interaction.response.send_message(
            f"Saved DAR settings: **{config['cooldownMinutes']} minutes** cooldown "
            f"and **{config['spawnRadius']}m** spawn distance.",
            ephemeral=True,
        )


class DARConfigView(discord.ui.View):
    def __init__(
        self,
        cog: "DialARide",
        guild_id: int,
        server_id: str,
        owner_id: int,
    ):
        super().__init__(timeout=900)
        self.cog = cog
        self.guild_id = guild_id
        self.server_id = server_id
        self.owner_id = owner_id
        self._build_items()

    def _build_items(self) -> None:
        config = self.cog.get_config(self.guild_id, self.server_id)
        for vehicle in VEHICLES:
            enabled = config["vehicles"][vehicle["shortname"]]
            button = discord.ui.Button(
                label=f"{'Disable' if enabled else 'Enable'} {vehicle['label']}",
                style=discord.ButtonStyle.success if enabled else discord.ButtonStyle.secondary,
                custom_id=f"dar_cfg:{self.owner_id}:{self.server_id}:vehicle:{vehicle['shortname']}",
                row=len(self.children) // 3,
            )
            button.callback = self._vehicle_callback(vehicle["shortname"])
            self.add_item(button)

        enabled = config["enabled"]
        row = discord.ui.Button(
            label="Disable DAR" if enabled else "Enable DAR",
            style=discord.ButtonStyle.danger if enabled else discord.ButtonStyle.success,
            custom_id=f"dar_cfg:{self.owner_id}:{self.server_id}:enabled",
            row=2,
        )
        row.callback = self._enabled_callback
        self.add_item(row)

        settings = discord.ui.Button(
            label="Timer & Distance",
            style=discord.ButtonStyle.primary,
            custom_id=f"dar_cfg:{self.owner_id}:{self.server_id}:settings",
            row=2,
        )
        settings.callback = self._settings_callback
        self.add_item(settings)

        reset = discord.ui.Button(
            label="Reset Defaults",
            style=discord.ButtonStyle.danger,
            custom_id=f"dar_cfg:{self.owner_id}:{self.server_id}:reset",
            row=2,
        )
        reset.callback = self._reset_callback
        self.add_item(reset)

    async def _check(self, interaction: discord.Interaction) -> bool:
        if await self.cog.can_edit_panel(interaction, self.owner_id):
            return True
        await interaction.response.send_message(
            "You cannot edit this DAR panel.", ephemeral=True
        )
        return False

    def _vehicle_callback(self, shortname: str) -> Callable:
        async def callback(interaction: discord.Interaction) -> None:
            if not await self._check(interaction):
                return
            config = self.cog.get_config(interaction.guild_id, self.server_id)
            config["vehicles"][shortname] = not config["vehicles"][shortname]
            self.cog.save_config(interaction.guild_id, self.server_id, config)
            await interaction.response.edit_message(
                embed=self.cog.build_config_embed(interaction.guild_id, self.server_id),
                view=DARConfigView(self.cog, self.guild_id, self.server_id, self.owner_id),
            )

        return callback

    async def _enabled_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        config = self.cog.get_config(interaction.guild_id, self.server_id)
        config["enabled"] = not config["enabled"]
        self.cog.save_config(interaction.guild_id, self.server_id, config)
        await interaction.response.edit_message(
            embed=self.cog.build_config_embed(interaction.guild_id, self.server_id),
            view=DARConfigView(self.cog, self.guild_id, self.server_id, self.owner_id),
        )

    async def _settings_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        config = self.cog.get_config(interaction.guild_id, self.server_id)
        await interaction.response.send_modal(
            DARConfigModal(self.cog, self.owner_id, self.server_id, config)
        )

    async def _reset_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        self.cog.save_config(interaction.guild_id, self.server_id, default_config())
        await interaction.response.edit_message(
            embed=self.cog.build_config_embed(interaction.guild_id, self.server_id),
            view=DARConfigView(self.cog, self.guild_id, self.server_id, self.owner_id),
        )


class DialARide(commands.Cog):
    """Ride Service: spawn configurable Rust vehicles from in-game quick chat."""

    def __init__(
        self,
        bot: commands.Bot,
        rce: Any | None = None,
        data_dir: str | Path | None = None,
    ):
        self.bot = bot
        self.rce = rce or getattr(bot, "rce", None)
        self.data_dir = (
            Path(data_dir).expanduser().resolve()
            if data_dir is not None
            else persistent_data_dir(bot, __file__)
        )
        self.config_path = self.data_dir / CONFIG_FILE.name
        self.cooldown_path = self.data_dir / COOLDOWN_FILE.name
        self.roles_path = self.data_dir / ROLES_FILE.name
        if data_dir is None:
            for filename in (CONFIG_FILE, COOLDOWN_FILE, ROLES_FILE):
                migrate_legacy_data_file(self.data_dir, filename)
        self.pending_requests: dict[str, PendingRequest] = {}
        self.pending_by_player: dict[str, str] = {}
        self.server_names: dict[str, str] = {}
        self._file_lock = asyncio.Lock()
        self._active_quick_chats: set[str] = set()
        self._recent_quick_chats: dict[str, float] = {}
        self._listener_registered = False
        self._console_listener_registered = False
        self._ensure_persistent_tables()

    async def cog_load(self) -> None:
        """Attach to the bot's RCE object after all bot attributes are ready."""
        print(f"[dar] Persistent data directory: {self.data_dir}")
        print(f"[dar] Persistent database: {DB_PATH or 'JSON files only'}")
        if self.rce is None:
            self.rce = getattr(self.bot, "rce", None)
        self._register_rce_listener()
        if register_console_listener and not self._console_listener_registered:
            register_console_listener(self._on_console_message)
            self._console_listener_registered = True
            print("[dar] Registered with helpers.rcon console stream")

    # ---------- Durable persistence ----------

    def _ensure_persistent_tables(self) -> None:
        if not DB_PATH:
            return
        try:
            Path(str(DB_PATH)).expanduser().parent.mkdir(parents=True, exist_ok=True)
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                db.execute(
                    """
                    CREATE TABLE IF NOT EXISTS settings (
                        guild_id INTEGER NOT NULL,
                        key TEXT NOT NULL,
                        value TEXT NOT NULL,
                        PRIMARY KEY (guild_id, key)
                    )
                    """
                )
                db.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dar_service_settings (
                        guild_id TEXT NOT NULL,
                        server_id TEXT NOT NULL,
                        config_json TEXT NOT NULL,
                        updated_at INTEGER NOT NULL,
                        PRIMARY KEY (guild_id, server_id)
                    )
                    """
                )
                db.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dar_service_cooldowns (
                        server_id TEXT NOT NULL,
                        player_name TEXT NOT NULL,
                        vehicle_shortname TEXT NOT NULL,
                        last_used_ms INTEGER NOT NULL,
                        PRIMARY KEY (server_id, player_name, vehicle_shortname)
                    )
                    """
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[dar] Could not initialize persistent tables: {error}")

    def _db_config(self, guild_id: int | None, server_id: str) -> dict[str, Any] | None:
        if not DB_PATH:
            return None
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                row = db.execute(
                    """
                    SELECT value
                      FROM settings
                     WHERE guild_id=? AND key=?
                    """,
                    (int(guild_id or 0), f"dar_config:{server_id}"),
                ).fetchone()
            if not row:
                return None
            saved = json.loads(row[0])
            return normalize_config(saved)
        except (OSError, sqlite3.Error, TypeError, ValueError):
            return None

    def _db_save_config(
        self,
        guild_id: int | None,
        server_id: str,
        config: dict[str, Any],
    ) -> None:
        if not DB_PATH:
            return
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                db.execute(
                    """
                    INSERT INTO settings (guild_id, key, value)
                    VALUES (?, ?, ?)
                    ON CONFLICT(guild_id, key)
                    DO UPDATE SET value=excluded.value
                    """,
                    (
                        int(guild_id or 0),
                        f"dar_config:{server_id}",
                        json.dumps(normalize_config(config)),
                    ),
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[dar] Could not save settings to database: {error}")

    def _db_cooldown(
        self,
        server_id: str,
        player_name: str,
        shortname: str,
    ) -> float | None:
        if not DB_PATH:
            return None
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                row = db.execute(
                    """
                    SELECT last_used_ms
                      FROM dar_service_cooldowns
                     WHERE server_id=? AND player_name=? AND vehicle_shortname=?
                    """,
                    (norm(server_id), norm(player_name), norm(shortname)),
                ).fetchone()
            return float(row[0]) if row else None
        except (OSError, sqlite3.Error, TypeError, ValueError):
            return None

    def _db_save_cooldown(
        self,
        server_id: str,
        player_name: str,
        shortname: str,
        timestamp_ms: int,
    ) -> None:
        if not DB_PATH:
            return
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                db.execute(
                    """
                    INSERT INTO dar_service_cooldowns
                        (server_id, player_name, vehicle_shortname, last_used_ms)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(server_id, player_name, vehicle_shortname)
                    DO UPDATE SET last_used_ms=excluded.last_used_ms
                    """,
                    (
                        norm(server_id),
                        norm(player_name),
                        norm(shortname),
                        timestamp_ms,
                    ),
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[dar] Could not save cooldown to database: {error}")

    # ---------- JSON fallback and migration ----------

    def _read_json(self, path: Path, fallback: Any) -> Any:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                path.write_text(json.dumps(fallback, indent=2), encoding="utf-8")
            raw = path.read_text(encoding="utf-8").strip()
            return json.loads(raw) if raw else fallback
        except (OSError, ValueError, TypeError):
            return fallback

    def _write_json(self, path: Path, value: Any) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_text(json.dumps(value, indent=2), encoding="utf-8")
        temporary.replace(path)

    def get_config(self, guild_id: int | None, server_id: str) -> dict[str, Any]:
        database_config = self._db_config(guild_id, server_id)
        if database_config is not None:
            return database_config
        all_configs = self._read_json(self.config_path, {})
        guild_config = (
            all_configs.get(str(guild_id), {})
            if isinstance(all_configs, dict)
            else {}
        )
        if not isinstance(guild_config, dict):
            guild_config = {}
        config = normalize_config(guild_config.get(str(server_id), {}))
        if str(server_id) in guild_config:
            self._db_save_config(guild_id, server_id, config)
        return config

    def save_config(
        self, guild_id: int | None, server_id: str, config: dict[str, Any]
    ) -> dict[str, Any]:
        all_configs = self._read_json(self.config_path, {})
        if not isinstance(all_configs, dict):
            all_configs = {}
        all_configs.setdefault(str(guild_id), {})[str(server_id)] = normalize_config(config)
        normalized = all_configs[str(guild_id)][str(server_id)]
        self._write_json(self.config_path, all_configs)
        self._db_save_config(guild_id, server_id, normalized)
        return normalized

    def _cooldown_key(
        self, server_id: str, player_name: str, shortname: str = ""
    ) -> str:
        return f"{norm(server_id)}:{norm(player_name)}:{norm(shortname)}"

    def cooldown_remaining(
        self, server_id: str, player_name: str, config: dict[str, Any], shortname: str
    ) -> float:
        database_last = self._db_cooldown(server_id, player_name, shortname)
        if database_last is None:
            all_cooldowns = self._read_json(self.cooldown_path, {})
            last = float(
                all_cooldowns.get(
                    self._cooldown_key(server_id, player_name, shortname),
                    0,
                )
            )
            if last:
                self._db_save_cooldown(
                    server_id,
                    player_name,
                    shortname,
                    int(last),
                )
        else:
            last = database_last
        return max(
            0,
            last + config["cooldownMinutes"] * 60_000 - time.time() * 1000,
        )

    def set_cooldown(self, server_id: str, player_name: str, shortname: str) -> None:
        all_cooldowns = self._read_json(self.cooldown_path, {})
        if not isinstance(all_cooldowns, dict):
            all_cooldowns = {}
        timestamp_ms = int(time.time() * 1000)
        all_cooldowns[self._cooldown_key(server_id, player_name, shortname)] = timestamp_ms
        self._write_json(self.cooldown_path, all_cooldowns)
        self._db_save_cooldown(
            server_id,
            player_name,
            shortname,
            timestamp_ms,
        )

    # ---------- Discord configuration panel ----------

    async def is_owner(self, interaction: discord.Interaction) -> bool:
        if not interaction.guild or not interaction.user:
            return False
        if isinstance(interaction.user, discord.Member):
            if interaction.user.guild_permissions.administrator:
                return True
            if interaction.user.id == interaction.guild.owner_id:
                return True

        roles = self._read_json(self.roles_path, {})
        guild_roles = roles.get(str(interaction.guild.id), {}) if isinstance(roles, dict) else {}
        owner_role_id = (
            guild_roles.get("ownerRoleId")
            if isinstance(guild_roles, dict)
            else None
        ) or (roles.get("ownerRoleId") if isinstance(roles, dict) else None)
        if not owner_role_id or not isinstance(interaction.user, discord.Member):
            return False
        return any(role.id == int(owner_role_id) for role in interaction.user.roles)

    async def can_edit_panel(self, interaction: discord.Interaction, owner_id: int) -> bool:
        return interaction.user.id == owner_id or await self.is_owner(interaction)

    def build_config_embed(self, guild_id: int | None, server_id: str) -> discord.Embed:
        config = self.get_config(guild_id, server_id)
        enabled_count = sum(
            config["vehicles"][vehicle["shortname"]] for vehicle in VEHICLES
        )
        operational = config["enabled"] and enabled_count > 0
        master_status = "ENABLED" if config["enabled"] else "DISABLED"
        if operational:
            status = "READY FOR PLAYER REQUESTS"
        elif config["enabled"]:
            status = "NOT READY — NO VEHICLES ENABLED"
        else:
            status = "OFFLINE — PLAYER REQUESTS ARE REJECTED"

        lines = "\n".join(
            f"**{'Enabled' if config['vehicles'][v['shortname']] else 'Disabled'}:** "
            f"{v['label']} — `{v['shortname']}`"
            for v in VEHICLES
        )
        embed = discord.Embed(
            title=f"DAR — {master_status}",
            description=(
                f"## {status}\n"
                f"**Server:** {safe(self.server_display(server_id))}\n\n"
                + (
                    f"Players can use **Let's go!** in Rust and request one of the "
                    f"**{enabled_count} enabled vehicle(s)**."
                    if operational
                    else (
                        "The master switch is enabled, but DAR cannot serve players "
                        "until at least one vehicle is enabled."
                        if config["enabled"]
                        else "DAR is fully disabled. Players using **Let's go!** "
                        "will be told that Ride Service is unavailable."
                    )
                )
            ),
            color=discord.Color.red(),
            timestamp=discord.utils.utcnow(),
        )
        embed.add_field(name="Master Switch", value=f"**{master_status}**", inline=True)
        embed.add_field(
            name="Service Status", value=f"**{'ONLINE' if operational else 'OFFLINE'}**", inline=True
        )
        embed.add_field(
            name="Enabled Vehicles",
            value=f"**{enabled_count}/{len(VEHICLES)}**",
            inline=True,
        )
        embed.add_field(name="Vehicle Availability", value=lines, inline=False)
        embed.add_field(
            name="Cooldown",
            value=f"**{config['cooldownMinutes']} minute(s)** per player",
            inline=True,
        )
        embed.add_field(
            name="Spawn distance",
            value=f"About **{config['spawnRadius']}m** beside the player",
            inline=True,
        )
        embed.set_footer(
            text="The first button changes the master switch. Vehicle buttons control individual rides."
        )
        return embed

    @app_commands.command(name="dar-config", description="Configure Ride Service for a Rust server.")
    @app_commands.describe(server="Rust server to configure")
    async def dar_config(self, interaction: discord.Interaction, server: str) -> None:
        if not interaction.guild:
            await interaction.response.send_message("Use this in a server.", ephemeral=True)
            return
        if not await self.is_owner(interaction):
            await interaction.response.send_message("Owner/admin only.", ephemeral=True)
            return
        database_server = await self.get_database_server(interaction.guild.id, server)
        if _game_server_fetchone is not None and not database_server:
            await interaction.response.send_message(
                "Server not found in the Game Server Manager. Use `/game-server add` first.",
                ephemeral=True,
            )
            return
        if _game_server_fetchone is None and not any(
            item["identifier"] == server for item in self.list_servers()
        ):
            await interaction.response.send_message("Server not found.", ephemeral=True)
            return

        self.save_config(interaction.guild.id, server, self.get_config(interaction.guild.id, server))
        await interaction.response.send_message(
            embed=self.build_config_embed(interaction.guild.id, server),
            view=DARConfigView(self, interaction.guild.id, server, interaction.user.id),
            ephemeral=True,
        )

    @dar_config.autocomplete("server")
    async def dar_config_autocomplete(
        self, interaction: discord.Interaction, current: str
    ) -> list[app_commands.Choice[str]]:
        if interaction.guild and _game_server_fetchall is not None:
            try:
                rows = await _game_server_fetchall(
                    """
                    SELECT server_id, name, region
                      FROM game_servers
                     WHERE guild_id=? AND (name LIKE ? OR server_id LIKE ?)
                     ORDER BY name
                     LIMIT 25
                    """,
                    (interaction.guild.id, f"%{current}%", f"%{current}%"),
                )
                return [
                    app_commands.Choice(
                        name=safe(
                            f"{row['name']} ({row['region']})"
                            if row["region"]
                            else row["name"],
                            100,
                        ),
                        value=str(row["server_id"]),
                    )
                    for row in rows
                ]
            except Exception as error:
                print(f"[dar] Game Server Manager autocomplete failed: {error}")

        query = current.lower()
        return [
            app_commands.Choice(
                name=safe(item.get("displayName") or item["identifier"]),
                value=item["identifier"],
            )
            for item in self.list_servers()
            if query in safe(item.get("displayName") or item["identifier"]).lower()
        ][:25]

    async def get_database_server(
        self, guild_id: int, server_id: str
    ) -> Any | None:
        if _game_server_fetchone is None:
            return None
        try:
            row = await _game_server_fetchone(
                "SELECT * FROM game_servers WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            )
            if row:
                self.server_names[server_id] = str(row["name"])
            return row
        except Exception as error:
            print(f"[dar] Game Server Manager lookup failed: {error}")
            return None

    @app_commands.command(
        name="dar-link",
        description="Link a Game Server Manager server to Ride Service.",
    )
    @app_commands.describe(server="Configured server to use for Ride Service")
    async def dar_link(self, interaction: discord.Interaction, server: str) -> None:
        """Fallback link command for managers whose /game-server link lacks DAR."""
        if not interaction.guild:
            await interaction.response.send_message("Use this in a server.", ephemeral=True)
            return
        if not await self.is_owner(interaction):
            await interaction.response.send_message("Owner/admin only.", ephemeral=True)
            return
        if _game_server_fetchone is None or _game_server_execute is None:
            await interaction.response.send_message(
                "The Game Server Manager cog is not available.", ephemeral=True
            )
            return

        row = await self.get_database_server(interaction.guild.id, server)
        if not row:
            await interaction.response.send_message(
                "That server is not configured in `/game-server add`.",
                ephemeral=True,
            )
            return

        try:
            await _game_server_execute(
                """
                INSERT INTO guild_event_servers (guild_id, event_type, server_name)
                VALUES (?, 'dar', ?)
                ON CONFLICT(guild_id, event_type)
                DO UPDATE SET server_name=excluded.server_name
                """,
                (interaction.guild.id, row["name"]),
            )
        except Exception as error:
            await interaction.response.send_message(
                f"Could not link the server: `{safe(error, 300)}`",
                ephemeral=True,
            )
            return

        await interaction.response.send_message(
            f"Ride Service is now linked to **{row['name']}**. "
            "DAR RCON commands will use this server.",
            ephemeral=True,
        )

    @dar_link.autocomplete("server")
    async def dar_link_autocomplete(
        self, interaction: discord.Interaction, current: str
    ) -> list[app_commands.Choice[str]]:
        if not interaction.guild or _game_server_fetchall is None:
            return []
        try:
            rows = await _game_server_fetchall(
                """
                SELECT server_id, name, region
                  FROM game_servers
                 WHERE guild_id=? AND (name LIKE ? OR server_id LIKE ?)
                 ORDER BY name
                 LIMIT 25
                """,
                (interaction.guild.id, f"%{current}%", f"%{current}%"),
            )
            return [
                app_commands.Choice(
                    name=safe(
                        f"{row['name']} ({row['region']})"
                        if row["region"]
                        else row["name"],
                        100,
                    ),
                    value=str(row["server_id"]),
                )
                for row in rows
            ]
        except Exception:
            return []

    # ---------- RCE adapter and game logic ----------

    def _register_rce_listener(self) -> None:
        if self._listener_registered or not self.rce:
            return

        callback = self._rce_callback
        try:
            if hasattr(self.rce, "on_quick_chat"):
                self.rce.on_quick_chat(callback)
                self._listener_registered = True
                return
            if hasattr(self.rce, "add_listener"):
                self.rce.add_listener("QuickChat", callback)
                self._listener_registered = True
                return
            if hasattr(self.rce, "on"):
                try:
                    self.rce.on("QuickChat", callback)
                    self._listener_registered = True
                    return
                except TypeError:
                    decorator = self.rce.on("QuickChat")
                    decorator(callback)
                    self._listener_registered = True
                    return
        except Exception as error:
            print(f"[dar] Could not register QuickChat listener: {error}")
            return

        print("[dar] RCE emitter unavailable; Let's go! trigger is disabled.")

    @commands.Cog.listener()
    async def on_quick_chat(self, payload: Any, *extra: Any) -> None:
        """Also accept QuickChat when the RCE layer dispatches through the bot."""
        await self._rce_callback(payload, *extra)

    @staticmethod
    def _find_quick_chat_token(value: Any) -> str | None:
        """Find a QuickChat token in nested JSON or a raw console string."""
        if isinstance(value, dict):
            for nested in value.values():
                found = DialARide._find_quick_chat_token(nested)
                if found:
                    return found
            return None
        if isinstance(value, (list, tuple)):
            for nested in value:
                found = DialARide._find_quick_chat_token(nested)
                if found:
                    return found
            return None

        text = str(value or "")
        token = re.search(
            r"d11_quick_chat_(?:orders|responses)_slot_[0-9]+",
            text,
            re.IGNORECASE,
        )
        if token:
            return token.group(0)

        # Some console/RCON implementations emit the localized quick-chat
        # text rather than its internal token.
        lowered = norm(text)
        if "let's go" in lowered or "lets go" in lowered:
            return TRIGGER
        for bind in GAME_VEHICLE_BINDS:
            aliases = {
                "OK": ("OK", "Okay"),
                "Hurry up!": ("Hurry up", "Hurry up!"),
                "Let's go!": ("Let's go", "Lets go", "Let’s go"),
            }.get(bind["label"], (bind["label"],))
            if any(
                re.search(rf"\b{re.escape(alias.rstrip('!'))}\b", text, re.IGNORECASE)
                for alias in aliases
            ):
                return bind["value"]
        return None

    @staticmethod
    def _find_server_identifier(value: Any) -> str | None:
        """Extract a server identifier from the common RCE event shapes."""
        if isinstance(value, dict):
            # These are the fields used by the RCE adapters seen in the wild.
            for key in (
                "serverId",
                "server_id",
                "_server_id",
                "serverIdentifier",
                "serverIdentifierId",
            ):
                candidate = value.get(key)
                if candidate is not None and str(candidate).strip():
                    return str(candidate).strip()

            for key in ("server", "Server"):
                nested = value.get(key)
                if isinstance(nested, str) and nested.strip():
                    return nested.strip()
                if isinstance(nested, (dict, list, tuple)):
                    found = DialARide._find_server_identifier(nested)
                    if found:
                        return found

            for key, nested in value.items():
                if str(key).lower() in {"player", "players", "message"}:
                    continue
                found = DialARide._find_server_identifier(nested)
                if found:
                    return found

            # A server object commonly uses identifier or id.  Do this after
            # looking for a nested ``server`` so an event wrapper's own id is
            # not selected instead of its actual server id.
            for key in ("identifier", "id"):
                candidate = value.get(key)
                if candidate is not None and str(candidate).strip():
                    return str(candidate).strip()

        elif isinstance(value, (list, tuple)):
            for nested in value:
                found = DialARide._find_server_identifier(nested)
                if found:
                    return found
        return None

    @staticmethod
    def _find_player_in_payload(value: Any) -> str | None:
        """Extract a player name from common RCON/console JSON shapes."""
        if isinstance(value, dict):
            preferred = (
                "playerName",
                "player_name",
                "username",
                "userName",
                "Username",
                "displayName",
                "DisplayName",
                "ign",
                "sender",
                "author",
            )
            for key in preferred:
                candidate = value.get(key)
                if isinstance(candidate, str) and candidate.strip():
                    return candidate.strip()

            player = value.get("player")
            if isinstance(player, str) and player.strip():
                return player.strip()
            if isinstance(player, (dict, list, tuple)):
                found = DialARide._find_player_in_payload(player)
                if found:
                    return found

            # Only use a top-level name after checking the explicit player
            # object.  This prevents a server's ``name`` from being mistaken
            # for the player when the event omits playerName.
            candidate = value.get("name")
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip()

            for key, nested in value.items():
                if str(key).lower() in {"server", "message"}:
                    continue
                found = DialARide._find_player_in_payload(nested)
                if found:
                    return found
            return None

        if isinstance(value, (list, tuple)):
            for nested in value:
                found = DialARide._find_player_in_payload(nested)
                if found:
                    return found
            return None
        return None

    @staticmethod
    def _parse_console_quick_chat(
        server_id: str, raw_message: Any
    ) -> dict[str, Any] | None:
        """
        Convert the console stream's raw line into the payload expected by
        handle_quick_chat().

        logs.py normally passes the RCON Message field as a string.  Depending
        on the server bridge, that string may itself contain JSON, so decode
        one or more layers before falling back to text patterns.
        """
        raw_text = str(raw_message or "")
        values: list[Any] = [raw_message, raw_text]
        for candidate in (raw_text,):
            try:
                decoded = json.loads(candidate)
                values.insert(0, decoded)
                if isinstance(decoded, dict) and isinstance(decoded.get("Message"), str):
                    try:
                        values.insert(0, json.loads(decoded["Message"]))
                    except (TypeError, ValueError):
                        pass
            except (TypeError, ValueError):
                pass

        token = None
        player_name = None
        for value in values:
            token = token or DialARide._find_quick_chat_token(value)
            player_name = player_name or DialARide._find_player_in_payload(value)

        if not player_name:
            player_match = re.search(
                r"(?:player(?:name)?|username|display_?name|ign|sender|from)"
                r"\s*[:=]\s*[\"']?([^,\"'\]}]+)",
                raw_text,
                re.IGNORECASE,
            )
            if player_match:
                player_name = player_match.group(1).strip()

        if not player_name:
            token_match = re.search(
                r"(?:chat|quick.?chat)?\s*[:\]]?\s*([^:\n]{1,80})\s*[:|]\s*"
                r"d11_quick_chat_",
                raw_text,
                re.IGNORECASE,
            )
            if token_match:
                player_name = token_match.group(1).strip(" []()")

        if not token:
            return None
        if not player_name:
            if token:
                print(
                    f"[dar] QuickChat token found without player name; "
                    f"raw console line: {raw_text[:500]}"
                )
            return {
                "server": {"identifier": str(server_id)},
                "player": {},
                "playerName": "",
                "message": token,
            }
        return {
            "server": {"identifier": str(server_id)},
            "player": {"name": player_name},
            "playerName": player_name,
            "message": token,
        }

    async def _on_console_message(
        self, guild_id: str, server_id: str, message: Any
    ) -> None:
        if any(
            request.server_id == str(server_id)
            and time.time() <= request.expires_at
            for request in self.pending_requests.values()
        ):
            print(
                f"[dar] Pending-request console line "
                f"(server={server_id}): {str(message)[:1000]}"
            )
        payload = self._parse_console_quick_chat(str(server_id), message)
        if not payload:
            lowered = str(message or "").lower()
            if any(marker in lowered for marker in ("quick", "chat", "d11_quick")):
                print(f"[dar] QuickChat-like line not parsed: {str(message)[:500]}")
            return
        if not payload.get("playerName"):
            candidates = [
                request
                for request in self.pending_requests.values()
                if request.server_id == str(server_id)
                and time.time() <= request.expires_at
            ]
            if len(candidates) == 1:
                payload["playerName"] = candidates[0].player_name
                payload["player"] = {"name": candidates[0].player_name}
            else:
                print(
                    f"[dar] Cannot associate player-less QuickChat line on "
                    f"server {server_id}: {str(message)[:500]}"
                )
                return
        payload["_guild_id"] = str(guild_id)
        print(
            f"[dar] QuickChat detected: server={server_id} "
            f"player={payload['playerName']} message={payload['message']}"
        )
        await self.handle_quick_chat(payload)

    async def _rce_callback(self, *args: Any, **kwargs: Any) -> None:
        """Accept callbacks from both one-argument and multi-argument emitters.

        Some RCE clients call listeners with ``(event_name, payload)`` or
        ``(server, payload)`` instead of just ``payload``.  The old callback
        accepted one positional argument, so those clients raised a
        TypeError before DAR ever saw the quick-chat event.
        """
        payload: Any = kwargs.get("payload") or kwargs.get("event") or kwargs
        dict_args = [item for item in args if isinstance(item, (dict, list, tuple))]
        if dict_args:
            payload = next(
                (
                    item
                    for item in reversed(dict_args)
                    if self._find_quick_chat_token(item)
                ),
                dict_args[-1],
            )
            # Some emitters call listeners as (server_id, payload). Preserve
            # that server id when the payload itself does not include it.
            if (
                isinstance(payload, dict)
                and not self._find_server_identifier(payload)
                and args
                and isinstance(args[0], str)
                and args[0].lower() not in {"quickchat", "quick_chat", "chat"}
            ):
                payload = dict(payload)
                payload["_server_id"] = args[0]
        elif args:
            payload = args[-1]
        try:
            await self.handle_quick_chat(payload)
        except Exception as error:
            print(f"[dar] QuickChat error: {error}")

    async def send_rce_command(self, server_id: str, command: str) -> Any:
        sender = (
            getattr(self.rce, "send_command", None)
            or getattr(self.rce, "send_rcon_command", None)
            or getattr(self.rce, "execute_command", None)
            or getattr(self.bot, "send_command", None)
        )
        if not sender:
            raise RuntimeError("RCE send_command is unavailable")
        try:
            return await _resolve(sender(server_id, command))
        except TypeError:
            # A few RCE wrappers use command-first or keyword arguments.
            try:
                return await _resolve(sender(command, server_id))
            except TypeError:
                return await _resolve(sender(command=command, server_id=server_id))

    async def send_dar_command(
        self, guild_id: int | None, server_id: str, command: str
    ) -> Any:
        """
        Send through the Game Server Manager link when available.

        This is the important difference from the first version: DAR no longer
        depends on an unrelated ``rce.list_servers()`` registry.  The linked
        game's host, port, and password come from game_servers.py/db.py.
        """
        if guild_id is not None and _send_guild_rcon is not None:
            try:
                return await _resolve(_send_guild_rcon(guild_id, "dar", command))
            except Exception as manager_error:
                # The manager helper may exist even when this server has not
                # been linked with /dar-link.  Do not silently lose the
                # request when the RCE adapter can address the server directly.
                print(
                    f"[dar] Linked DAR RCON failed for server {server_id}; "
                    f"trying direct RCE: {manager_error}"
                )
                try:
                    return await self.send_rce_command(server_id, command)
                except Exception:
                    raise manager_error
        return await self.send_rce_command(server_id, command)

    def list_servers(self) -> list[dict[str, str]]:
        provider = getattr(self.rce, "list_servers", None) or getattr(self.bot, "list_servers", None)
        if not provider:
            return []
        try:
            result = provider()
            if inspect.isawaitable(result):
                return []
        except Exception:
            return []
        normalized = []
        for item in result or []:
            if isinstance(item, dict):
                identifier = str(item.get("identifier") or item.get("id") or "").strip()
                display_name = str(item.get("displayName") or item.get("name") or identifier)
            else:
                identifier = str(getattr(item, "identifier", getattr(item, "id", ""))).strip()
                display_name = str(getattr(item, "displayName", getattr(item, "name", identifier)))
            if identifier:
                normalized.append({"identifier": identifier, "displayName": display_name})
        return normalized

    def server_display(self, server_id: str) -> str:
        if server_id in self.server_names:
            return safe(self.server_names[server_id])
        return safe(next(
            (item["displayName"] for item in self.list_servers() if item["identifier"] == server_id),
            server_id,
        ))

    async def send_game_message(
        self, server_id: str, text: str, guild_id: int | None = None
    ) -> Any:
        # Discord Markdown is useful in Discord logs but Rust chat renders
        # the asterisks literally.  Use the same Rust Console command as the
        # working kits cog; plain `say` is not reliably delivered by the
        # Rust Console Edition RCON bridge.
        game_text = (
            str(text or "")
            .replace("*", "")
            .replace("\r", " ")
            .replace("\n", " ")
        )
        # The original converter emitted `<#RRGGBB>`, but Rust's Unity rich
        # text parser requires `<color=#RRGGBB>`.
        game_text = re.sub(
            r"<#([0-9a-fA-F]{6})>",
            r"<color=#\1>",
            game_text,
        )
        command = f'global.say "{escape_quotes(game_text)}"'
        try:
            if guild_id is None:
                target = self.find_target(server_id)
                guild_id = target.get("guild_id")
            return await self.send_dar_command(guild_id, server_id, command)
        except Exception as error:
            print(f"[dar] Could not send in-game message: {error}")
            return False

    async def send_selection_message(
        self,
        server_id: str,
        text: str,
        guild_id: int | None = None,
    ) -> Any:
        """Wait out Rust/RCE chat throttling before answering a ride choice."""
        await asyncio.sleep(SELECTION_RESPONSE_DELAY_SECONDS)
        return await self.send_game_message(server_id, text, guild_id=guild_id)

    async def log_dar(
        self,
        guild_id: int | None,
        server_id: str,
        title: str,
        description: str,
        fields: list[dict[str, Any]] | None = None,
    ) -> None:
        """Forward a DAR log to the host bot when it provides that hook."""
        hook = getattr(self.bot, "send_configured_log", None)
        if not hook or guild_id is None:
            return
        embed = discord.Embed(
            title=f"DAR — {title}",
            description=description,
            color=discord.Color.red(),
            timestamp=discord.utils.utcnow(),
        )
        for field in fields or []:
            embed.add_field(
                name=str(field.get("name", "Details")),
                value=str(field.get("value", "Unknown")),
                inline=bool(field.get("inline", False)),
            )
        try:
            await _resolve(hook(guild_id, server_id, "dar", {"embeds": [embed]}))
        except Exception:
            # Logging must never prevent a ride from being delivered.
            pass

    def player_name_from_payload(self, payload: dict[str, Any]) -> str:
        player = payload.get("player") if isinstance(payload.get("player"), dict) else {}
        return safe(
            player.get("ign")
            or player.get("name")
            or payload.get("ign")
            or payload.get("playerName"),
            80,
        )

    @staticmethod
    def parse_position(value: Any) -> Optional[dict[str, float]]:
        if isinstance(value, dict):
            direct = [
                value.get("x", value.get("X")),
                value.get("y", value.get("Y")),
                value.get("z", value.get("Z")),
            ]
            if all(item is not None for item in direct):
                try:
                    x, y, z = (float(item) for item in direct)
                    if all(math.isfinite(item) for item in (x, y, z)):
                        return {"x": x, "y": y, "z": z}
                except (TypeError, ValueError):
                    pass

            # RCON providers often wrap printpos in Message/data/output.
            nested_keys = (
                "Message",
                "message",
                "output",
                "response",
                "body",
                "data",
                "result",
            )
            nested_values = [
                value[key] for key in nested_keys if key in value
            ] + list(value.values())
            for nested in nested_values:
                parsed = DialARide.parse_position(nested)
                if parsed:
                    return parsed
            return None

        if isinstance(value, (list, tuple)):
            if len(value) >= 3:
                try:
                    x, y, z = (float(item) for item in value[:3])
                    if all(math.isfinite(item) for item in (x, y, z)):
                        return {"x": x, "y": y, "z": z}
                except (TypeError, ValueError):
                    pass
            for nested in value:
                parsed = DialARide.parse_position(nested)
                if parsed:
                    return parsed
            return None

        text = str(value or "")
        match = re.search(
            r"\(?\s*(-?\d+(?:\.\d+)?)\s*,\s*"
            r"(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)?",
            text,
        )
        if match:
            values = match.groups()
        else:
            labeled = re.search(
                r"\bx\s*[:=]\s*(-?\d+(?:\.\d+)?)"
                r".*?\by\s*[:=]\s*(-?\d+(?:\.\d+)?)"
                r".*?\bz\s*[:=]\s*(-?\d+(?:\.\d+)?)",
                text,
                re.IGNORECASE,
            )
            if not labeled:
                return None
            values = labeled.groups()
        try:
            x, y, z = (float(item) for item in values)
        except (TypeError, ValueError):
            return None
        return (
            {"x": x, "y": y, "z": z}
            if all(math.isfinite(item) for item in (x, y, z))
            else None
        )

    @staticmethod
    def offset_position(position: dict[str, float], radius: float) -> dict[str, float]:
        angle = random.random() * math.pi * 2
        distance = max(4, float(radius or 6))
        return {
            "x": position["x"] + math.cos(angle) * distance,
            "y": position["y"] + 0.5,
            "z": position["z"] + math.sin(angle) * distance,
        }

    def find_target(self, server_id: str) -> dict[str, Any]:
        all_configs = self._read_json(self.config_path, {})
        configured_by_guild: dict[str, Any] = {}
        if isinstance(all_configs, dict):
            for guild_id, guild_config in all_configs.items():
                if isinstance(guild_config, dict) and server_id in guild_config:
                    configured_by_guild[str(guild_id)] = guild_config[server_id]

        # After the database migration, the JSON file may not exist on a
        # deployment's next boot.  Read the same server configuration from the
        # shared settings table so event routing still works.
        if DB_PATH:
            try:
                with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                    rows = db.execute(
                        """
                        SELECT guild_id, value
                          FROM settings
                         WHERE key=?
                        """,
                        (f"dar_config:{server_id}",),
                    ).fetchall()
                for guild_id, value in rows:
                    try:
                        configured_by_guild[str(guild_id)] = json.loads(value)
                    except (TypeError, ValueError):
                        continue
            except (OSError, sqlite3.Error):
                pass

        configured = list(configured_by_guild.items())
        if not configured:
            return {"reason": "not-configured"}
        for guild_id, saved in configured:
            config = normalize_config(saved)
            if config["enabled"] and any(config["vehicles"].values()):
                return {"guild_id": self._guild_id_value(guild_id), "config": config}
        return {
            "reason": "disabled",
            "guild_id": self._guild_id_value(configured[0][0]),
        }

    def configured_server_ids(self) -> list[str]:
        """Return configured server IDs for single-server event fallbacks."""
        all_configs = self._read_json(self.config_path, {})
        found: list[str] = []
        if isinstance(all_configs, dict):
            for guild_config in all_configs.values():
                if not isinstance(guild_config, dict):
                    continue
                for server_id in guild_config:
                    if str(server_id) not in found:
                        found.append(str(server_id))

        if DB_PATH:
            try:
                with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                    rows = db.execute(
                        """
                        SELECT key
                          FROM settings
                         WHERE key LIKE 'dar_config:%'
                        """
                    ).fetchall()
                prefix = "dar_config:"
                for (key,) in rows:
                    server_id = str(key)[len(prefix):]
                    if server_id and server_id not in found:
                        found.append(server_id)
            except (OSError, sqlite3.Error):
                pass
        return found

    @staticmethod
    def _guild_id_value(value: Any) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def vehicle(shortname: str) -> Optional[dict[str, str]]:
        return next((v for v in VEHICLES if v["shortname"] == shortname), None)

    @staticmethod
    def format_dar_text(text: str) -> str:
        return str(text or "").replace("[DAR]", "<b><#FF0000>[RIDE]</color></b>")

    @staticmethod
    def format_vehicle(text: str) -> str:
        return f"<b><#00FF00>{text}</color></b>"

    def enabled_vehicles(self, config: dict[str, Any]) -> list[dict[str, str]]:
        return [v for v in VEHICLES if config["vehicles"][v["shortname"]]]

    def game_vehicle_for_quick_chat(self, value: Any) -> Optional[dict[str, str]]:
        for bind in GAME_VEHICLE_BINDS:
            if quick_chat_matches(value, bind["value"]) or norm(value).rstrip("!") == norm(bind["label"]).rstrip("!"):
                return dict(bind)
        return None

    def game_prompt_text(self, request: PendingRequest) -> str:
        enabled = {vehicle["shortname"] for vehicle in request.vehicles}
        choices: list[str] = []
        for bind in GAME_VEHICLE_BINDS:
            if bind["shortname"] not in enabled:
                continue
            vehicle = self.vehicle(bind["shortname"])
            if not vehicle:
                continue
            choices.append(
                f"{bind['label']}={self.format_vehicle(vehicle['label'])}"
            )
        return f"{self.format_dar_text('[DAR] Choose a ride:')} {' | '.join(choices)}"

    async def spawn_vehicle(
        self, request: PendingRequest, shortname: str
    ) -> dict[str, Any]:
        vehicle = self.vehicle(shortname)
        if not vehicle or shortname not in {v["shortname"] for v in request.vehicles}:
            return {"ok": False, "reason": "That vehicle is not enabled."}

        position = None
        response: Any = ""
        for attempt in range(3):
            try:
                response = await self.send_dar_command(
                    request.guild_id,
                    request.server_id,
                    f'printpos "{escape_quotes(request.player_name)}"',
                )
            except Exception as error:
                response = str(error)
            position = self.parse_position(response)
            if position:
                break
            if attempt < 2:
                # Some RCON bridges return the command acknowledgement before
                # the printpos payload is available.
                await asyncio.sleep(0.35)
        if not position:
            return {
                "ok": False,
                "reason": "I could not read your current in-game position. Make sure you are online.",
            }

        spawn = self.offset_position(position, request.spawn_radius)
        # Rust Console Edition's entity.spawn parser expects the position as
        # comma-separated coordinates (for example 120.5,42,-88.1).  The
        # parenthesized form used by the first DAR version is silently ignored
        # by some servers.
        spawn_position = ",".join(
            format_coord(spawn[axis]) for axis in ("x", "y", "z")
        )
        command = (
            f"entity.spawn {vehicle['shortname']} "
            f"{spawn_position}"
        )
        try:
            response = await self.send_dar_command(
                request.guild_id,
                request.server_id,
                command,
            )
        except Exception as error:
            response = str(error)
        response_text = str(response or "")
        failed = bool(re.search(r"error|failed|unknown|invalid|exception|not found", response_text, re.I))

        # Dedicated Rust servers use entity.spawn, while some RCE builds
        # expose the equivalent as entity.spawnat.  Only try the alternate
        # command after an explicit failure so a successful spawn is never
        # duplicated.
        if failed:
            fallback_command = f"entity.spawnat {vehicle['shortname']} {spawn_position}"
            try:
                fallback_response = await self.send_dar_command(
                    request.guild_id,
                    request.server_id,
                    fallback_command,
                )
            except Exception as error:
                fallback_response = str(error)
            fallback_text = str(fallback_response or "")
            fallback_failed = bool(
                re.search(
                    r"error|failed|unknown|invalid|exception|not found",
                    fallback_text,
                    re.I,
                )
            )
            if not fallback_failed:
                command = fallback_command
                response_text = fallback_text
                failed = False

        return {
            "ok": not failed,
            "vehicle": vehicle,
            "command": command,
            "position": spawn,
            "reason": response_text[:300] if failed and response_text else (
                "The vehicle spawn command failed." if failed else "Vehicle spawned."
            ),
        }

    async def finish_game_selection(
        self, request: PendingRequest, shortname: str
    ) -> dict[str, Any]:
        if request.resolving:
            return {"ok": False, "reason": "A vehicle is already being spawned."}
        if shortname not in {v["shortname"] for v in request.vehicles}:
            await self.send_selection_message(
                request.server_id,
                f"{self.format_dar_text('[DAR]')} That vehicle is disabled. Choose one of the options I listed.",
                guild_id=request.guild_id,
            )
            return {"ok": False, "reason": "That vehicle is disabled.", "keep_pending": True}

        request.resolving = True
        config = self.get_config(request.guild_id, request.server_id)
        remaining = self.cooldown_remaining(
            request.server_id, request.player_name, config, shortname
        )
        player_key = self._cooldown_key(request.server_id, request.player_name)
        if remaining > 0:
            self.pending_requests.pop(request.token, None)
            self.pending_by_player.pop(player_key, None)
            label = self.vehicle(shortname)["label"]
            await self.log_dar(
                request.guild_id,
                request.server_id,
                "Cooldown",
                f"**{safe(request.player_name)}** selected **{safe(label)}** while "
                f"**{format_duration(remaining)}** remained on cooldown for that vehicle.",
            )
            await self.send_selection_message(
                request.server_id,
                self.format_dar_text(f"[DAR] {label} is on cooldown for {format_duration(remaining)}."),
                guild_id=request.guild_id,
            )
            return {
                "ok": False,
                "reason": f"You must wait {format_duration(remaining)}.",
            }

        result = await self.spawn_vehicle(request, shortname)
        self.pending_requests.pop(request.token, None)
        self.pending_by_player.pop(player_key, None)
        if not result["ok"]:
            await self.log_dar(
                request.guild_id,
                request.server_id,
                "Spawn Failed",
                f"**{safe(request.player_name)}** selected **{safe(self.vehicle(shortname)['label'])}**, "
                "but the vehicle could not be spawned.",
                [{"name": "Reason", "value": safe(result["reason"], 300)}],
            )
            await self.send_selection_message(
                request.server_id,
                f"{self.format_dar_text('[DAR]')} Vehicle spawn failed for "
                f"<b><#FF0000>{request.player_name}</color></b>: {result['reason']}",
                guild_id=request.guild_id,
            )
            return result

        # Horses do not have an inventory fuel slot.  Every other ride gets
        # the normal 150 low-grade fuel reward.
        is_horse = shortname == "testridablehorse"
        fuel_command = ""
        fuel_response: Any = ""
        fuel_failed = False
        if not is_horse:
            fuel_command = (
                f'inventory.giveto "{escape_quotes(request.player_name)}" '
                "lowgradefuel 150"
            )
            try:
                fuel_response = await self.send_dar_command(
                    request.guild_id,
                    request.server_id,
                    fuel_command,
                )
            except Exception as error:
                fuel_response = str(error)
            fuel_failed = bool(re.search(
                r"error|failed|unknown|invalid|exception|not found|no player",
                str(fuel_response or ""),
                re.I,
            ))

        self.set_cooldown(request.server_id, request.player_name, shortname)
        await self._send_entity_spawn_log({
            "serverId": request.server_id,
            "serverName": request.server_name,
            "username": request.player_name,
            "entity": result["vehicle"]["shortname"],
            "quantity": 1,
            "source": "Ride Service",
            "command": result["command"],
            "success": True,
        })
        await self.log_dar(
            request.guild_id,
            request.server_id,
            "Vehicle Spawned",
            f"**{safe(request.player_name)}** received a **{result['vehicle']['label']}**.",
            [
                {"name": "Command", "value": f"`{result['command']}`"},
                {
                    "name": "DAR reward",
                    "value": (
                        "No low-grade fuel (rideable horses do not use fuel)"
                        if is_horse
                        else (
                        f"150 low-grade fuel failed to grant\n`{fuel_command}`"
                        if fuel_failed
                        else "150 low-grade fuel"
                        )
                    ),
                },
            ],
        )
        if is_horse:
            reward_message = ""
        elif fuel_failed:
            reward_message = " The 150 low-grade fuel reward could not be granted."
        else:
            reward_message = " They received 150 low-grade fuel."
        vehicle_label = safe(result["vehicle"]["label"])
        cooldown_notice = (
            "No cooldown applies."
            if config["cooldownMinutes"] <= 0
            else (
                f"{self.format_vehicle(vehicle_label)} cooldown started: "
                f"{format_duration(config['cooldownMinutes'] * 60_000)}."
            )
        )
        await self.send_selection_message(
            request.server_id,
            f"{self.format_dar_text('[DAR]')} "
            f"<b><#FF0000>{safe(request.player_name)}</color></b> has spawned "
            f"{self.format_vehicle(vehicle_label)} at their location."
            f"{reward_message} {cooldown_notice}",
            guild_id=request.guild_id,
        )
        return result

    def _quick_chat_identity(self, payload: Any) -> str | None:
        """Identify one quick-chat message across RCE and console listeners."""
        if not isinstance(payload, (dict, list, tuple)):
            return None
        server_id = self._find_server_identifier(payload) or ""
        if not server_id:
            configured_servers = self.configured_server_ids()
            if len(configured_servers) == 1:
                server_id = configured_servers[0]
        if not server_id:
            return None

        player_name = (
            self.player_name_from_payload(payload)
            if isinstance(payload, dict)
            else safe(self._find_player_in_payload(payload), 80)
        )
        if not player_name or player_name == "Unknown":
            player_name = safe(self._find_player_in_payload(payload), 80)
        token = self._find_quick_chat_token(payload)
        if not player_name or player_name == "Unknown" or not token:
            return None
        return f"{self._cooldown_key(server_id, player_name)}:{norm(token)}"

    async def handle_quick_chat(self, payload: Any) -> None:
        identity = self._quick_chat_identity(payload)
        if identity is not None:
            now = time.monotonic()
            for key, timestamp in list(self._recent_quick_chats.items()):
                if now - timestamp > 10:
                    self._recent_quick_chats.pop(key, None)
            if (
                identity in self._active_quick_chats
                or now - self._recent_quick_chats.get(identity, 0) < 4
            ):
                print(f"[dar] Ignoring duplicate QuickChat event: {identity}")
                return
            self._active_quick_chats.add(identity)
            self._recent_quick_chats[identity] = now
            try:
                await self._handle_quick_chat(payload)
            finally:
                self._active_quick_chats.discard(identity)
            return
        await self._handle_quick_chat(payload)

    async def _handle_quick_chat(self, payload: Any) -> None:
        if not isinstance(payload, (dict, list, tuple)):
            return

        # Event wrappers vary between RCE clients (for example
        # {"data": {...}}).  The token/player/server helpers intentionally
        # search nested data, while preserving the original payload for
        # backwards compatibility.
        server_id = self._find_server_identifier(payload) or ""
        server_id = str(server_id).strip()
        if not server_id:
            configured_servers = self.configured_server_ids()
            if len(configured_servers) == 1:
                server_id = configured_servers[0]
                print(
                    f"[dar] QuickChat event had no server id; using the only "
                    f"configured server {server_id}"
                )
        player_name = (
            self.player_name_from_payload(payload)
            if isinstance(payload, dict)
            else "Unknown"
        )
        if player_name == "Unknown":
            player_name = safe(self._find_player_in_payload(payload), 80)
        quick_chat_token = self._find_quick_chat_token(payload)
        game_vehicle = self.game_vehicle_for_quick_chat(quick_chat_token)

        # Some RCE QuickChat selection events omit the player and/or server
        # identifier even though the vehicle choice is present. Resolve those
        # fields from the one active DAR request before rejecting the payload.
        pending = None
        if game_vehicle:
            candidates = [
                request
                for request in self.pending_requests.values()
                if time.time() <= request.expires_at
                and (not server_id or request.server_id == server_id)
            ]
            if len(candidates) == 1:
                pending = candidates[0]
                server_id = server_id or pending.server_id
                if not player_name or player_name == "Unknown":
                    player_name = pending.player_name

        if not server_id or not player_name or player_name == "Unknown":
            return

        player_key = self._cooldown_key(server_id, player_name)
        pending_token = self.pending_by_player.get(player_key)
        pending = self.pending_requests.get(pending_token) if pending_token else pending

        # Some RCON bridges format the same player's name differently between
        # the trigger line and the response line. If there is exactly one
        # active request on this server, associate the selection with it.
        if game_vehicle and pending is None:
            candidates = [
                request
                for request in self.pending_requests.values()
                if request.server_id == server_id
                and time.time() <= request.expires_at
            ]
            if len(candidates) == 1:
                pending = candidates[0]

        if pending and game_vehicle:
            if time.time() > pending.expires_at:
                self.pending_requests.pop(pending.token, None)
                self.pending_by_player.pop(player_key, None)
                await self.send_game_message(
                    server_id,
                    f"{self.format_dar_text('[DAR]')} Your vehicle selection expired. Use Let's go! again.",
                )
                return
            await self.finish_game_selection(pending, game_vehicle["shortname"])
            return

        if not quick_chat_matches(quick_chat_token, TRIGGER):
            return

        target = self.find_target(server_id)
        if target.get("reason") == "not-configured":
            return
        if target.get("reason") == "disabled":
            await self.log_dar(
                target.get("guild_id"),
                server_id,
                "Disabled",
                f"**{safe(player_name)}** used **Let's go!**, but DAR is disabled.",
            )
            await self.send_game_message(
                server_id,
                self.format_dar_text("[DAR] Ride Service is currently disabled."),
            )
            return

        config = target["config"]
        # Keep cooldown vehicles in the prompt so selecting one produces its
        # exact remaining time.  Previously they were removed from the list,
        # making the cooldown message unreachable for individual rides.
        vehicles = self.enabled_vehicles(config)
        available_vehicles = [
            vehicle
            for vehicle in vehicles
            if self.cooldown_remaining(
                server_id, player_name, config, vehicle["shortname"]
            ) == 0
        ]
        if not available_vehicles:
            cooldowns = [
                (
                    vehicle["label"],
                    format_duration(
                        self.cooldown_remaining(
                            server_id,
                            player_name,
                            config,
                            vehicle["shortname"],
                        )
                    ),
                )
                for vehicle in vehicles
            ]
            cooldown_text = " | ".join(
                f"{label}: {remaining}" for label, remaining in cooldowns
            )
            await self.log_dar(
                target["guild_id"],
                server_id,
                "Cooldown",
                f"**{safe(player_name)}** requested a ride while all of their vehicle "
                "cooldowns were still active.",
            )
            await self.send_game_message(
                server_id,
                self.format_dar_text(
                    f"[DAR] All rides are on cooldown. {cooldown_text}"
                ),
            )
            return

        if player_key in self.pending_by_player:
            await self.log_dar(
                target["guild_id"],
                server_id,
                "Already Pending",
                f"**{safe(player_name)}** already has an active vehicle-selection prompt.",
            )
            await self.send_game_message(
                server_id,
                f"{self.format_dar_text('[DAR]')} <b><#FF0000>{player_name}</color></b>, "
                "choose a vehicle using the quick-chat choices I listed.",
            )
            return

        token = f"{time.time_ns():x}{random.randrange(16**6):06x}"
        request = PendingRequest(
            token=token,
            guild_id=target["guild_id"],
            server_id=server_id,
            server_name=self.server_display(server_id),
            player_name=player_name,
            spawn_radius=config["spawnRadius"],
            vehicles=vehicles,
            expires_at=time.time() + REQUEST_TIMEOUT_SECONDS,
        )
        self.pending_requests[token] = request
        self.pending_by_player[player_key] = token
        asyncio.create_task(self._expire_request(request, player_key))
        await self.log_dar(
            request.guild_id,
            request.server_id,
            "Prompt Sent",
            f"Vehicle choices were announced in-game for **{safe(request.player_name)}**.",
            [
                {
                    "name": "Vehicles",
                    "value": ", ".join(vehicle["label"] for vehicle in vehicles),
                },
                {
                    "name": "Cooldown",
                    "value": f"{config['cooldownMinutes']} minute(s)",
                    "inline": True,
                },
            ],
        )
        await self.send_game_message(server_id, self.game_prompt_text(request))

    async def _expire_request(self, request: PendingRequest, player_key: str) -> None:
        await asyncio.sleep(REQUEST_TIMEOUT_SECONDS)
        self.pending_requests.pop(request.token, None)
        if self.pending_by_player.get(player_key) == request.token:
            self.pending_by_player.pop(player_key, None)

    # ---------- Optional logging hooks ----------

    async def _send_entity_spawn_log(self, payload: dict[str, Any]) -> None:
        hook = getattr(self.bot, "send_entity_spawn_log", None)
        if hook:
            await _resolve(hook(payload))


async def setup(bot: commands.Bot) -> None:
    """discord.py extension entry point."""
    await bot.add_cog(DialARide(bot))
