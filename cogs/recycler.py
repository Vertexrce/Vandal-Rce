"""
Recycler Discord cog for Rust Console Edition.

When a player uses the Rust quick-chat command
``d11_quick_chat_orders_slot_2`` ("Repair this"), this cog:

* reads the player's position with ``printpos``;
* spawns ``recycler_static`` near that position;
* announces that ``<player> has spawned a recycler at their location``;
* enforces a per-player/server cooldown; and
* optionally gives the linked Discord member a configured Discord role.

The cog follows the same RCON and Game Server Manager conventions as the
uploaded DAR cog.  It can use either:

    from cogs.game_servers import ...
    from game_servers import ...

or the local ``data/game_servers`` fallback when those modules are not
importable.

For role assignment, an existing player-linking cog can expose any one of:

    get_linked_member(guild_id, player_name)
    resolve_linked_member(guild_id, player_name)
    get_linked_discord_user(guild_id, player_name)
    get_linked_user_id(guild_id, player_name)
    lookup_linked_player(guild_id, player_name)

The return value may be a discord.Member/User, a Discord user ID, or a dict
containing ``discord_id``, ``user_id``, ``member_id``, or ``id``.  A fallback
``data/player_links.json`` file is also supported for installations that do
not expose a lookup hook.

Load with:

    await bot.add_cog(Recycler(bot))

Then use ``/recycler-config`` to configure a server.  Passing the optional
``role`` argument sets the role to give linked players.  The configuration
    panel can disable the service, change the cooldown, or clear the role.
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
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

import discord
from discord import app_commands
from discord.ext import commands

try:
    from helpers.rcon import register_console_listener
except ImportError:
    register_console_listener = None

try:
    from cogs.game_servers import (  # type: ignore
        _execute as _game_server_execute,
        _fetchone as _game_server_fetchone,
        get_event_server_creds as _get_event_server_creds,
        send_guild_rcon as _send_guild_rcon,
    )
except ImportError:
    try:
        from game_servers import (  # type: ignore
            _execute as _game_server_execute,
            _fetchone as _game_server_fetchone,
            get_event_server_creds as _get_event_server_creds,
            send_guild_rcon as _send_guild_rcon,
        )
    except ImportError:
        _game_server_execute = None
        _game_server_fetchone = None
        _get_event_server_creds = None
        _send_guild_rcon = None

try:
    import aiosqlite  # type: ignore
    from db import DB_PATH  # type: ignore
except ImportError:
    aiosqlite = None
    DB_PATH = None


TRIGGER = "d11_quick_chat_orders_slot_2"
TRIGGER_ALIASES = {"repair this", "repair"}
REQUEST_TIMEOUT_SECONDS = 20
CONFIG_FILE = Path("data") / "recycler_config.json"
COOLDOWN_FILE = Path("data") / "recycler_cooldowns.json"
ROLES_FILE = Path("data") / "roles.json"
PLAYER_LINKS_FILE = Path("data") / "player_links.json"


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
        print(f"[recycler] Migrated {legacy} to {target}")
    except OSError as error:
        print(f"[recycler] Could not migrate {legacy}: {error}")


async def _local_db_fetchone(query: str, params: tuple[Any, ...] = ()) -> Any:
    if aiosqlite is None or not DB_PATH:
        return None
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(query, params)
        return await cursor.fetchone()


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
    """DB-backed RCON fallback matching the Game Server Manager schema."""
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
            "Use /recycler-link after adding a server with /game-server add."
        )

    try:
        import websockets  # type: ignore
    except ImportError as error:
        raise RuntimeError("`websockets` package is not installed.") from error

    host = str(row["rcon_host"])
    port = int(row["rcon_port"])
    password = str(row["rcon_password"]).replace("/", "%2F")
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
                    await websocket.send(
                        json.dumps(
                            {
                                "Identifier": identifier,
                                "Message": command,
                                "Name": "WebRcon",
                            }
                        )
                    )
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


if _game_server_fetchone is None:
    _game_server_fetchone = _local_db_fetchone
if _game_server_execute is None:
    _game_server_execute = _local_db_execute
if _send_guild_rcon is None and DB_PATH:
    _send_guild_rcon = _local_send_guild_rcon


def _resolve(value: Any) -> Awaitable[Any] | Any:
    return value if inspect.isawaitable(value) else value


async def resolve_value(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def norm(value: Any) -> str:
    text = str(value or "").replace("\u2018", "'").replace("\u2019", "'")
    text = text.replace("\u0060", "'").replace("\u00a0", " ")
    return re.sub(r"\s+", " ", text.strip()).lower()


def safe(value: Any, maximum: int = 100) -> str:
    result = str(value or "").strip()[:maximum]
    return result or "Unknown"


def escape_quotes(value: Any) -> str:
    return str(value or "").replace("\\", "\\\\").replace('"', '\\"')


def format_coord(value: float) -> str:
    rendered = f"{value:.2f}"
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


def format_duration(milliseconds: float) -> str:
    total_seconds = max(0, math.ceil(milliseconds / 1000))
    minutes, seconds = divmod(total_seconds, 60)
    return f"{minutes}m {seconds}s" if minutes else f"{seconds}s"


def quick_chat_matches(value: Any) -> bool:
    incoming = norm(value).rstrip("!")
    if incoming == norm(TRIGGER).rstrip("!"):
        return True
    if incoming in TRIGGER_ALIASES:
        return True
    return bool(
        re.search(
            rf"(?<![a-z0-9_]){re.escape(TRIGGER)}$",
            incoming,
        )
    )


def default_config() -> dict[str, Any]:
    return {
        "enabled": True,
        "cooldownMinutes": 60,
        "rewardRoleId": None,
    }


def normalize_config(value: Any) -> dict[str, Any]:
    saved = value if isinstance(value, dict) else {}
    defaults = default_config()
    try:
        cooldown = float(
            saved.get("cooldownMinutes", defaults["cooldownMinutes"])
        )
    except (TypeError, ValueError):
        cooldown = defaults["cooldownMinutes"]
    role_id = saved.get("rewardRoleId")
    try:
        role_id = int(role_id) if role_id not in (None, "", 0, "0") else None
    except (TypeError, ValueError):
        role_id = None

    return {
        "enabled": saved.get("enabled") is not False,
        "cooldownMinutes": max(0, min(10080, int(cooldown or 0))),
        "rewardRoleId": role_id,
    }


class RecyclerConfigModal(discord.ui.Modal, title="Recycler Cooldown"):
    cooldown = discord.ui.TextInput(
        label="Cooldown in minutes",
        style=discord.TextStyle.short,
        required=True,
        max_length=5,
    )

    def __init__(
        self,
        cog: "Recycler",
        owner_id: int,
        server_id: str,
        config: dict[str, Any],
    ):
        super().__init__()
        self.cog = cog
        self.owner_id = owner_id
        self.server_id = server_id
        self.cooldown.default = str(config["cooldownMinutes"])

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await self.cog.can_edit_panel(interaction, self.owner_id):
            await interaction.response.send_message(
                "You cannot edit this recycler panel.", ephemeral=True
            )
            return

        try:
            cooldown = float(str(self.cooldown))
        except ValueError:
            await interaction.response.send_message(
                "Cooldown must be 0-10080 minutes.",
                ephemeral=True,
            )
            return

        if (
            not math.isfinite(cooldown)
            or cooldown < 0
            or cooldown > 10080
        ):
            await interaction.response.send_message(
                "Cooldown must be 0-10080 minutes.",
                ephemeral=True,
            )
            return

        config = self.cog.get_config(interaction.guild_id, self.server_id)
        config["cooldownMinutes"] = math.floor(cooldown)
        self.cog.save_config(interaction.guild_id, self.server_id, config)
        await interaction.response.send_message(
            f"Saved recycler cooldown: **{config['cooldownMinutes']} minutes**.",
            ephemeral=True,
        )


class RecyclerConfigView(discord.ui.View):
    def __init__(
        self,
        cog: "Recycler",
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

        enabled = config["enabled"]
        toggle = discord.ui.Button(
            label="Disable Recycler" if enabled else "Enable Recycler",
            style=discord.ButtonStyle.danger
            if enabled
            else discord.ButtonStyle.success,
            custom_id=f"recycler_cfg:{self.owner_id}:{self.server_id}:enabled",
            row=0,
        )
        toggle.callback = self._enabled_callback
        self.add_item(toggle)

        settings = discord.ui.Button(
            label="Cooldown",
            style=discord.ButtonStyle.primary,
            custom_id=f"recycler_cfg:{self.owner_id}:{self.server_id}:settings",
            row=0,
        )
        settings.callback = self._settings_callback
        self.add_item(settings)

        clear_role = discord.ui.Button(
            label="Clear Reward Role",
            style=discord.ButtonStyle.secondary,
            custom_id=f"recycler_cfg:{self.owner_id}:{self.server_id}:clear_role",
            row=0,
            disabled=config["rewardRoleId"] is None,
        )
        clear_role.callback = self._clear_role_callback
        self.add_item(clear_role)

        reset = discord.ui.Button(
            label="Reset Defaults",
            style=discord.ButtonStyle.danger,
            custom_id=f"recycler_cfg:{self.owner_id}:{self.server_id}:reset",
            row=1,
        )
        reset.callback = self._reset_callback
        self.add_item(reset)

    async def _check(self, interaction: discord.Interaction) -> bool:
        if await self.cog.can_edit_panel(interaction, self.owner_id):
            return True
        await interaction.response.send_message(
            "You cannot edit this recycler panel.", ephemeral=True
        )
        return False

    async def _enabled_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        config = self.cog.get_config(interaction.guild_id, self.server_id)
        config["enabled"] = not config["enabled"]
        self.cog.save_config(interaction.guild_id, self.server_id, config)
        await interaction.response.edit_message(
            embed=self.cog.build_config_embed(
                interaction.guild_id, self.server_id
            ),
            view=RecyclerConfigView(
                self.cog, self.guild_id, self.server_id, self.owner_id
            ),
        )

    async def _settings_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        await interaction.response.send_modal(
            RecyclerConfigModal(
                self.cog,
                self.owner_id,
                self.server_id,
                self.cog.get_config(interaction.guild_id, self.server_id),
            )
        )

    async def _clear_role_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        config = self.cog.get_config(interaction.guild_id, self.server_id)
        config["rewardRoleId"] = None
        self.cog.save_config(interaction.guild_id, self.server_id, config)
        await interaction.response.edit_message(
            embed=self.cog.build_config_embed(
                interaction.guild_id, self.server_id
            ),
            view=RecyclerConfigView(
                self.cog, self.guild_id, self.server_id, self.owner_id
            ),
        )

    async def _reset_callback(self, interaction: discord.Interaction) -> None:
        if not await self._check(interaction):
            return
        self.cog.save_config(
            interaction.guild_id, self.server_id, default_config()
        )
        await interaction.response.edit_message(
            embed=self.cog.build_config_embed(
                interaction.guild_id, self.server_id
            ),
            view=RecyclerConfigView(
                self.cog, self.guild_id, self.server_id, self.owner_id
            ),
        )


class Recycler(commands.Cog):
    """Spawn one configurable recycler from the Repair This quick-chat bind."""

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
        self.player_links_path = self.data_dir / PLAYER_LINKS_FILE.name
        if data_dir is None:
            for filename in (
                CONFIG_FILE,
                COOLDOWN_FILE,
                ROLES_FILE,
                PLAYER_LINKS_FILE,
            ):
                migrate_legacy_data_file(self.data_dir, filename)
        self.server_names: dict[str, str] = {}
        self._active_events: set[str] = set()
        self._recent_events: dict[str, float] = {}
        self._listener_registered = False
        self._console_listener_registered = False
        self._ensure_persistent_tables()

    async def cog_load(self) -> None:
        print(f"[recycler] Persistent data directory: {self.data_dir}")
        print(f"[recycler] Persistent database: {DB_PATH or 'JSON files only'}")
        if self.rce is None:
            self.rce = getattr(self.bot, "rce", None)
        self._register_rce_listener()
        if register_console_listener and not self._console_listener_registered:
            register_console_listener(self._on_console_message)
            self._console_listener_registered = True
            print("[recycler] Registered with helpers.rcon console stream")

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
                    CREATE TABLE IF NOT EXISTS recycler_service_cooldowns (
                        server_id TEXT NOT NULL,
                        player_name TEXT NOT NULL,
                        last_used_ms INTEGER NOT NULL,
                        PRIMARY KEY (server_id, player_name)
                    )
                    """
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[recycler] Could not initialize persistent tables: {error}")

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
                    (int(guild_id or 0), f"recycler_config:{server_id}"),
                ).fetchone()
            if not row:
                return None
            return normalize_config(json.loads(row[0]))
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
                        f"recycler_config:{server_id}",
                        json.dumps(normalize_config(config)),
                    ),
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[recycler] Could not save settings to database: {error}")

    def _db_cooldown(self, server_id: str, player_name: str) -> float | None:
        if not DB_PATH:
            return None
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                row = db.execute(
                    """
                    SELECT last_used_ms
                      FROM recycler_service_cooldowns
                     WHERE server_id=? AND player_name=?
                    """,
                    (norm(server_id), norm(player_name)),
                ).fetchone()
            return float(row[0]) if row else None
        except (OSError, sqlite3.Error, TypeError, ValueError):
            return None

    def _db_save_cooldown(
        self,
        server_id: str,
        player_name: str,
        timestamp_ms: int,
    ) -> None:
        if not DB_PATH:
            return
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                db.execute(
                    """
                    INSERT INTO recycler_service_cooldowns
                        (server_id, player_name, last_used_ms)
                    VALUES (?, ?, ?)
                    ON CONFLICT(server_id, player_name)
                    DO UPDATE SET last_used_ms=excluded.last_used_ms
                    """,
                    (norm(server_id), norm(player_name), timestamp_ms),
                )
        except (OSError, sqlite3.Error) as error:
            print(f"[recycler] Could not save cooldown to database: {error}")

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
        self,
        guild_id: int | None,
        server_id: str,
        config: dict[str, Any],
    ) -> dict[str, Any]:
        all_configs = self._read_json(self.config_path, {})
        if not isinstance(all_configs, dict):
            all_configs = {}
        all_configs.setdefault(str(guild_id), {})[str(server_id)] = normalize_config(
            config
        )
        normalized = all_configs[str(guild_id)][str(server_id)]
        self._write_json(self.config_path, all_configs)
        self._db_save_config(guild_id, server_id, normalized)
        return normalized

    def _cooldown_key(self, server_id: str, player_name: str) -> str:
        return f"{norm(server_id)}:{norm(player_name)}"

    def cooldown_remaining(
        self,
        server_id: str,
        player_name: str,
        config: dict[str, Any],
    ) -> float:
        database_last = self._db_cooldown(server_id, player_name)
        if database_last is None:
            all_cooldowns = self._read_json(self.cooldown_path, {})
            try:
                last = float(
                    all_cooldowns.get(
                        self._cooldown_key(server_id, player_name),
                        0,
                    )
                )
            except (TypeError, ValueError):
                last = 0
            if last:
                self._db_save_cooldown(
                    server_id,
                    player_name,
                    int(last),
                )
        else:
            last = database_last
        return max(
            0,
            last + config["cooldownMinutes"] * 60_000 - time.time() * 1000,
        )

    def set_cooldown(self, server_id: str, player_name: str) -> None:
        all_cooldowns = self._read_json(self.cooldown_path, {})
        if not isinstance(all_cooldowns, dict):
            all_cooldowns = {}
        timestamp_ms = int(time.time() * 1000)
        all_cooldowns[self._cooldown_key(server_id, player_name)] = timestamp_ms
        self._write_json(self.cooldown_path, all_cooldowns)
        self._db_save_cooldown(server_id, player_name, timestamp_ms)

    # ---------- Discord configuration ----------

    async def is_owner(self, interaction: discord.Interaction) -> bool:
        if not interaction.guild or not interaction.user:
            return False
        if isinstance(interaction.user, discord.Member):
            if interaction.user.guild_permissions.administrator:
                return True
            if interaction.user.id == interaction.guild.owner_id:
                return True

        roles = self._read_json(self.roles_path, {})
        guild_roles = (
            roles.get(str(interaction.guild.id), {})
            if isinstance(roles, dict)
            else {}
        )
        owner_role_id = (
            guild_roles.get("ownerRoleId")
            if isinstance(guild_roles, dict)
            else None
        ) or (roles.get("ownerRoleId") if isinstance(roles, dict) else None)
        if not owner_role_id or not isinstance(interaction.user, discord.Member):
            return False
        try:
            return any(
                role.id == int(owner_role_id) for role in interaction.user.roles
            )
        except (TypeError, ValueError):
            return False

    async def can_edit_panel(
        self,
        interaction: discord.Interaction,
        owner_id: int,
    ) -> bool:
        return interaction.user.id == owner_id or await self.is_owner(interaction)

    def build_config_embed(
        self,
        guild_id: int | None,
        server_id: str,
    ) -> discord.Embed:
        config = self.get_config(guild_id, server_id)
        enabled = config["enabled"]
        role_text = "Not configured"
        if config["rewardRoleId"] is not None:
            role_text = f"<@&{config['rewardRoleId']}>"

        embed = discord.Embed(
            title=f"Recycler — {'ENABLED' if enabled else 'DISABLED'}",
            description=(
                "Players can use **Repair this** in Rust to spawn "
                "`recycler_static` near their location."
                if enabled
                else "Player requests are rejected while Recycler is disabled."
            ),
            color=discord.Color.green() if enabled else discord.Color.red(),
            timestamp=discord.utils.utcnow(),
        )
        embed.add_field(
            name="Server",
            value=f"**{safe(self.server_display(server_id))}**",
            inline=False,
        )
        embed.add_field(
            name="Cooldown",
            value=f"**{config['cooldownMinutes']} minute(s)** per player",
            inline=True,
        )
        embed.add_field(
            name="Spawn position",
            value="At the player's reported position",
            inline=True,
        )
        embed.add_field(name="Reward role", value=role_text, inline=True)
        embed.add_field(
            name="Link requirement",
            value=(
                "Required when a reward role is configured"
                if config["rewardRoleId"] is not None
                else "Not required — no reward role configured"
            ),
            inline=False,
        )
        embed.set_footer(
            text=(
                "Use /recycler-config with an optional role to configure "
                "automatic Discord role assignment."
            )
        )
        return embed

    @app_commands.command(
        name="recycler-config",
        description="Configure the Rust recycler service for a server.",
    )
    @app_commands.describe(
        server="Rust server to configure",
        role=(
            "Optional Discord role to give linked players after a successful "
            "recycler spawn"
        ),
    )
    async def recycler_config(
        self,
        interaction: discord.Interaction,
        server: str,
        role: discord.Role | None = None,
    ) -> None:
        if not interaction.guild:
            await interaction.response.send_message(
                "Use this in a server.", ephemeral=True
            )
            return
        if not await self.is_owner(interaction):
            await interaction.response.send_message(
                "Owner/admin only.", ephemeral=True
            )
            return

        database_server = await self.get_database_server(
            interaction.guild.id,
            server,
        )
        if _game_server_fetchone is not None and not database_server:
            await interaction.response.send_message(
                "Server not found in the Game Server Manager. "
                "Use `/game-server add` first.",
                ephemeral=True,
            )
            return

        config = self.get_config(interaction.guild.id, server)
        if role is not None:
            config["rewardRoleId"] = role.id
            self.save_config(interaction.guild.id, server, config)

        await interaction.response.send_message(
            embed=self.build_config_embed(interaction.guild.id, server),
            view=RecyclerConfigView(
                self,
                interaction.guild.id,
                server,
                interaction.user.id,
            ),
            ephemeral=True,
        )

    @recycler_config.autocomplete("server")
    async def recycler_config_autocomplete(
        self,
        interaction: discord.Interaction,
        current: str,
    ) -> list[app_commands.Choice[str]]:
        if not interaction.guild or _game_server_fetchone is None:
            return []
        try:
            rows = await self._fetch_servers(interaction.guild.id, current)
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
            print(f"[recycler] Server autocomplete failed: {error}")
            return []

    @app_commands.command(
        name="recycler-link",
        description="Link a Game Server Manager server to the recycler cog.",
    )
    @app_commands.describe(server="Configured server to use for the recycler")
    async def recycler_link(
        self,
        interaction: discord.Interaction,
        server: str,
    ) -> None:
        if not interaction.guild:
            await interaction.response.send_message(
                "Use this in a server.", ephemeral=True
            )
            return
        if not await self.is_owner(interaction):
            await interaction.response.send_message(
                "Owner/admin only.", ephemeral=True
            )
            return
        if _game_server_fetchone is None or _game_server_execute is None:
            await interaction.response.send_message(
                "The Game Server Manager cog is not available.",
                ephemeral=True,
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
                VALUES (?, 'recycler', ?)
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
            f"Recycler is now linked to **{row['name']}**.",
            ephemeral=True,
        )

    @recycler_link.autocomplete("server")
    async def recycler_link_autocomplete(
        self,
        interaction: discord.Interaction,
        current: str,
    ) -> list[app_commands.Choice[str]]:
        if not interaction.guild or _game_server_fetchone is None:
            return []
        try:
            rows = await self._fetch_servers(interaction.guild.id, current)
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

    async def _fetch_servers(
        self,
        guild_id: int,
        current: str,
    ) -> list[Any]:
        if _game_server_fetchone is None:
            return []
        # _fetchall is not required by the cog's RCON fallback imports, so
        # query through the already-loaded game_servers module when available.
        fetchall = getattr(self.bot, "game_server_fetchall", None)
        if fetchall is None:
            try:
                from cogs.game_servers import _fetchall as fetchall  # type: ignore
            except ImportError:
                try:
                    from game_servers import _fetchall as fetchall  # type: ignore
                except ImportError:
                    return []
        return await fetchall(
            """
            SELECT server_id, name, region
              FROM game_servers
             WHERE guild_id=? AND (name LIKE ? OR server_id LIKE ?)
             ORDER BY name
             LIMIT 25
            """,
            (guild_id, f"%{current}%", f"%{current}%"),
        )

    async def get_database_server(
        self,
        guild_id: int,
        server_id: str,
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
            print(f"[recycler] Game Server Manager lookup failed: {error}")
            return None

    # ---------- Quick-chat and RCON adapter ----------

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
                except TypeError:
                    decorator = self.rce.on("QuickChat")
                    decorator(callback)
                self._listener_registered = True
                return
        except Exception as error:
            print(f"[recycler] Could not register QuickChat listener: {error}")
            return
        print("[recycler] RCE emitter unavailable; Repair this trigger is disabled.")

    @commands.Cog.listener()
    async def on_quick_chat(self, payload: Any, *extra: Any) -> None:
        await self._rce_callback(payload, *extra)

    @staticmethod
    def _find_quick_chat_token(value: Any) -> str | None:
        if isinstance(value, dict):
            for nested in value.values():
                found = Recycler._find_quick_chat_token(nested)
                if found:
                    return found
            return None
        if isinstance(value, (list, tuple)):
            for nested in value:
                found = Recycler._find_quick_chat_token(nested)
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
        lowered = norm(text)
        if any(alias in lowered for alias in TRIGGER_ALIASES):
            return TRIGGER
        return None

    @staticmethod
    def _find_server_identifier(value: Any) -> str | None:
        if isinstance(value, dict):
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
                found = Recycler._find_server_identifier(nested)
                if found:
                    return found
            for key, nested in value.items():
                if str(key).lower() in {"player", "players", "message"}:
                    continue
                found = Recycler._find_server_identifier(nested)
                if found:
                    return found
            for key in ("identifier", "id"):
                candidate = value.get(key)
                if candidate is not None and str(candidate).strip():
                    return str(candidate).strip()
        elif isinstance(value, (list, tuple)):
            for nested in value:
                found = Recycler._find_server_identifier(nested)
                if found:
                    return found
        return None

    @staticmethod
    def _find_player_in_payload(value: Any) -> str | None:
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
                found = Recycler._find_player_in_payload(player)
                if found:
                    return found
            candidate = value.get("name")
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip()
            for key, nested in value.items():
                if str(key).lower() in {"server", "message"}:
                    continue
                found = Recycler._find_player_in_payload(nested)
                if found:
                    return found
        elif isinstance(value, (list, tuple)):
            for nested in value:
                found = Recycler._find_player_in_payload(nested)
                if found:
                    return found
        return None

    @staticmethod
    def _parse_console_quick_chat(
        server_id: str,
        raw_message: Any,
    ) -> dict[str, Any] | None:
        raw_text = str(raw_message or "")
        values: list[Any] = [raw_message, raw_text]
        try:
            decoded = json.loads(raw_text)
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
            token = token or Recycler._find_quick_chat_token(value)
            player_name = player_name or Recycler._find_player_in_payload(value)

        if not player_name:
            match = re.search(
                r"(?:player(?:name)?|username|display_?name|ign|sender|from)"
                r"\s*[:=]\s*[\"']?([^,\"'\]}]+)",
                raw_text,
                re.IGNORECASE,
            )
            if match:
                player_name = match.group(1).strip()
        if not player_name:
            match = re.search(
                r"(?:chat|quick.?chat)?\s*[:\]]?\s*([^:\n]{1,80})\s*[:|]\s*"
                r"d11_quick_chat_",
                raw_text,
                re.IGNORECASE,
            )
            if match:
                player_name = match.group(1).strip(" []()")
        if not token:
            return None
        return {
            "server": {"identifier": str(server_id)},
            "player": {"name": player_name} if player_name else {},
            "playerName": player_name or "",
            "message": token,
        }

    async def _on_console_message(
        self,
        guild_id: str,
        server_id: str,
        message: Any,
    ) -> None:
        payload = self._parse_console_quick_chat(str(server_id), message)
        if not payload or not payload.get("playerName"):
            return
        payload["_guild_id"] = str(guild_id)
        await self.handle_quick_chat(payload)

    async def _rce_callback(self, *args: Any, **kwargs: Any) -> None:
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
            print(f"[recycler] QuickChat error: {error}")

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
            return await resolve_value(sender(server_id, command))
        except TypeError:
            try:
                return await resolve_value(sender(command, server_id))
            except TypeError:
                return await resolve_value(
                    sender(command=command, server_id=server_id)
                )

    async def send_recycler_command(
        self,
        guild_id: int | None,
        server_id: str,
        command: str,
    ) -> Any:
        if guild_id is not None and _send_guild_rcon is not None:
            try:
                return await resolve_value(
                    _send_guild_rcon(guild_id, "recycler", command)
                )
            except Exception as manager_error:
                print(
                    f"[recycler] Linked RCON failed for server {server_id}; "
                    f"trying direct RCE: {manager_error}"
                )
                try:
                    return await self.send_rce_command(server_id, command)
                except Exception:
                    raise manager_error
        return await self.send_rce_command(server_id, command)

    async def send_game_message(
        self,
        guild_id: int | None,
        server_id: str,
        text: str,
    ) -> Any:
        # Rust chat does not render Discord Markdown, so remove Markdown-only
        # asterisks before sending messages in-game.  Use the same Rust
        # Console command as the working kits cog; plain `say` is not
        # reliably delivered by the Rust Console Edition RCON bridge.
        game_text = (
            str(text or "")
            .replace("*", "")
            .replace("\r", " ")
            .replace("\n", " ")
        )
        # Rust's Unity rich text parser requires `<color=#RRGGBB>`, not the
        # shorthand `<#RRGGBB>` emitted by the original converter.
        game_text = re.sub(
            r"<#([0-9a-fA-F]{6})>",
            r"<color=#\1>",
            game_text,
        )
        command = f'global.say "{escape_quotes(game_text)}"'
        try:
            return await self.send_recycler_command(guild_id, server_id, command)
        except Exception as error:
            print(f"[recycler] Could not send in-game message: {error}")
            return False

    async def log_recycler(
        self,
        guild_id: int | None,
        server_id: str,
        title: str,
        description: str,
        fields: list[dict[str, Any]] | None = None,
    ) -> None:
        hook = getattr(self.bot, "send_configured_log", None)
        if not hook or guild_id is None:
            return
        embed = discord.Embed(
            title=f"Recycler — {title}",
            description=description,
            color=discord.Color.green(),
            timestamp=discord.utils.utcnow(),
        )
        for field in fields or []:
            embed.add_field(
                name=str(field.get("name", "Details")),
                value=str(field.get("value", "Unknown")),
                inline=bool(field.get("inline", False)),
            )
        try:
            await resolve_value(
                hook(guild_id, server_id, "recycler", {"embeds": [embed]})
            )
        except Exception:
            pass

    # ---------- Recycler behavior ----------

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

            # RCON bridges commonly wrap printpos in Message/data/output.
            # Search those nested values before treating the response as
            # unparsable.
            priority_keys = (
                "Message",
                "message",
                "output",
                "response",
                "body",
                "data",
                "result",
            )
            nested_values = [
                value[key] for key in priority_keys if key in value
            ] + list(value.values())
            for nested in nested_values:
                parsed = Recycler.parse_position(nested)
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
                parsed = Recycler.parse_position(nested)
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

    def find_target(self, server_id: str) -> dict[str, Any]:
        all_configs = self._read_json(self.config_path, {})
        configured = [
            (guild_id, guild_config[server_id])
            for guild_id, guild_config in (
                all_configs.items() if isinstance(all_configs, dict) else []
            )
            if isinstance(guild_config, dict) and server_id in guild_config
        ]
        if not configured:
            return {"reason": "not-configured"}
        for guild_id, saved in configured:
            config = normalize_config(saved)
            if config["enabled"]:
                return {
                    "guild_id": self._guild_id_value(guild_id),
                    "config": config,
                }
        return {
            "reason": "disabled",
            "guild_id": self._guild_id_value(configured[0][0]),
        }

    def configured_server_ids(self) -> list[str]:
        all_configs = self._read_json(self.config_path, {})
        found: list[str] = []
        if not isinstance(all_configs, dict):
            return found
        for guild_config in all_configs.values():
            if not isinstance(guild_config, dict):
                continue
            for server_id in guild_config:
                if str(server_id) not in found:
                    found.append(str(server_id))
        return found

    @staticmethod
    def _guild_id_value(value: Any) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def server_display(self, server_id: str) -> str:
        if server_id in self.server_names:
            return safe(self.server_names[server_id])
        return safe(server_id)

    # ---------- Linked Discord member and role handling ----------

    @staticmethod
    def _linked_id_from_result(value: Any) -> int | None:
        if isinstance(value, (discord.Member, discord.User)):
            return value.id
        if isinstance(value, dict):
            for key in ("discord_id", "discordUserId", "user_id", "member_id", "id"):
                if value.get(key) is not None:
                    try:
                        return int(value[key])
                    except (TypeError, ValueError):
                        pass
            nested = value.get("member") or value.get("user")
            if nested is not None:
                return Recycler._linked_id_from_result(nested)
        try:
            return int(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    async def _call_link_hook(
        self,
        hook: Callable[..., Any],
        guild_id: int,
        player_name: str,
    ) -> Any:
        attempts = (
            (guild_id, player_name),
            (player_name, guild_id),
            (player_name,),
        )
        for args in attempts:
            try:
                return await resolve_value(hook(*args))
            except TypeError:
                continue
        return None

    def _json_link_lookup(self, guild_id: int, player_name: str) -> int | None:
        saved = self._read_json(self.player_links_path, {})
        wanted = norm(player_name)
        guild_saved = (
            saved.get(str(guild_id), {}) if isinstance(saved, dict) else {}
        )
        if isinstance(guild_saved, dict):
            for key, value in guild_saved.items():
                if norm(key) == wanted:
                    return self._linked_id_from_result(value)
            # Also support {"playerName": "...", "discordId": ...} records.
            records = guild_saved.get("links")
            if isinstance(records, list):
                for record in records:
                    if isinstance(record, dict) and norm(
                        record.get("playerName") or record.get("player_name")
                    ) == wanted:
                        return self._linked_id_from_result(record)
        if isinstance(saved, list):
            for record in saved:
                if not isinstance(record, dict):
                    continue
                record_guild = record.get("guild_id") or record.get("guildId")
                record_player = record.get("playerName") or record.get("player_name")
                if str(record_guild) == str(guild_id) and norm(record_player) == wanted:
                    return self._linked_id_from_result(record)
        return None

    def _db_link_lookup(self, guild_id: int, player_name: str) -> int | None:
        """Look up the linked Discord member from db.py's player_links table."""
        if not DB_PATH:
            return None
        try:
            with sqlite3.connect(str(DB_PATH), timeout=10) as db:
                row = db.execute(
                    """
                    SELECT discord_id
                      FROM player_links
                     WHERE guild_id=? AND gamer_tag=? COLLATE NOCASE
                     ORDER BY linked_at DESC
                     LIMIT 1
                    """,
                    (guild_id, player_name),
                ).fetchone()
            return int(row[0]) if row else None
        except (OSError, sqlite3.Error, TypeError, ValueError):
            return None

    async def linked_member_for_player(
        self,
        guild: discord.Guild,
        player_name: str,
    ) -> discord.Member | None:
        hooks = (
            "get_linked_member",
            "resolve_linked_member",
            "get_linked_discord_user",
            "get_linked_user_id",
            "lookup_linked_player",
        )
        for name in hooks:
            hook = getattr(self.bot, name, None)
            if not callable(hook):
                continue
            result = await self._call_link_hook(hook, guild.id, player_name)
            if isinstance(result, discord.Member) and result.guild.id == guild.id:
                return result
            linked_id = self._linked_id_from_result(result)
            if linked_id:
                member = guild.get_member(linked_id)
                if member:
                    return member
                try:
                    return await guild.fetch_member(linked_id)
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    return None

        linked_id = self._db_link_lookup(guild.id, player_name)
        linked_id = linked_id or self._json_link_lookup(guild.id, player_name)
        if linked_id:
            member = guild.get_member(linked_id)
            if member:
                return member
            try:
                return await guild.fetch_member(linked_id)
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                return None
        return None

    async def assign_reward_role(
        self,
        guild_id: int | None,
        player_name: str,
        role_id: int | None,
    ) -> dict[str, Any]:
        if guild_id is None or role_id is None:
            return {"configured": False, "ok": True}
        guild = self.bot.get_guild(guild_id)
        if guild is None:
            return {
                "configured": True,
                "ok": False,
                "reason": "Discord server is unavailable.",
            }
        member = await self.linked_member_for_player(guild, player_name)
        if member is None:
            return {
                "configured": True,
                "ok": False,
                "linked": False,
                "reason": (
                    "This player is not linked to a Discord member. "
                    "Use the existing player-link command first."
                ),
            }
        role = guild.get_role(role_id)
        if role is None:
            return {
                "configured": True,
                "ok": False,
                "reason": f"Configured Discord role `{role_id}` no longer exists.",
            }
        me = guild.me
        if me is None or not me.guild_permissions.manage_roles:
            return {
                "configured": True,
                "ok": False,
                "reason": "The bot needs Manage Roles permission.",
            }
        if role >= me.top_role:
            return {
                "configured": True,
                "ok": False,
                "reason": "The configured role must be below the bot's highest role.",
            }
        try:
            if role not in member.roles:
                await member.add_roles(
                    role,
                    reason=f"Recycler spawned for linked Rust player {player_name}",
                )
            return {
                "configured": True,
                "ok": True,
                "member": member,
                "role": role,
            }
        except (discord.Forbidden, discord.HTTPException) as error:
            return {
                "configured": True,
                "ok": False,
                "reason": f"Discord could not assign the role: {safe(error, 250)}",
            }

    async def spawn_recycler(
        self,
        guild_id: int | None,
        server_id: str,
        player_name: str,
        config: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            response = await self.send_recycler_command(
                guild_id,
                server_id,
                f'printpos "{escape_quotes(player_name)}"',
            )
        except Exception as error:
            response = str(error)
        position = self.parse_position(response)
        if not position:
            return {
                "ok": False,
                "reason": (
                    "I could not read your current in-game position. "
                    "Make sure you are online."
                ),
            }

        # Use the exact coordinates returned by printpos.  The previous DAR
        # style random offset made the recycler appear several metres away.
        spawn = position
        spawn_position = ",".join(
            format_coord(spawn[axis]) for axis in ("x", "y", "z")
        )
        command = f"entity.spawn recycler_static {spawn_position}"
        try:
            response = await self.send_recycler_command(
                guild_id,
                server_id,
                command,
            )
        except Exception as error:
            response = str(error)
        response_text = str(response or "")
        failed = bool(
            re.search(
                r"error|failed|unknown|invalid|exception|not found",
                response_text,
                re.IGNORECASE,
            )
        )

        if failed:
            fallback_command = (
                f"entity.spawnat recycler_static {spawn_position}"
            )
            try:
                fallback_response = await self.send_recycler_command(
                    guild_id,
                    server_id,
                    fallback_command,
                )
            except Exception as error:
                fallback_response = str(error)
            fallback_text = str(fallback_response or "")
            fallback_failed = bool(
                re.search(
                    r"error|failed|unknown|invalid|exception|not found",
                    fallback_text,
                    re.IGNORECASE,
                )
            )
            if not fallback_failed:
                command = fallback_command
                response_text = fallback_text
                failed = False

        return {
            "ok": not failed,
            "command": command,
            "position": spawn,
            "entity": "recycler_static",
            "reason": (
                response_text[:300]
                if failed and response_text
                else "The recycler spawn command failed."
                if failed
                else "Recycler spawned."
            ),
        }

    def _quick_chat_identity(self, payload: Any) -> str | None:
        """Return a stable key so RCE and console listeners cannot duplicate it."""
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
        if (
            not player_name
            or player_name == "Unknown"
            or not quick_chat_matches(token)
        ):
            return None
        return self._cooldown_key(server_id, player_name)

    async def handle_quick_chat(self, payload: Any) -> None:
        identity = self._quick_chat_identity(payload)
        if identity is not None:
            now = time.monotonic()
            for key, timestamp in list(self._recent_events.items()):
                if now - timestamp > 10:
                    self._recent_events.pop(key, None)
            if (
                identity in self._active_events
                or now - self._recent_events.get(identity, 0) < 4
            ):
                print(f"[recycler] Ignoring duplicate QuickChat event: {identity}")
                return
            self._active_events.add(identity)
            self._recent_events[identity] = now
            try:
                await self._handle_quick_chat(payload)
            finally:
                self._active_events.discard(identity)
            return
        await self._handle_quick_chat(payload)

    async def _handle_quick_chat(self, payload: Any) -> None:
        if not isinstance(payload, (dict, list, tuple)):
            return

        server_id = self._find_server_identifier(payload) or ""
        server_id = str(server_id).strip()
        if not server_id:
            configured_servers = self.configured_server_ids()
            if len(configured_servers) == 1:
                server_id = configured_servers[0]
        if not server_id:
            return

        player_name = (
            self.player_name_from_payload(payload)
            if isinstance(payload, dict)
            else safe(self._find_player_in_payload(payload), 80)
        )
        if not player_name or player_name == "Unknown":
            player_name = safe(self._find_player_in_payload(payload), 80)
        if not player_name or player_name == "Unknown":
            return

        token = self._find_quick_chat_token(payload)
        if not quick_chat_matches(token):
            return

        target = self.find_target(server_id)
        if target.get("reason") == "not-configured":
            return
        if target.get("reason") == "disabled":
            await self.log_recycler(
                target.get("guild_id"),
                server_id,
                "Disabled",
                f"**{safe(player_name)}** used **Repair this**, but Recycler is disabled.",
            )
            await self.send_game_message(
                target.get("guild_id"),
                server_id,
                "<b><#FF0000>Recycler is currently disabled.</color></b>",
            )
            return

        guild_id = target.get("guild_id")
        config = target["config"]
        remaining = self.cooldown_remaining(server_id, player_name, config)
        if remaining > 0:
            await self.log_recycler(
                guild_id,
                server_id,
                "Cooldown",
                f"**{safe(player_name)}** used **Repair this** with "
                f"**{format_duration(remaining)}** remaining.",
            )
            await self.send_game_message(
                guild_id,
                server_id,
                f"<b><#FF0000>Recycler cooldown: "
                f"{format_duration(remaining)} remaining.</color></b>",
            )
            return

        # A configured reward role makes linking mandatory. Check the link
        # before printpos/entity.spawn so an unlinked player never gets a
        # recycler. The actual role assignment happens only after a
        # successful entity spawn.
        linked_member = None
        if config["rewardRoleId"] is not None:
            guild = self.bot.get_guild(guild_id) if guild_id is not None else None
            if guild is not None:
                linked_member = await self.linked_member_for_player(
                    guild,
                    player_name,
                )
        if config["rewardRoleId"] is not None and linked_member is None:
            reason = "This player is not linked to a Discord member."
            await self.log_recycler(
                guild_id,
                server_id,
                "Link Required",
                f"**{safe(player_name)}** could not receive a recycler.",
                [{"name": "Reason", "value": safe(reason, 300)}],
            )
            await self.send_game_message(
                guild_id,
                server_id,
                "<b><#FF0000>You need the required Discord role to use "
                "the recycler.</color></b>",
            )
            return
        result = await self.spawn_recycler(
            guild_id,
            server_id,
            player_name,
            config,
        )
        if not result["ok"]:
            await self.log_recycler(
                guild_id,
                server_id,
                "Spawn Failed",
                f"**{safe(player_name)}** tried to spawn a recycler.",
                [{"name": "Reason", "value": safe(result["reason"], 300)}],
            )
            await self.send_game_message(
                guild_id,
                server_id,
                f"<b><#FF0000>Recycler spawn failed: "
                f"{safe(result['reason'], 250)}</color></b>",
            )
            return

        role_result = await self.assign_reward_role(
            guild_id,
            player_name,
            config["rewardRoleId"],
        )
        if config["rewardRoleId"] is not None and not role_result.get("ok"):
            await self.log_recycler(
                guild_id,
                server_id,
                "Role Assignment Failed",
                f"**{safe(player_name)}** is linked, but the reward role failed.",
                [{"name": "Reason", "value": safe(role_result.get("reason"), 300)}],
            )

        self.set_cooldown(server_id, player_name)
        role_note = ""
        if role_result.get("ok") and role_result.get("configured"):
            role = role_result.get("role")
            role_note = f" Discord role {role.mention} was assigned."
        elif config["rewardRoleId"] is not None:
            role_note = " The recycler spawned, but the Discord role could not be assigned."

        await self._send_entity_spawn_log(
            {
                "serverId": server_id,
                "serverName": self.server_display(server_id),
                "username": player_name,
                "entity": "recycler_static",
                "quantity": 1,
                "source": "Recycler Quick Chat",
                "command": result["command"],
                "success": True,
            }
        )
        await self.log_recycler(
            guild_id,
            server_id,
            "Recycler Spawned",
            f"**{safe(player_name)}** has spawned a recycler at their location.",
            [
                {"name": "Command", "value": f"`{result['command']}`"},
                {
                    "name": "Reward role",
                    "value": (
                        safe(role_result["role"].name)
                        if role_result.get("ok") and role_result.get("configured")
                        else "Not configured"
                        if not config["rewardRoleId"]
                        else "Assignment failed"
                    ),
                },
            ],
        )
        await self.send_game_message(
            guild_id,
            server_id,
            f"<b><#00FF00>{player_name} has spawned a recycler at "
            f"their location.</color></b>{role_note}",
        )

    async def _send_entity_spawn_log(self, payload: dict[str, Any]) -> None:
        hook = getattr(self.bot, "send_entity_spawn_log", None)
        if hook:
            await resolve_value(hook(payload))


async def setup(bot: commands.Bot) -> None:
    """discord.py extension entry point."""
    await bot.add_cog(Recycler(bot))
