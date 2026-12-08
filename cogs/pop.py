
# cogs/pop.py
# Live population tracking for RAZE RCE Bot.
#
# • Reads RCON host / port / password from the game_servers DB table.
#   Add servers with /game-server add — no env vars needed.
# • Starts one WebSocket RCON polling loop per registered server.
# • Updates the bot's Discord presence (🎮 Players / 🔴 Offline).
# • Posts / live-edits a status embed in a configured channel.
# • /pop              — Show current population (autocomplete server name).
# • /pop-status       — Admin sub-commands: setchannel, unsetchannel, post.

from __future__ import annotations

import asyncio
import builtins
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional
from urllib.parse import quote

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks

from db import DB_PATH
from config import GUILD_ID as _GUILD_ID

log = logging.getLogger("SolarixPop")

BRAND = os.getenv("BOT_BRAND", "")

EMBED_COLOR  = 0xCC5500
RCON_REFRESH_SECONDS = max(5, int(os.getenv("RCON_REFRESH_SECONDS", "15")))
GIF_PATH     = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "assets", "raze-r.gif")

# Settings key prefix stored in the settings table
_CHAN_KEY = "pop_channel"   # value = channel_id (str)
_MSG_KEY  = "pop_message"   # value = "<server_id>:<message_id>" per server


# ── Helpers ───────────────────────────────────────────────────────────────────

def _gif() -> Optional[discord.File]:
    try:
        return discord.File(GIF_PATH, filename="raze-r.gif")
    except (FileNotFoundError, OSError):
        return None


def _current_thumb() -> Optional[str]:
    """Return builtins.THUMBNAIL_URL at call-time (set by /set-thumbnail)."""
    return getattr(builtins, "THUMBNAIL_URL", None) or None


# ── Population state ──────────────────────────────────────────────────────────

class PopulationState:
    def __init__(self, server_id: str, name: str, host: str, port: int, password: str) -> None:
        self.server_id   = server_id
        self.name        = name
        self.host        = host
        self.port        = port
        self.password    = password
        self.current     = 0
        self.maximum     = 100
        self.queued      = 0
        self.joining     = 0
        self.entities    = 0
        self.framerate   = 0.0
        self.uptime      = ""
        self.online      = False
        self.players: List[dict] = []
        self.last_data_time: float = 0.0


# ── RCON parsing (identical logic to Vandal bot) ──────────────────────────────

USERS_LINE_RE = re.compile(r"^(\d+)\s*users?", re.IGNORECASE)


def _parse_serverinfo(payload, s: PopulationState) -> bool:
    if isinstance(payload, dict):
        try:
            # Rust/WebRCON normally uses these exact names, but some server
            # wrappers return the same fields in lowercase.
            fields = {str(key).lower(): value for key, value in payload.items()}
            if not any(
                key in fields
                for key in (
                    "players",
                    "playercount",
                    "maxplayers",
                    "maxplayerscount",
                    "queued",
                    "joining",
                    "entitycount",
                    "entities",
                    "framerate",
                    "fps",
                    "uptime",
                )
            ):
                return False
            s.current = int(fields.get("players", fields.get("playercount", s.current)) or 0)
            # A zero-player server is a valid response. Do not keep showing
            # names from the previous successful player-list poll.
            if s.current <= 0:
                s.players = []
            s.maximum = int(
                fields.get("maxplayers", fields.get("maxplayerscount", s.maximum)) or s.maximum
            )
            s.queued = int(fields.get("queued", fields.get("queue", s.queued)) or 0)
            s.joining = int(
                fields.get("joining", fields.get("joiningplayers", s.joining)) or 0
            )
            s.entities = int(
                fields.get(
                    "entities",
                    fields.get("entitycount", fields.get("entitycounttotal", s.entities)),
                )
                or 0
            )
            s.framerate = float(
                fields.get(
                    "framerate",
                    fields.get("fps", s.framerate),
                )
                or 0
            )
            uptime = fields.get("uptime", s.uptime)
            if uptime not in (None, ""):
                s.uptime = _format_uptime(uptime)
            s.online         = True
            s.last_data_time = time.monotonic()
            return True
        except (TypeError, ValueError):
            return False
    return False


def _parse_serverinfo_text(text: str, s: PopulationState) -> bool:
    """Parse key/value text returned by servers that do not return JSON."""
    values: dict[str, str] = {}
    for raw_line in (text or "").splitlines():
        if ":" not in raw_line:
            continue
        key, value = raw_line.split(":", 1)
        values[key.strip().lower().replace(" ", "")] = value.strip()

    if not values:
        return False

    def number(*keys: str, default=0.0) -> float:
        for key in keys:
            raw = values.get(key)
            if raw is None:
                continue
            match = re.search(r"-?\d+(?:\.\d+)?", raw.replace(",", ""))
            if match:
                try:
                    return float(match.group(0))
                except ValueError:
                    pass
        return default

    if not any(key in values for key in ("players", "playercount", "maxplayers")):
        return False

    s.current = int(number("players", "playercount", default=s.current))
    # A zero-player server is a valid response, not a missing response.
    # Clear the last known names immediately so Who's Online cannot show a
    # player from an older poll.
    if s.current <= 0:
        s.players = []
    s.maximum = int(number("maxplayers", "maxplayerscount", default=s.maximum))
    s.queued = int(number("queued", "queue", default=s.queued))
    s.joining = int(number("joining", "joiningplayers", default=s.joining))
    s.entities = int(number("entities", "entitycount", "entitycounttotal", default=s.entities))
    s.framerate = number("framerate", "fps", default=s.framerate)
    uptime = values.get("uptime", values.get("up time", s.uptime))
    if uptime not in (None, ""):
        s.uptime = _format_uptime(uptime)
    s.online = True
    s.last_data_time = time.monotonic()
    return True


def _parse_playerlist(payload, s: PopulationState) -> bool:
    if isinstance(payload, str):
        try:
            decoded = json.loads(payload)
        except json.JSONDecodeError:
            return False
        return _parse_playerlist(decoded, s)

    if isinstance(payload, dict):
        fields = {str(key).lower(): value for key, value in payload.items()}
        for key in ("players", "playerlist", "playerlistdata", "list", "data"):
            nested = fields.get(key)
            if isinstance(nested, (list, dict)):
                return _parse_playerlist(nested, s)
        return False

    if isinstance(payload, list):
        players = []
        for entry in payload:
            if isinstance(entry, dict):
                fields = {str(key).lower(): value for key, value in entry.items()}
                name = (
                    fields.get("displayname")
                    or fields.get("username")
                    or fields.get("name")
                    or fields.get("playername")
                )
                if name:
                    players.append(
                        {
                            "name": str(name),
                        }
                    )
            elif isinstance(entry, str):
                players.append({"name": entry})
        s.players = players
        if players:
            s.current = max(s.current, len(players))
        s.online = True
        s.last_data_time = time.monotonic()
        return True
    return False


def _parse_text_status(text: str, s: PopulationState) -> bool:
    matched = False
    players: List[dict] = []
    in_player_block = False
    saw_player_block = False

    for raw_line in (text or "").splitlines():
        line = raw_line.strip()
        low  = line.lower()

        m = USERS_LINE_RE.match(line)
        if m:
            try:
                s.current = int(m.group(1))
                s.online  = True
                matched   = True
            except ValueError:
                pass
            continue

        if low.startswith(("hostname", "version", "map ")):
            continue
        if low.startswith("id ") and "name" in low:
            in_player_block = True
            saw_player_block = True
            continue
        if in_player_block and line:
            parts = line.split(None, 2)
            if len(parts) >= 2:
                players.append(
                    {
                        "name": parts[1].strip('"'),
                    }
                )

    if players:
        s.players = players
        if not matched:
            s.current = len(players)
            s.online  = True
            matched   = True
    elif matched or saw_player_block:
        # RCON commonly returns "0 players" or a table header with no rows.
        # That is a successful empty player-list response and must replace,
        # rather than preserve, the previous list.
        s.players = []
        if saw_player_block and not matched:
            s.current = 0
            s.online = True
            matched = True
    return matched


# ── WebSocket URL candidates (mirrors Vandal bot) ─────────────────────────────

def _url_candidates(host: str, port: int, password: str) -> List[str]:
    pw = quote(password, safe="")
    return [
        f"ws://{host}:{port}/{pw}",
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/?password={pw}",
        f"ws://{host}:{port}/ws/{pw}",
        f"ws://{host}:{port}/ws",
    ]


async def send_pop_rcon_command(
    host: str,
    port: int,
    password: str,
    command: str,
    timeout: float = 12.0,
) -> str:
    """Run a one-off command using the same RCON connection settings as PopCog."""
    try:
        import websockets
    except ImportError as exc:
        raise RuntimeError("`websockets` package is not installed.") from exc

    last_error = "Could not connect to RCON."
    for url in _url_candidates(host, port, password):
        try:
            async with asyncio.timeout(timeout):
                async with websockets.connect(
                    url,
                    open_timeout=8,
                    close_timeout=4,
                    ping_interval=None,
                ) as websocket:
                    identifier = int(time.monotonic() * 1000) % 9000 + 1000
                    await websocket.send(
                        json.dumps(
                            {
                                "Identifier": identifier,
                                "Message": command,
                                "Name": "PopCog",
                            }
                        )
                    )

                    deadline = time.monotonic() + max(1.0, timeout - 2.0)
                    while time.monotonic() < deadline:
                        try:
                            raw_response = await asyncio.wait_for(
                                websocket.recv(),
                                timeout=3.0,
                            )
                        except asyncio.TimeoutError:
                            break
                        try:
                            data = json.loads(raw_response)
                            if data.get("Identifier") == identifier:
                                return str(data.get("Message", ""))
                            return str(data.get("Message", raw_response))
                        except (TypeError, json.JSONDecodeError):
                            return str(raw_response)
                    return ""
        except Exception as exc:
            last_error = str(exc)

    raise RuntimeError(f"RCON connection failed: {last_error}")


# ── Embed builders ────────────────────────────────────────────────────────────

def _format_number(value: float) -> str:
    if not value:
        return "—"
    return str(int(value)) if float(value).is_integer() else f"{value:.1f}"


def _format_uptime(value) -> str:
    """Format server uptime as hours, minutes, and seconds."""
    if value in (None, ""):
        return ""

    seconds: Optional[int] = None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = max(0, int(value))
    else:
        text = str(value).strip()
        if re.fullmatch(r"\d+(?:\.\d+)?", text):
            seconds = int(float(text))
        else:
            clock = re.fullmatch(r"(\d+):(\d{1,2}):(\d{1,2})", text)
            if clock:
                seconds = (
                    int(clock.group(1)) * 3600
                    + int(clock.group(2)) * 60
                    + int(clock.group(3))
                )
            else:
                parts = re.findall(
                    r"(\d+(?:\.\d+)?)\s*(days?|d|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s)\b",
                    text.lower(),
                )
                if parts:
                    seconds = 0
                    for amount, unit in parts:
                        number = float(amount)
                        if unit.startswith("d"):
                            seconds += int(number * 86400)
                        elif unit.startswith("h"):
                            seconds += int(number * 3600)
                        elif unit.startswith("m"):
                            seconds += int(number * 60)
                        else:
                            seconds += int(number)

    if seconds is None:
        return str(value)

    hours, remainder = divmod(seconds, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours}h {minutes}m {secs}s"


def _build_pop_embed(s: PopulationState, with_gif: bool = False) -> discord.Embed:
    """Build the population embed.

    Thumbnail priority (checked at call-time so /set-thumbnail takes effect
    immediately without a restart):
      1. builtins.THUMBNAIL_URL  — set by /set-thumbnail and restored from DB
      2. attachment://raze-r.gif — local gif, only used when with_gif=True
         and no THUMBNAIL_URL is set
    """
    thumb = _current_thumb()

    embed = discord.Embed(
        title=s.name,
        color=EMBED_COLOR,
    )
    # Keep each metric on its own row so the panel reads vertically instead
    # of packing three columns across a narrow Discord embed.
    embed.add_field(name="👥 Players", value=f"{s.current}/{s.maximum}", inline=False)
    embed.add_field(name="⏳ Queued", value=str(s.queued), inline=False)
    embed.add_field(name="🚪 Joining", value=str(s.joining), inline=False)
    embed.add_field(name="⏱️ Uptime", value=s.uptime or "—", inline=False)
    embed.add_field(name="📶 Framerate", value=_format_number(s.framerate), inline=False)
    embed.add_field(name="💾 Entities", value=f"{s.entities:,}" if s.entities else "—", inline=False)
    embed.add_field(name="Menu", value="Press **Who's Online** to view the current players.", inline=False)

    if thumb:
        try:
            parsed = __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit(str(thumb).strip())
            if parsed.scheme in ("http", "https") and parsed.netloc and parsed.path.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".webp")):
                embed.set_thumbnail(url=str(thumb).strip())
        except (TypeError, ValueError):
            pass
    elif with_gif:
        embed.set_thumbnail(url="attachment://raze-r.gif")

    embed.set_footer(text=f"{BRAND} • {s.name}")
    return embed


def _rcon_unavailable_message(states: List[PopulationState]) -> str:
    """Friendly user-facing message when live RCON data is unavailable."""
    return "❌ Couldn’t connect to RCON. Please try again later."


def _build_players_display(s: PopulationState) -> tuple[discord.Embed, List[str]]:
    """Build the current player list and any overflow messages."""
    # Never render a cached name when the latest population says the server
    # has no players. This also protects against RCON responses arriving out
    # of order during a reconnect.
    players = [] if s.current <= 0 else sorted(
        s.players,
        key=lambda player: str(player.get("name", "")).lower(),
    )
    chunks: List[str] = []
    current = ""
    for player in players:
        name = str(player.get("name", "Unknown"))
        line = f"• {name}\n"
        if len(current) + len(line) > 1800:
            chunks.append(current)
            current = ""
        current += line
    if current:
        chunks.append(current)
    if not chunks:
        chunks.append("No players online.")

    embed = discord.Embed(
        title=f"Who's Online — {len(players)}/{s.maximum}",
        description=chunks[0],
        color=EMBED_COLOR,
    )
    embed.set_footer(text=f"{BRAND} • {s.name}")
    return embed, chunks[1:]


async def _auto_refresh_players_message(
    interaction: discord.Interaction,
    cog: PopCog,
    server_id: str,
) -> None:
    """Keep the ephemeral player list current while its interaction is valid."""
    try:
        # Discord interaction tokens are valid for about 15 minutes.
        for _ in range(90):
            await asyncio.sleep(10)
            server = cog.states.get(server_id)
            if not server or not server.online:
                await interaction.edit_original_response(
                    content=_rcon_unavailable_message([server] if server else []),
                    embed=None,
                )
                return
            if not server.players:
                await interaction.edit_original_response(
                    content=f"No players online on **{server.name}** right now.",
                    embed=None,
                )
                return

            embed, _ = _build_players_display(server)
            await interaction.edit_original_response(content=None, embed=embed)
    except (discord.NotFound, discord.HTTPException, asyncio.CancelledError):
        return
    except Exception:
        log.exception("[PopCog] Player list auto-refresh failed")


# ── Online Players button ─────────────────────────────────────────────────────

class OnlinePlayersView(discord.ui.View):
    def __init__(self, server_id: str = "") -> None:
        super().__init__(timeout=None)
        self.server_id = server_id

    @discord.ui.button(
        label="Who's Online",
        style=discord.ButtonStyle.primary,
        emoji="👥",
        custom_id="raze:online_players",
    )
    async def online_players(self, interaction: discord.Interaction, _btn: discord.ui.Button):
        cog: Optional[PopCog] = interaction.client.cogs.get("PopCog")  # type: ignore[assignment]
        if not cog:
            return await interaction.response.send_message("Pop tracking not loaded.", ephemeral=True)

        # Find the first online server (or the pinned server_id from the button's custom_id)
        s: Optional[PopulationState] = None
        if self.server_id and self.server_id in cog.states:
            s = cog.states[self.server_id]
        elif cog.states:
            s = next(iter(cog.states.values()))

        if not s or not s.online:
            srv_name = s.name if s else "the server"
            return await interaction.response.send_message(
                _rcon_unavailable_message([s] if s else []),
                ephemeral=True,
            )
        if not s.players:
            return await interaction.response.send_message(
                f"No players online on **{s.name}** right now.", ephemeral=True
            )

        embed, extras = _build_players_display(s)
        await interaction.response.send_message(
            embed=embed,
            ephemeral=True,
        )
        refresh_task = asyncio.create_task(
            _auto_refresh_players_message(interaction, cog, s.server_id)
        )
        cog._player_refresh_tasks.add(refresh_task)
        refresh_task.add_done_callback(cog._player_refresh_tasks.discard)
        for extra in extras:
            await interaction.followup.send(content=extra, ephemeral=True)


# ── Cog ───────────────────────────────────────────────────────────────────────

class PopCog(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot    = bot
        # server_id → PopulationState
        self.states: Dict[str, PopulationState] = {}
        # server_id → asyncio.Task
        self._loops: Dict[str, asyncio.Task] = {}
        # guild_id → channel_id (where the live status embed is posted)
        self._status_channels: Dict[int, int] = {}
        # server_id → discord.Message (the live status embed)
        self._status_messages: Dict[str, discord.Message] = {}
        # Background tasks updating ephemeral Who's Online messages
        self._player_refresh_tasks: set[asyncio.Task] = set()

    async def run_rcon_command(self, state: PopulationState, command: str) -> str:
        """Expose PopCog's server connection to companion cogs."""
        return await send_pop_rcon_command(
            state.host,
            state.port,
            state.password,
            command,
        )

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def cog_load(self) -> None:
        self.bot.add_view(OnlinePlayersView())
        await self._ensure_schema()
        await self._reload_servers()
        self._db_refresh.start()
        log.info("[PopCog] loaded — tracking %d server(s)", len(self.states))

    async def cog_unload(self) -> None:
        self._db_refresh.cancel()
        for task in self._loops.values():
            task.cancel()
        self._loops.clear()
        for task in self._player_refresh_tasks:
            task.cancel()
        self._player_refresh_tasks.clear()

    # ── DB helpers ────────────────────────────────────────────────────────────

    async def _ensure_schema(self) -> None:
        """Create the server table owned by this cog before it is first queried.

        The population cog must be able to load even when the optional
        game_servers cog is not installed.  Keeping the historical table name
        also lets this cog continue using servers that were already registered
        by that cog.
        """
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                CREATE TABLE IF NOT EXISTS game_servers (
                    server_id TEXT PRIMARY KEY,
                    guild_id INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    rcon_host TEXT NOT NULL,
                    rcon_port INTEGER NOT NULL,
                    rcon_password TEXT NOT NULL
                )
                """
            )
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
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_game_servers_guild_id "
                "ON game_servers(guild_id)"
            )
            await db.commit()

    async def _load_servers_from_db(self) -> List[dict]:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            if _GUILD_ID:
                cur = await db.execute(
                    "SELECT server_id, name, rcon_host, rcon_port, rcon_password "
                    "FROM game_servers WHERE guild_id=?",
                    (int(_GUILD_ID),),
                )
            else:
                cur = await db.execute(
                    "SELECT server_id, name, rcon_host, rcon_port, rcon_password FROM game_servers"
                )
            return [dict(r) for r in await cur.fetchall()]

    async def _add_server(
        self,
        *,
        guild_id: int,
        name: str,
        host: str,
        port: int,
        password: str,
    ) -> str:
        """Persist a server entered through /pop-server add."""
        server_id = uuid.uuid4().hex
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO game_servers
                    (server_id, guild_id, name, rcon_host, rcon_port, rcon_password)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (server_id, guild_id, name, host, port, password),
            )
            await db.commit()
        return server_id

    async def _get_setting(self, guild_id: int, key: str) -> Optional[str]:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT value FROM settings WHERE guild_id=? AND key=?",
                (guild_id, key),
            )
            row = await cur.fetchone()
            return str(row["value"]) if row else None

    async def _set_setting(self, guild_id: int, key: str, value: str) -> None:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO settings (guild_id, key, value) VALUES (?,?,?) "
                "ON CONFLICT(guild_id, key) DO UPDATE SET value=excluded.value",
                (guild_id, key, value),
            )
            await db.commit()

    async def _del_setting(self, guild_id: int, key: str) -> None:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "DELETE FROM settings WHERE guild_id=? AND key=?",
                (guild_id, key),
            )
            await db.commit()

    # ── Server management ─────────────────────────────────────────────────────

    async def _reload_servers(self) -> None:
        rows = await self._load_servers_from_db()
        current_ids = {r["server_id"] for r in rows}

        # Start new loops
        for row in rows:
            sid = row["server_id"]
            if sid not in self.states:
                s = PopulationState(
                    server_id=sid,
                    name=row["name"],
                    host=row["rcon_host"],
                    port=int(row["rcon_port"]),
                    password=row["rcon_password"],
                )
                self.states[sid] = s
                self._loops[sid] = asyncio.create_task(self._rcon_loop(s))
                log.info("[PopCog] Started RCON loop for %s (%s)", row["name"], sid)

        # Cancel loops for removed servers
        for sid in list(self._loops):
            if sid not in current_ids:
                self._loops.pop(sid).cancel()
                self.states.pop(sid, None)
                log.info("[PopCog] Stopped RCON loop for removed server %s", sid)

    # ── Periodic DB refresh (picks up newly added servers) ────────────────────

    @tasks.loop(minutes=1)
    async def _db_refresh(self) -> None:
        try:
            await self._reload_servers()
        except Exception:
            log.exception("[PopCog] DB refresh error")

    @_db_refresh.before_loop
    async def _before_db_refresh(self) -> None:
        await self.bot.wait_until_ready()

    # ── RCON loop (one per server) ────────────────────────────────────────────

    async def _rcon_loop(self, s: PopulationState) -> None:
        try:
            import websockets
        except ImportError:
            log.error("[PopCog] `websockets` package not installed — RCON loop cannot start")
            return

        identifier = 100
        working_url: Optional[str] = None

        while True:
            candidates = (
                [working_url] + [u for u in _url_candidates(s.host, s.port, s.password) if u != working_url]
                if working_url else _url_candidates(s.host, s.port, s.password)
            )
            connected = False

            for url in candidates:
                log.info(
                    "[%s] Trying RCON ws://%s:%s ...",
                    s.name,
                    s.host,
                    s.port,
                )
                try:
                    async with websockets.connect(
                        url,
                        ping_interval=20,
                        ping_timeout=20,
                        open_timeout=10,
                    ) as ws:
                        working_url = url
                        connected   = True
                        log.info("[%s] RCON connected", s.name)

                        async def poller(ws=ws, s=s):
                            nonlocal identifier
                            while True:
                                # Different RCON layers expose the population
                                # command under different names.  Keep both
                                # so global.serverinfo supplies the extended
                                # fields (Queued, Joining, EntityCount,
                                # Framerate, Uptime) while plain serverinfo
                                # remains compatible with standard WebRCON.
                                for cmd in (
                                    "global.serverinfo",
                                    "serverinfo",
                                    "global.playerlist",
                                    "playerlist",
                                ):
                                    identifier += 1
                                    try:
                                        await ws.send(json.dumps(
                                            {"Identifier": identifier, "Message": cmd, "Name": "WebRcon"}
                                        ))
                                    except Exception:
                                        return
                                await asyncio.sleep(RCON_REFRESH_SECONDS)

                                if s.last_data_time > 0:
                                    stale = time.monotonic() - s.last_data_time
                                    if s.online and stale > RCON_REFRESH_SECONDS * 2:
                                        log.warning("[%s] No serverinfo in %.0fs — marking offline", s.name, stale)
                                        s.online  = False
                                        s.current = 0
                                        s.queued  = 0
                                        s.players = []
                                        await self._push_update(s)

                        poll_task = asyncio.create_task(poller())

                        try:
                            async for raw in ws:
                                body = raw
                                if isinstance(raw, str):
                                    try:
                                        envelope = json.loads(raw)
                                        body = (envelope.get("Message", raw)
                                                if isinstance(envelope, dict) and "Message" in envelope
                                                else raw)
                                    except json.JSONDecodeError:
                                        body = raw

                                inner = body
                                if isinstance(body, str):
                                    try:
                                        inner = json.loads(body)
                                    except json.JSONDecodeError:
                                        inner = body

                                changed = False
                                if isinstance(inner, dict):
                                    if _parse_serverinfo(inner, s):
                                        changed = True
                                elif isinstance(inner, list):
                                    if _parse_playerlist(inner, s):
                                        changed = True
                                elif isinstance(inner, str):
                                    if (
                                        _parse_playerlist(inner, s)
                                        or _parse_serverinfo_text(inner, s)
                                        or _parse_text_status(inner, s)
                                    ):
                                        changed = True

                                if changed:
                                    await self._push_update(s)
                        finally:
                            poll_task.cancel()
                            try:
                                await poll_task
                            except asyncio.CancelledError:
                                pass

                except (websockets.ConnectionClosed, ConnectionRefusedError, OSError) as exc:
                    log.warning("[%s] RCON disconnected (%s): %s", s.name, url, exc)
                    if connected:
                        break
                    continue

                except asyncio.CancelledError:
                    return

                except Exception as exc:
                    err = str(exc)
                    if any(tok in type(exc).__name__ + err for tok in ("InvalidStatus", "HTTP", "501", "400", "403")):
                        log.warning("[%s] URL rejected (%s) — trying next", s.name, url)
                        working_url = None
                        continue
                    log.exception("[%s] RCON loop crashed", s.name)
                    break

                break

            # A WebRCON socket can close after delivering a valid response.
            # Do not briefly label a healthy server offline just because we
            # are reconnecting; only clear the panel after the data is stale.
            data_is_fresh = (
                s.last_data_time > 0
                and time.monotonic() - s.last_data_time <= RCON_REFRESH_SECONDS * 2
            )
            if not data_is_fresh:
                s.online  = False
                s.current = 0
                s.queued  = 0
                s.players = []
                await self._push_update(s)

            log.info("[%s] Reconnecting in %ds ...", s.name, RCON_REFRESH_SECONDS)
            try:
                await asyncio.sleep(RCON_REFRESH_SECONDS)
            except asyncio.CancelledError:
                return

    # ── Presence + status embed ───────────────────────────────────────────────

    async def _push_update(self, s: PopulationState) -> None:
        await self._update_presence(s)
        await self._update_status_message(s)

    async def _update_presence(self, s: PopulationState) -> None:
        if not self.bot.is_ready():
            return
        # Use the first state as the primary for presence
        primary = next(iter(self.states.values()), s) if self.states else s
        if primary.server_id != s.server_id and len(self.states) > 1:
            return
        try:
            if s.online:
                await self.bot.change_presence(
                    status=discord.Status.online,
                    activity=discord.Game(name=f"🎮 Players: {s.current}/{s.maximum} | ⏳ Queue: {s.queued}"),
                )
            else:
                await self.bot.change_presence(
                    status=discord.Status.dnd,
                    activity=discord.Game(name=f"🔴 Offline | {s.name}"),
                )
        except Exception:
            log.exception("[PopCog] Failed to set presence")

    async def _update_status_message(self, s: PopulationState) -> None:
        if not self.bot.is_ready():
            return

        # Find all guilds that have a status channel set
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT guild_id, value FROM settings WHERE key=?",
                (_CHAN_KEY,),
            )
            rows = await cur.fetchall()

        for row in rows:
            guild_id   = int(row["guild_id"])
            channel_id = int(row["value"])
            channel    = self.bot.get_channel(channel_id)
            if not isinstance(channel, discord.TextChannel):
                continue

            # Build embed — _build_pop_embed reads builtins.THUMBNAIL_URL at call-time
            embed  = _build_pop_embed(s, with_gif=True)
            view   = OnlinePlayersView(server_id=s.server_id)
            msg_key = f"{guild_id}:{s.server_id}"
            cached  = self._status_messages.get(msg_key)

            if cached is None:
                # Try to find an existing message in the channel
                try:
                    expected = s.name.lower()
                    async for m in channel.history(limit=50):
                        if m.author.id == self.bot.user.id and m.embeds:
                            if (m.embeds[0].title or "").lower() == expected:
                                cached = m
                                self._status_messages[msg_key] = m
                                break
                except Exception:
                    pass

            if cached is not None:
                try:
                    await cached.edit(embed=embed, view=view)
                    continue
                except (discord.NotFound, discord.HTTPException):
                    self._status_messages.pop(msg_key, None)
                    cached = None

            # Post a new message — only attach the gif if no THUMBNAIL_URL is set
            try:
                file = _gif() if not _current_thumb() else None
                if file:
                    msg = await channel.send(file=file, embed=embed, view=view)
                else:
                    msg = await channel.send(embed=embed, view=view)
                self._status_messages[msg_key] = msg
            except Exception:
                log.exception("[PopCog] Failed to post status message in guild %s", guild_id)

    # ── /pop command ──────────────────────────────────────────────────────────

    async def _server_autocomplete(self, inter: discord.Interaction, current: str):
        return [
            app_commands.Choice(name=s.name, value=s.server_id)
            for s in self.states.values()
            if current.lower() in s.name.lower()
        ][:25]

    @app_commands.command(name="pop", description="Show the current server population")
    @app_commands.describe(server="The server to check (leave blank for all)")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def pop(self, inter: discord.Interaction, server: str = "") -> None:
        await inter.response.defer(ephemeral=True)

        if not self.states:
            return await inter.followup.send(
                "ℹ️ No game server is configured yet. An administrator can add one with "
                "**/pop-server add**.",
                ephemeral=True,
            )

        if server and server in self.states:
            targets = [self.states[server]]
        else:
            targets = list(self.states.values())

        unavailable = [s for s in targets if not s.online]
        targets = [s for s in targets if s.online]
        if not targets:
            return await inter.followup.send(
                _rcon_unavailable_message(unavailable),
                ephemeral=True,
            )

        # Build embeds — thumbnail URL is read at call-time inside _build_pop_embed
        thumb = _current_thumb()
        if thumb:
            # Using a URL thumbnail — no need for a file attachment
            embeds = [_build_pop_embed(s) for s in targets]
            file   = None
        else:
            # Try to attach the local gif for the first embed only
            file   = _gif()
            embeds = [_build_pop_embed(s) for s in targets]
            if file:
                embeds[0].set_thumbnail(url="attachment://raze-r.gif")

        view = OnlinePlayersView(server_id=targets[0].server_id if targets else "")
        kwargs: dict = {"embeds": embeds[:10], "view": view, "ephemeral": True}
        if unavailable:
            kwargs["content"] = _rcon_unavailable_message(unavailable)
        if file:
            kwargs["file"] = file
        await inter.followup.send(**kwargs)

    @commands.command(name="pop", help="Show the current server population")
    @commands.guild_only()
    async def pop_prefix(self, ctx: commands.Context) -> None:
        """Public prefix version: !pop."""
        if not self.states:
            return await ctx.send(
                "ℹ️ No game server is configured yet. An administrator can add one with "
                "**/pop-server add**."
            )

        targets = list(self.states.values())
        unavailable = [s for s in targets if not s.online]
        targets = [s for s in targets if s.online]
        if not targets:
            return await ctx.send(_rcon_unavailable_message(unavailable))

        thumb = _current_thumb()
        if thumb:
            embeds = [_build_pop_embed(s) for s in targets[:10]]
            file = None
        else:
            file = _gif()
            embeds = [_build_pop_embed(s) for s in targets[:10]]
            if file:
                embeds[0].set_thumbnail(url="attachment://raze-r.gif")

        view = OnlinePlayersView(server_id=targets[0].server_id)
        kwargs: dict = {"embeds": embeds, "view": view}
        if unavailable:
            kwargs["content"] = _rcon_unavailable_message(unavailable)
        if file:
            kwargs["file"] = file
        await ctx.send(**kwargs)

    pop_server = app_commands.Group(
        name="pop-server",
        description="Manage servers used by population tracking",
    )

    @pop_server.command(
        name="add",
        description="Add a server for population tracking (admin only)",
    )
    async def pop_server_add(self, inter: discord.Interaction) -> None:
        """Open PopCog's self-contained RCON server modal."""
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (
            isinstance(inter.user, discord.Member)
            and inter.user.guild_permissions.administrator
        ):
            return await inter.response.send_message("❌ Administrator only.", ephemeral=True)

        await inter.response.send_modal(AddPopServerModal(self, inter.guild.id))

    # ── /pop-status commands ──────────────────────────────────────────────────

    pop_status = app_commands.Group(
        name="pop-status",
        description="Configure the live server status embed",
    )

    @pop_status.command(name="setchannel", description="Set the channel for live server status embeds (admin only)")
    @app_commands.describe(channel="Channel where the live status embed will be posted")
    async def pop_status_setchannel(self, inter: discord.Interaction, channel: discord.TextChannel) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member) and inter.user.guild_permissions.administrator):
            return await inter.response.send_message("❌ Administrator only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)
        await self._set_setting(inter.guild.id, _CHAN_KEY, str(channel.id))

        # Clear cached messages so they get re-posted in the new channel
        for key in [k for k in self._status_messages if k.startswith(f"{inter.guild.id}:")]:
            self._status_messages.pop(key, None)

        await inter.followup.send(
            f"✅ Live status embeds will be posted in {channel.mention}.\n"
            f"They'll appear on the next RCON update (within {RCON_REFRESH_SECONDS}s).",
            ephemeral=True,
        )

    @pop_status.command(name="unsetchannel", description="Remove the live status embed channel (admin only)")
    async def pop_status_unsetchannel(self, inter: discord.Interaction) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member) and inter.user.guild_permissions.administrator):
            return await inter.response.send_message("❌ Administrator only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)
        await self._del_setting(inter.guild.id, _CHAN_KEY)
        await inter.followup.send("✅ Live status channel removed.", ephemeral=True)

    @pop_status.command(name="post", description="Force-post the status embed now (admin only)")
    async def pop_status_post(self, inter: discord.Interaction) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not (isinstance(inter.user, discord.Member) and inter.user.guild_permissions.administrator):
            return await inter.response.send_message("❌ Administrator only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)
        for s in self.states.values():
            await self._push_update(s)
        await inter.followup.send("✅ Status embeds refreshed.", ephemeral=True)

    # ── Thumbnail management ──────────────────────────────────────────────────

    @app_commands.command(name="set-thumbnail", description="Set the bot thumbnail used in all embeds (admin only)")
    @app_commands.describe(url="Direct image URL (jpg/png/gif) — use Imgur for a permanent link")
    async def set_thumbnail(self, inter: discord.Interaction, url: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        member = inter.guild.get_member(inter.user.id)
        if not member or not member.guild_permissions.administrator:
            return await inter.response.send_message("❌ Admins only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)
        builtins.THUMBNAIL_URL = url
        await self._set_setting(inter.guild.id, "thumbnail_url", url)
        embed = discord.Embed(title="✅ Thumbnail Updated", color=getattr(builtins, "THEME_COLOR", 0x00C8FF))
        embed.set_thumbnail(url=url)
        embed.add_field(name="URL", value=url, inline=False)
        await inter.followup.send(embed=embed, ephemeral=True)
        log.info("[Thumbnail] set by %s: %s", inter.user, url)

    @app_commands.command(name="get-thumbnail", description="Show the current bot thumbnail")
    async def get_thumbnail(self, inter: discord.Interaction) -> None:
        await inter.response.defer(ephemeral=True)
        url = _current_thumb()
        if not url:
            return await inter.followup.send("No thumbnail is currently set.", ephemeral=True)
        embed = discord.Embed(title="Current Thumbnail", color=getattr(builtins, "THEME_COLOR", 0x00C8FF))
        embed.set_thumbnail(url=url)
        embed.add_field(name="URL", value=url, inline=False)
        await inter.followup.send(embed=embed, ephemeral=True)

    @app_commands.command(name="reset-thumbnail", description="Remove the saved thumbnail (admin only)")
    async def reset_thumbnail(self, inter: discord.Interaction) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        member = inter.guild.get_member(inter.user.id)
        if not member or not member.guild_permissions.administrator:
            return await inter.response.send_message("❌ Admins only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)
        builtins.THUMBNAIL_URL = ""
        await self._del_setting(inter.guild.id, "thumbnail_url")
        await inter.followup.send("✅ Thumbnail removed.", ephemeral=True)
        log.info("[Thumbnail] reset by %s", inter.user)

    @commands.Cog.listener()
    async def on_ready(self) -> None:
        """Restore saved thumbnail URL from DB on startup."""
        for guild in self.bot.guilds:
            saved = await self._get_setting(guild.id, "thumbnail_url")
            if saved:
                builtins.THUMBNAIL_URL = saved
                log.info("[Thumbnail] Restored URL from DB (guild %s): %s", guild.id, saved)
                return

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(self, inter: discord.Interaction, error: app_commands.AppCommandError) -> None:
        msg = "An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ Administrator only."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


class AddPopServerModal(discord.ui.Modal, title="Add Population Server"):
    """Self-contained RCON server form for /pop-server add."""

    def __init__(self, cog: PopCog, guild_id: int) -> None:
        super().__init__()
        self.cog = cog
        self.guild_id = guild_id

        self.server_name = discord.ui.TextInput(
            label="Server name",
            placeholder="Example: RAZE Main",
            max_length=100,
            required=True,
        )
        self.host = discord.ui.TextInput(
            label="RCON host",
            placeholder="Example: 127.0.0.1",
            max_length=255,
            required=True,
        )
        self.port = discord.ui.TextInput(
            label="RCON port",
            placeholder="Example: 28016",
            max_length=5,
            required=True,
        )
        self.password = discord.ui.TextInput(
            label="RCON password",
            style=discord.TextStyle.short,
            max_length=255,
            required=True,
        )

        for field in (self.server_name, self.host, self.port, self.password):
            self.add_item(field)

    async def on_submit(self, inter: discord.Interaction) -> None:
        name = str(self.server_name.value).strip()
        host = str(self.host.value).strip()
        password = str(self.password.value)
        port_text = str(self.port.value).strip()

        if not name or not host or not password:
            return await inter.response.send_message(
                "❌ Server name, RCON host, and password are required.",
                ephemeral=True,
            )

        if not port_text.isdigit() or not 1 <= int(port_text) <= 65535:
            return await inter.response.send_message(
                "❌ RCON port must be a number from 1 to 65535.",
                ephemeral=True,
            )

        try:
            await self.cog._add_server(
                guild_id=self.guild_id,
                name=name,
                host=host,
                port=int(port_text),
                password=password,
            )
            await self.cog._reload_servers()
        except Exception:
            log.exception("[PopCog] Failed to save server entered through modal")
            return await inter.response.send_message(
                "❌ I couldn't save that server. Check the bot logs for details.",
                ephemeral=True,
            )

        await inter.response.send_message(
            f"✅ **{name}** was added. Population tracking will connect shortly.",
            ephemeral=True,
        )


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(PopCog(bot))