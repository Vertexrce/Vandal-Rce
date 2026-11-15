# cogs/logs.py  (FIXED v2 — 5-second batched console sends + auth levels)
# Logs Cog — Admin give/spawn detection on providers with a supported RCON feed
#
# Changes from v1:
#   • Live console now SENDS a new embed every 5 seconds (instead of editing
#     a single pinned message) so nothing is missed and the channel looks like
#     a proper live tail.
#   • Keepalive loop also calls `global.players` every 60 s so auth-level
#     lines (VIP / Admin / Moderator player lists) appear in the console feed.
#   • All raw RCON output is captured — not just give events or serverinfo.
#   • Dropped _ConsoleState.message; it now holds the TextChannel so it can
#     send fresh embeds instead of editing.
#
# Channels used (set with /setupchannels):
#   admin_logs_channel   — "🎁 In-Game Item Given" embeds
#   console_logs_channel — batched console embeds sent every 5 s

from __future__ import annotations

import asyncio
import json
import inspect
import logging
import re
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import aiosqlite
import discord
from discord.ext import commands, tasks

from db import DB_PATH
from helpers.rcon import is_nitrado_rce_mode
try:
    from config import THEME_COLOR, THUMBNAIL_URL, SERVER_NAME
except ImportError:
    import builtins as _builtins
    THEME_COLOR   = getattr(_builtins, "THEME_COLOR",   0xFF2400)
    THUMBNAIL_URL = getattr(_builtins, "THUMBNAIL_URL", "")
    SERVER_NAME   = getattr(_builtins, "SERVER_NAME",   "Server")


log = logging.getLogger("logs_cog")

# ── Embed styling ──────────────────────────────────────────────────────────────


# Discord hard limit for embed descriptions
EMBED_DESCRIPTION_LIMIT = 4096
DESCRIPTION_SAFE_LIMIT  = 3900        # leave headroom below the hard limit

# How long (seconds) to batch console lines before sending a new embed.
# Set to 5 s as requested.
CONSOLE_BATCH_SECONDS = 5

# How often (seconds) the keepalive loop also requests auth/player data.
AUTH_POLL_INTERVAL = 60               # every 60 s — shows VIP/Admin/Moderator lists

# ── Prefix stripper ────────────────────────────────────────────────────────────

_RE_PREFIX = re.compile(
    r"^\s*(?:\[(?:Admin|RCON|ServerVar|Console|ItemListPanel|Server|Log)\]\s*)+",
    re.IGNORECASE,
)

def _strip_prefix(line: str) -> str:
    return _RE_PREFIX.sub("", line).strip()


# ── Give-line regex patterns ───────────────────────────────────────────────────

_RE_GIVING = re.compile(
    r"(?:\[Console\]\s+)?giving\s+(.+?)\s+(\d+)\s+x\s+(.+)",
    re.IGNORECASE,
)
_RE_GAVETO = re.compile(
    r"GaveTo\s+(.+?)\s+(\S+)\s+(\d+)",
    re.IGNORECASE,
)
_RE_ADMINGIVE_COLON = re.compile(
    r"AdminGive[:\s]+(.+?)\s+got\s+(\d+)\s+x\s+(.+)",
    re.IGNORECASE,
)
_RE_INV_GIVE = re.compile(
    r"inventory\.give\S*\s+(\S+)\s+(\S+)\s+(\d+)",
    re.IGNORECASE,
)
_RE_YOU_GAVE = re.compile(
    r"you\s+gave\s+(.+?)\s+(\d+)\s+x\s+(.+)",
    re.IGNORECASE,
)
_RE_GAVE = re.compile(
    r"^gave\s+(.+?)\s+(\d+)\s+x\s+(.+)",
    re.IGNORECASE,
)
_RE_ADMINSPAWN = re.compile(
    r"AdminSpawn\s+(.+?)\s+(\S+)\s+(\d+)",
    re.IGNORECASE,
)
_RE_ADMINGIVE_NOCOLON = re.compile(
    r"AdminGive\s+(.+?)\s+(\S+)\s+(\d+)",
    re.IGNORECASE,
)

_RCON_SOURCE_HINTS = ("[Console]", "RCON", "inventory.give", "inventory.giveall")


def _parse_give_line(raw: str) -> Optional[Dict[str, str]]:
    """Return a dict with recipient/item/quantity/source or None."""
    line = raw.strip()
    source = "In-Game Admin Panel"
    if any(hint.lower() in line.lower() for hint in _RCON_SOURCE_HINTS):
        source = "RCON Console"
    stripped = _strip_prefix(line)

    for candidate in (stripped, line):
        m = _RE_GIVING.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "quantity": m.group(2).strip(), "item": m.group(3).strip(), "source": source}
        m = _RE_ADMINGIVE_COLON.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "quantity": m.group(2).strip(), "item": m.group(3).strip(), "source": source}
        m = _RE_GAVETO.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "item": m.group(2).strip(), "quantity": m.group(3).strip(), "source": source}
        m = _RE_INV_GIVE.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "item": m.group(2).strip(), "quantity": m.group(3).strip(), "source": "RCON Console"}
        m = _RE_YOU_GAVE.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "quantity": m.group(2).strip(), "item": m.group(3).strip(), "source": source}
        m = _RE_GAVE.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "quantity": m.group(2).strip(), "item": m.group(3).strip(), "source": source}
        m = _RE_ADMINSPAWN.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "item": m.group(2).strip(), "quantity": m.group(3).strip(), "source": "In-Game Admin Panel"}
        m = _RE_ADMINGIVE_NOCOLON.match(candidate)
        if m:
            return {"recipient": m.group(1).strip(), "item": m.group(2).strip(), "quantity": m.group(3).strip(), "source": source}

    return None


# ── DB helpers ─────────────────────────────────────────────────────────────────

async def _init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        # console_log_messages table no longer needed (we send new messages, not
        # edit a pinned one), but we keep it for backwards-compat in case it
        # already exists in production.
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS console_log_messages (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                channel_id TEXT    NOT NULL,
                message_id TEXT    NOT NULL,
                PRIMARY KEY (guild_id, server_id)
            )
            """
        )
        await db.commit()


async def _fetchone(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchone()


async def _fetchall(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchall()


async def _get_admin_logs_channel(guild_id: int, server_id: str) -> Optional[int]:
    row = await _fetchone(
        "SELECT admin_logs_channel FROM server_channels WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    if row and row["admin_logs_channel"]:
        try:
            return int(row["admin_logs_channel"])
        except (TypeError, ValueError):
            pass
    return None


async def _get_console_logs_channel(guild_id: int, server_id: str) -> Optional[int]:
    row = await _fetchone(
        "SELECT console_logs_channel FROM server_channels WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    if row and row["console_logs_channel"]:
        try:
            return int(row["console_logs_channel"])
        except (TypeError, ValueError):
            pass
    return None


async def _get_command_log_channels(
    guild_id: int,
    server_name: Optional[str] = None,
) -> List[int]:
    """Return configured command-log channels for one server or the whole guild."""
    try:
        if server_name:
            rows = await _fetchall(
                """
                SELECT sc.command_logs_channel
                  FROM server_channels AS sc
                  JOIN game_servers AS gs
                    ON gs.guild_id=sc.guild_id AND gs.server_id=sc.server_id
                 WHERE sc.guild_id=?
                   AND LOWER(gs.name)=LOWER(?)
                   AND sc.command_logs_channel IS NOT NULL
                """,
                (guild_id, server_name),
            )
        else:
            rows = await _fetchall(
                """
                SELECT command_logs_channel
                  FROM server_channels
                 WHERE guild_id=? AND command_logs_channel IS NOT NULL
                """,
                (guild_id,),
            )
    except Exception:
        # server_setup.py owns this table and may not have created it yet.
        return []

    channel_ids: List[int] = []
    for row in rows:
        try:
            channel_id = int(row["command_logs_channel"])
        except (TypeError, ValueError, KeyError):
            continue
        if channel_id not in channel_ids:
            channel_ids.append(channel_id)
    return channel_ids


async def _get_server_name(guild_id: int, server_id: str) -> str:
    row = await _fetchone(
        "SELECT name FROM game_servers WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    return row["name"] if row else server_id


# ── Embed builders ──────────────────────────────────────────────────────────────

def _build_give_embed(
    recipient: str,
    item: str,
    quantity: str,
    server_name: str,
    source: str,
) -> discord.Embed:
    embed = discord.Embed(
        title="🎁 In-Game Item Given",
        color=THEME_COLOR,
        timestamp=datetime.now(timezone.utc),
    )
    embed.add_field(name="Recipient", value=recipient,   inline=True)
    embed.add_field(name="Item",      value=item,        inline=True)
    embed.add_field(name="Quantity",  value=quantity,    inline=True)
    embed.add_field(name="Server",    value=server_name, inline=True)
    embed.add_field(name="Source",    value=source,      inline=True)
    embed.set_footer(text=f"Admin Give Log  •  {server_name}")
    return embed


def _format_console_entry(raw_line: str) -> str:
    """
    Format one raw RCON line into the two-block style shown in the screenshots:

        [H:MM:SS AM] Raw Message: "..."
        [H:MM:SS AM] Structured Data: { ... }
    """
    try:
        packet = json.loads(raw_line)
        message_text = str(packet.get("Message", raw_line))
        identifier  = packet.get("Identifier", 0)
        msg_type    = packet.get("Type", "Generic")
        stacktrace  = packet.get("Stacktrace", "")
    except Exception:
        message_text = raw_line
        identifier   = 0
        msg_type     = "Generic"
        stacktrace   = ""

    structured = {
        "content":     message_text,
        "Identifier":  identifier,
        "Type":        msg_type,
        "Stacktrace":  stacktrace,
    }

    ts = datetime.now().strftime("%I:%M:%S %p").lstrip("0")
    escaped = message_text.replace('"', '\\"')

    return (
        f'[{ts}] **Raw Message:** "{escaped}"\n'
        f"[{ts}] **Structured Data:**\n"
        f"```json\n{json.dumps(structured, indent=2)}\n```\n"
    )


def _build_console_embed(server_name: str, body: str) -> discord.Embed:
    embed = discord.Embed(
        title=f"🖥️ Console - {server_name}",
        description=body or "_No output in this window._",
        color=THEME_COLOR,
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_footer(text=f"Live Console  •  {server_name}")
    return embed


def _command_option(inter: discord.Interaction, name: str):
    """Read a slash-command option from discord.py's flattened Namespace."""
    namespace = getattr(inter, "namespace", None)
    if namespace is not None:
        try:
            value = getattr(namespace, name)
            if value is not None:
                return value
        except (AttributeError, TypeError):
            pass

    # Fallback for older discord.py versions or unusual command payloads.
    def walk(options):
        for option in options or []:
            if option.get("name") == name:
                return option.get("value")
            value = walk(option.get("options"))
            if value is not None:
                return value
        return None

    try:
        return walk(getattr(inter, "data", {}).get("options", []))
    except AttributeError:
        return None


def _command_label(
    inter: discord.Interaction,
    command: Optional[discord.app_commands.Command] = None,
) -> str:
    command = command or getattr(inter, "command", None)
    qualified_name = getattr(command, "qualified_name", None)
    if qualified_name:
        return f"/{qualified_name}"
    name = getattr(command, "name", None) or str(getattr(inter, "data", {}).get("name", "unknown"))
    return f"/{name}"


def _build_command_log_embed(
    *,
    command: str,
    user: discord.abc.User,
    server_name: Optional[str],
    success: bool,
    details: Optional[str] = None,
    command_input: Optional[str] = None,
) -> discord.Embed:
    embed = discord.Embed(
        title="📋 Command Used" if success else "⚠️ Command Failed",
        color=THEME_COLOR if success else 0xFF0000,
        timestamp=datetime.now(timezone.utc),
    )
    embed.add_field(name="User", value=f"{user.mention} (`{user.id}`)", inline=True)
    embed.add_field(name="Command", value=f"`{command}`", inline=True)
    embed.add_field(name="Server", value=server_name or "All configured servers", inline=True)
    if command_input:
        embed.add_field(
            name="Command Input",
            value=f"```text\n{command_input[:1800]}\n```",
            inline=False,
        )
    if details:
        embed.add_field(name="Details", value=details[:1000], inline=False)
    embed.set_footer(text="Command Logs")
    return embed


# ── Live console batching state ────────────────────────────────────────────────

class _ConsoleState:
    """
    Collects raw RCON lines for CONSOLE_BATCH_SECONDS, then sends a NEW embed
    to the channel.  One embed per 5-second window = a clean live tail.
    """

    def __init__(self, server_name: str, channel: discord.TextChannel):
        self.server_name = server_name
        self.channel     = channel
        self.pending: List[str] = []
        self._lock        = asyncio.Lock()
        self._sender_task: Optional[asyncio.Task] = None

    async def enqueue(self, raw_line: str) -> None:
        async with self._lock:
            self.pending.append(raw_line)
            if self._sender_task is None or self._sender_task.done():
                self._sender_task = asyncio.ensure_future(self._flush_loop())

    async def _flush_loop(self) -> None:
        # Wait for the batch window to fill up
        await asyncio.sleep(CONSOLE_BATCH_SECONDS)

        async with self._lock:
            batch, self.pending = self.pending, []

        if not batch:
            return

        # Build description from every line in this window
        parts: List[str] = []
        total = 0
        for raw_line in batch:
            entry = _format_console_entry(raw_line)
            if total + len(entry) > DESCRIPTION_SAFE_LIMIT:
                # Too long — trim oldest entries
                break
            parts.append(entry)
            total += len(entry)

        # If the whole batch exceeds the limit just take the tail
        body = "".join(parts)
        if len(body) > DESCRIPTION_SAFE_LIMIT:
            body = body[-DESCRIPTION_SAFE_LIMIT:]

        embed = _build_console_embed(self.server_name, body)
        try:
            await self.channel.send(embed=embed)
        except discord.Forbidden:
            log.warning("[Logs] Missing send perms in console_logs channel for %s", self.server_name)
        except discord.HTTPException as exc:
            log.debug("[Logs] Console send failed for %s: %s", self.server_name, exc)


# ── Persistent WebSocket listener ──────────────────────────────────────────────

async def _logs_server_listener(
    guild_id: int,
    server_id: str,
    host: str,
    port: int,
    password: str,
    stop_event: asyncio.Event,
    on_give,
    on_line,
) -> None:
    try:
        import websockets
    except ImportError:
        log.error("[Logs] websockets package not installed")
        return

    pw_esc = password.replace("/", "%2F")
    candidates = [
        f"ws://{host}:{port}",
        f"ws://{host}:{port}/{pw_esc}",
        f"ws://{host}:{port}/?password={pw_esc}",
        f"ws://{host}:{port}/ws",
        f"ws://{host}:{port}/ws/{pw_esc}",
    ]

    while not stop_event.is_set():
        connected = False

        for url in candidates:
            if stop_event.is_set():
                return
            try:
                connect_options = {
                    "open_timeout": 10,
                    "close_timeout": 4,
                    "ping_interval": None,
                }
                # Avoid automatic HTTP proxy routing for raw game-server
                # WebSockets on websockets 15+.
                try:
                    if "proxy" in inspect.signature(websockets.connect).parameters:
                        connect_options["proxy"] = None
                except (TypeError, ValueError):
                    pass
                ws = await asyncio.wait_for(
                    websockets.connect(url, **connect_options),
                    timeout=12,
                )
            except Exception as exc:
                log.debug("[Logs] Cannot connect %s: %s", url, exc)
                continue

            connected = True
            from helpers.rcon import register_command_socket, unregister_command_socket
            register_command_socket(host, port, password, ws, url)
            log.info("[Logs] Listening on configured WebSocket endpoint (guild=%d server=%s)", guild_id, server_id)

            async def _keepalive(ws=ws):
                """
                Every 30 s: send serverinfo (keeps connection alive + shows player count).
                Every 60 s (AUTH_POLL_INTERVAL): also send global.players so auth-level
                lines (VIP / Admin / Moderator) flow into the console embed.
                """
                tick = 0
                while True:
                    await asyncio.sleep(30)
                    tick += 1
                    try:
                        await ws.send(json.dumps({"Identifier": 0, "Message": "serverinfo", "Name": "LOGS"}))
                    except Exception:
                        return
                    # Pull auth levels every AUTH_POLL_INTERVAL seconds
                    if tick * 30 % AUTH_POLL_INTERVAL == 0:
                        try:
                            await ws.send(json.dumps({"Identifier": 0, "Message": "global.players", "Name": "LOGS"}))
                        except Exception:
                            return

            ka = asyncio.ensure_future(_keepalive())
            try:
                async for raw in ws:
                    if stop_event.is_set():
                        break

                    # Route matching command replies to callers using this same
                    # persistent socket before forwarding the line to the console.
                    from helpers.rcon import dispatch_command_response
                    await dispatch_command_response(host, port, password, raw)

                    # Every raw line goes to the live console embed — no filtering
                    asyncio.ensure_future(on_line(guild_id, server_id, str(raw)))

                    try:
                        data = json.loads(raw)
                        line = str(data.get("Message", ""))
                    except Exception:
                        line = str(raw)

                    give = _parse_give_line(line)
                    if give:
                        log.debug("[Logs] Give detected on %s: %s", server_id, give)
                        asyncio.ensure_future(on_give(guild_id, server_id, give))

            except Exception as exc:
                log.debug("[Logs] Connection dropped for %s: %s", server_id, exc)
            finally:
                ka.cancel()
                unregister_command_socket(host, port, password, ws)
                try:
                    await ws.close()
                except Exception:
                    pass
            break

        if stop_event.is_set():
            return

        delay = 60 if not connected else 10
        log.debug("[Logs] Reconnect in %ds for server=%s", delay, server_id)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass


# ── Cog ────────────────────────────────────────────────────────────────────────

class LogsCog(commands.Cog):
    """
    Watches registered game servers only when the selected provider supports
    external RCON. Nitrado Rust Console Edition has no external RCON feed, so
    live give/spawn detection and console streaming are disabled in that mode.
    """

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._listeners:          Dict[Tuple[int, str], asyncio.Task]  = {}
        self._stop_events:        Dict[Tuple[int, str], asyncio.Event] = {}
        self._console_states:     Dict[Tuple[int, str], _ConsoleState] = {}
        self._console_state_locks: Dict[Tuple[int, str], asyncio.Lock] = {}

    async def cog_load(self):
        await _init_db()
        await self._refresh_listeners()
        self._listener_refresh.start()
        log.info("[Logs] Cog loaded")

    async def cog_unload(self):
        self._listener_refresh.cancel()
        for ev in self._stop_events.values():
            ev.set()
        for task in self._listeners.values():
            task.cancel()
        self._listeners.clear()
        self._stop_events.clear()
        self._console_states.clear()
        log.info("[Logs] Cog unloaded")

    @tasks.loop(seconds=60)
    async def _listener_refresh(self):
        await self._refresh_listeners()

    @_listener_refresh.before_loop
    async def _before_refresh(self):
        await self.bot.wait_until_ready()

    async def _refresh_listeners(self):
        if is_nitrado_rce_mode():
            for key, task in list(self._listeners.items()):
                stop_event = self._stop_events.get(key)
                if stop_event:
                    stop_event.set()
                task.cancel()
            self._listeners.clear()
            self._stop_events.clear()
            if not getattr(self, "_nitrado_notice_logged", False):
                log.info("[Logs] Live RCON logs are disabled: Nitrado Rust Console Edition has no external RCON feed")
                self._nitrado_notice_logged = True
            return
        try:
            rows = await _fetchall(
                "SELECT guild_id, server_id, rcon_host, rcon_port, rcon_password FROM game_servers"
            )
        except Exception as exc:
            log.debug("[Logs] Could not query game_servers: %s", exc)
            return

        current_keys = {(int(r["guild_id"]), str(r["server_id"])) for r in rows}

        for key in list(self._listeners):
            if key not in current_keys:
                self._stop_events[key].set()
                self._listeners[key].cancel()
                del self._listeners[key]
                del self._stop_events[key]
                self._console_states.pop(key, None)
                log.info("[Logs] Stopped listener for %s", key)

        for row in rows:
            key = (int(row["guild_id"]), str(row["server_id"]))
            if key not in self._listeners or self._listeners[key].done():
                stop_ev = asyncio.Event()
                self._stop_events[key] = stop_ev
                task = asyncio.ensure_future(
                    _logs_server_listener(
                        int(row["guild_id"]),
                        str(row["server_id"]),
                        str(row["rcon_host"]),
                        int(row["rcon_port"]),
                        str(row["rcon_password"]),
                        stop_ev,
                        self._on_give,
                        self._on_line,
                    )
                )
                self._listeners[key] = task
                log.info("[Logs] Started listener for %s", key)

    async def _post_command_log(
        self,
        guild: discord.Guild,
        *,
        command: str,
        user: discord.abc.User,
        server_name: Optional[str] = None,
        success: bool = True,
        details: Optional[str] = None,
        command_input: Optional[str] = None,
    ) -> None:
        """Send command usage to the command-log channel configured by setupchannels."""
        channel_ids = await _get_command_log_channels(guild.id, server_name)
        # Commands without a server option are guild-wide.  If there is no
        # server-specific match, fan them out to every configured log channel.
        if not channel_ids and server_name:
            channel_ids = await _get_command_log_channels(guild.id)
        if not channel_ids:
            return

        embed = _build_command_log_embed(
            command=command,
            user=user,
            server_name=server_name,
            success=success,
            details=details,
            command_input=command_input,
        )
        for channel_id in channel_ids:
            channel = guild.get_channel(channel_id)
            if not isinstance(channel, discord.TextChannel):
                continue
            try:
                await channel.send(embed=embed)
            except discord.Forbidden:
                log.warning("[Logs] Missing send perms in command_logs channel %d", channel_id)
            except discord.HTTPException as exc:
                log.debug("[Logs] Command log send failed for %d: %s", channel_id, exc)

    @commands.Cog.listener()
    async def on_app_command_completion(
        self,
        interaction: discord.Interaction,
        command: discord.app_commands.Command,
    ) -> None:
        if not interaction.guild:
            return
        server = _command_option(interaction, "server")
        command_input = _command_option(interaction, "command")
        await self._post_command_log(
            interaction.guild,
            command=_command_label(interaction, command),
            user=interaction.user,
            server_name=str(server).strip() if server is not None else None,
            command_input=str(command_input).strip() if command_input is not None else None,
        )

    @commands.Cog.listener()
    async def on_app_command_error(
        self,
        interaction: discord.Interaction,
        error: discord.app_commands.AppCommandError,
    ) -> None:
        if not interaction.guild:
            return
        server = _command_option(interaction, "server")
        command_input = _command_option(interaction, "command")
        await self._post_command_log(
            interaction.guild,
            command=_command_label(interaction),
            user=interaction.user,
            server_name=str(server).strip() if server is not None else None,
            success=False,
            details=str(error),
            command_input=str(command_input).strip() if command_input is not None else None,
        )

    @commands.Cog.listener()
    async def on_command_completion(self, ctx: commands.Context) -> None:
        if not ctx.guild or not ctx.command:
            return
        server_name = None
        if isinstance(getattr(ctx, "kwargs", None), dict):
            server = ctx.kwargs.get("server")
            if server is not None:
                server_name = str(server).strip()
        await self._post_command_log(
            ctx.guild,
            command=f"!{ctx.command.qualified_name}",
            user=ctx.author,
            server_name=server_name,
            command_input=getattr(ctx.message, "content", None),
        )

    @commands.Cog.listener()
    async def on_command_error(self, ctx: commands.Context, error: Exception) -> None:
        if not ctx.guild or not ctx.command:
            return
        await self._post_command_log(
            ctx.guild,
            command=f"!{ctx.command.qualified_name}",
            user=ctx.author,
            success=False,
            details=str(error),
            command_input=getattr(ctx.message, "content", None),
        )

    async def _on_give(
        self,
        guild_id: int,
        server_id: str,
        give: Dict[str, str],
    ) -> None:
        """Post a give-event embed to admin_logs_channel."""
        channel_id = await _get_admin_logs_channel(guild_id, server_id)
        if not channel_id:
            return

        guild = self.bot.get_guild(guild_id)
        if not guild:
            return

        channel = guild.get_channel(channel_id)
        if not isinstance(channel, discord.TextChannel):
            return

        server_name = await _get_server_name(guild_id, server_id)
        embed = _build_give_embed(
            recipient=give["recipient"],
            item=give["item"],
            quantity=give["quantity"],
            server_name=server_name,
            source=give["source"],
        )
        try:
            await channel.send(embed=embed)
        except discord.Forbidden:
            log.warning("[Logs] Missing send perms in admin_logs channel %d", channel_id)
        except Exception:
            log.exception("[Logs] Failed to post admin give embed")

    async def _get_console_state(self, guild_id: int, server_id: str) -> Optional[_ConsoleState]:
        key = (guild_id, server_id)
        if key in self._console_states:
            return self._console_states[key]

        lock = self._console_state_locks.setdefault(key, asyncio.Lock())
        async with lock:
            # Double-check after acquiring lock
            if key in self._console_states:
                return self._console_states[key]

            channel_id = await _get_console_logs_channel(guild_id, server_id)
            if not channel_id:
                return None

            guild = self.bot.get_guild(guild_id)
            if not guild:
                return None

            channel = guild.get_channel(channel_id)
            if not isinstance(channel, discord.TextChannel):
                return None

            server_name = await _get_server_name(guild_id, server_id)

            # _ConsoleState now holds the channel — it sends fresh embeds,
            # not edits a pinned message.
            state = _ConsoleState(server_name, channel)
            self._console_states[key] = state
            return state

    async def _on_line(self, guild_id: int, server_id: str, raw_line: str) -> None:
        """
        Called for every raw console line. Feeds the batched console embed
        and fans the line out to helpers.rcon so other cogs can subscribe
        without opening a second RCON connection.
        """
        try:
            state = await self._get_console_state(guild_id, server_id)
            if state:
                await state.enqueue(raw_line)
        except Exception:
            log.exception("[Logs] Failed to handle console line for %s/%s", guild_id, server_id)

        try:
            from helpers.rcon import emit_console_message
            try:
                data = json.loads(raw_line)
                line = str(data.get("Message", raw_line))
            except Exception:
                line = raw_line
            await emit_console_message(guild_id, server_id, line)
        except Exception:
            log.exception("[Logs] Failed to forward console line to helpers.rcon for %s/%s", guild_id, server_id)


async def setup(bot: commands.Bot):
    await bot.add_cog(LogsCog(bot))
