# cogs/raidguard.py  (Zorp — formerly Raid Guard)
# Zorp — Ascend Bot
#
# /zorp setup   server logs alerts size grace_minutes — admin: configure for a server
# /zorp enable  server                                — admin: enable Zorp
# /zorp disable server                               — admin: disable Zorp
# /zorp list    server                               — admin: list active zorps
# /zorp delete  server name                          — admin: manually delete a zorp
# /zorp force-set server name status                 — admin: force red/green
# /zorp status  server                               — user: check own zorp status
#
# Quick-chat trigger: d11_quick_chat_questions_slot_1  ("Can I build around here?")
# → captures player position, asks confirmation in chat
# → YES  (d11_quick_chat_yes)     → create green protection zorp
# → GOODBYE (d11_quick_chat_goodbye) → delete existing zorp
#
# Requires game_servers.py to be loaded first (uses send_rcon_command + game_servers table).

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import sqlite3
import time
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands
try:
    from config import THEME_COLOR, THUMBNAIL_URL, SERVER_NAME
except ImportError:
    import builtins as _builtins
    THEME_COLOR   = getattr(_builtins, "THEME_COLOR",   0xFF0000)
    THUMBNAIL_URL = getattr(_builtins, "THUMBNAIL_URL", "")
    SERVER_NAME   = getattr(_builtins, "SERVER_NAME",   "Server")


try:
    from db import DB_PATH  # type: ignore
except ImportError:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bot_data.db")

try:
    from cogs.game_servers import send_rcon_command  # type: ignore
except ImportError:
    send_rcon_command = None  # type: ignore


# ── Constants ─────────────────────────────────────────────────────────────────

COOLDOWN_S           = 0 * 60        # 10 minutes between bubble create requests
MIN_BUBBLE_DISTANCE  = 120            # minimum world units between two bubbles
TEAM_CHECK_INTERVAL  = 10            # zone status watcher runs every 10 seconds
RELATIONSHIP_CHECK_INTERVAL = 10      # active-Zorp team membership check every 10 seconds
COMMAND_SPACING      = 0.04           # 40 ms gap between RCON commands
STARTUP_GRACE        = 2 * 60        # watcher waits 2 min after bot start
AUTO_DELETE_OFFLINE  = 24 * 60 * 60  # auto-delete bubble 24 h after zone turns red
DEFAULT_BUBBLE_SIZE  = 50
OFFLINE_GRACE_DEFAULT = 0            # seconds before zone turns red (0 = immediate)

# ── Quick-chat IDs ─────────────────────────────────────────────────────────────
QUICKCHAT_TRIGGER = "d11_quick_chat_questions_slot_1"   # "Can I build around here?"
QUICKCHAT_YES     = "d11_quick_chat_responses_slot_0"   # "Yes"
QUICKCHAT_GOODBYE = "d11_quick_chat_responses_slot_6"   # "Goodbye"

TRIGGER_PROMPT_COOLDOWN = 10  # seconds before the same player can trigger the prompt again

# Known quick-chat prefix — used to detect quick-chats that arrive as "Chat" type
_QUICKCHAT_PREFIX = "d11_quick_chat"

PENDING_TIMEOUT      = 120   # seconds a pending confirmation stays alive
RCON_RECONNECT_DELAY = 30.0


def _normalize_game_phrase(value: str) -> str:
    """Normalize visible game chat so punctuation/case do not block matching."""
    return " ".join(re.sub(r"[^a-z0-9]+", " ", (value or "").casefold()).split())


def _quickchat_action(value: str) -> Optional[str]:
    """Return the Zorp action represented by an RCON chat/quick-chat value."""
    raw = (value or "").strip().casefold()
    phrase = _normalize_game_phrase(value)

    # Some RCE versions send the internal quick-chat ID, while others send
    # the visible localized text. Accept both forms.
    if raw in {
        QUICKCHAT_TRIGGER.casefold(),
        "d11_quick_chat_question_slot_1",
    } or phrase in {
        "can i build around here",
        "can i build here",
    }:
        return "trigger"

    if raw == QUICKCHAT_YES.casefold() or phrase in {"yes", "yeah", "yep"}:
        return "yes"

    if raw == QUICKCHAT_GOODBYE.casefold() or phrase in {"goodbye", "good bye"}:
        return "goodbye"

    return None

EMBED_OK   = 0x57F287
EMBED_ERR  = 0xED4245
EMBED_WARN = 0xFEE75C
# ── Grid helpers ──────────────────────────────────────────────────────────────

_LETTERS     = "ABCDEFGHIJKLMNOPQRSTUVW"
_GRID_MIN_X  = -1750
_GRID_MAX_Z  =  1749
_GRID_CELL_X = (-76 - _GRID_MIN_X) / 11
_GRID_CELL_Z = (_GRID_MAX_Z + 76) / 12


def _grid(x: float, z: float) -> str:
    col = max(0, min(22, int((x - _GRID_MIN_X) / _GRID_CELL_X)))
    row = max(0, min(22, int((_GRID_MAX_Z - z) / _GRID_CELL_Z)))
    return f"{_LETTERS[col]}{row}"


def _fmt_remaining(secs: float) -> str:
    if secs < 0:
        secs = 0
    t = math.ceil(secs)
    h, m, s = t // 3600, (t % 3600) // 60, t % 60
    if h:
        return f"{h}h {m}m {s}s"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


# ── DB bootstrap ──────────────────────────────────────────────────────────────

def _db_init() -> None:
    con = sqlite3.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raidguard_config (
            guild_id          INTEGER NOT NULL,
            server_id         TEXT    NOT NULL,
            logs_channel_id   TEXT,
            alerts_channel_id TEXT,
            size              INTEGER NOT NULL DEFAULT 50,
            enabled           INTEGER NOT NULL DEFAULT 0,
            offline_grace     INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (guild_id, server_id)
        )
    """)
    # Migration: add offline_grace to existing databases
    try:
        con.execute("ALTER TABLE raidguard_config ADD COLUMN offline_grace INTEGER NOT NULL DEFAULT 0")
        con.commit()
    except sqlite3.OperationalError:
        pass  # column already exists

    con.execute("""
        CREATE TABLE IF NOT EXISTS raidguard_bubbles (
            server_id      TEXT    NOT NULL,
            bubble_name    TEXT    NOT NULL,
            x              REAL    NOT NULL DEFAULT 0,
            y              REAL    NOT NULL DEFAULT 0,
            z              REAL    NOT NULL DEFAULT 0,
            grid           TEXT    NOT NULL DEFAULT '',
            size           INTEGER NOT NULL DEFAULT 50,
            created_at     INTEGER NOT NULL DEFAULT 0,
            team_id        INTEGER,
            leader_name    TEXT,
            members_json   TEXT    NOT NULL DEFAULT '[]',
            protected      INTEGER NOT NULL DEFAULT 0,
            offline_since  INTEGER,
            team_online    INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY (server_id, bubble_name)
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raidguard_cooldowns (
            server_id   TEXT    NOT NULL,
            player_name TEXT    NOT NULL,
            next_at     INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (server_id, player_name)
        )
    """)
    con.commit()
    con.close()


# ── Async helpers for game_servers table ──────────────────────────────────────

async def _gs_fetchone(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchone()


async def _gs_fetchall(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(q, p)
        return await cur.fetchall()


async def get_server_by_name(guild_id: int, name: str):
    return await _gs_fetchone(
        "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
        (guild_id, name),
    )


async def get_server_by_id(server_id: str):
    return await _gs_fetchone(
        "SELECT * FROM game_servers WHERE server_id=? LIMIT 1",
        (server_id,),
    )


async def list_all_servers():
    return await _gs_fetchall(
        "SELECT guild_id, server_id, rcon_host, rcon_port, rcon_password FROM game_servers"
    )


async def list_server_names(guild_id: int, current: str) -> list[str]:
    rows = await _gs_fetchall(
        "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (guild_id, f"%{current}%"),
    )
    return [r["name"] for r in rows]


# ── Sync helpers (offloaded via run_in_executor) ──────────────────────────────

def _run(fn, *args, **kwargs):
    import functools
    call = functools.partial(fn, *args, **kwargs) if kwargs else functools.partial(fn, *args)
    return asyncio.get_running_loop().run_in_executor(None, call)


def _get_cfg_sync(guild_id: int, server_id: str):
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM raidguard_config WHERE guild_id=? AND server_id=?",
            (guild_id, server_id),
        ).fetchone()
        con.close()
        return row
    except Exception:
        return None


def _set_cfg_sync(guild_id: int, server_id: str, **kwargs) -> None:
    con = sqlite3.connect(DB_PATH)
    exists = con.execute(
        "SELECT 1 FROM raidguard_config WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    ).fetchone()
    if not exists:
        con.execute(
            "INSERT INTO raidguard_config (guild_id, server_id) VALUES (?, ?)",
            (guild_id, server_id),
        )
    for k, v in kwargs.items():
        con.execute(
            f"UPDATE raidguard_config SET {k}=? WHERE guild_id=? AND server_id=?",
            (v, guild_id, server_id),
        )
    con.commit()
    con.close()


def _get_all_enabled_configs_sync():
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT * FROM raidguard_config WHERE enabled=1"
        ).fetchall()
        con.close()
        return rows
    except Exception:
        return []


def _get_enabled_cfg_for_server_sync(server_id: str):
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM raidguard_config WHERE server_id=? AND enabled=1 LIMIT 1",
            (server_id,),
        ).fetchone()
        con.close()
        return row
    except Exception:
        return None


def _get_bubbles_sync(server_id: str):
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        rows = con.execute(
            "SELECT * FROM raidguard_bubbles WHERE server_id=?",
            (server_id,),
        ).fetchall()
        con.close()
        return rows
    except Exception:
        return []


def _get_bubble_sync(server_id: str, bubble_name: str):
    try:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        row = con.execute(
            "SELECT * FROM raidguard_bubbles WHERE server_id=? AND LOWER(bubble_name)=LOWER(?)",
            (server_id, bubble_name),
        ).fetchone()
        con.close()
        return row
    except Exception:
        return None


def _save_bubble_sync(
    server_id: str, bubble_name: str,
    x: float, y: float, z: float, grid: str, size: int,
    team_id: Optional[int], leader_name: Optional[str], members: list[str],
    protected: bool, offline_since: Optional[int], team_online: bool,
) -> None:
    con = sqlite3.connect(DB_PATH)
    con.execute(
        """INSERT INTO raidguard_bubbles
               (server_id, bubble_name, x, y, z, grid, size, created_at,
                team_id, leader_name, members_json, protected, offline_since, team_online)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(server_id, bubble_name) DO UPDATE SET
               x=excluded.x, y=excluded.y, z=excluded.z,
               grid=excluded.grid, size=excluded.size,
               team_id=excluded.team_id, leader_name=excluded.leader_name,
               members_json=excluded.members_json,
               protected=excluded.protected,
               offline_since=excluded.offline_since,
               team_online=excluded.team_online""",
        (
            server_id, bubble_name, x, y, z, grid, size, int(time.time()),
            team_id, leader_name, json.dumps(members),
            1 if protected else 0, offline_since, 1 if team_online else 0,
        ),
    )
    con.commit()
    con.close()


def _delete_bubble_sync(server_id: str, bubble_name: str) -> int:
    con = sqlite3.connect(DB_PATH)
    cur = con.execute(
        "DELETE FROM raidguard_bubbles WHERE server_id=? AND LOWER(bubble_name)=LOWER(?)",
        (server_id, bubble_name),
    )
    rows = cur.rowcount
    con.commit()
    con.close()
    return rows


def _get_cooldown_sync(server_id: str, player_name: str) -> int:
    try:
        con = sqlite3.connect(DB_PATH)
        row = con.execute(
            "SELECT next_at FROM raidguard_cooldowns WHERE server_id=? AND LOWER(player_name)=LOWER(?)",
            (server_id, player_name),
        ).fetchone()
        con.close()
        return row[0] if row else 0
    except Exception:
        return 0


def _set_cooldown_sync(server_id: str, player_name: str, next_at: int) -> None:
    con = sqlite3.connect(DB_PATH)
    con.execute(
        """INSERT INTO raidguard_cooldowns (server_id, player_name, next_at)
           VALUES (?, ?, ?)
           ON CONFLICT(server_id, player_name) DO UPDATE SET next_at=excluded.next_at""",
        (server_id, player_name.lower(), next_at),
    )
    con.commit()
    con.close()


def _delete_cooldown_sync(server_id: str, player_name: str) -> None:
    try:
        con = sqlite3.connect(DB_PATH)
        con.execute(
            "DELETE FROM raidguard_cooldowns WHERE server_id=? AND LOWER(player_name)=LOWER(?)",
            (server_id, player_name),
        )
        con.commit()
        con.close()
    except Exception:
        pass


def _get_linked_ign_sync(guild_id: int, discord_id: int, server_id: Optional[str] = None) -> Optional[str]:
    try:
        con = sqlite3.connect(DB_PATH)
        if server_id:
            row = con.execute(
                "SELECT gamer_tag FROM player_links WHERE guild_id=? AND server_id=? AND discord_id=?",
                (guild_id, server_id, discord_id),
            ).fetchone()
        else:
            row = con.execute(
                "SELECT gamer_tag FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
                (guild_id, discord_id),
            ).fetchone()
        con.close()
        return row[0] if row else None
    except Exception:
        return None


# ── Game parsing ──────────────────────────────────────────────────────────────

def _extract_coords(raw: str) -> Optional[dict]:
    m = re.search(
        r"\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)",
        raw or "",
    )
    return {"x": float(m.group(1)), "y": float(m.group(2)), "z": float(m.group(3))} if m else None


def _dist3(a: dict, b: dict) -> float:
    dx, dy, dz = a["x"] - b["x"], a["y"] - b["y"], a["z"] - b["z"]
    return math.sqrt(dx*dx + dy*dy + dz*dz)


def _parse_team_info_all(raw: str) -> list[dict]:
    text = (
        str(raw or "")
        .replace("\\r", "\r")
        .replace("\\n", "\n")
        .replace("\r", "")
    )
    header_re = re.compile(
        r"(?im)^\s*(?:.*?:\s*)?[\"']?Team\s+(\d+)\s+"
        r"(?:members?|member\s+list)\s*:?\s*$"
    )
    headers = list(header_re.finditer(text))
    teams: list[dict] = []
    for index, header in enumerate(headers):
        team_id = int(header.group(1))
        block_start = header.end()
        block_end = headers[index + 1].start() if index + 1 < len(headers) else len(text)
        block = text[block_start:block_end]
        members: list[str] = []
        leader: Optional[str] = None
        for line in block.split("\n"):
            line = re.sub(r"<[^>]+>", "", line).strip()
            if not line:
                continue
            leader_label = re.search(
                r"(?:team\s+)?leader\s*[:=]\s*[\"']?(.+?)[\"']?$",
                line,
                re.IGNORECASE,
            )
            role_match = re.search(
                r"\b(LEADER|LEAD|OWNER|HOST|MEMBER)\b",
                line,
                re.IGNORECASE,
            )
            role = role_match.group(1).upper() if role_match else ""
            quoted_names = re.findall(r'"([^"]+)"', line)
            quoted_name = quoted_names[-1] if quoted_names else None
            if quoted_name:
                name = quoted_name.strip()
            elif leader_label:
                name = leader_label.group(1).strip()
            else:
                name = re.sub(r"^\s*\d{8,}\s+", "", line)
                name = re.sub(r"^\s*\d{8,}\s*[|:,-]\s*", "", name)
                name = re.sub(
                    r"\s*[\[(]\s*(?:LEADER|LEAD|OWNER|HOST|MEMBER)\s*[\])]\s*$",
                    "",
                    name,
                    flags=re.IGNORECASE,
                )
                name = re.sub(r"\s*(?:\[[^\]]*\]|\([^)]*\))\s*$", "", name)
                name = re.sub(r"\s+\d{8,}\s*$", "", name)
                name = name.strip(" []()\"'|,:")
            if not name or name.isdigit() or len(name) > 64:
                continue
            name_key = _team_player_key(name)
            if not name_key or name_key in {_team_player_key(member) for member in members}:
                continue
            members.append(name)
            if role in {"LEADER", "LEAD", "OWNER", "HOST"} or leader_label:
                leader = name
        if members or leader:
            teams.append({"id": team_id, "leader_name": leader, "members": members})
    return teams


def _team_player_key(value: str) -> str:
    value = re.sub(r"^\s*\[[^\]\r\n]{1,32}\]\s*", "", str(value or ""))
    value = re.sub(r"<[^>]+>", "", value)
    return "".join(char.casefold() for char in value if char.isalnum())


def _find_team_for_player(teams: list[dict], player_name: str) -> Optional[dict]:
    target = _team_player_key(player_name)
    for t in teams:
        if any(_team_player_key(m) == target for m in t.get("members", [])):
            return t
    return None


def _parse_relationship_team(raw: str, player_name: str) -> Optional[dict]:
    """Parse relationshipmanager.findplayerteam output.

    The plugin has returned both the normal ``Team N members:`` format and
    looser text/JSON formats across RCE/RCON versions.  An empty or error
    response is treated as unknown (never as "not in a team"), so a temporary
    RCON/plugin failure cannot delete every active Zorp.
    """
    text = str(raw or "").replace("\\r", "\r").replace("\\n", "\n").strip()
    if not text:
        return None

    lowered = text.casefold()
    if re.search(
        r"\b(?:not\s+in\s+a\s+team|no\s+team|team\s+not\s+found|"
        r"not\s+currently\s+in\s+a\s+team|isn't\s+in\s+a\s+team|"
        r"is\s+not\s+in\s+a\s+team)\b",
        lowered,
    ):
        return {"in_team": False, "id": None, "leader_name": None, "members": []}

    # First use the established parser for the plugin's tabular response.
    parsed_teams = _parse_team_info_all(text)
    parsed_team = _find_team_for_player(parsed_teams, player_name)
    if parsed_team:
        return {
            "in_team": True,
            "id": parsed_team.get("id"),
            "leader_name": parsed_team.get("leader_name"),
            "members": parsed_team.get("members") or [player_name],
        }

    team_id: Optional[int] = None
    id_match = re.search(
        r"\b(?:team(?:\s+id)?|id)\s*[:=#-]?\s*(\d+)\b",
        text,
        re.IGNORECASE,
    )
    if id_match:
        try:
            team_id = int(id_match.group(1))
        except ValueError:
            pass

    leader: Optional[str] = None
    leader_match = re.search(
        r"\b(?:team\s+)?(?:leader|owner|host)\s*[:=]\s*[\"']?([^,;\r\n]+)",
        text,
        re.IGNORECASE,
    )
    if leader_match:
        leader = leader_match.group(1).strip().strip("\"' []()")

    members: list[str] = []
    members_match = re.search(
        r"\bmembers?\s*[:=]\s*(.+?)(?:\r?\n|$)",
        text,
        re.IGNORECASE,
    )
    if members_match:
        member_text = members_match.group(1).strip()
        try:
            decoded = json.loads(member_text)
        except (TypeError, json.JSONDecodeError):
            decoded = None
        if isinstance(decoded, list):
            members.extend(str(value).strip() for value in decoded if str(value).strip())
        else:
            members.extend(
                part.strip().strip("\"' []()")
                for part in re.split(r"\s*,\s*|\s+\|\s+", member_text)
                if part.strip().strip("\"' []()")
            )

    # JSON responses often put the team object under a nested key.
    try:
        payload = json.loads(text)
    except (TypeError, json.JSONDecodeError):
        payload = None

    def walk(value: object) -> None:
        nonlocal team_id, leader, members
        if isinstance(value, dict):
            if team_id is None:
                candidate_id = (
                    value.get("teamId") or value.get("TeamId")
                    or value.get("team_id") or value.get("TeamID")
                )
                try:
                    if candidate_id is not None:
                        team_id = int(candidate_id)
                except (TypeError, ValueError):
                    pass
            if not leader:
                candidate_leader = (
                    value.get("leader") or value.get("Leader")
                    or value.get("leaderName") or value.get("LeaderName")
                )
                if isinstance(candidate_leader, str):
                    leader = candidate_leader.strip()
            candidate_members = (
                value.get("members") or value.get("Members")
                or value.get("players") or value.get("Players")
            )
            if isinstance(candidate_members, (list, tuple)):
                members.extend(
                    str(item.get("name") if isinstance(item, dict) else item).strip()
                    for item in candidate_members
                    if str(item.get("name") if isinstance(item, dict) else item).strip()
                )
            for child in value.values():
                if isinstance(child, (dict, list, tuple)):
                    walk(child)
        elif isinstance(value, (list, tuple)):
            for child in value:
                walk(child)

    if payload is not None:
        walk(payload)

    # Quoted names are common in RelationshipManager's text output.
    if not members:
        members.extend(
            match.strip()
            for match in re.findall(r'"([^"\r\n]{1,64})"', text)
            if match.strip()
        )
    if leader and leader not in members:
        members.insert(0, leader)
    members = list(dict.fromkeys(
        member for member in members
        if member and _team_player_key(member)
    ))

    if leader and not any(_team_player_key(member) == _team_player_key(leader) for member in members):
        members.insert(0, leader)
    if not any(_team_player_key(member) == _team_player_key(player_name) for member in members):
        # A positive response that identifies a team but omits the queried
        # player's name is still safe to compare after adding that player.
        if team_id is not None or leader or members:
            members.append(player_name)

    if team_id is not None or leader or members or re.search(r"\bteam\b", lowered):
        return {
            "in_team": True,
            "id": team_id,
            "leader_name": leader,
            "members": members or [player_name],
        }
    return None


def _parse_users(raw: str) -> list[str]:
    names: list[str] = []
    for line in (raw or "").replace("\r", "").split("\n"):
        m = re.search(r'"(.+?)"', line)
        if m:
            names.append(m.group(1).strip())
    return names


# ── Admin check ───────────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    return inter.user.guild_permissions.administrator


# ── RCON helpers ──────────────────────────────────────────────────────────────

async def _rcon(host: str, port: int, pw: str, cmd: str) -> str:
    if send_rcon_command is None:
        return ""
    try:
        return str(await send_rcon_command(host, port, pw, cmd, 12.0) or "")
    except Exception:
        return ""


async def _say(srv, msg: str) -> None:
    await _rcon(str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"]), f"say {msg}")


async def _zone_red(srv, zone: str) -> None:
    """Turn zone red: disable building damage and set red color."""
    h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
    await _rcon(h, p, pw, f'zones.editcustomzone "{zone}" allowbuildingdamage 0')
    await asyncio.sleep(COMMAND_SPACING)
    await _rcon(h, p, pw, f'zones.editcustomzone "{zone}" color (220,40,40)')
    await asyncio.sleep(COMMAND_SPACING)


async def _zone_green(srv, zone: str) -> None:
    """Turn zone green: enable building damage and set green color."""
    h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
    await _rcon(h, p, pw, f'zones.editcustomzone "{zone}" allowbuildingdamage 1')
    await asyncio.sleep(COMMAND_SPACING)
    await _rcon(h, p, pw, f'zones.editcustomzone "{zone}" color (72,187,72)')
    await asyncio.sleep(COMMAND_SPACING)


# ── Embed builders ────────────────────────────────────────────────────────────

def _members_field(ms: list[dict]) -> str:
    if not ms:
        return "No members found."
    return "\n".join(
        f"{'🟢' if m['online'] else '🔴'} {m['name']}{'  (Leader)' if m.get('leader') else ''}"
        for m in ms
    )[:1024]


def _embed_update(server_name: str, bubble: str, grid: str, ms: list[dict], protected: bool) -> discord.Embed:
    online = sum(1 for m in ms if m["online"])
    e = discord.Embed(title=f"{bubble}'s Zorp has updated.", color=EMBED_ERR if protected else EMBED_OK)
    e.add_field(name="Server",   value=server_name, inline=True)
    e.add_field(name="Location", value=grid,         inline=True)
    e.add_field(name="Status",   value="🔴 Offline (Protected)" if protected else "🟢 Online (Unprotected)", inline=True)
    e.add_field(name="Online",   value=f"{online}/{len(ms)}", inline=True)
    e.add_field(name="Members",  value=_members_field(ms), inline=False)
    e.timestamp = discord.utils.utcnow()
    return e


def _embed_removed(server_name: str, bubble: str, grid: str, ms: list[dict], reason: str) -> discord.Embed:
    online = sum(1 for m in ms if m["online"])
    e = discord.Embed(title=f"⚠️ {bubble}'s Zorp has been removed", color=EMBED_ERR)
    e.add_field(name="Server",   value=server_name, inline=True)
    e.add_field(name="Location", value=grid,         inline=True)
    e.add_field(name="Online",   value=f"{online}/{len(ms)}", inline=True)
    e.add_field(name="Reason",   value=reason[:1024], inline=False)
    e.add_field(name="Members",  value=_members_field(ms), inline=False)
    e.timestamp = discord.utils.utcnow()
    return e


def _embed_status(
    server_name: str, bubble: str, grid: str, size: int,
    ms: list[dict], protected: bool, offline_since: Optional[int],
) -> discord.Embed:
    online = sum(1 for m in ms if m["online"])
    now = int(time.time())
    time_val = (
        _fmt_remaining(AUTO_DELETE_OFFLINE - (now - offline_since))
        if protected and offline_since else "Active"
    )
    e = discord.Embed(
        title=f"Team {bubble}'s Zorp",
        description="Current Zorp status for your team.",
        color=EMBED_WARN,
    )
    e.add_field(name="Server",     value=server_name,         inline=True)
    e.add_field(name="Location",   value=grid,                 inline=True)
    e.add_field(name="Zorp Size",  value=str(size),            inline=True)
    e.add_field(name="Status",     value="🔴 Protected" if protected else "🟢 Unprotected", inline=True)
    e.add_field(name="Online",     value=f"{online}/{len(ms)}", inline=True)
    e.add_field(name="Time",       value=time_val,             inline=True)
    e.add_field(name="Members",    value=_members_field(ms),   inline=False)
    e.timestamp = discord.utils.utcnow()
    return e


# ── Autocomplete ──────────────────────────────────────────────────────────────

async def _server_ac(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    try:
        names = await list_server_names(inter.guild.id, current)
        return [app_commands.Choice(name=n, value=n) for n in names]
    except Exception:
        return []


async def _bubble_ac(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    try:
        srv = await get_server_by_name(inter.guild.id, getattr(inter.namespace, "server", "") or "")
        if not srv:
            return []
        bubbles = await _run(_get_bubbles_sync, str(srv["server_id"]))
        return [
            app_commands.Choice(name=b["bubble_name"][:100], value=b["bubble_name"][:100])
            for b in bubbles if current.lower() in b["bubble_name"].lower()
        ][:25]
    except Exception:
        return []


# ── Cog ───────────────────────────────────────────────────────────────────────

class ZorpCog(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._listener_tasks: dict[str, asyncio.Task] = {}
        self._in_flight: set[str] = set()
        self._bg_tasks: list[asyncio.Task] = []
        # Pending zone-creation confirmations keyed by "server_id:player_lower"
        # Value: {"expires": float, "coords": Optional[dict]}
        self._pending: dict[str, dict] = {}
        # Prompt spam guard: tracks when each player last triggered the prompt
        # keyed by "server_id:player_lower", value is Unix timestamp when cooldown expires
        self._prompt_cd: dict[str, float] = {}
        # Servers that already have a delayed team-change sweep queued (dedup guard)
        self._pending_sweeps: set[str] = set()
        # Prevent a slow relationship query from overlapping the next 10-second
        # pass for the same active Zorp.
        self._relationship_in_flight: set[str] = set()

    async def cog_load(self) -> None:
        await _run(_db_init)
        self._bg_tasks.append(asyncio.create_task(self._start_all_listeners()))
        self._bg_tasks.append(asyncio.create_task(self._watcher_loop()))
        self._bg_tasks.append(asyncio.create_task(self._relationship_watch_loop()))

    async def cog_unload(self) -> None:
        for t in self._listener_tasks.values():
            t.cancel()
        self._listener_tasks.clear()
        for t in self._bg_tasks:
            t.cancel()
        self._bg_tasks.clear()

    # ── RCON WebSocket listener (one per game server) ─────────────────────────

    async def _start_all_listeners(self) -> None:
        try:
            for srv in await list_all_servers():
                self._ensure_listener(
                    int(srv["guild_id"]), str(srv["server_id"]),
                    str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"]),
                )
        except Exception:
            pass

    def _ensure_listener(self, guild_id: int, server_id: str, host: str, port: int, pw: str) -> None:
        key = f"{guild_id}:{server_id}"
        existing = self._listener_tasks.get(key)
        if existing and not existing.done():
            return
        self._listener_tasks[key] = asyncio.create_task(
            self._rcon_listener(guild_id, server_id, host, port, pw)
        )

    async def _rcon_listener(self, guild_id: int, server_id: str, host: str, port: int, pw: str) -> None:
        try:
            import websockets as _ws
        except ImportError:
            return

        import json as _json

        pw_esc = pw.replace("/", "%2F")
        urls = [
            f"ws://{host}:{port}",
            f"ws://{host}:{port}/{pw_esc}",
            f"ws://{host}:{port}/?password={pw_esc}",
            f"ws://{host}:{port}/ws",
            f"ws://{host}:{port}/ws/{pw_esc}",
        ]

        while True:
            try:
                connected = False
                for url in urls:
                    try:
                        async with _ws.connect(url, open_timeout=10, close_timeout=4,
                                               ping_interval=20, ping_timeout=10) as ws:
                            connected = True
                            async for raw in ws:
                                try:
                                    data = _json.loads(raw)
                                    print(f"[DEBUG RCON RaidGuard] {data}")

                                    msg_type_raw   = (data.get("Type") or "").strip()
                                    msg_type_lower = msg_type_raw.lower()

                                    # ── Quick-chat detection ──────────────────────────────
                                    # RCE may send quick-chats as "QuickChat", "quick_chat",
                                    # OR as plain "Chat" type — we handle all three cases.
                                    is_quickchat_type = msg_type_lower in ("quickchat", "quick_chat")
                                    msg_raw = str(data.get("Message", "")).strip()
                                    player  = (
                                        data.get("Username") or data.get("username") or
                                        data.get("DisplayName") or data.get("displayName") or ""
                                    ).strip()
                                    trigger = msg_raw

                                    # Try to unwrap inner JSON (some RCE builds nest the payload)
                                    try:
                                        inner = _json.loads(msg_raw)
                                        if not player:
                                            player = (
                                                inner.get("Username") or inner.get("username") or
                                                inner.get("DisplayName") or inner.get("displayName") or ""
                                            ).strip()
                                        trigger = (
                                            inner.get("Message") or inner.get("message") or msg_raw
                                        ).strip()
                                    except Exception:
                                        pass

                                    # Chat messages can arrive as a dedicated QuickChat
                                    # event or as a plain "Chat" event. Do not require
                                    # the internal d11 ID: some RCE versions send the
                                    # visible text ("Can I build around here?") instead.
                                    action = _quickchat_action(trigger)
                                    if (is_quickchat_type or msg_type_lower == "chat") and action:
                                        if not player:
                                            continue

                                        if action == "trigger":
                                            cfg = await _run(_get_enabled_cfg_for_server_sync, server_id)
                                            if cfg:
                                                asyncio.create_task(
                                                    self._handle_trigger(int(cfg["guild_id"]), server_id, player)
                                                )
                                            else:
                                                # Avoid silently ignoring a valid request when
                                                # the server has not been configured/enabled yet.
                                                srv = await get_server_by_id(server_id)
                                                if srv:
                                                    await _say(
                                                        srv,
                                                        f"[Zorp] {player}, Zorp is not enabled "
                                                        "on this server. Ask an admin to run "
                                                        "/zorp setup and /zorp enable.",
                                                    )
                                        elif action == "yes":
                                            asyncio.create_task(
                                                self._handle_yes(guild_id, server_id, player)
                                            )
                                        elif action == "goodbye":
                                            asyncio.create_task(
                                                self._handle_goodbye(guild_id, server_id, player)
                                            )

                                    # ── Team join / leave events ──────────────────────────
                                    # When a player joins or leaves a team, schedule a
                                    # sweep 5 seconds later so zones are removed promptly.
                                    elif msg_type_lower in (
                                        "teamupdated", "team_updated",
                                        "playerteamchange", "playerteamchanged",
                                        "teamchanged", "jointeam", "leaveteam",
                                        "playerteam", "teamjoin", "teamleave",
                                        "playerteamupdate", "playerteamcreate",
                                    ):
                                        asyncio.create_task(
                                            self._delayed_sweep(server_id, delay=5)
                                        )

                                    # ── Zone enter / exit events ──────────────────────────
                                    elif msg_type_lower in (
                                        "zoneenter", "playerenterzone", "enterzone",
                                        "zone_enter", "playerenteredzone",
                                    ):
                                        asyncio.create_task(
                                            self._handle_zone_event(server_id, data, entering=True)
                                        )
                                    elif msg_type_lower in (
                                        "zoneexit", "playerexitzone", "exitzone",
                                        "zone_exit", "playerleftzone",
                                    ):
                                        asyncio.create_task(
                                            self._handle_zone_event(server_id, data, entering=False)
                                        )
                                except Exception:
                                    pass
                    except asyncio.CancelledError:
                        return
                    except Exception:
                        pass
                    if connected:
                        break
            except asyncio.CancelledError:
                return
            except Exception:
                pass

            try:
                await asyncio.sleep(RCON_RECONNECT_DELAY)
            except asyncio.CancelledError:
                return

    # ── 10-second zone watcher ─────────────────────────────────────────────────

    async def _watcher_loop(self) -> None:
        await asyncio.sleep(STARTUP_GRACE)
        while True:
            try:
                seen: set[str] = set()
                for cfg in await _run(_get_all_enabled_configs_sync):
                    sid   = str(cfg["server_id"])
                    grace = int(cfg["offline_grace"]) if cfg["offline_grace"] else OFFLINE_GRACE_DEFAULT
                    if sid in seen:
                        continue
                    seen.add(sid)
                    try:
                        await self._sweep_server(sid, grace)
                    except Exception:
                        pass
            except Exception:
                pass
            await asyncio.sleep(TEAM_CHECK_INTERVAL)

    async def _relationship_watch_loop(self) -> None:
        """Check every active Zorp's team with RelationshipManager every 10 seconds."""
        await asyncio.sleep(STARTUP_GRACE)
        while True:
            try:
                configs = await _run(_get_all_enabled_configs_sync)
                for cfg in configs:
                    await self._check_relationships_for_server(str(cfg["server_id"]))
            except asyncio.CancelledError:
                return
            except Exception:
                pass
            await asyncio.sleep(RELATIONSHIP_CHECK_INTERVAL)

    async def _check_relationships_for_server(self, server_id: str) -> None:
        bubbles = await _run(_get_bubbles_sync, server_id)
        if not bubbles:
            return
        srv = await get_server_by_id(server_id)
        if not srv:
            return

        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
        for row in bubbles:
            bubble_name = str(row["bubble_name"])
            key = f"{server_id}:{_team_player_key(bubble_name)}"
            if key in self._relationship_in_flight:
                continue
            self._relationship_in_flight.add(key)
            try:
                response = await _rcon(
                    h, p, pw,
                    f'relationshipmanager.findplayerteam "{bubble_name}"',
                )
                current = _parse_relationship_team(response, bubble_name)
                # None means RCON/plugin failure or an unrecognised response.
                if current is None:
                    continue

                old_members = json.loads(row["members_json"] or "[]")
                old_members = [str(member) for member in old_members if str(member).strip()]
                old_display = [
                    {
                        "name": member,
                        "online": False,
                        "leader": _team_player_key(member)
                        == _team_player_key(row["leader_name"] or ""),
                    }
                    for member in old_members
                ]

                if not current["in_team"]:
                    await self._do_delete(
                        server_id,
                        srv,
                        bubble_name,
                        row,
                        f"{bubble_name} is not in a team.",
                        old_display,
                        in_game_msg=(
                            f"{row['leader_name'] or bubble_name}'s Zorp "
                            "has been removed due to team change."
                        ),
                    )
                    continue

                current_members = current.get("members") or [bubble_name]
                old_set = {_team_player_key(member) for member in old_members}
                current_set = {_team_player_key(member) for member in current_members}
                old_leader = _team_player_key(row["leader_name"] or "")
                current_leader = _team_player_key(current.get("leader_name") or "")
                old_team_id = row["team_id"]
                current_team_id = current.get("id")
                team_id_changed = (
                    old_team_id is not None
                    and current_team_id is not None
                    and int(old_team_id) != int(current_team_id)
                )
                if (
                    team_id_changed
                    or old_set != current_set
                    or (old_leader and current_leader and old_leader != current_leader)
                ):
                    current_display = [
                        {
                            "name": member,
                            "online": False,
                            "leader": _team_player_key(member) == current_leader,
                        }
                        for member in current_members
                    ]
                    await self._do_delete(
                        server_id,
                        srv,
                        bubble_name,
                        row,
                        "Team composition or leader changed.",
                        current_display,
                        in_game_msg=(
                            f"{row['leader_name'] or bubble_name}'s Zorp "
                            "has been removed due to team change."
                        ),
                    )
            finally:
                self._relationship_in_flight.discard(key)

    async def _sweep_server(self, server_id: str, grace: int) -> None:
        bubbles = await _run(_get_bubbles_sync, server_id)
        if not bubbles:
            return

        srv = await get_server_by_id(server_id)
        if not srv:
            return

        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])

        ping = await _rcon(h, p, pw, "version")
        if not ping or not ping.strip():
            await self._send_log(server_id,
                f"⚠️ [Watcher] Skipping sweep on {server_id} — server did not respond to ping.")
            return

        teams_raw = await _rcon(h, p, pw, "teaminfoall")
        await asyncio.sleep(COMMAND_SPACING)
        users_raw = await _rcon(h, p, pw, "users")

        teams  = _parse_team_info_all(teams_raw)
        online = {u.lower() for u in _parse_users(users_raw)}
        by_id  = {t["id"]: t for t in teams}

        # An empty response means the command failed and must not remove every
        # zone.  A non-empty "no teams" response is valid: it means existing
        # zones belong to a team that no longer exists and should be removed.
        if not str(teams_raw or "").strip() and bubbles:
            await self._send_log(server_id,
                f"⚠️ [Watcher] Skipping sweep on {server_id} — teaminfoall did not respond.")
            return

        for row in bubbles:
            try:
                await self._process_bubble(server_id, srv, row, by_id, online, grace)
            except Exception:
                pass

    async def _process_bubble(
        self, server_id: str, srv, row, by_id: dict, online: set[str], grace: int,
    ) -> None:
        name    = row["bubble_name"]
        members = json.loads(row["members_json"] or "[]")
        now     = int(time.time())

        team: Optional[dict] = None
        if row["team_id"] is not None and row["team_id"] in by_id:
            team = by_id[row["team_id"]]
        if not team:
            team = _find_team_for_player(list(by_id.values()), name)

        if not team:
            old_members = [
                {
                    "name": member,
                    "online": member.lower() in online,
                    "leader": member.lower() == (row["leader_name"] or "").lower(),
                }
                for member in members
            ]
            await self._do_delete(
                server_id,
                srv,
                name,
                row,
                "has been removed because its team no longer exists or was disbanded.",
                old_members,
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )
            return

        if (
            row["team_id"] is not None
            and team.get("id") is not None
            and int(team["id"]) != int(row["team_id"])
        ):
            current_members = [
                {
                    "name": member,
                    "online": member.lower() in online,
                    "leader": member.lower() == (team.get("leader_name") or "").lower(),
                }
                for member in (team.get("members") or [])
            ]
            await self._do_delete(
                server_id,
                srv,
                name,
                row,
                "has been removed because the team changed.",
                current_members,
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )
            return

        cur_members = team.get("members") or []
        if not cur_members:
            await self._do_delete(
                server_id,
                srv,
                name,
                row,
                "has been removed because its team no longer has any members.",
                [],
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )
            return
        ms = [
            {"name": m, "online": m.lower() in online,
             "leader": m.lower() == (team.get("leader_name") or "").lower()}
            for m in cur_members
        ]
        team_online   = any(m["online"] for m in ms)
        was_protected = bool(row["protected"])
        offline_since = row["offline_since"]

        # ── Grace period + protect / unprotect state machine ──────────────────
        #
        # States:
        #   online:          team_online=1, protected=0, offline_since=NULL
        #   grace period:    team_online=0, protected=0, offline_since=<when_went_offline>
        #   red (protected): team_online=0, protected=1, offline_since=<when_went_offline>
        #
        # Red  → building damage OFF  (allowbuildingdamage 0)
        # Green → building damage ON  (allowbuildingdamage 1)

        if not team_online:
            if was_protected:
                # Already red — just refresh member list in DB, check 24h delete below
                await _run(_save_bubble_sync, server_id, name,
                           row["x"], row["y"], row["z"], row["grid"], row["size"],
                           team.get("id"), team.get("leader_name"), cur_members,
                           True, offline_since, False)
            else:
                if offline_since is None:
                    # Team just went offline — start grace period
                    await _run(_save_bubble_sync, server_id, name,
                               row["x"], row["y"], row["z"], row["grid"], row["size"],
                               team.get("id"), team.get("leader_name"), cur_members,
                               False, now, False)
                elif (now - offline_since) >= grace:
                    # Grace period over — turn zone RED, disable building damage
                    await _zone_red(srv, name)
                    leader = team.get("leader_name") or name
                    await _say(srv,
                        f"<b><color=red>[Zorp]</color></b> {leader}! "
                        f"Status: <color=red>Protected.</color> Building damage: OFF.")
                    await _run(_save_bubble_sync, server_id, name,
                               row["x"], row["y"], row["z"], row["grid"], row["size"],
                               team.get("id"), team.get("leader_name"), cur_members,
                               True, offline_since, False)
                    asyncio.create_task(self._send_alert(server_id,
                        _embed_update(server_id, name, row["grid"], ms, True)))
                # else: still within grace period — do nothing yet

        else:  # team_online
            if was_protected:
                # Zone is red and team came back — turn GREEN, enable building damage
                await _zone_green(srv, name)
                leader = team.get("leader_name") or name
                await _say(srv,
                    f"<b><color=red>[Zorp]</color></b> {leader}! "
                    f"Status: <color=green>Unprotected.</color> Building damage: ON.")
                await _run(_save_bubble_sync, server_id, name,
                           row["x"], row["y"], row["z"], row["grid"], row["size"],
                           team.get("id"), team.get("leader_name"), cur_members,
                           False, None, True)
                asyncio.create_task(self._send_alert(server_id,
                    _embed_update(server_id, name, row["grid"], ms, False)))
            else:
                # Online and not protected — clear any leftover offline_since (came back in grace)
                await _run(_save_bubble_sync, server_id, name,
                           row["x"], row["y"], row["z"], row["grid"], row["size"],
                           team.get("id"), team.get("leader_name"), cur_members,
                           False, None, True)

        # ── 24-hour auto-delete (measured from when team went offline) ─────────
        if was_protected and offline_since and (now - offline_since) >= AUTO_DELETE_OFFLINE:
            await self._do_delete(server_id, srv, name, row,
                "has been removed after being protected/offline for 24 hours.", ms)
            return

        # ── Team composition change check ─────────────────────────────────────
        prev_set  = {m.lower() for m in members}
        curr_set  = {m.lower() for m in cur_members}
        prev_lead = (row["leader_name"] or "").lower()
        curr_lead = (team.get("leader_name") or "").lower()
        added     = curr_set - prev_set
        removed   = prev_set - curr_set

        if prev_lead and curr_lead and prev_lead != curr_lead:
            await self._do_delete(
                server_id, srv, name, row,
                f"Zone removed due to team change — leader changed "
                f"({row['leader_name']} ➜ {team.get('leader_name')}).",
                ms,
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )
        elif added:
            await self._do_delete(
                server_id, srv, name, row,
                f"Zone removed due to team change — new member(s) joined: {', '.join(added)}.",
                ms,
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )
        elif removed:
            await self._do_delete(
                server_id, srv, name, row,
                f"Zone removed due to team change — member(s) left or were kicked: {', '.join(removed)}.",
                ms,
                in_game_msg=f"{row['leader_name'] or name}'s Zorp has been removed due to team change.",
            )

    async def _do_delete(
        self, server_id: str, srv, name: str, row, reason: str, ms: list[dict],
        in_game_msg: Optional[str] = None,
    ) -> None:
        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
        say_text = in_game_msg if in_game_msg is not None else f"Zorp: {name} {reason}"
        await _say(srv, f"<b><color=red>[Zorp]</color></b> {say_text}")
        await asyncio.sleep(COMMAND_SPACING)
        await _rcon(h, p, pw, f'zones.deletecustomzone "{name}"')
        await _run(_delete_bubble_sync, server_id, name)
        grid = row["grid"] if row else "?"
        asyncio.create_task(self._send_alert(server_id, _embed_removed(server_id, name, grid, ms, reason)))

    # ── Alert / log channels ──────────────────────────────────────────────────

    @staticmethod
    def _fetch_alert_channel_ids(server_id: str) -> list[str]:
        try:
            con = sqlite3.connect(DB_PATH)
            con.row_factory = sqlite3.Row
            rows = con.execute(
                "SELECT alerts_channel_id FROM raidguard_config WHERE server_id=? AND enabled=1",
                (server_id,),
            ).fetchall()
            con.close()
            return [r["alerts_channel_id"] for r in rows if r["alerts_channel_id"]]
        except Exception:
            return []

    @staticmethod
    def _fetch_log_channel_ids(server_id: str) -> list[str]:
        try:
            con = sqlite3.connect(DB_PATH)
            con.row_factory = sqlite3.Row
            rows = con.execute(
                "SELECT logs_channel_id FROM raidguard_config WHERE server_id=? AND enabled=1",
                (server_id,),
            ).fetchall()
            con.close()
            return [r["logs_channel_id"] for r in rows if r["logs_channel_id"]]
        except Exception:
            return []

    async def _send_alert(self, server_id: str, embed: discord.Embed) -> None:
        for cid in await _run(self._fetch_alert_channel_ids, server_id):
            try:
                ch = self.bot.get_channel(int(cid)) or await self.bot.fetch_channel(int(cid))
                await ch.send(embed=embed)
            except Exception:
                pass

    async def _send_log(self, server_id: str, content: str) -> None:
        # Resolve the configured game-server name. get_server_by_id returns an
        # aiosqlite.Row, so use indexed access rather than dict.get().
        srv_name = ""
        try:
            srv = await get_server_by_id(server_id)
            if srv:
                for field in ("name", "server_name", "display_name", "label"):
                    try:
                        value = srv[field]
                    except (KeyError, IndexError, TypeError):
                        value = None
                    if value:
                        srv_name = str(value).strip()
                        break
        except Exception:
            pass

        # Never expose the internal RCON/server identifier in the Discord log.
        display_name = srv_name or "Configured server"
        display = content.replace(server_id, f"**{display_name}**")
        for cid in await _run(self._fetch_log_channel_ids, server_id):
            try:
                ch = self.bot.get_channel(int(cid)) or await self.bot.fetch_channel(int(cid))
                await ch.send(display[:2000])
            except Exception:
                pass

    # ── Delayed team-change sweep ─────────────────────────────────────────────

    async def _delayed_sweep(self, server_id: str, delay: float = 5) -> None:
        """Wait `delay` seconds then run a full sweep on `server_id`.
        Deduplicated — if a sweep is already queued for this server, the new
        call returns immediately so rapid team events don't pile up.
        """
        if server_id in self._pending_sweeps:
            return
        self._pending_sweeps.add(server_id)
        try:
            await asyncio.sleep(delay)
            cfg = await _run(_get_enabled_cfg_for_server_sync, server_id)
            if not cfg:
                return
            grace = int(cfg["offline_grace"]) if cfg["offline_grace"] else OFFLINE_GRACE_DEFAULT
            await self._sweep_server(server_id, grace)
        except Exception:
            pass
        finally:
            self._pending_sweeps.discard(server_id)

    # ── Quick-chat handlers ───────────────────────────────────────────────────

    async def _handle_trigger(self, guild_id: int, server_id: str, player: str) -> None:
        """Player sent 'Can I build around here?' — validate team, capture position, prompt YES/GOODBYE."""
        key = f"{server_id}:{player.lower()}"
        if key in self._in_flight:
            return

        # 10-second prompt spam guard — silently ignore repeat triggers within the window
        now_f = time.time()
        if now_f < self._prompt_cd.get(key, 0):
            return
        self._prompt_cd[key] = now_f + TRIGGER_PROMPT_COOLDOWN

        srv = await get_server_by_id(server_id)
        if not srv:
            return

        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])

        # Team check — must be team leader
        teams   = _parse_team_info_all(await _rcon(h, p, pw, "teaminfoall"))
        my_team = _find_team_for_player(teams, player)

        if (
            not my_team
            or not my_team.get("leader_name")
            or _team_player_key(my_team["leader_name"]) != _team_player_key(player)
        ):
            await _say(srv, f"@{player}! YOU ARE NOT IN A TEAM (OR NOT THE TEAM LEADER).")
            return

        # FIX: capture position NOW — player is standing where they want the zone.
        # If printpos fails we still show the prompt; coords will be re-fetched at YES time.
        coords: Optional[dict] = _extract_coords(
            await _rcon(h, p, pw, f'printpos "{player}"')
        )

        # Always show the confirmation prompt first
        await _say(srv,
            f"@{player}! ARE YOU STOOD IN CENTER OF YOUR BASE? "
            f"<color=green>YES (CREATE ZORP)</color> | <color=red>GOODBYE (DELETE ZORP)</color>"
        )

        # Store pending confirmation with captured coords
        self._pending[key] = {
            "expires": time.time() + PENDING_TIMEOUT,
            "coords":  coords,   # None if printpos failed (fallback fetch at YES time)
        }

    async def _handle_yes(self, guild_id: int, server_id: str, player: str) -> None:
        """Player sent YES — create zone using pre-captured coords."""
        key     = f"{server_id}:{player.lower()}"
        pending = self._pending.get(key)
        if not pending or time.time() > pending["expires"]:
            return  # no pending prompt or timed out
        self._pending.pop(key, None)

        cfg = await _run(_get_enabled_cfg_for_server_sync, server_id)
        if not cfg:
            return

        inf_key = f"{server_id}:{player}"
        if inf_key in self._in_flight:
            return
        self._in_flight.add(inf_key)
        try:
            await self._create_bubble(
                int(cfg["guild_id"]), server_id, player,
                prefetched_coords=pending.get("coords"),
            )
        except Exception as exc:
            await self._send_log(server_id, f"❌ [Zorp] Error for {player}: {exc}")
        finally:
            self._in_flight.discard(inf_key)

    async def _handle_goodbye(self, guild_id: int, server_id: str, player: str) -> None:
        """Player sent GOODBYE — delete their zone, cancel any pending prompt."""
        key = f"{server_id}:{player.lower()}"
        self._pending.pop(key, None)

        row = await _run(_get_bubble_sync, server_id, player)
        if not row:
            return

        srv = await get_server_by_id(server_id)
        if not srv:
            return

        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
        await _say(srv, f"<b><color=red>[Zorp]</color></b> {player}! Your Zorp has been removed.")
        await asyncio.sleep(COMMAND_SPACING)
        await _rcon(h, p, pw, f'zones.deletecustomzone "{player}"')
        await _run(_delete_bubble_sync, server_id, player)
        await _run(_delete_cooldown_sync, server_id, player)
        await self._send_log(server_id,
            f"✅ ({player}) removed their Zorp via GOODBYE on {server_id}")

    async def _handle_zone_event(self, server_id: str, data: dict, entering: bool) -> None:
        import json as _j
        msg_raw   = str(data.get("Message", ""))
        player    = (
            data.get("Username") or data.get("username") or
            data.get("PlayerName") or data.get("playerName") or ""
        ).strip()
        zone_name = (
            data.get("ZoneName") or data.get("zoneName") or
            data.get("Zone")     or data.get("zone") or ""
        ).strip()
        try:
            inner = _j.loads(msg_raw)
            if not player:
                player = (inner.get("Username") or inner.get("PlayerName") or "").strip()
            if not zone_name:
                zone_name = (inner.get("ZoneName") or inner.get("Zone") or "").strip()
        except Exception:
            pass

        if not zone_name:
            return

        bubble = await _run(_get_bubble_sync, server_id, zone_name)
        if not bubble:
            return

        srv = await get_server_by_id(server_id)
        if not srv:
            return

        action = "ENTERING" if entering else "LEAVING"
        await _say(srv, f"{action} {zone_name}'s ZONE")

    async def _create_bubble(
        self,
        guild_id: int,
        server_id: str,
        player: str,
        prefetched_coords: Optional[dict] = None,
    ) -> None:
        cfg = await _run(_get_cfg_sync, guild_id, server_id)
        if not cfg or not cfg["enabled"]:
            return

        srv = await get_server_by_id(server_id)
        if not srv:
            return

        h, p, pw = str(srv["rcon_host"]), int(srv["rcon_port"]), str(srv["rcon_password"])
        now = int(time.time())

        # Cooldown check
        next_at = await _run(_get_cooldown_sync, server_id, player)
        if next_at and now < next_at:
            rem = _fmt_remaining(next_at - now)
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {player}! "
                f"You cant create another Zorp for {rem}")
            await self._send_log(server_id,
                f"✅ ({player}) Tried Zorp (Cooldown {rem}) on {server_id}")
            return

        # Block if player already has a Zorp — must say GOODBYE first
        existing_zone = await _run(_get_bubble_sync, server_id, player)
        if existing_zone:
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {player}! "
                f"You already have a Zorp! Say GOODBYE to remove it first.")
            await self._send_log(server_id,
                f"✅ ({player}) Blocked — already has a Zorp on {server_id}")
            return

        await _run(_set_cooldown_sync, server_id, player, now + COOLDOWN_S)

        # Team check
        teams = _parse_team_info_all(await _rcon(h, p, pw, "teaminfoall"))
        await asyncio.sleep(COMMAND_SPACING)

        my_team = _find_team_for_player(teams, player)
        if not my_team or not my_team["members"]:
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {player}! "
                f"You must be in a team to create a Zorp.")
            await self._send_log(server_id,
                f"✅ ({player}) Zorp Failed (No Team) on {server_id}")
            await _run(_delete_cooldown_sync, server_id, player)
            return

        if (
            not my_team["leader_name"]
            or _team_player_key(my_team["leader_name"]) != _team_player_key(player)
        ):
            ask = my_team["leader_name"] or "your leader"
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {player}! "
                f"Only the team leader can create a Zorp, ask {ask} instead.")
            await self._send_log(server_id,
                f"✅ ({player}) Zorp Failed (Not Leader) on {server_id}")
            await _run(_delete_cooldown_sync, server_id, player)
            return

        # Position — use pre-captured coords from trigger time if available,
        # otherwise fall back to a fresh printpos (player may have moved slightly).
        if prefetched_coords:
            coords = prefetched_coords
        else:
            coords = _extract_coords(await _rcon(h, p, pw, f'printpos "{player}"'))

        if not coords:
            await self._send_log(server_id,
                f"✅ ({player}) Zorp Failed (No Coords) on {server_id}")
            await _run(_delete_cooldown_sync, server_id, player)
            return

        # Distance check — block zones placed inside or too close to another zone
        for b in await _run(_get_bubbles_sync, server_id):
            if b["bubble_name"].lower() == player.lower():
                continue
            dist = _dist3(coords, {"x": b["x"], "y": b["y"], "z": b["z"]})
            if dist < MIN_BUBBLE_DISTANCE:
                await _say(srv,
                    f"<b><color=red>[Zorp]</color></b> {player}! "
                    f"This location is too close to another zone. Choose a different spot!")
                await self._send_log(server_id,
                    f"✅ ({player}) Zorp Blocked (Too Close to {b['bubble_name']}, dist={int(dist)}) on {server_id}")
                await _run(_delete_cooldown_sync, server_id, player)
                return

        # Delete old bubble if present
        del_resp    = await _rcon(h, p, pw, f'zones.deletecustomzone "{player}"')
        deleted_old = "deleted" in del_resp.lower() or "removed" in del_resp.lower()
        if deleted_old:
            await _run(_delete_bubble_sync, server_id, player)

        # Create zone
        size = int(cfg["size"]) if cfg["size"] else DEFAULT_BUBBLE_SIZE
        x, y, z = coords["x"], coords["y"], coords["z"]
        await _rcon(h, p, pw,
            f'zones.createcustomzone "{player}" ({x},{y},{z}) 45 sphere {size} 1 1 0 1 1')

        # FIX: use _zone_green() so building damage is ON and color is green.
        # Small delay lets the server register the new zone before we edit it.
        async def _apply_green_on_create():
            await asyncio.sleep(3)
            await _zone_green(srv, player)

        asyncio.create_task(_apply_green_on_create())

        g = _grid(x, z)
        await _run(_save_bubble_sync, server_id, player,
                   x, y, z, g, size,
                   my_team["id"], my_team["leader_name"], my_team["members"],
                   False, None, True)

        await _say(srv,
            f"<b><color=red>[Zorp]</color></b> {player}! "
            f"Zorp created! Building damage: ON.")
        await self._send_log(server_id,
            f"✅ ({player}) Created Zorp on {server_id}")

    # ── Slash commands ────────────────────────────────────────────────────────

    zorp = app_commands.Group(name="zorp", description="Zorp zone protection system")

    @zorp.command(name="setup", description="Configure Zorp channels, size, and grace period")
    @app_commands.describe(
        server="Game server (added via /game-server add)",
        logs="Channel for logs",
        alerts="Channel for alerts",
        size="Bubble radius (default 50)",
        grace_minutes="Minutes to wait after team goes offline before zone turns red (0 = immediate)",
    )
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_setup(
        self, inter: discord.Interaction, server: str,
        logs: discord.TextChannel, alerts: discord.TextChannel,
        size: int = DEFAULT_BUBBLE_SIZE,
        grace_minutes: int = 0,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        if grace_minutes < 0 or grace_minutes > 1440:
            return await inter.response.send_message(
                "❌ `grace_minutes` must be between 0 and 1440 (24 hours).", ephemeral=True)

        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found. Add it with `/game-server add` first.',
                ephemeral=True)

        offline_grace_secs = grace_minutes * 60
        await _run(_set_cfg_sync, inter.guild.id, str(srv["server_id"]),
                   logs_channel_id=str(logs.id),
                   alerts_channel_id=str(alerts.id),
                   size=size,
                   offline_grace=offline_grace_secs)

        grace_display = f"{grace_minutes}m (immediate)" if grace_minutes == 0 else f"{grace_minutes}m"
        embed = discord.Embed(title="✅ Zorp Setup Saved", color=EMBED_OK)
        embed.add_field(name="Server",       value=f"**{server}**", inline=True)
        embed.add_field(name="Zorp Size",    value=str(size),       inline=True)
        embed.add_field(name="Grace Period", value=grace_display,   inline=True)
        embed.add_field(name="Logs",         value=logs.mention,    inline=True)
        embed.add_field(name="Alerts",       value=alerts.mention,  inline=True)
        embed.set_footer(text="Use /zorp enable to activate.")
        embed.timestamp = discord.utils.utcnow()
        await inter.response.send_message(embed=embed, ephemeral=True)

    @zorp.command(name="enable", description="Enable Zorp for a server")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_enable(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found.', ephemeral=True)
        cfg = await _run(_get_cfg_sync, inter.guild.id, str(srv["server_id"]))
        if not cfg or not cfg["logs_channel_id"]:
            return await inter.response.send_message("Run `/zorp setup` first.", ephemeral=True)
        await _run(_set_cfg_sync, inter.guild.id, str(srv["server_id"]), enabled=1)
        await inter.response.send_message(f"✅ Zorp enabled on **{server}**.", ephemeral=True)

    @zorp.command(name="disable", description="Disable Zorp for a server")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_disable(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found.', ephemeral=True)
        await _run(_set_cfg_sync, inter.guild.id, str(srv["server_id"]), enabled=0)
        await inter.response.send_message(f"✅ Zorp disabled on **{server}**.", ephemeral=True)

    @zorp.command(name="list", description="List all active Zorps on a server")
    @app_commands.describe(server="Game server")
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_list(self, inter: discord.Interaction, server: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found.', ephemeral=True)

        await inter.response.defer(ephemeral=True)
        bubbles = await _run(_get_bubbles_sync, str(srv["server_id"]))
        if not bubbles:
            return await inter.followup.send(f"No active Zorps on **{server}**.", ephemeral=True)

        now   = int(time.time())
        lines = []
        for b in bubbles:
            protected     = bool(b["protected"])
            offline_since = b["offline_since"]
            members       = json.loads(b["members_json"] or "[]")
            if protected and offline_since:
                del_str = f"Deletion in: {_fmt_remaining(AUTO_DELETE_OFFLINE - (now - offline_since))}"
            else:
                del_str = "Safe while online"
            lines += [
                f"{'🔴' if protected else '🟢'} **{b['bubble_name']}**  |  {b['grid']}  |  Size: {b['size']}",
                f"{'Offline (Protected)' if protected else 'Online (Unprotected)'}  —  {del_str}",
                f"Members: {', '.join(members) if members else 'Unknown'}",
                "",
            ]

        embed = discord.Embed(
            title=f"Active Zorps on {server}",
            description="\n".join(lines)[:4096],
            color=THEME_COLOR,
        )
        embed.timestamp = discord.utils.utcnow()
        await inter.followup.send(embed=embed, ephemeral=True)

    @zorp.command(name="delete", description="Manually delete a Zorp")
    @app_commands.describe(server="Game server", name="Zorp to delete")
    @app_commands.autocomplete(server=_server_ac, name=_bubble_ac)
    async def cmd_delete(self, inter: discord.Interaction, server: str, name: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found.', ephemeral=True)

        server_id = str(srv["server_id"])
        row = await _run(_get_bubble_sync, server_id, name)
        if not row:
            return await inter.response.send_message(
                f'No Zorp called **{name}** on **{server}**.', ephemeral=True)

        await inter.response.defer(ephemeral=True)
        await _say(srv,
            f"<b><color=red>[Zorp]</color></b> Zorp: {name} has been manually removed "
            f"by {inter.user.display_name}.")
        await asyncio.sleep(COMMAND_SPACING)
        await _rcon(str(srv["rcon_host"]), int(srv["rcon_port"]),
                    str(srv["rcon_password"]), f'zones.deletecustomzone "{name}"')
        await _run(_delete_bubble_sync, server_id, name)
        await inter.followup.send(f"✅ Removed bubble **{name}** on **{server}**.", ephemeral=True)

    @zorp.command(name="force-set", description="Force a bubble to red (protected) or green (unprotected)")
    @app_commands.describe(server="Game server", name="Bubble name",
                           status="red = protected (building damage OFF) / green = unprotected (building damage ON)")
    @app_commands.autocomplete(server=_server_ac, name=_bubble_ac)
    @app_commands.choices(status=[
        app_commands.Choice(name="🔴 Red — Protected (building damage OFF)",     value="red"),
        app_commands.Choice(name="🟢 Green — Unprotected (building damage ON)",  value="green"),
    ])
    async def cmd_force_set(self, inter: discord.Interaction, server: str, name: str, status: str) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not _is_admin(inter):
            return await inter.response.send_message("❌ Admin only.", ephemeral=True)
        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.response.send_message(
                f'No server named **"{server}"** found.', ephemeral=True)

        await inter.response.defer(ephemeral=True)
        server_id = str(srv["server_id"])
        row = await _run(_get_bubble_sync, server_id, name)
        if not row:
            return await inter.followup.send(
                f'No bubble called **{name}** on **{server}**.', ephemeral=True)

        is_red  = status == "red"
        now     = int(time.time())
        members = json.loads(row["members_json"] or "[]")

        if is_red:
            await _zone_red(srv, name)   # building damage OFF + red color
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {name}! "
                f"Status: <color=red>Protected.</color> Building damage: OFF.")
            await _run(_save_bubble_sync, server_id, name,
                       row["x"], row["y"], row["z"], row["grid"], row["size"],
                       row["team_id"], row["leader_name"], members,
                       True, row["offline_since"] or now, False)
        else:
            await _zone_green(srv, name)  # building damage ON + green color
            await _say(srv,
                f"<b><color=red>[Zorp]</color></b> {name}! "
                f"Status: <color=green>Unprotected.</color> Building damage: ON.")
            await _run(_save_bubble_sync, server_id, name,
                       row["x"], row["y"], row["z"], row["grid"], row["size"],
                       row["team_id"], row["leader_name"], members,
                       False, None, True)

        ms = [{"name": m, "online": not is_red,
               "leader": m.lower() == (row["leader_name"] or "").lower()} for m in members]
        asyncio.create_task(self._send_alert(server_id,
            _embed_update(server_id, name, row["grid"], ms, is_red)))
        label = "Protected / Red (building damage OFF)" if is_red else "Unprotected / Green (building damage ON)"
        await inter.followup.send(
            f"✅ Zorp **{name}** on **{server}** force-set to **{label}**.", ephemeral=True)

    @zorp.command(name="status", description="Check your team's current Zorp status")
    @app_commands.describe(
        server="Game server",
        player_name="Your in-game name (only needed if your account is not linked)",
    )
    @app_commands.autocomplete(server=_server_ac)
    async def cmd_status(self, inter: discord.Interaction, server: str,
                         player_name: Optional[str] = None) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)

        srv = await get_server_by_name(inter.guild.id, server)
        if not srv:
            return await inter.followup.send(
                f'No server named **"{server}"** found.', ephemeral=True)

        server_id = str(srv["server_id"])

        # Resolve IGN: prefer linked account, fall back to the provided player_name
        ign = await _run(_get_linked_ign_sync, inter.guild.id, inter.user.id, server_id)
        if not ign:
            ign = (player_name or "").strip() or None
        if not ign:
            return await inter.followup.send(
                "❌ Your account isn't linked. Provide your in-game name using the "
                "`player_name` option so I can find your zone.",
                ephemeral=True,
            )

        bubbles = await _run(_get_bubbles_sync, server_id)
        found = None
        for b in bubbles:
            mems = json.loads(b["members_json"] or "[]")
            if b["bubble_name"].lower() == ign.lower() or any(m.lower() == ign.lower() for m in mems):
                found = b
                break

        if not found:
            return await inter.followup.send(
                f"❌ No zone found for **{ign}** on **{server}**.", ephemeral=True)

        members   = json.loads(found["members_json"] or "[]")
        protected = bool(found["protected"])
        ms = [{"name": m, "online": not protected,
               "leader": m.lower() == (found["leader_name"] or "").lower()} for m in members]

        await inter.followup.send(embed=_embed_status(
            server, found["bubble_name"], found["grid"], found["size"],
            ms, protected, found["offline_since"],
        ), ephemeral=True)

    # ── !zorp prefix command ──────────────────────────────────────────────────

    @commands.command(name="zorp", help="Show zorp removal request instructions.")
    async def zorp_info(self, ctx: commands.Context) -> None:
        embed = discord.Embed(
            title="🛠️ Zorp Removal Requests",
            description=(
                "Hey there! I can help with zorp removals — please make sure to include "
                "a short clip depending on your situation:"
            ),
            color=THEME_COLOR,
        )
        embed.add_field(
            name="1️⃣ Zorp with a Decaying Base",
            value="🎥 Clip of you walking in and out of the zorp and showing the decaying base.",
            inline=False,
        )
        embed.add_field(
            name="2️⃣ Active Team with a Red Zorp",
            value="🎥 Clip showing the zorp name and proof they're online (e.g. opening doors, building, placing turrets).",
            inline=False,
        )
        embed.add_field(
            name="3️⃣ Zorp with No Base Inside",
            value="🎥 Clip of you walking in and out of the zone clearly showing there's no base inside.",
            inline=False,
        )
        embed.add_field(
            name="4️⃣ Team Logs Off Mid-Raid so Zorp is Red",
            value="🎥 Clip showing they were online PvPing / opening doors, etc. when you started raiding.",
            inline=False,
        )
        await ctx.send(embed=embed)

    async def cog_app_command_error(self, inter: discord.Interaction, error: app_commands.AppCommandError) -> None:
        import traceback
        cause = getattr(error, "original", error)
        tb    = "".join(traceback.format_exception(type(cause), cause, cause.__traceback__))
        msg   = f"❌ **Error:** `{type(cause).__name__}: {cause}`\n```\n{tb[-1500:]}\n```"
        try:
            if inter.response.is_done():
                await inter.followup.send(msg, ephemeral=True)
            else:
                await inter.response.send_message(msg, ephemeral=True)
        except Exception:
            pass


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(ZorpCog(bot))
