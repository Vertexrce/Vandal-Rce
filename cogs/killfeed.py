# cogs/killfeed.py  (FIXED)
# Kill Feed Cog — persistent WebSocket listener
#
# COLOR FIX:
#   The old killfeed_color table was created with a NOT NULL DEFAULT 10053222
#   constraint in some bot versions. _init_killfeed_db now forcibly rebuilds
#   the table without that constraint so that NULL (= "use defaults") can
#   actually be stored. The old migration used try/except, which silently
#   failed and left stale 10053222 rows that overrode custom colors.
#
#   _get_killfeed_color returns Optional[int] — None when no custom color is
#   stored.  _build_embed checks `if custom_color is not None:` so that:
#     • Black (#000000 = 0) is honoured correctly
#     • NPC kills still get the orange fallback when no custom color is set
#     • PvP kills still get the purple fallback when no custom color is set

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import unicodedata
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Set, Tuple

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks

from cogs.game_servers import send_rcon_command
from db import DB_PATH
try:
    from config import THEME_COLOR, THUMBNAIL_URL, SERVER_NAME
except ImportError:
    import builtins as _builtins
    THEME_COLOR   = getattr(_builtins, "THEME_COLOR",   0xFF0000)
    THUMBNAIL_URL = getattr(_builtins, "THUMBNAIL_URL", "")
    SERVER_NAME   = getattr(_builtins, "SERVER_NAME",   "Server")


log = logging.getLogger("killfeed")

# ── Constants ──────────────────────────────────────────────────────────────────

EMBED_COLOR_NPC = 0xE67E22

KILL_SCORE_PER_KILL  = 0.45
MULT_STEP            = 0.10
MULT_FLOOR           = 0.10
MULT_KILL_THRESHOLD  = 10

NPC_NAMES: Set[str] = {
    # Scientists / military
    "scientist", "heavyscientist", "scientistpeacekeeper",
    "scientistjunkpile", "scientistfulldreset",
    "scarecrow", "murderer",
    # Guards / tunnels
    "banditguard", "tunneldweller", "underwaterdweller",
    "militarytunneldweller",
    # Animals
    "polarbear", "wolf", "bear", "boar", "stag", "chicken",
    "horse", "simpleshark", "shark",
    # Undead / event NPCs
    "zombie", "frankensteinmonster", "frankensteinpet",
    "gingerbreadman", "mummymover",
    # Vehicles / machines that can kill players
    "patrolhelicopter", "bradleyapc", "attackhelicopter",
    # Generic fallback names Rust uses in some log formats
    "npc", "npcplayerenemy", "npcplayerpeacekeeper",
}

# Catches NPC-like names NOT in NPC_NAMES, e.g.
# "scientist_12345", "npc_heavyscientist", "heavyscientist3"
# Used by _is_npc as a regex fallback after the set lookup fails.
_NPC_PREFIX_RE = re.compile(
    r"^(?:npc[_\s]?)?("
    r"scientist|heavyscientist|scarecrow|murderer|banditguard"
    r"|tunneldweller|underwaterdweller|militarytunneldweller"
    r"|polarbear|wolf|bear|boar|stag|chicken|horse|shark"
    r"|zombie|frankensteinmonster|frankensteinpet"
    r"|gingerbreadman|patrolhelicopter|bradleyapc|attackhelicopter"
    r")[_\s\d]*$",
    re.IGNORECASE,
)

_DATA_DIR     = os.path.join(os.path.dirname(__file__), "..", "data")
_REPLACE_PATH = os.path.join(_DATA_DIR, "killfeednamereplace.json")
_BANS_PATH    = os.path.join(_DATA_DIR, "killfeedbans.json")

_DEDUP_TTL   = 5.0
_recent_kills: Dict[str, float] = {}

# ── Data file helpers ──────────────────────────────────────────────────────────

def _load_json(path: str, fallback):
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        pass
    return fallback


def _apply_replacement(name: str) -> str:
    replacements = _load_json(_REPLACE_PATH, {})
    lower = name.strip().lower()
    for k, v in replacements.items():
        if str(k).strip().lower() == lower:
            return str(v).strip() or name
    return name.strip() or "Unknown"


def _is_banned(name: str) -> bool:
    bans = _load_json(_BANS_PATH, [])
    return name.strip().lower() in [str(b).strip().lower() for b in bans]


# ── Dedup guard ────────────────────────────────────────────────────────────────

def _is_dupe(guild_id: int, server_id: str, killer: str, killed: str) -> bool:
    key = f"{guild_id}:{server_id}:{killer}:{killed}"
    now = time.monotonic()
    if key in _recent_kills and (now - _recent_kills[key]) < _DEDUP_TTL:
        return True
    _recent_kills[key] = now
    for k in [k for k, t in list(_recent_kills.items()) if t < now - _DEDUP_TTL * 2]:
        _recent_kills.pop(k, None)
    return False


def _is_npc(name: str) -> bool:
    """Return True if name is a Rust NPC — checks the name set first,
    then falls back to a prefix regex to catch variants like
    'scientist_12345', 'npc_heavyscientist', etc."""
    s = name.strip().lower()
    if s in NPC_NAMES:
        return True
    # Prefix-regex fallback for unlisted variants
    return bool(_NPC_PREFIX_RE.match(name.strip()))


def _normalize_npc_name(name: str) -> str:
    """Canonicalise a Rust entity name that may come in several forms:

    • Known NPC name ("scientist")        → returned as-is
    • Pure numeric entity ID (2517297814) → "scientist"
    • npc_<name> prefix ("npc_scientist") → "<name>"
    • <name>_<digits> suffix ("scientist_12345") → "<name>"
    • Completely unknown                  → returned as-is
    """
    s = name.strip()
    if s.lower() in NPC_NAMES:
        return s

    # Pure numeric entity ID — Rust uses these for NPC attackers
    if not any(c.isalpha() for c in s):
        return "scientist"

    # Strip a leading "npc_" or "npc " prefix
    lower = s.lower()
    for prefix in ("npc_", "npc "):
        if lower.startswith(prefix):
            stripped = s[len(prefix):]
            if stripped.lower() in NPC_NAMES:
                return stripped
            s = stripped
            lower = s.lower()
            break

    # Strip trailing "_<digits>" or digits-only suffix
    # e.g. "scientist_12345" → "scientist"
    m = re.match(r"^([a-zA-Z]+)[_\s]\d+$", s)
    if m and m.group(1).lower() in NPC_NAMES:
        return m.group(1)

    return s


# ── Kill line parser ───────────────────────────────────────────────────────────

# Rust kill messages commonly include Steam/entity ids in square brackets, but
# player names can also contain punctuation and clan tags.  Only remove the
# id-shaped forms here so the parser does not accidentally destroy a name.
_STRIP_TAG = re.compile(
    r"\s*\[(?:\d+|[0-9a-f]{8,}|[0-9a-f]+/[0-9a-f]+)\]",
    re.IGNORECASE,
)

def _strip_tags(s: str) -> str:
    return _STRIP_TAG.sub("", s).strip()

_RE_KILLED_WITH = re.compile(
    r"^(.+?)\s+(?:has\s+)?killed\s+(.+?)\s+with(?:\s+an?)?\s+.+$",
    re.IGNORECASE,
)
_RE_KILLED_BY = re.compile(
    r"^(.+?)\s+(?:was\s+)?killed\s+by\s+(.+?)(?:\s+(?:using|with)\s+.+)?$",
    re.IGNORECASE,
)
_RE_KILLED_SIMPLE = re.compile(
    r"^(.+?)\s+(?:has\s+)?killed\s+(.+?)$",
    re.IGNORECASE,
)

# Some Rust plugins report NPC kills as "Player killed a scientist" while
# others use "Player killed Scientist" or append an entity id.  Keep the
# matching case-insensitive and normalize the result below.
_RE_DIED_TO = re.compile(
    r"^(.+?)\s+(?:has\s+)?died\s+to\s+(.+?)(?:\s+with\s+.+)?$",
    re.IGNORECASE,
)


def _clean_event_name(name: str) -> str:
    """Remove event-only suffixes without changing a real player name."""
    value = _strip_tags(name).strip().strip("\"'")
    # Clan tags may be included in the WebRCON event as "[TAG] Player".
    # They are display metadata, not part of the linked gamer tag.  Remove
    # that prefix so _get_clan_tag can resolve the player and _fmt can add
    # the current clan tag back to the in-game message.
    value = re.sub(r"^\s*\[[^\]\r\n]{1,24}\]\s*", "", value)
    # NPC kill messages are often written as "a scientist" or "an animal".
    # Strip the article only when the remaining text is recognized as an NPC;
    # a real player whose name starts with "A" is left untouched.
    article_match = re.match(r"^(?:a|an|the)\s+(.+)$", value, re.IGNORECASE)
    if article_match and _is_npc(article_match.group(1)):
        value = article_match.group(1)
    # A few loggers append the weapon after the attacker/victim name.
    value = re.sub(r"\s+\((?:entity|id)\s*[:=]\s*\d+\)\s*$", "", value, flags=re.IGNORECASE)
    # Other plugins use a bare numeric suffix instead of naming it.
    value = re.sub(r"\s+(?:\(\d+\)|#\d+)\s*$", "", value)
    return value.strip()


def _parsed_names(killer: str, victim: str) -> Optional[Tuple[str, str]]:
    killer = _normalize_npc_name(_clean_event_name(killer))
    victim = _normalize_npc_name(_clean_event_name(victim))
    if not killer or not victim or killer.casefold() == victim.casefold():
        return None
    return killer, victim


def _parse_kill_line(line: str) -> Optional[Tuple[str, str]]:
    """Return (killer, victim) or None if this line is not a kill."""
    line = line.strip()
    # WebRCON/plugin output can prefix the human-readable event with a
    # timestamp or a log level.  Those prefixes are not part of a name.
    line = re.sub(
        r"^(?:\[[0-9:/ .-]+\]\s*)?(?:info|debug|notice|event)\s*[:|-]\s*",
        "",
        line,
        flags=re.IGNORECASE,
    ).strip()

    m = _RE_KILLED_WITH.match(line)
    if m:
        parsed = _parsed_names(m.group(1), m.group(2))
        if parsed:
            return parsed

    m = _RE_KILLED_BY.match(line)
    if m:
        parsed = _parsed_names(m.group(2), m.group(1))
        if parsed:
            return parsed

    m = _RE_KILLED_SIMPLE.match(line)
    if m:
        parsed = _parsed_names(m.group(1), m.group(2))
        if parsed:
            return parsed

    m = _RE_DIED_TO.match(line)
    if m:
        parsed = _parsed_names(m.group(2), m.group(1))
        if parsed:
            return parsed

    return None


# ── DB helpers ─────────────────────────────────────────────────────────────────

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


async def _init_killfeed_db():
    """Create killfeed-specific tables if they don't exist."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS killfeed_gamertag_stats (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                gamertag   TEXT    NOT NULL,
                kills      INTEGER NOT NULL DEFAULT 0,
                deaths     INTEGER NOT NULL DEFAULT 0,
                multiplier REAL    NOT NULL DEFAULT 1.0,
                PRIMARY KEY (guild_id, server_id, gamertag COLLATE NOCASE)
            )
        """)
        try:
            await db.execute(
                "ALTER TABLE killfeed_gamertag_stats ADD COLUMN multiplier REAL NOT NULL DEFAULT 1.0"
            )
        except Exception:
            pass

        # ── Color table: guaranteed nullable schema ────────────────────────────
        #
        # Older bot versions created:  color INTEGER NOT NULL DEFAULT 10053222
        # That schema blocks custom-color writes and silently falls back to the
        # hardcoded purple, so the user's /killfeed-color setting has no effect.
        #
        # Strategy (individual awaited steps — no executescript, which rolls the
        # entire script back on any single statement error):
        #  1. Drop any leftover temp table from a previously aborted migration.
        #  2. Inspect sqlite_master to find out whether killfeed_color already
        #     exists and whether it has a NOT NULL constraint on color.
        #  3a. If the table does NOT exist: create it with the correct schema.
        #  3b. If it exists with NOT NULL: copy custom colors to a temp table,
        #      drop-and-recreate the real table, restore custom colors.
        #  3c. If it exists and is already clean: just clear any stale defaults.

        # 1 — remove leftover from previous aborted migration, if any
        await db.execute("DROP TABLE IF EXISTS _killfeed_color_clean")
        await db.commit()

        # 2 — inspect current schema
        cur = await db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='killfeed_color'"
        )
        schema_row = await cur.fetchone()

        if schema_row is None:
            # 3a — table doesn't exist yet; create it clean
            await db.execute("""
                CREATE TABLE killfeed_color (
                    guild_id INTEGER PRIMARY KEY,
                    color    INTEGER
                )
            """)
            await db.commit()

        else:
            schema_sql = str(schema_row[0] or "").upper()
            if "NOT NULL" in schema_sql:
                # 3b — table exists but has NOT NULL; rebuild it
                await db.execute("""
                    CREATE TABLE _killfeed_color_clean (
                        guild_id INTEGER PRIMARY KEY,
                        color    INTEGER
                    )
                """)
                # preserve any custom color (anything that isn't the old default)
                await db.execute("""
                    INSERT INTO _killfeed_color_clean (guild_id, color)
                    SELECT guild_id,
                           CASE WHEN color = 10053222 THEN NULL ELSE color END
                    FROM killfeed_color
                """)
                await db.execute("DROP TABLE killfeed_color")
                await db.execute(
                    "ALTER TABLE _killfeed_color_clean RENAME TO killfeed_color"
                )
                await db.commit()
            else:
                # 3c — schema is already clean; just wipe stale hardcoded defaults
                await db.execute(
                    "UPDATE killfeed_color SET color = NULL WHERE color = 10053222"
                )
                await db.commit()

        await db.execute("""
            CREATE TABLE IF NOT EXISTS killfeed_settings (
                guild_id         INTEGER PRIMARY KEY,
                kill_score       REAL    NOT NULL DEFAULT 0.45,
                mult_step        REAL    NOT NULL DEFAULT 0.10,
                mult_floor       REAL    NOT NULL DEFAULT 0.10,
                mult_kill_thresh INTEGER NOT NULL DEFAULT 10
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS killfeed_toggles (
                guild_id   INTEGER NOT NULL,
                server_id  TEXT    NOT NULL,
                enabled    INTEGER NOT NULL DEFAULT 1,
                updated_at INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, server_id)
            )
        """)
        await db.commit()


async def _get_killfeed_settings(guild_id: int) -> Dict:
    row = await _fetchone(
        "SELECT kill_score, mult_step, mult_floor, mult_kill_thresh "
        "FROM killfeed_settings WHERE guild_id=?",
        (guild_id,),
    )
    if row:
        return {
            "kill_score":  float(row["kill_score"]),
            "mult_step":   float(row["mult_step"]),
            "mult_floor":  float(row["mult_floor"]),
            "mult_thresh": int(row["mult_kill_thresh"]),
        }
    return {
        "kill_score":  KILL_SCORE_PER_KILL,
        "mult_step":   MULT_STEP,
        "mult_floor":  MULT_FLOOR,
        "mult_thresh": MULT_KILL_THRESHOLD,
    }


async def _is_killfeed_enabled(guild_id: int, server_id: str) -> bool:
    row = await _fetchone(
        "SELECT enabled FROM killfeed_toggles WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    # Existing servers stay enabled until someone explicitly toggles them off.
    return bool(int(row["enabled"])) if row else True


async def _set_killfeed_enabled(
    guild_id: int,
    server_id: str,
    enabled: bool,
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO killfeed_toggles (guild_id, server_id, enabled, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(guild_id, server_id) DO UPDATE SET
                enabled=excluded.enabled,
                updated_at=excluded.updated_at
            """,
            (guild_id, server_id, int(enabled), int(time.time())),
        )
        await db.commit()


async def _get_killfeed_color(guild_id: int) -> Optional[int]:
    """
    Returns the admin-chosen embed color, or None when not set.
    None = use built-in defaults (orange for NPC, purple for PvP).
    Uses `is not None` so that black (0) is honoured correctly.
    """
    row = await _fetchone("SELECT color FROM killfeed_color WHERE guild_id=?", (guild_id,))
    if not row or row["color"] is None:
        return None
    try:
        return int(row["color"])
    except (TypeError, ValueError):
        return None


async def _get_killfeed_channel(guild_id: int, server_id: str) -> Optional[int]:
    row = await _fetchone(
        "SELECT killfeed_channel FROM server_channels WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    if row and row["killfeed_channel"]:
        try:
            return int(row["killfeed_channel"])
        except (TypeError, ValueError):
            pass
    return None


async def _get_server_name(guild_id: int, server_id: str) -> str:
    row = await _fetchone(
        "SELECT name FROM game_servers WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    return row["name"] if row else server_id


async def _get_rcon_creds(guild_id: int, server_id: str) -> Optional[Tuple[str, int, str]]:
    row = await _fetchone(
        "SELECT rcon_host, rcon_port, rcon_password FROM game_servers WHERE guild_id=? AND server_id=?",
        (guild_id, server_id),
    )
    if row:
        return str(row["rcon_host"]), int(row["rcon_port"]), str(row["rcon_password"])
    return None


async def _resolve_linked_gamertag(
    guild_id: int,
    server_id: str,
    gamertag: str,
) -> str:
    """Return the database's canonical gamer tag for a linked player."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        target_key = _name_lookup_key(gamertag)
        queries = [
            (
                "SELECT gamer_tag FROM player_links "
                "WHERE guild_id=? AND server_id=?",
                (guild_id, server_id),
            ),
            (
                "SELECT gamer_tag FROM player_links WHERE guild_id=?",
                (guild_id,),
            ),
        ]
        for query, params in queries:
            try:
                cur = await db.execute(query, params)
                for row in await cur.fetchall():
                    stored = str(row["gamer_tag"] or "").strip()
                    if stored and _name_lookup_key(stored) == target_key:
                        return stored
            except Exception:
                pass
    return gamertag.strip()


async def _get_clan_tag(guild_id: int, server_id: str, gamertag: str) -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        link = None
        for query, params in [
            (
                "SELECT discord_id FROM player_links "
                "WHERE guild_id=? AND server_id=? "
                "AND LOWER(TRIM(gamer_tag))=LOWER(TRIM(?))",
                (guild_id, server_id, gamertag),
            ),
            (
                "SELECT discord_id FROM player_links "
                "WHERE guild_id=? AND LOWER(TRIM(gamer_tag))=LOWER(TRIM(?))",
                (guild_id, gamertag),
            ),
        ]:
            try:
                cur = await db.execute(query, params)
                link = await cur.fetchone()
                if link:
                    break
            except Exception:
                pass

        # Fallback for attacker events whose name contains a zero-width
        # character, Unicode variant, punctuation, or a slightly different
        # space format than the player-link record.  The victim path often
        # arrives cleanly, which is why this mismatch can affect only kills.
        if not link:
            try:
                cur = await db.execute(
                    "SELECT discord_id, gamer_tag FROM player_links "
                    "WHERE guild_id=? AND (server_id=? OR server_id IS NULL)",
                    (guild_id, server_id),
                )
                target_key = _name_lookup_key(gamertag)
                for candidate in await cur.fetchall():
                    if _name_lookup_key(candidate["gamer_tag"] or "") == target_key:
                        link = candidate
                        break
            except Exception:
                pass

        # Last fallback: some older databases did not populate server_id on
        # player_links.  Search the guild-wide rows as well.
        if not link:
            try:
                cur = await db.execute(
                    "SELECT discord_id, gamer_tag FROM player_links WHERE guild_id=?",
                    (guild_id,),
                )
                target_key = _name_lookup_key(gamertag)
                for candidate in await cur.fetchall():
                    if _name_lookup_key(candidate["gamer_tag"] or "") == target_key:
                        link = candidate
                        break
            except Exception:
                pass

        if not link:
            return ""
        discord_id = int(link["discord_id"])
        try:
            cur = await db.execute(
                "SELECT cm.clan_id FROM clan_members cm JOIN clans c ON c.id=cm.clan_id "
                "WHERE c.guild_id=? AND cm.user_id=? LIMIT 1",
                (guild_id, discord_id),
            )
            member = await cur.fetchone()
        except Exception:
            return ""
        if not member:
            return ""
        for col in ("tag", "clantag"):
            try:
                cur = await db.execute(f"SELECT {col} FROM clans WHERE id=?", (member["clan_id"],))
                clan = await cur.fetchone()
                if clan and clan[col]:
                    return str(clan[col])
            except Exception:
                pass
        return ""


# ── Stats ──────────────────────────────────────────────────────────────────────

async def _update_stats(
    guild_id: int,
    server_id: str,
    killer: str,
    killed: str,
    settings: Dict,
) -> Tuple[Dict[str, float], Dict[str, float]]:
    kill_score  = settings.get("kill_score",  KILL_SCORE_PER_KILL)
    mult_step   = settings.get("mult_step",   MULT_STEP)
    mult_floor  = settings.get("mult_floor",  MULT_FLOOR)
    mult_thresh = settings.get("mult_thresh", MULT_KILL_THRESHOLD)

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row

        upsert = """
            INSERT INTO killfeed_gamertag_stats (guild_id, server_id, gamertag, kills, deaths, multiplier)
            VALUES (?, ?, ?, ?, ?, 1.0)
            ON CONFLICT(guild_id, server_id, gamertag) DO UPDATE SET
                kills  = killfeed_gamertag_stats.kills  + excluded.kills,
                deaths = killfeed_gamertag_stats.deaths + excluded.deaths
        """
        await db.execute(upsert, (guild_id, server_id, killer, 1, 0))
        await db.execute(upsert, (guild_id, server_id, killed, 0, 1))
        await db.commit()

        cur = await db.execute(
            "SELECT kills, deaths, multiplier FROM killfeed_gamertag_stats "
            "WHERE guild_id=? AND server_id=? AND LOWER(gamertag)=LOWER(?)",
            (guild_id, server_id, killed),
        )
        killed_row = await cur.fetchone()
        if killed_row and int(killed_row["kills"]) > mult_thresh:
            new_mult = max(mult_floor, float(killed_row["multiplier"]) - mult_step)
            await db.execute(
                "UPDATE killfeed_gamertag_stats SET multiplier=? "
                "WHERE guild_id=? AND server_id=? AND LOWER(gamertag)=LOWER(?)",
                (new_mult, guild_id, server_id, killed),
            )
            await db.commit()

        async def _read(name: str) -> Dict[str, float]:
            try:
                # Older events may have stored the same player with a clan
                # prefix, hidden character, or punctuation variant.  Sum all
                # aliases so a player's kills do not disappear when they die
                # (or vice versa).
                cur = await db.execute(
                    "SELECT gamertag, kills, deaths, multiplier "
                    "FROM killfeed_gamertag_stats WHERE guild_id=? AND server_id=?",
                    (guild_id, server_id),
                )
                target_key = _name_lookup_key(name)
                matches = [
                    row for row in await cur.fetchall()
                    if _name_lookup_key(row["gamertag"] or "") == target_key
                ]
                if matches:
                    k = sum(int(row["kills"]) for row in matches)
                    d = sum(int(row["deaths"]) for row in matches)
                    # Preserve the strongest death penalty from any legacy
                    # alias rather than resetting a player's multiplier.
                    mult = min(float(row["multiplier"]) for row in matches)
                    return {
                        "kills":      k,
                        "deaths":     d,
                        "multiplier": mult,
                        "score":      round(k * kill_score * mult, 2),
                    }
            except Exception:
                pass
            return {"kills": 0, "deaths": 0, "multiplier": 1.0, "score": 0.0}

        return await _read(killer), await _read(killed)


def _kd(stats: Dict, kill_score: float = KILL_SCORE_PER_KILL) -> str:
    score = stats.get("score", 0.0)
    if score == 0.0:
        k    = stats.get("kills", 0)
        mult = stats.get("multiplier", 1.0)
        score = k * kill_score * mult
    return f"{score:.2f}"


def _fmt(gamertag: str, tag: str) -> str:
    return f"[{tag}] {gamertag}" if tag else gamertag


def _name_lookup_key(name: str) -> str:
    """Create a stable key for player-link matching across Rust event formats."""
    normalized = unicodedata.normalize("NFKC", str(name))
    normalized = normalized.replace("\u200b", "").replace("\ufeff", "")
    normalized = re.sub(r"^\s*\[[^\]\r\n]{1,24}\]\s*", "", normalized)
    return "".join(ch.casefold() for ch in normalized if ch.isalnum())


# ── In-game broadcast ──────────────────────────────────────────────────────────

async def _send_ingame(
    guild_id: int,
    server_id: str,
    killer: str,
    killed: str,
    killer_tag: str,
    killed_tag: str,
    killer_is_npc: bool,
    killed_is_npc: bool,
    custom_color: Optional[int] = None,
    killer_stats: Optional[Dict] = None,
    killed_stats: Optional[Dict] = None,
) -> None:
    creds = await _get_rcon_creds(guild_id, server_id)
    if not creds:
        return
    host, port, password = creds

    kfmt = f"🤖 {killer}" if killer_is_npc else _fmt(killer, killer_tag)
    vfmt = f"🤖 {killed}" if killed_is_npc else _fmt(killed, killed_tag)

    # Append kills/deaths for the killer when stats are available
    if killer_stats and not killer_is_npc:
        k = killer_stats.get("kills", 0)
        d = killer_stats.get("deaths", 0)
        kfmt = f"{kfmt} [K: {k} | D: {d}]"

    # Append kills/deaths for the victim so they can see their own updated count
    if killed_stats and not killed_is_npc:
        k = killed_stats.get("kills", 0)
        d = killed_stats.get("deaths", 0)
        vfmt = f"{vfmt} [K: {k} | D: {d}]"

    if custom_color is not None:
        hex_col = f"#{custom_color:06X}"
        msg = f"<color={hex_col}>{kfmt}</color> killed <color={hex_col}>{vfmt}</color>"
    else:
        msg = f"{kfmt} killed {vfmt}"

    try:
        await send_rcon_command(host, port, password, f'say "{msg}"', timeout=8.0)
    except Exception as exc:
        log.debug("[KillFeed] In-game send failed: %s", exc)


# ── Discord embed ──────────────────────────────────────────────────────────────

def _build_embed(
    server_name: str,
    killer: str,
    killed: str,
    killer_tag: str,
    killed_tag: str,
    killer_is_npc: bool,
    killed_is_npc: bool,
    custom_color: Optional[int] = None,
    killer_stats: Optional[Dict] = None,
    killed_stats: Optional[Dict] = None,
) -> discord.Embed:
    kfmt = f"🤖 {killer}" if killer_is_npc else _fmt(killer, killer_tag)
    vfmt = f"🤖 {killed}" if killed_is_npc else _fmt(killed, killed_tag)

    # Use `is not None` so black (0x000000 = 0) is respected correctly.
    if custom_color is not None:
        color = custom_color
    elif killer_is_npc or killed_is_npc:
        color = EMBED_COLOR_NPC
    else:
        color = THEME_COLOR

    embed = discord.Embed(
        color=color,
        description=f"**{kfmt}** eliminated **{vfmt}**",
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_author(name=f"☠️  Kill Feed — {server_name}")
    embed.set_thumbnail(url=THUMBNAIL_URL)

    # ── Per-player kill/death stats ─────────────────────────────────────────────────────
    if killer_stats and not killer_is_npc:
        k = killer_stats.get("kills", 0)
        d = killer_stats.get("deaths", 0)
        mult = killer_stats.get("multiplier", 1.0)
        score = killer_stats.get("score", 0.0)
        embed.add_field(
            name=f"⚔️ {killer}",
            value=f"Kills: **{k}**  Deaths: **{d}**\nScore: **{score:.2f}**  Mult: **{mult:.2f}x**",
            inline=True,
        )

    if killed_stats and not killed_is_npc:
        k = killed_stats.get("kills", 0)
        d = killed_stats.get("deaths", 0)
        mult = killed_stats.get("multiplier", 1.0)
        score = killed_stats.get("score", 0.0)
        embed.add_field(
            name=f"💀 {killed}",
            value=f"Kills: **{k}**  Deaths: **{d}**\nScore: **{score:.2f}**  Mult: **{mult:.2f}x**",
            inline=True,
        )

    embed.set_footer(text="Kill Feed")
    return embed


# ── Persistent WebSocket listener ──────────────────────────────────────────────

async def _server_listener(
    guild_id: int,
    server_id: str,
    host: str,
    port: int,
    password: str,
    stop_event: asyncio.Event,
    on_kill: Callable,
) -> None:
    try:
        import websockets
    except ImportError:
        log.error("[KillFeed] websockets package not installed")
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
                ws = await asyncio.wait_for(
                    websockets.connect(
                        url,
                        open_timeout=10,
                        close_timeout=4,
                        ping_interval=None,
                    ),
                    timeout=12,
                )
            except Exception as exc:
                log.debug("[KillFeed] Cannot connect %s: %s", url, exc)
                continue

            connected = True
            log.info("[KillFeed] Listening on %s (guild=%d server=%s)", url, guild_id, server_id)

            async def _keepalive(ws=ws):
                while True:
                    await asyncio.sleep(25)
                    try:
                        await ws.send(json.dumps({"Identifier": 0, "Message": "serverinfo", "Name": "KF"}))
                    except Exception:
                        return

            ka = asyncio.ensure_future(_keepalive())
            try:
                async for raw in ws:
                    if stop_event.is_set():
                        break
                    try:
                        data = json.loads(raw)
                        line = str(data.get("Message", ""))
                    except Exception:
                        line = str(raw)

                    result = _parse_kill_line(line)
                    if result:
                        killer, victim = result
                        asyncio.ensure_future(on_kill(guild_id, server_id, killer, victim))
            except Exception as exc:
                log.debug("[KillFeed] Connection dropped for %s: %s", server_id, exc)
            finally:
                ka.cancel()
                try:
                    await ws.close()
                except Exception:
                    pass
            break

        if stop_event.is_set():
            return

        delay = 60 if not connected else 10
        log.debug("[KillFeed] Reconnect in %ds for server=%s", delay, server_id)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass


# ── Autocomplete ───────────────────────────────────────────────────────────────

async def _server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
            (inter.guild.id, f"%{current}%"),
        )
        rows = await cur.fetchall()
    if not rows:
        return [app_commands.Choice(name="⚠️ No servers — use /game-server add first", value="__no_server__")]
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]


# ── Cog ────────────────────────────────────────────────────────────────────────

class KillFeedCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._listeners:   Dict[Tuple[int, str], asyncio.Task]  = {}
        self._stop_events: Dict[Tuple[int, str], asyncio.Event] = {}

    async def cog_load(self):
        await _init_killfeed_db()
        await self._refresh_listeners()
        self._listener_refresh.start()

    async def cog_unload(self):
        self._listener_refresh.cancel()
        for ev in self._stop_events.values():
            ev.set()
        for task in self._listeners.values():
            task.cancel()
        self._listeners.clear()
        self._stop_events.clear()

    @tasks.loop(seconds=60)
    async def _listener_refresh(self):
        await self._refresh_listeners()

    @_listener_refresh.before_loop
    async def _before_refresh(self):
        await self.bot.wait_until_ready()

    async def _refresh_listeners(self):
        try:
            rows = await _fetchall(
                "SELECT guild_id, server_id, rcon_host, rcon_port, rcon_password FROM game_servers"
            )
        except Exception as exc:
            log.debug("[KillFeed] Could not query game_servers: %s", exc)
            return

        current_keys = {(int(r["guild_id"]), str(r["server_id"])) for r in rows}

        for key in list(self._listeners):
            if key not in current_keys:
                self._stop_events[key].set()
                self._listeners[key].cancel()
                del self._listeners[key]
                del self._stop_events[key]
                log.info("[KillFeed] Stopped listener for %s", key)

        for row in rows:
            key = (int(row["guild_id"]), str(row["server_id"]))
            if key not in self._listeners or self._listeners[key].done():
                stop_ev = asyncio.Event()
                self._stop_events[key] = stop_ev
                task = asyncio.ensure_future(
                    _server_listener(
                        int(row["guild_id"]),
                        str(row["server_id"]),
                        str(row["rcon_host"]),
                        int(row["rcon_port"]),
                        str(row["rcon_password"]),
                        stop_ev,
                        self._on_kill,
                    )
                )
                self._listeners[key] = task
                log.info("[KillFeed] Started listener for %s", key)

    async def _on_kill(self, guild_id: int, server_id: str, killer_raw: str, victim_raw: str):
        # Both WebRCON and the internal kill-event callback reach this method.
        # Normalize both inputs here so clan lookup and stats use the same
        # gamer tag regardless of which event path delivered the kill.
        killer = _normalize_npc_name(
            _apply_replacement(_clean_event_name(str(killer_raw)))
        )
        victim = _normalize_npc_name(
            _apply_replacement(_clean_event_name(str(victim_raw)))
        )

        if _is_banned(killer) or _is_banned(victim):
            return
        if _is_dupe(guild_id, server_id, killer, victim):
            return

        killer_is_npc = _is_npc(killer)
        killed_is_npc = _is_npc(victim)

        # Use the linked record's exact gamer tag for both sides of the
        # event.  This makes the killer and victim read the same stats row.
        if not killer_is_npc:
            killer = await _resolve_linked_gamertag(guild_id, server_id, killer)
        if not killed_is_npc:
            victim = await _resolve_linked_gamertag(guild_id, server_id, victim)

        killer_tag = "" if killer_is_npc else await _get_clan_tag(guild_id, server_id, killer)
        killed_tag = "" if killed_is_npc else await _get_clan_tag(guild_id, server_id, victim)

        settings = await _get_killfeed_settings(guild_id)
        killer_stats, killed_stats = await _update_stats(guild_id, server_id, killer, victim, settings)
        if not await _is_killfeed_enabled(guild_id, server_id):
            return
        custom_color = await _get_killfeed_color(guild_id)

        if not (killer_is_npc and killed_is_npc):
            asyncio.ensure_future(_send_ingame(
                guild_id, server_id,
                killer, victim,
                killer_tag, killed_tag,
                killer_is_npc, killed_is_npc,
                custom_color=custom_color,
                killer_stats=killer_stats,
                killed_stats=killed_stats,
            ))

        channel_id = await _get_killfeed_channel(guild_id, server_id)
        if not channel_id:
            return

        guild = self.bot.get_guild(guild_id)
        if not guild:
            return

        channel = guild.get_channel(channel_id)
        if not isinstance(channel, discord.TextChannel):
            return

        server_name = await _get_server_name(guild_id, server_id)
        embed = _build_embed(
            server_name, killer, victim,
            killer_tag, killed_tag,
            killer_is_npc, killed_is_npc,
            custom_color=custom_color,
            killer_stats=killer_stats,
            killed_stats=killed_stats,
        )
        try:
            await channel.send(embed=embed)
        except discord.Forbidden:
            log.warning("[KillFeed] Missing send perms in channel %d", channel_id)
        except Exception:
            log.exception("[KillFeed] Failed to post kill embed")

    @commands.Cog.listener()
    async def on_rcon_kill_event(self, guild_id: int, server_id: str, killer: str, killed: str):
        await self._on_kill(guild_id, server_id, killer, killed)

    # ── /killfeed-toggle ──────────────────────────────────────────────────────

    @app_commands.command(
        name="killfeed-toggle",
        description="Toggle kill-feed announcements on or off for a server",
    )
    @app_commands.default_permissions(administrator=True)
    @app_commands.describe(server="Game server whose kill feed to toggle")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def killfeed_toggle(
        self,
        inter: discord.Interaction,
        server: str,
    ) -> None:
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if (
            not isinstance(inter.user, discord.Member)
            or not inter.user.guild_permissions.administrator
        ):
            return await inter.response.send_message(
                "Administrator permission is required to toggle the kill feed.",
                ephemeral=True,
            )
        if server == "__no_server__":
            return await inter.response.send_message(
                "No game servers are configured yet. Add one first.",
                ephemeral=True,
            )

        await inter.response.defer(thinking=True, ephemeral=False)
        srv = await _fetchone(
            "SELECT server_id, name FROM game_servers WHERE guild_id=? AND name=?",
            (inter.guild.id, server),
        )
        if not srv:
            return await inter.followup.send(
                f'Game server **"{server}"** was not found.',
                ephemeral=True,
            )

        server_id = str(srv["server_id"])
        enabled = not await _is_killfeed_enabled(inter.guild.id, server_id)
        await _set_killfeed_enabled(inter.guild.id, server_id, enabled)

        state = "ON" if enabled else "OFF"
        embed = discord.Embed(
            title=f"{'🟢' if enabled else '🔴'} Kill Feed {state}",
            description=(
                f"{inter.user.mention} turned the kill feed **{state}** "
                f"for **{srv['name']}**."
            ),
            color=0x2ECC71 if enabled else 0xE74C3C,
            timestamp=datetime.now(timezone.utc),
        )
        embed.add_field(
            name="While off",
            value=(
                "Kill-feed announcements stop in Discord and in-game. "
                "Kill/death stats continue recording."
            ),
            inline=False,
        )
        await inter.followup.send(embed=embed)

    # ── /killfeed-color ───────────────────────────────────────────────────────

    @app_commands.command(
        name="killfeed-color",
        description="Set the killfeed embed color — use 'reset' to restore defaults",
    )
    @app_commands.describe(
        hex_color="Hex code e.g. FF5733 or #FF5733 — type 'reset' to go back to default colors",
    )
    async def killfeed_color(self, inter: discord.Interaction, hex_color: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not isinstance(inter.user, discord.Member) or not inter.user.guild_permissions.administrator:
            return await inter.response.send_message("Admin only.", ephemeral=True)

        cleaned = hex_color.strip().lstrip("#")

        if cleaned.lower() in ("reset", "default", "none", "clear"):
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute(
                    "INSERT INTO killfeed_color (guild_id, color) VALUES (?, NULL)"
                    " ON CONFLICT(guild_id) DO UPDATE SET color = NULL",
                    (inter.guild.id,),
                )
                await db.commit()
            e = discord.Embed(
                color=THEME_COLOR,
                description=(
                    "✅ Killfeed color reset to defaults.\n"
                    f"NPC kills → 🟠 orange  |  PvP kills → 🟣 purple"
                ),
            )
            return await inter.response.send_message(embed=e, ephemeral=True)

        if len(cleaned) != 6:
            return await inter.response.send_message(
                "❌ Use a 6-digit hex code like `FF5733` or `#FF5733`.\n"
                "Type `reset` to restore the default colors.",
                ephemeral=True,
            )
        try:
            color_int = int(cleaned, 16)
        except ValueError:
            return await inter.response.send_message(
                "❌ Invalid hex — only 0-9 and A-F allowed.", ephemeral=True
            )

        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """INSERT INTO killfeed_color (guild_id, color) VALUES (?, ?)
                   ON CONFLICT(guild_id) DO UPDATE SET color=excluded.color""",
                (inter.guild.id, color_int),
            )
            await db.commit()

        swatch = discord.Embed(
            color=color_int,
            description=f"✅ Killfeed color set to **#{cleaned.upper()}**",
        )
        await inter.response.send_message(embed=swatch, ephemeral=True)

    # ── /killfeed-stats ───────────────────────────────────────────────────────

    @app_commands.command(name="killfeed-stats", description="Show the score leaderboard for a server")
    @app_commands.describe(server="Server to show stats for", limit="Number of players to list (1–25, default 10)")
    @app_commands.autocomplete(server=_server_autocomplete)
    async def killfeed_stats(
        self,
        inter: discord.Interaction,
        server: str,
        limit: app_commands.Range[int, 1, 25] = 10,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        await inter.response.defer(ephemeral=True)

        srv = await _fetchone(
            "SELECT server_id, name FROM game_servers WHERE guild_id=? AND name=?",
            (inter.guild.id, server),
        )
        if not srv:
            return await inter.followup.send(f'Server **"{server}"** not found.', ephemeral=True)

        settings = await _get_killfeed_settings(inter.guild.id)
        kill_score = settings["kill_score"]

        npc_filter = " AND ".join(
            f"LOWER(gamertag) != '{n}'" for n in NPC_NAMES
        )
        rows = await _fetchall(
            f"SELECT gamertag, kills, deaths, multiplier FROM killfeed_gamertag_stats "
            f"WHERE guild_id=? AND server_id=? AND {npc_filter} "
            f"ORDER BY (kills * {kill_score} * multiplier) DESC LIMIT ?",
            (inter.guild.id, srv["server_id"], limit),
        )
        if not rows:
            return await inter.followup.send(
                f"No kill stats recorded yet for **{srv['name']}**.", ephemeral=True
            )

        custom_color = await _get_killfeed_color(inter.guild.id)
        lines: List[str] = []
        for i, row in enumerate(rows, 1):
            k    = int(row["kills"])
            d    = int(row["deaths"])
            mult = float(row["multiplier"])
            score = round(k * kill_score * mult, 2)
            tag = await _get_clan_tag(inter.guild.id, srv["server_id"], row["gamertag"] or "")
            name = _fmt(row["gamertag"], tag)
            lines.append(
                f"`{i:>2}.` **{name}** — Score: {score:.2f}  "
                f"(K: {k} / D: {d} / Mult: {mult:.2f}x)"
            )

        embed = discord.Embed(
            title=f"☠️ Kill Feed Leaderboard — {srv['name']}",
            description="\n".join(lines),
            color=custom_color if custom_color is not None else THEME_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        embed.set_footer(
            text=f"Kill Feed  •  Score = kills × {kill_score} × multiplier"
                 f"  •  Death penalty: -{settings['mult_step']} (floor {settings['mult_floor']})"
        )
        await inter.followup.send(embed=embed, ephemeral=True)

    # ── /killfeed-multipliers ─────────────────────────────────────────────────

    @app_commands.command(
        name="killfeed-multipliers",
        description="View or change the kill score and death penalty values (admin only)",
    )
    @app_commands.describe(
        kill_score="Score earned per kill — default 0.45  (e.g. 0.5 = half a point per kill)",
        death_penalty="How much the multiplier drops each death — default 0.10",
        multiplier_floor="Minimum multiplier a player can reach — default 0.10",
        kill_threshold="Kills needed before deaths start reducing the multiplier — default 10",
    )
    async def killfeed_multipliers(
        self,
        inter: discord.Interaction,
        kill_score: app_commands.Range[float, 0.01, 100.0] | None = None,
        death_penalty: app_commands.Range[float, 0.01, 1.0] | None = None,
        multiplier_floor: app_commands.Range[float, 0.01, 1.0] | None = None,
        kill_threshold: app_commands.Range[int, 0, 500] | None = None,
    ):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not isinstance(inter.user, discord.Member) or not inter.user.guild_permissions.administrator:
            return await inter.response.send_message("Admin only.", ephemeral=True)

        await inter.response.defer(ephemeral=True)

        current = await _get_killfeed_settings(inter.guild.id)

        if all(v is None for v in (kill_score, death_penalty, multiplier_floor, kill_threshold)):
            e = discord.Embed(
                title="⚙️ Killfeed Multiplier Settings",
                color=THEME_COLOR,
                timestamp=datetime.now(timezone.utc),
            )
            e.add_field(name="Score per kill",   value=f"`{current['kill_score']}`",  inline=True)
            e.add_field(name="Death penalty",     value=f"`-{current['mult_step']}` per death", inline=True)
            e.add_field(name="Multiplier floor",  value=f"`{current['mult_floor']}` minimum",   inline=True)
            e.add_field(name="Kill threshold",    value=f"`{current['mult_thresh']}` kills before deaths affect mult", inline=True)
            e.add_field(name="Score formula",     value=f"`kills × {current['kill_score']} × multiplier`", inline=False)
            e.set_footer(text="Run /killfeed-multipliers with a value to change any setting")
            return await inter.followup.send(embed=e, ephemeral=True)

        new_kill_score  = kill_score       if kill_score       is not None else current["kill_score"]
        new_mult_step   = death_penalty    if death_penalty    is not None else current["mult_step"]
        new_mult_floor  = multiplier_floor if multiplier_floor is not None else current["mult_floor"]
        new_mult_thresh = kill_threshold   if kill_threshold   is not None else current["mult_thresh"]

        if new_mult_floor > 1.0:
            return await inter.followup.send("❌ Multiplier floor can't be above 1.0.", ephemeral=True)

        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """INSERT INTO killfeed_settings
                       (guild_id, kill_score, mult_step, mult_floor, mult_kill_thresh)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(guild_id) DO UPDATE SET
                       kill_score       = excluded.kill_score,
                       mult_step        = excluded.mult_step,
                       mult_floor       = excluded.mult_floor,
                       mult_kill_thresh = excluded.mult_kill_thresh""",
                (inter.guild.id, new_kill_score, new_mult_step, new_mult_floor, new_mult_thresh),
            )
            await db.commit()

        changed: List[str] = []
        if kill_score       is not None: changed.append(f"**Score per kill** → `{new_kill_score}`")
        if death_penalty    is not None: changed.append(f"**Death penalty**  → `-{new_mult_step}` per death")
        if multiplier_floor is not None: changed.append(f"**Mult floor**     → `{new_mult_floor}` minimum")
        if kill_threshold   is not None: changed.append(f"**Kill threshold** → `{new_mult_thresh}` kills")

        e = discord.Embed(
            title="✅ Killfeed Multipliers Updated",
            description="\n".join(changed),
            color=THEME_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        e.add_field(
            name="New formula",
            value=f"`kills × {new_kill_score} × multiplier`",
            inline=False,
        )
        e.set_footer(text="Changes apply to all future kills — existing scores are recalculated on next view")
        await inter.followup.send(embed=e, ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(KillFeedCog(bot))