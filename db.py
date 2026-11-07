# db.py
import aiosqlite
import logging
import os
import re
import shutil
import sqlite3

# BASE_DIR for default DB location
BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def _default_db_path() -> str:
    local_app_data = (os.getenv("LOCALAPPDATA") or "").strip()
    if local_app_data:
        base_dir = os.path.join(local_app_data, "RazeBot")
    else:
        base_dir = os.path.join(os.path.expanduser("~"), ".Vertex-bot")
    return os.path.join(base_dir, "Vertex.sqlite3")


# Allow overriding the DB path via environment (useful for deployments/tests).
DB_PATH = os.getenv("DB_PATH", _default_db_path())
# Optional dedicated DB for account linking (defaults to main DB).
MAIN_LINK_DB_PATH = os.getenv("MAIN_LINK_DB_PATH", DB_PATH)
LEGACY_DB_PATH = os.path.join(BASE_DIR, "Vertex.sqlite3")

log = logging.getLogger("db")
_migration_checked = False


def _ensure_parent_dir(path: str) -> None:
    if not path:
        return
    parent = os.path.dirname(os.path.abspath(path))
    if not parent:
        return
    try:
        os.makedirs(parent, exist_ok=True)
    except Exception as e:
        log.warning("Failed to create DB directory %s: %r", parent, e)


def ensure_db_dirs() -> None:
    _migrate_legacy_db_if_needed()
    _ensure_parent_dir(DB_PATH)
    _ensure_parent_dir(MAIN_LINK_DB_PATH)


def _migrate_legacy_db_if_needed() -> None:
    global _migration_checked
    if _migration_checked:
        return
    _migration_checked = True

    # Preserve explicit DB_PATH environment override behavior.
    if os.getenv("DB_PATH"):
        return

    target = os.path.abspath(DB_PATH)
    legacy = os.path.abspath(LEGACY_DB_PATH)

    if target == legacy:
        return
    if not os.path.exists(legacy):
        return

    def _count_clans(path: str) -> int:
        try:
            conn = sqlite3.connect(path)
            cur = conn.execute("SELECT COUNT(*) FROM clans")
            row = cur.fetchone()
            conn.close()
            return int(row[0] or 0) if row else 0
        except Exception:
            return 0

    def _merge_legacy_into_target(source_path: str, target_path: str) -> int:
        merged_tables = 0
        conn = sqlite3.connect(target_path)
        try:
            conn.execute("ATTACH DATABASE ? AS legacy", (source_path,))
            legacy_tables = conn.execute(
                "SELECT name FROM legacy.sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()

            for (table_name,) in legacy_tables:
                if not table_name or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", table_name):
                    continue

                main_exists = conn.execute(
                    "SELECT 1 FROM main.sqlite_master WHERE type='table' AND name=? LIMIT 1",
                    (table_name,),
                ).fetchone()
                if not main_exists:
                    continue

                target_cols = {
                    row[1]
                    for row in conn.execute(f"PRAGMA main.table_info({table_name})").fetchall()
                }
                legacy_cols = [
                    row[1]
                    for row in conn.execute(f"PRAGMA legacy.table_info({table_name})").fetchall()
                ]
                common_cols = [c for c in legacy_cols if c in target_cols]
                if not common_cols:
                    continue

                cols_sql = ", ".join(common_cols)
                conn.execute(
                    f"INSERT OR IGNORE INTO main.{table_name} ({cols_sql}) "
                    f"SELECT {cols_sql} FROM legacy.{table_name}"
                )
                merged_tables += 1

            conn.execute("DETACH DATABASE legacy")
            conn.commit()
            return merged_tables
        finally:
            conn.close()

    if os.path.exists(target):
        target_clans = _count_clans(target)
        legacy_clans = _count_clans(legacy)
        # Only merge if target is empty (new/fresh DB) to avoid mixing dev/prod data
        if target_clans == 0 and legacy_clans > 0:
            try:
                backup_path = f"{target}.pre_migrate_backup"
                if not os.path.exists(backup_path):
                    shutil.copy2(target, backup_path)
            except Exception:
                pass
            try:
                merged = _merge_legacy_into_target(legacy, target)
                log.info(
                    "Merged legacy DB into empty target (%s -> %s), tables merged: %d (legacy had %d clans)",
                    legacy,
                    target,
                    merged,
                    legacy_clans,
                )
            except Exception as e:
                log.warning("DB merge failed (%s -> %s): %r", legacy, target, e)
        else:
            log.info(
                "Skipping DB merge: target has %d clans, legacy has %d clans (merge only happens for empty target)",
                target_clans,
                legacy_clans,
            )
        return

    _ensure_parent_dir(target)
    try:
        shutil.copy2(legacy, target)
        for suffix in ("-wal", "-shm"):
            old_sidecar = legacy + suffix
            new_sidecar = target + suffix
            if os.path.exists(old_sidecar):
                shutil.copy2(old_sidecar, new_sidecar)
        log.info("Migrated legacy DB from %s to %s", legacy, target)
    except Exception as e:
        log.warning("Legacy DB migration failed (%s -> %s): %r", legacy, target, e)

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS settings (
    guild_id INTEGER NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (guild_id, key)
);

CREATE TABLE IF NOT EXISTS linked_accounts (
    discord_user_id INTEGER PRIMARY KEY,
    account_name TEXT NOT NULL UNIQUE,
    linked_at INTEGER NOT NULL,
    linked_by INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS koth_config (
  koth_channel_id INTEGER,
  join_seconds INTEGER,
  cooldown_seconds INTEGER,
  team_limit INTEGER,
  gates_count INTEGER,
  kit_name TEXT,
  middle_x REAL,
  middle_y REAL,
  middle_z REAL
);

CREATE TABLE IF NOT EXISTS koth_gates (
  gate_number INTEGER PRIMARY KEY,
  x REAL NOT NULL,
  y REAL NOT NULL,
  z REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS game_role_state (
  guild_id INTEGER NOT NULL,
  discord_user_id INTEGER NOT NULL,
  kind TEXT NOT NULL,
  applied INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (guild_id, discord_user_id, kind)
);

CREATE TABLE IF NOT EXISTS player_links (
    guild_id    INTEGER NOT NULL,
    server_id   TEXT    NOT NULL,
    discord_id  INTEGER NOT NULL,
    gamer_tag   TEXT    NOT NULL,
    console     TEXT    NOT NULL,
    linked_at   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (guild_id, server_id, discord_id)
);

CREATE INDEX IF NOT EXISTS idx_player_links_gamer_tag
    ON player_links (guild_id, server_id, gamer_tag COLLATE NOCASE);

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
);

"""

async def ensure_settings_table():
    ensure_db_dirs()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("PRAGMA table_info(settings)")
        cols = [r[1] for r in await cur.fetchall()]

        if not cols:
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
            return

        if "guild_id" not in cols:
            await db.execute("ALTER TABLE settings RENAME TO settings_old")
            await db.execute(
                """
                CREATE TABLE settings (
                  guild_id INTEGER NOT NULL,
                  key TEXT NOT NULL,
                  value TEXT NOT NULL,
                  PRIMARY KEY (guild_id, key)
                )
                """
            )
            await db.execute(
                "INSERT INTO settings (guild_id, key, value) SELECT 0, key, value FROM settings_old"
            )
            await db.execute("DROP TABLE settings_old")
            await db.commit()


async def init_db():
    ensure_db_dirs()
    async with aiosqlite.connect(DB_PATH) as db:
        # Older Vertex databases already have player_links, but that table
        # predates the per-server server_id column.  CREATE_TABLES_SQL creates
        # an index on that column, so this migration must run before
        # executescript() or startup fails before any cog can repair it.
        cur = await db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='player_links'"
        )
        if await cur.fetchone():
            cur = await db.execute("PRAGMA table_info(player_links)")
            player_link_columns = {row[1] for row in await cur.fetchall()}
            if "server_id" not in player_link_columns:
                await db.execute(
                    "ALTER TABLE player_links ADD COLUMN server_id TEXT NOT NULL DEFAULT ''"
                )
        await db.executescript(CREATE_TABLES_SQL)
        # Lightweight migrations for databases created by older bot versions.
        # IF NOT EXISTS only handles new tables; it does not add new columns.
        cur = await db.execute("PRAGMA table_info(player_links)")
        player_link_columns = {row[1] for row in await cur.fetchall()}
        if "console" not in player_link_columns:
            await db.execute(
                "ALTER TABLE player_links ADD COLUMN console TEXT NOT NULL DEFAULT 'PC'"
            )
        await db.commit()
    await ensure_settings_table()


async def ensure_link_db():
    ensure_db_dirs()
    async with aiosqlite.connect(MAIN_LINK_DB_PATH) as db:
        await db.executescript(
            """
            CREATE TABLE IF NOT EXISTS linked_accounts (
              discord_user_id INTEGER PRIMARY KEY,
              account_name TEXT NOT NULL UNIQUE,
              linked_at INTEGER NOT NULL,
              linked_by INTEGER NOT NULL
            );
            """
        )
        await db.commit()

async def set_setting(guild_id: int, key: str, value: str):
    ensure_db_dirs()
    await ensure_settings_table()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "UPDATE settings SET value=? WHERE guild_id=? AND key=?",
            (value, guild_id, key),
        )
        await db.commit()

        if cur.rowcount == 0:
            await db.execute(
                "INSERT INTO settings (guild_id, key, value) VALUES (?, ?, ?)",
                (guild_id, key, value),
            )
            await db.commit()
        
        # Force WAL checkpoint to ensure data is written to disk
        await db.execute("PRAGMA wal_checkpoint(PASSIVE)")


async def get_setting(guild_id: int, key: str):
    ensure_db_dirs()
    await ensure_settings_table()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT value FROM settings WHERE guild_id=? AND key=?",
            (guild_id, key),
        )
        row = await cur.fetchone()
        return row[0] if row else None

async def link_account(discord_user_id: int, account_name: str, linked_by: int, now_ts: int):
    ensure_db_dirs()
    await ensure_link_db()
    async with aiosqlite.connect(MAIN_LINK_DB_PATH, timeout=10.0) as db:
        # Enforce unique account_name (case-sensitive)
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute(
            "INSERT INTO linked_accounts(discord_user_id, account_name, linked_at, linked_by) "
            "VALUES(?,?,?,?)",
            (discord_user_id, account_name, now_ts, linked_by),
        )
        await db.commit()
        # Force WAL checkpoint to ensure data is written to disk
        await db.execute("PRAGMA wal_checkpoint(PASSIVE)")

async def unlink_account(discord_user_id: int):
    ensure_db_dirs()
    await ensure_link_db()
    async with aiosqlite.connect(MAIN_LINK_DB_PATH, timeout=10.0) as db:
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("DELETE FROM linked_accounts WHERE discord_user_id=?", (discord_user_id,))
        await db.commit()
        # Force WAL checkpoint to ensure data is written to disk
        await db.execute("PRAGMA wal_checkpoint(PASSIVE)")

async def get_linked_account(discord_user_id: int):
    ensure_db_dirs()
    await ensure_link_db()
    async with aiosqlite.connect(MAIN_LINK_DB_PATH, timeout=10.0) as db:
        await db.execute("PRAGMA journal_mode=WAL")
        cur = await db.execute(
            "SELECT account_name FROM linked_accounts WHERE discord_user_id=?",
            (discord_user_id,),
        )
        row = await cur.fetchone()
        return row[0] if row else None

async def is_account_name_taken(account_name: str) -> bool:
    await ensure_link_db()
    async with aiosqlite.connect(MAIN_LINK_DB_PATH, timeout=10.0) as db:
        await db.execute("PRAGMA journal_mode=WAL")
        cur = await db.execute(
            "SELECT 1 FROM linked_accounts WHERE account_name=? LIMIT 1",
            (account_name,),
        )
        row = await cur.fetchone()
        return row is not None
