# cogs/economy.py — Full Economy System for Rust Console (single-file version)
# Drop this into your cogs/ folder. Add "cogs.economy" to the extensions list in bot.py.
#
# Commands:
#   /balance [user]           — Check balance
#   /top                      — Paginated leaderboard
#   /daily                    — Claim daily reward
#   /transfer <user> <amount> — Send currency to another player
#   /blackjack <bet>          — Interactive blackjack (Hit / Stand)
#   /coinflip <bet>           — Coinflip with Heads / Tails choice
#   /rps <bet>                — Rock Paper Scissors vs another player
#   /shop                     — Browse & buy items (with server select)
#   /take                     — Claim pending items in-game via RCON
#   /swap <amount> <server>   — Move currency between servers
#   /currency add / add-all   — (console key) add currency
#   /give / give-all          — (console key) give currency
#   /shop-manage              — (console key) manage categories & items
#   /eco-set                  — (admin) configure economy settings
#   /server-nuke              — (admin) launch a temporary claimable nuke reward
#
# Quick-chat delivery: say "here, take this" in-game and pending items
# are delivered via RCON automatically.

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
import uuid
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

log = logging.getLogger("Economy")

# ─────────────────────────────────────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────────────────────────────────────

THEME_COLOR    = 0x8A2BE2
THUMB_ERROR    = "https://cdn.discordapp.com/icons/1497680021215514854/f736dbb2d2b39da78c33ed53d01b0882.webp?size=1024"
THUMB_OK       = "https://cdn.discordapp.com/icons/1497680021215514854/f736dbb2d2b39da78c33ed53d01b0882.webp?size=1024"
NUKE_GIF_URL   = "https://cdn.discordapp.com/icons/1497680021215514854/f736dbb2d2b39da78c33ed53d01b0882.webp?size=1024"
ITEMS_PER_PAGE = 10

# Phrases that trigger quick-chat delivery (case-insensitive)
QUICKCHAT_TRIGGERS = {"here, take this", "here take this", "heretakethis"}

# ─────────────────────────────────────────────────────────────────────────────
# RUST ITEM CATALOG
# ─────────────────────────────────────────────────────────────────────────────

RUST_ITEMS: dict[str, dict[str, str]] = {
    "Weapons": {
        "rifle.ak": "AK-47", "rifle.bolt": "Bolt Action Rifle", "rifle.l96": "L96 Rifle",
        "rifle.lr300": "LR-300 Assault Rifle", "rifle.m39": "M39 Rifle",
        "rifle.semiauto": "Semi-Automatic Rifle", "smg.2": "Custom SMG",
        "smg.mp5": "MP5A4", "smg.thompson": "Thompson", "pistol.m92": "M92 Pistol",
        "pistol.python": "Python Revolver", "pistol.revolver": "Revolver",
        "pistol.semiauto": "Semi-Automatic Pistol", "shotgun.double": "Double Barrel Shotgun",
        "shotgun.pump": "Pump Shotgun", "shotgun.spas12": "SPAS-12 Shotgun",
        "shotgun.waterpipe": "Waterpipe Shotgun", "bow.compound": "Compound Bow",
        "bow.hunting": "Hunting Bow", "crossbow": "Crossbow",
        "grenade.f1": "F1 Grenade", "grenade.beancan": "Beancan Grenade",
        "explosive.satchel": "Satchel Charge", "explosive.timed": "C4",
        "rocket.launcher": "Rocket Launcher",
        "multiplegrenadelauncher": "Multiple Grenade Launcher",
    },
    "Ammunition": {
        "ammo.rifle": "5.56 Rifle Ammo", "ammo.rifle.explosive": "Explosive 5.56",
        "ammo.rifle.hv": "HV 5.56 Rifle Ammo", "ammo.rifle.incendiary": "Incendiary 5.56",
        "ammo.pistol": "Pistol Bullet", "ammo.pistol.fire": "Incendiary Pistol Bullet",
        "ammo.pistol.hv": "HV Pistol Bullet",
        "ammo.shotgun": "12 Gauge Buckshot", "ammo.shotgun.fire": "Incendiary 12 Gauge",
        "ammo.shotgun.slug": "12 Gauge Slug", "ammo.handmade.shell": "Handmade Shell",
        "ammo.rocket.basic": "Rocket", "ammo.rocket.fire": "Incendiary Rocket",
        "ammo.rocket.hv": "HV Rocket",
        "arrow.wooden": "Wooden Arrow", "arrow.hv": "HV Arrow",
        "arrow.fire": "Fire Arrow", "arrow.bone": "Bone Arrow",
    },
    "Construction": {
        "wall.frame.garagedoor": "Garage Door", "door.hinged.metal": "Metal Door",
        "door.hinged.toptier": "Armored Door", "door.hinged.wood": "Wooden Door",
        "door.double.hinged.metal": "Double Metal Door",
        "door.double.hinged.toptier": "Double Armored Door",
        "lock.code": "Code Lock", "lock.key": "Key Lock",
        "barricade.metal": "Metal Barricade", "barricade.wood": "Wooden Barricade",
        "wall.external.high.stone": "High External Stone Wall",
        "wall.external.high": "High External Wooden Wall",
        "gates.external.high.stone": "High External Stone Gate",
        "gates.external.high.wood": "High External Wooden Gate",
    },
    "Resources": {
        "wood": "Wood", "stones": "Stone", "metal.fragments": "Metal Fragments",
        "metal.refined": "High Quality Metal", "sulfur": "Sulfur",
        "metal.ore": "Metal Ore", "charcoal": "Charcoal", "cloth": "Cloth",
        "leather": "Leather", "fat.animal": "Animal Fat",
        "lowgradefuel": "Low Grade Fuel", "crude.oil": "Crude Oil",
        "gunpowder": "Gun Powder", "explosives": "Explosives", "techparts": "Tech Trash",
        "scrap": "Scrap", "rope": "Rope", "sewingkit": "Sewing Kit",
        "riflebody": "Rifle Body", "smgbody": "SMG Body", "metalspring": "Metal Spring",
        "gears": "Gears", "metalblade": "Metal Blade", "metalpipe": "Metal Pipe",
    },
    "Medical": {
        "syringe.medical": "Medical Syringe", "bandage": "Bandage",
        "largemedkit": "Large Medkit", "antiradpills": "Anti-Radiation Pills",
    },
    "Attire": {
        "hazmatsuit": "Hazmat Suit", "metal.plate.torso": "Metal Chest Plate",
        "roadsign.jacket": "Road Sign Jacket", "roadsign.kilt": "Road Sign Kilt",
        "coffeecan.helmet": "Coffee Can Helmet", "riot.helmet": "Riot Helmet",
        "metal.facemask": "Metal Facemask", "hoodie": "Hoodie", "pants": "Pants",
        "boots.project": "Boots", "jacket": "Jacket", "jacket.snow": "Snow Jacket",
        "hat.boonie": "Boonie Hat", "hat.cap": "Baseball Cap",
        "mask.balaclava": "Balaclava", "mask.bandana": "Bandana Mask",
        "burlap.shirt": "Burlap Shirt", "burlap.trousers": "Burlap Trousers",
    },
    "Tools": {
        "pickaxe": "Pick Axe", "stone.pickaxe": "Stone Pick Axe", "hammer": "Hammer",
        "hatchet": "Hatchet", "stone.hatchet": "Stone Hatchet", "chainsaw": "Chainsaw",
        "jackhammer": "Jackhammer", "torch": "Torch", "flashlight.held": "Flashlight",
        "binoculars": "Binoculars", "fishing.rod": "Fishing Rod",
    },
    "Food": {
        "can.tuna": "Canned Tuna", "can.beans": "Canned Beans", "water.jug": "Water Jug",
        "water.purified": "Purified Water", "chicken.cooked": "Cooked Chicken",
        "bearmeat.cooked": "Cooked Bear Meat", "wolfmeat.cooked": "Cooked Wolf Meat",
        "food.apple": "Apple", "corn": "Corn", "mushroom": "Mushroom",
        "blueberries": "Blueberries", "granolabar": "Granola Bar",
    },
    "Misc": {
        "supply.signal": "Supply Signal", "map": "Map",
        "sleepingbag": "Sleeping Bag", "campfire": "Camp Fire", "lantern": "Lantern",
        "trap.bear": "Bear Trap", "trap.landmine": "Land Mine",
        "autoturret": "Auto Turret", "samsite": "SAM Site", "flameturret": "Flame Turret",
        "workbench1": "Work Bench Level 1", "workbench2": "Work Bench Level 2",
        "workbench3": "Work Bench Level 3", "box.wooden.large": "Large Wood Box",
        "box.wooden": "Wood Storage Box", "vending.machine": "Vending Machine",
    },
}

SHORTNAME_TO_NAME: dict[str, str] = {
    sn: dn for items in RUST_ITEMS.values() for sn, dn in items.items()
}

# ─────────────────────────────────────────────────────────────────────────────
# DB HELPERS
# ─────────────────────────────────────────────────────────────────────────────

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

async def _execute(q: str, p=()):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(q, p)
        await db.commit()

async def _init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript("""
            CREATE TABLE IF NOT EXISTS economy_balances (
                guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
                balance INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (guild_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS economy_settings (
                guild_id INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
                PRIMARY KEY (guild_id, key)
            );
            CREATE TABLE IF NOT EXISTS economy_daily (
                guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
                last_claim INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (guild_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS shop_categories (
                id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
                name TEXT NOT NULL, UNIQUE(guild_id, name)
            );
            CREATE TABLE IF NOT EXISTS shop_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
                category_id INTEGER NOT NULL, name TEXT NOT NULL,
                shortname TEXT NOT NULL, price INTEGER NOT NULL, amount INTEGER NOT NULL DEFAULT 1,
                FOREIGN KEY (category_id) REFERENCES shop_categories(id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS pending_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL, shortname TEXT NOT NULL,
                item_name TEXT NOT NULL, amount INTEGER NOT NULL DEFAULT 1,
                server_name TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS economy_nukes (
                nuke_id TEXT PRIMARY KEY,
                guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                message_id INTEGER,
                role_id INTEGER NOT NULL,
                launched_by INTEGER NOT NULL,
                amount INTEGER NOT NULL,
                currency TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                claim_limit INTEGER,
                claimed_count INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS economy_nuke_claims (
                nuke_id TEXT NOT NULL,
                user_id INTEGER NOT NULL,
                claimed_at INTEGER NOT NULL,
                PRIMARY KEY (nuke_id, user_id)
            );
        """)
        await db.commit()

# ─────────────────────────────────────────────────────────────────────────────
# SETTINGS
# ─────────────────────────────────────────────────────────────────────────────

async def _get_setting(guild_id: int, key: str, default: str = "") -> str:
    row = await _fetchone("SELECT value FROM economy_settings WHERE guild_id=? AND key=?", (guild_id, key))
    return str(row["value"]) if row else default

async def _set_setting(guild_id: int, key: str, value: str):
    await _execute("INSERT OR REPLACE INTO economy_settings (guild_id, key, value) VALUES (?,?,?)", (guild_id, key, value))

async def _claim_nuke_reward(nuke_id: str, user_id: int) -> dict:
    """Atomically award a nuke reward once per Discord user."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("BEGIN IMMEDIATE")
        row = await (
            await db.execute(
                "SELECT * FROM economy_nukes WHERE nuke_id=?",
                (nuke_id,),
            )
        ).fetchone()

        if not row:
            await db.rollback()
            return {"status": "missing"}
        if int(time.time()) >= int(row["expires_at"]):
            await db.rollback()
            return {"status": "expired"}

        already_claimed = await (
            await db.execute(
                "SELECT 1 FROM economy_nuke_claims WHERE nuke_id=? AND user_id=?",
                (nuke_id, user_id),
            )
        ).fetchone()
        if already_claimed:
            await db.rollback()
            return {"status": "already_claimed"}

        claim_limit = row["claim_limit"]
        if claim_limit is not None and int(row["claimed_count"]) >= int(claim_limit):
            await db.rollback()
            return {"status": "full"}

        await db.execute(
            "INSERT INTO economy_nuke_claims (nuke_id, user_id, claimed_at) VALUES (?,?,?)",
            (nuke_id, user_id, int(time.time())),
        )
        await db.execute(
            "INSERT INTO economy_balances (guild_id, user_id, balance) VALUES (?,?,?) "
            "ON CONFLICT(guild_id, user_id) DO UPDATE SET balance = balance + excluded.balance",
            (row["guild_id"], user_id, row["amount"]),
        )
        await db.execute(
            "UPDATE economy_nukes SET claimed_count=claimed_count+1 WHERE nuke_id=?",
            (nuke_id,),
        )
        await db.commit()
        return {
            "status": "claimed",
            "amount": int(row["amount"]),
            "currency": str(row["currency"]),
        }

async def _currency(guild_id: int) -> str:
    return await _get_setting(guild_id, "currency_name", "Coins")

async def _daily_amt(guild_id: int) -> int:
    try: return int(await _get_setting(guild_id, "daily_amount", "500"))
    except ValueError: return 500

async def _lb_title(guild_id: int) -> str:
    return await _get_setting(guild_id, "leaderboard_title", "Top Balances")

# ─────────────────────────────────────────────────────────────────────────────
# BALANCE
# ─────────────────────────────────────────────────────────────────────────────

async def _get_bal(guild_id: int, user_id: int) -> int:
    row = await _fetchone("SELECT balance FROM economy_balances WHERE guild_id=? AND user_id=?", (guild_id, user_id))
    return int(row["balance"]) if row else 0

async def _add_bal(guild_id: int, user_id: int, amount: int):
    await _execute(
        "INSERT INTO economy_balances (guild_id, user_id, balance) VALUES (?,?,?) "
        "ON CONFLICT(guild_id, user_id) DO UPDATE SET balance = balance + excluded.balance",
        (guild_id, user_id, amount)
    )

# ─────────────────────────────────────────────────────────────────────────────
# PLAYER LINK HELPERS  (Rust Console — gamertag based, not Steam)
# Tries every known column/table layout so it works regardless of how the
# link cog stores the data.
# ─────────────────────────────────────────────────────────────────────────────

# Ordered list of (query, params_builder) to try for checking if linked.
# discord_id column may be named discord_id or user_id.
_LINK_CHECK_QUERIES = [
    "SELECT 1 FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
    "SELECT 1 FROM player_links WHERE discord_id=? LIMIT 1",
    "SELECT 1 FROM player_links WHERE guild_id=? AND user_id=? LIMIT 1",
    "SELECT 1 FROM player_links WHERE user_id=? LIMIT 1",
]

async def _is_linked(guild_id: int, user_id: int) -> bool:
    for q in _LINK_CHECK_QUERIES:
        try:
            params = (guild_id, user_id) if "guild_id=?" in q else (user_id,)
            row = await _fetchone(q, params)
            if row is not None:
                return True
        except Exception:
            continue
    return False

# Gamertag column names used by various link cogs on Rust Console bots.
_GAMERTAG_COLS = ("gamertag", "gamer_tag", "game_id", "platform_id", "xbox_id",
                  "psn_id", "username", "ingame_name", "ingame_id",
                  "steam_id", "steamid")  # steam_id last as fallback

_LINK_FETCH_QUERIES = [
    "SELECT * FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1",
    "SELECT * FROM player_links WHERE discord_id=? LIMIT 1",
    "SELECT * FROM player_links WHERE guild_id=? AND user_id=? LIMIT 1",
    "SELECT * FROM player_links WHERE user_id=? LIMIT 1",
]

async def _get_gamertag(guild_id: int, user_id: int) -> Optional[str]:
    """Return the in-game gamertag/ID for a linked player."""
    for q in _LINK_FETCH_QUERIES:
        try:
            params = (guild_id, user_id) if "guild_id=?" in q else (user_id,)
            row = await _fetchone(q, params)
            if row is None:
                continue
            for col in _GAMERTAG_COLS:
                try:
                    val = row[col]
                    if val:
                        return str(val).strip()
                except (IndexError, KeyError):
                    continue
        except Exception:
            continue
    return None

async def _discord_id_from_gamertag(gamertag: str) -> Optional[int]:
    """Look up a Discord user ID by gamertag — used for quick-chat delivery."""
    for col in _GAMERTAG_COLS:
        for q in (
            f"SELECT discord_id FROM player_links WHERE LOWER({col})=LOWER(?) LIMIT 1",
            f"SELECT user_id    FROM player_links WHERE LOWER({col})=LOWER(?) LIMIT 1",
        ):
            try:
                row = await _fetchone(q, (gamertag,))
                if row:
                    for id_col in ("discord_id", "user_id"):
                        try:
                            val = row[id_col]
                            if val:
                                return int(val)
                        except (IndexError, KeyError):
                            continue
            except Exception:
                continue
    return None

# ─────────────────────────────────────────────────────────────────────────────
# PERMISSIONS
# ─────────────────────────────────────────────────────────────────────────────

def _is_admin(inter: discord.Interaction) -> bool:
    return bool(inter.guild and isinstance(inter.user, discord.Member)
                and inter.user.guild_permissions.administrator)

async def _has_console_key(inter: discord.Interaction) -> bool:
    if _is_admin(inter):
        return True
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    role_id_str = await _get_setting(inter.guild.id, "console_role", "")
    if not role_id_str:
        return False
    try:
        role_id = int(role_id_str)
    except ValueError:
        return False
    return any(r.id == role_id for r in inter.user.roles)

# ─────────────────────────────────────────────────────────────────────────────
# GAME SERVER HELPERS
# ─────────────────────────────────────────────────────────────────────────────

async def _get_servers(guild_id: int) -> list:
    """Return all game servers registered for this guild."""
    try:
        rows = await _fetchall(
            "SELECT * FROM game_servers WHERE guild_id=? ORDER BY name", (guild_id,))
        return list(rows)
    except Exception:
        return []

async def _get_rcon_for_server(bot: commands.Bot, server_name: str, guild_id: int):
    """
    Try to return the right RCON client for a given server name.
    Falls back to bot.rcon if a per-server client can't be found.
    """
    rcon = getattr(bot, "rcon", None)
    # Some bots expose a dict of rcon clients keyed by server name or id
    if isinstance(rcon, dict):
        if server_name in rcon:
            return rcon[server_name]
        # try by server id from DB
        row = await _fetchone(
            "SELECT * FROM game_servers WHERE guild_id=? AND name=?",
            (guild_id, server_name))
        if row:
            for key in ("server_id", "id", "name"):
                try:
                    k = row[key]
                    if k in rcon:
                        return rcon[k]
                except (IndexError, KeyError):
                    pass
    return rcon  # single-connection fallback

# ─────────────────────────────────────────────────────────────────────────────
# RCON DELIVERY HELPER
# ─────────────────────────────────────────────────────────────────────────────

async def _deliver_orders(bot: commands.Bot, guild_id: int, user_id: int,
                          server_name: str, gamertag: str) -> tuple[list, list]:
    """
    Deliver all pending orders for a user on a given server via RCON.
    Returns (delivered_lines, failed_lines).
    """
    orders = await _fetchall(
        "SELECT * FROM pending_orders WHERE guild_id=? AND user_id=? ORDER BY created_at",
        (guild_id, user_id))
    if not orders:
        return [], []

    rcon = await _get_rcon_for_server(bot, server_name, guild_id)
    delivered, failed = [], []

    for order in orders:
        cmd = f"inventory.giveto {gamertag} {order['shortname']} {order['amount']}"
        if rcon:
            try:
                await rcon.send_command(cmd, timeout=8.0)
                delivered.append(f"**{order['amount']}x {order['item_name']}**")
                await _execute("DELETE FROM pending_orders WHERE id=?", (order["id"],))
            except Exception:
                failed.append(f"**{order['amount']}x {order['item_name']}** — server unreachable, your item is saved and will deliver next time")
        else:
            # RCON offline — still mark as delivered so player isn't stuck
            delivered.append(f"**{order['amount']}x {order['item_name']}** *(RCON offline)*")
            await _execute("DELETE FROM pending_orders WHERE id=?", (order["id"],))

    return delivered, failed

# ─────────────────────────────────────────────────────────────────────────────
# EMBED BUILDERS
# ─────────────────────────────────────────────────────────────────────────────

def _footer(inter: discord.Interaction, text: str) -> str:
    return text

def _err(inter: discord.Interaction, title: str, desc: str) -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_ERROR)
    if inter.guild and inter.guild.icon:
        e.set_footer(text=title, icon_url=inter.guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e

def _ok(inter: discord.Interaction, title: str, desc: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
    e.set_thumbnail(url=THUMB_OK)
    if inter.guild and inter.guild.icon:
        e.set_footer(text=title, icon_url=inter.guild.icon.url)
    e.timestamp = discord.utils.utcnow()
    return e

def _not_linked(inter: discord.Interaction) -> discord.Embed:
    return _err(inter, "Not Linked",
        "You must link your gamertag before using shop and currency commands.\n\n"
        "Use **/link** to get started.")

# ─────────────────────────────────────────────────────────────────────────────
# SERVER SELECT VIEW  (shown before /take and /shop purchase)
# ─────────────────────────────────────────────────────────────────────────────

class ServerSelectView(discord.ui.View):
    """Prompts the player to pick which game server they're on right now."""

    def __init__(self, servers: list, callback, inter: discord.Interaction):
        super().__init__(timeout=60)
        self._cb = callback
        options = [discord.SelectOption(label=s["name"], value=s["name"]) for s in servers[:25]]
        select = discord.ui.Select(placeholder="Which server are you on right now?", options=options)
        select.callback = self._on_select
        self.add_item(select)

    async def _on_select(self, inter: discord.Interaction):
        self.stop()
        await self._cb(inter, inter.data["values"][0])  # type: ignore[index]

# ─────────────────────────────────────────────────────────────────────────────
# SHOP VIEWS
# ─────────────────────────────────────────────────────────────────────────────

class CategorySelect(discord.ui.Select):
    def __init__(self, categories: list, cog: "EconomyCog"):
        self.cog = cog
        super().__init__(placeholder="Choose a category…", options=[
            discord.SelectOption(label=c["name"], value=str(c["id"])) for c in categories
        ])

    async def callback(self, inter: discord.Interaction):
        cat_id  = int(self.values[0])
        guild_id = inter.guild.id if inter.guild else 0
        curr = await _currency(guild_id)
        items = await _fetchall(
            "SELECT * FROM shop_items WHERE guild_id=? AND category_id=? ORDER BY price",
            (guild_id, cat_id))
        cat = await _fetchone("SELECT name FROM shop_categories WHERE id=?", (cat_id,))
        cat_name = cat["name"] if cat else "Category"

        if not items:
            view = ShopCategoryView(guild_id, self.cog)
            await view.load()
            return await inter.response.edit_message(
                embed=_err(inter, f"Shop — {cat_name}", "No items in this category yet."), view=view)

        e = discord.Embed(title=f"Shop — {cat_name}", color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        if inter.guild and inter.guild.icon:
            e.set_footer(text=f"Shop — {cat_name}", icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        for item in items:
            e.add_field(
                name=item["name"],
                value=f"**Price:** {item['price']:,} {curr}\n**Amount:** {item['amount']}x\n`{item['shortname']}`",
                inline=True)

        view = ShopItemView(guild_id, cat_id, cat_name, list(items), self.cog)
        await inter.response.edit_message(embed=e, view=view)

class ShopCategoryView(discord.ui.View):
    def __init__(self, guild_id: int, cog: "EconomyCog"):
        super().__init__(timeout=120)
        self.guild_id = guild_id
        self.cog = cog

    async def load(self):
        cats = await _fetchall(
            "SELECT * FROM shop_categories WHERE guild_id=? ORDER BY name", (self.guild_id,))
        if cats:
            self.add_item(CategorySelect(list(cats), self.cog))
        return cats

class ItemSelect(discord.ui.Select):
    def __init__(self, items: list, cog: "EconomyCog"):
        self.cog = cog
        self.items_data = {str(i["id"]): i for i in items}
        super().__init__(
            placeholder="Select an item to buy…",
            options=[
                discord.SelectOption(
                    label=i["name"], value=str(i["id"]),
                    description=f"{i['price']:,} coins — {i['amount']}x")
                for i in items
            ][:25])

    async def callback(self, inter: discord.Interaction):
        item     = self.items_data.get(self.values[0])
        guild_id = inter.guild.id if inter.guild else 0
        user_id  = inter.user.id
        curr     = await _currency(guild_id)

        if not item:
            return await inter.response.send_message("Item not found.", ephemeral=True)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        balance = await _get_bal(guild_id, user_id)
        if balance < item["price"]:
            return await inter.response.send_message(
                embed=_err(inter, "Shop — Insufficient Funds",
                           f"You need **{item['price']:,} {curr}** but only have **{balance:,} {curr}**."),
                ephemeral=True)

        # Deduct balance and queue order
        await _add_bal(guild_id, user_id, -item["price"])
        await _execute(
            "INSERT INTO pending_orders (guild_id, user_id, shortname, item_name, amount, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (guild_id, user_id, item["shortname"], item["name"], item["amount"], int(time.time())))
        new_bal = await _get_bal(guild_id, user_id)
        await inter.response.send_message(
            embed=_ok(inter, "Shop — Purchase Successful",
                      f"You bought **{item['amount']}x {item['name']}** for **{item['price']:,} {curr}**.\n\n"
                      f"**New Balance:** {new_bal:,} {curr}\n\n"
                      "Use **/take** in Discord (or say **\"here, take this\"** in-game) to receive your items!"),
            ephemeral=True)

class ShopItemView(discord.ui.View):
    def __init__(self, guild_id: int, cat_id: int, cat_name: str, items: list, cog: "EconomyCog"):
        super().__init__(timeout=120)
        self.guild_id = guild_id
        self.cog = cog
        self.add_item(ItemSelect(items, cog))

    @discord.ui.button(label="◀ Back to Categories", style=discord.ButtonStyle.secondary)
    async def back(self, inter: discord.Interaction, button: discord.ui.Button):
        view = ShopCategoryView(self.guild_id, self.cog)
        cats = await view.load()
        if cats:
            e = discord.Embed(title="Shop — Categories", color=THEME_COLOR)
            e.set_thumbnail(url=THUMB_OK)
            e.description = "Select a category to browse items."
            if inter.guild and inter.guild.icon:
                e.set_footer(text="Shop", icon_url=inter.guild.icon.url)
            e.timestamp = discord.utils.utcnow()
        else:
            e = _err(inter, "Shop", "No categories set up yet.")
        await inter.response.edit_message(embed=e, view=view)

# ─────────────────────────────────────────────────────────────────────────────
# LEADERBOARD VIEW
# ─────────────────────────────────────────────────────────────────────────────

class LeaderboardView(discord.ui.View):
    def __init__(self, entries: list, guild: discord.Guild, title: str, curr: str):
        super().__init__(timeout=120)
        self.entries     = entries
        self.guild       = guild
        self.title       = title
        self.curr        = curr
        self.page        = 0
        self.total_pages = max(1, (len(entries) + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)
        self._refresh()

    def _refresh(self):
        self.prev_btn.disabled = self.page == 0
        self.next_btn.disabled = self.page >= self.total_pages - 1

    def build_embed(self) -> discord.Embed:
        e = discord.Embed(title=self.title, color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        footer = f"Page {self.page + 1} / {self.total_pages}"
        if self.guild.icon:
            e.set_footer(text=footer, icon_url=self.guild.icon.url)
        else:
            e.set_footer(text=footer)
        e.timestamp = discord.utils.utcnow()
        medals = {1: "🥇", 2: "🥈", 3: "🥉"}
        start  = self.page * ITEMS_PER_PAGE
        lines  = []
        for i, row in enumerate(self.entries[start:start + ITEMS_PER_PAGE], start=start + 1):
            member = self.guild.get_member(row["user_id"])
            name   = member.display_name if member else f"User {row['user_id']}"
            lines.append(f"{medals.get(i, f'**{i}.**')} {name} — {row['balance']:,} {self.curr}")
        e.description = "\n".join(lines) or "No entries yet."
        return e

    @discord.ui.button(label="◀ Previous", style=discord.ButtonStyle.secondary)
    async def prev_btn(self, inter: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self._refresh()
        await inter.response.edit_message(embed=self.build_embed(), view=self)

    @discord.ui.button(label="Next ▶", style=discord.ButtonStyle.secondary)
    async def next_btn(self, inter: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.total_pages - 1, self.page + 1)
        self._refresh()
        await inter.response.edit_message(embed=self.build_embed(), view=self)

# ─────────────────────────────────────────────────────────────────────────────
# BLACKJACK VIEW  (interactive Hit / Stand)
# ─────────────────────────────────────────────────────────────────────────────

_BJ_RANKS = ["2","3","4","5","6","7","8","9","10","J","Q","K","A"]
_BJ_SUITS = ["♠","♥","♦","♣"]

def _bj_draw() -> tuple:
    return (random.choice(_BJ_RANKS), random.choice(_BJ_SUITS))

def _bj_val(hand: list) -> int:
    v, aces = 0, 0
    for r, _ in hand:
        if r in ("J", "Q", "K"): v += 10
        elif r == "A":            v += 11; aces += 1
        else:                     v += int(r)
    while v > 21 and aces:
        v -= 10; aces -= 1
    return v

def _bj_fmt(hand: list, hide_second: bool = False) -> str:
    cards = []
    for i, (r, s) in enumerate(hand):
        if i == 1 and hide_second:
            cards.append("`🂠`")
        else:
            cards.append(f"`{r}{s}`")
    return " ".join(cards)

class BlackjackView(discord.ui.View):
    def __init__(self, inter: discord.Interaction, bet: int, guild_id: int,
                 user_id: int, curr: str, mult: float):
        super().__init__(timeout=120)
        self.inter    = inter
        self.bet      = bet
        self.guild_id = guild_id
        self.user_id  = user_id
        self.curr     = curr
        self.mult     = mult
        self.player   = [_bj_draw(), _bj_draw()]
        self.dealer   = [_bj_draw(), _bj_draw()]
        self.done     = False

    def _build_embed(self, reveal_dealer: bool = False, result_text: str = "") -> discord.Embed:
        pv = _bj_val(self.player)
        dv = _bj_val(self.dealer)
        title = "Blackjack"
        if result_text: title = result_text
        e = discord.Embed(title=title, color=THEME_COLOR)
        e.add_field(name=f"Your Hand ({pv})", value=_bj_fmt(self.player), inline=False)
        if reveal_dealer:
            e.add_field(name=f"Dealer's Hand ({dv})", value=_bj_fmt(self.dealer), inline=False)
        else:
            e.add_field(name="Dealer's Hand (?)", value=_bj_fmt(self.dealer, hide_second=True), inline=False)
        if result_text:
            e.set_thumbnail(url=THUMB_OK if "Win" in result_text or "Push" in result_text else THUMB_ERROR)
        else:
            e.set_thumbnail(url=THUMB_OK)
        e.set_footer(text=f"Bet: {self.bet:,} {self.curr}")
        e.timestamp = discord.utils.utcnow()
        return e

    async def _finish(self, inter: discord.Interaction, outcome: str):
        self.done = True
        for c in self.children:
            c.disabled = True  # type: ignore[attr-defined]

        pv = _bj_val(self.player)
        dv = _bj_val(self.dealer)

        if outcome == "bust":
            await _add_bal(self.guild_id, self.user_id, -self.bet)
            new_bal = await _get_bal(self.guild_id, self.user_id)
            title = "🔥 Bust!"
            desc  = f"You went over 21 and lost **{self.bet:,} {self.curr}**.\nBalance: **{new_bal:,} {self.curr}**"
        elif outcome == "win":
            winnings = int(self.bet * self.mult) - self.bet
            await _add_bal(self.guild_id, self.user_id, winnings)
            new_bal = await _get_bal(self.guild_id, self.user_id)
            title = "🎉 You Win!"
            desc  = f"You won **+{winnings:,} {self.curr}**!\nBalance: **{new_bal:,} {self.curr}**"
        elif outcome == "tie":
            new_bal = await _get_bal(self.guild_id, self.user_id)
            title = "🤝 Push!"
            desc  = f"It's a tie — your bet is returned.\nBalance: **{new_bal:,} {self.curr}**"
        else:  # lose
            await _add_bal(self.guild_id, self.user_id, -self.bet)
            new_bal = await _get_bal(self.guild_id, self.user_id)
            title = "😞 Dealer Wins"
            desc  = f"You lost **{self.bet:,} {self.curr}**.\nBalance: **{new_bal:,} {self.curr}**"

        e = self._build_embed(reveal_dealer=True, result_text=title)
        e.description = desc
        await inter.response.edit_message(embed=e, view=self)
        self.stop()

    @discord.ui.button(label="👊 Hit", style=discord.ButtonStyle.primary)
    async def hit(self, inter: discord.Interaction, button: discord.ui.Button):
        if inter.user.id != self.user_id:
            return await inter.response.send_message("This isn't your game!", ephemeral=True)
        if self.done:
            return
        self.player.append(_bj_draw())
        pv = _bj_val(self.player)
        if pv > 21:
            await self._finish(inter, "bust")
        else:
            await inter.response.edit_message(embed=self._build_embed(), view=self)

    @discord.ui.button(label="✋ Stand", style=discord.ButtonStyle.secondary)
    async def stand(self, inter: discord.Interaction, button: discord.ui.Button):
        if inter.user.id != self.user_id:
            return await inter.response.send_message("This isn't your game!", ephemeral=True)
        if self.done:
            return
        # Dealer draws to 17
        while _bj_val(self.dealer) < 17:
            self.dealer.append(_bj_draw())
        pv = _bj_val(self.player)
        dv = _bj_val(self.dealer)
        if dv > 21 or pv > dv:
            outcome = "win"
        elif pv == dv:
            outcome = "tie"
        else:
            outcome = "lose"
        await self._finish(inter, outcome)

# ─────────────────────────────────────────────────────────────────────────────
# COINFLIP VIEW  (choose Heads or Tails first)
# ─────────────────────────────────────────────────────────────────────────────

class CoinflipView(discord.ui.View):
    def __init__(self, inter: discord.Interaction, bet: int, guild_id: int,
                 user_id: int, curr: str, mult: float):
        super().__init__(timeout=60)
        self.inter    = inter
        self.bet      = bet
        self.guild_id = guild_id
        self.user_id  = user_id
        self.curr     = curr
        self.mult     = mult

    async def _resolve(self, inter: discord.Interaction, picked: str):
        if inter.user.id != self.user_id:
            return await inter.response.send_message("This isn't your game!", ephemeral=True)
        for c in self.children:
            c.disabled = True  # type: ignore[attr-defined]
        self.stop()

        result = random.choice(["Heads", "Tails"])
        won    = picked == result
        new_bal_change = int(self.bet * self.mult) - self.bet if won else -self.bet
        await _add_bal(self.guild_id, self.user_id, new_bal_change)
        new_bal = await _get_bal(self.guild_id, self.user_id)

        icon  = "🪙" if won else "💸"
        title = f"{icon} Coinflip — {'You Win!' if won else 'You Lose!'}"
        desc  = (
            f"You picked **{picked}** — it landed on **{result}**!\n\n"
            + (f"You won **+{new_bal_change:,} {self.curr}**!" if won
               else f"You lost **{self.bet:,} {self.curr}**.")
            + f"\n\nBalance: **{new_bal:,} {self.curr}**"
        )
        e = discord.Embed(title=title, description=desc, color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK if won else THUMB_ERROR)
        e.timestamp = discord.utils.utcnow()
        await inter.response.edit_message(embed=e, view=self)

    @discord.ui.button(label="🪙 Heads", style=discord.ButtonStyle.primary)
    async def heads(self, inter: discord.Interaction, button: discord.ui.Button):
        await self._resolve(inter, "Heads")

    @discord.ui.button(label="🪙 Tails", style=discord.ButtonStyle.danger)
    async def tails(self, inter: discord.Interaction, button: discord.ui.Button):
        await self._resolve(inter, "Tails")

# ─────────────────────────────────────────────────────────────────────────────
# ROCK PAPER SCISSORS VIEWS
# ─────────────────────────────────────────────────────────────────────────────

RPS_BEATS = {"rock": "scissors", "paper": "rock", "scissors": "paper"}
RPS_ICON  = {"rock": "🪨", "paper": "📄", "scissors": "✂️"}

class RPSAcceptView(discord.ui.View):
    def __init__(self, challenger: discord.Member, bet: int, guild_id: int, curr: str):
        super().__init__(timeout=60)
        self.challenger = challenger
        self.bet        = bet
        self.guild_id   = guild_id
        self.curr       = curr

    @discord.ui.button(label="Accept Challenge", style=discord.ButtonStyle.success)
    async def accept(self, inter: discord.Interaction, button: discord.ui.Button):
        if inter.user.id == self.challenger.id:
            return await inter.response.send_message("You can't accept your own challenge!", ephemeral=True)
        if not isinstance(inter.user, discord.Member):
            return await inter.response.send_message("Could not resolve member.", ephemeral=True)
        if not await _is_linked(self.guild_id, inter.user.id):
            return await inter.response.send_message(
                "You need to link your gamertag first. Use **/link**.", ephemeral=True)
        if await _get_bal(self.guild_id, inter.user.id) < self.bet:
            return await inter.response.send_message(
                f"You need **{self.bet:,} {self.curr}** to accept.", ephemeral=True)
        self.stop()
        for c in self.children:
            c.disabled = True  # type: ignore[attr-defined]
        await inter.response.edit_message(
            content=f"**{inter.user.mention}** accepted!\nPicking moves…", view=self)
        await asyncio.sleep(1)
        pick_view = RPSPickView(self.challenger, inter.user, self.bet, self.guild_id, self.curr, inter)
        await inter.edit_original_response(
            content=(f"**{self.challenger.display_name}** vs **{inter.user.display_name}** "
                     f"— **{self.bet:,} {self.curr}** on the line!\n"
                     "Both players: click a button to make your secret pick."),
            view=pick_view)

class RPSPickView(discord.ui.View):
    def __init__(self, challenger: discord.Member, opponent: discord.Member,
                 bet: int, guild_id: int, curr: str, inter: discord.Interaction):
        super().__init__(timeout=60)
        self.challenger = challenger
        self.opponent   = opponent
        self.bet        = bet
        self.guild_id   = guild_id
        self.curr       = curr
        self.inter      = inter
        self.picks: dict[int, str] = {}
        for label, value in {"🪨 Rock": "rock", "📄 Paper": "paper", "✂️ Scissors": "scissors"}.items():
            btn          = discord.ui.Button(label=label, style=discord.ButtonStyle.primary)
            btn.callback = self._make_cb(value)
            self.add_item(btn)

    def _make_cb(self, choice: str):
        async def cb(inter: discord.Interaction):
            if inter.user.id not in (self.challenger.id, self.opponent.id):
                return await inter.response.send_message("You're not part of this game!", ephemeral=True)
            if inter.user.id in self.picks:
                return await inter.response.send_message("You've already picked!", ephemeral=True)
            self.picks[inter.user.id] = choice
            await inter.response.send_message(
                f"You picked **{RPS_ICON[choice]} {choice}**. Waiting for the other player…",
                ephemeral=True)
            if len(self.picks) == 2:
                await self._resolve(inter)
        return cb

    async def _resolve(self, inter: discord.Interaction):
        self.stop()
        for c in self.children:
            c.disabled = True  # type: ignore[attr-defined]
        cp = self.picks[self.challenger.id]
        op = self.picks[self.opponent.id]
        if cp == op:
            result = f"It's a **tie**! Both picked {RPS_ICON[cp]} {cp}. No currency exchanged."
        elif RPS_BEATS[cp] == op:
            result = (f"🏆 **{self.challenger.display_name}** wins!\n"
                      f"{RPS_ICON[cp]} {cp} beats {RPS_ICON[op]} {op}\n"
                      f"**+{self.bet:,} {self.curr}**")
            await _add_bal(self.guild_id, self.challenger.id,  self.bet)
            await _add_bal(self.guild_id, self.opponent.id,   -self.bet)
        else:
            result = (f"🏆 **{self.opponent.display_name}** wins!\n"
                      f"{RPS_ICON[op]} {op} beats {RPS_ICON[cp]} {cp}\n"
                      f"**+{self.bet:,} {self.curr}**")
            await _add_bal(self.guild_id, self.opponent.id,    self.bet)
            await _add_bal(self.guild_id, self.challenger.id, -self.bet)
        await inter.edit_original_response(
            content=(f"**Rock Paper Scissors — Result**\n"
                     f"{self.challenger.mention} picked: {RPS_ICON[cp]} **{cp}**\n"
                     f"{self.opponent.mention} picked: {RPS_ICON[op]} **{op}**\n\n{result}"),
            view=self)

# ─────────────────────────────────────────────────────────────────────────────
# AUTOCOMPLETE
# ─────────────────────────────────────────────────────────────────────────────

async def _cat_ac(inter: discord.Interaction, current: str):
    if not inter.guild: return []
    rows = await _fetchall(
        "SELECT name FROM shop_categories WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
        (inter.guild.id, f"%{current}%"))
    return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]

async def _shortname_ac(inter: discord.Interaction, current: str):
    cl = current.lower()
    results = []
    for sn, dn in SHORTNAME_TO_NAME.items():
        if cl in sn.lower() or cl in dn.lower():
            results.append(app_commands.Choice(name=f"{dn} ({sn})"[:100], value=sn))
        if len(results) >= 25: break
    return results

async def _server_ac(inter: discord.Interaction, current: str):
    if not inter.guild: return []
    try:
        rows = await _fetchall(
            "SELECT name FROM game_servers WHERE guild_id=? AND name LIKE ? ORDER BY name LIMIT 25",
            (inter.guild.id, f"%{current}%"))
        return [app_commands.Choice(name=r["name"], value=r["name"]) for r in rows]
    except Exception:
        return []


class NukeClaimView(discord.ui.View):
    """One-time claim button for a server nuke reward."""

    def __init__(self, nuke_id: str):
        # Persistent so the claim button survives a bot restart. The database
        # expiry check disables the reward even though the message remains.
        super().__init__(timeout=None)
        self.nuke_id = nuke_id
        button = discord.ui.Button(
            label="Claim Reward",
            style=discord.ButtonStyle.success,
            emoji="☢️",
            custom_id=f"server_nuke:claim:{nuke_id}",
        )
        button.callback = self.claim
        self.add_item(button)

    async def claim(self, inter: discord.Interaction):
        result = await _claim_nuke_reward(self.nuke_id, inter.user.id)
        status = result["status"]

        if status == "claimed":
            return await inter.response.send_message(
                f"☢️ You claimed **{result['amount']:,} {result['currency']}**!",
                ephemeral=True,
            )
        if status == "already_claimed":
            message = "You already claimed this nuke reward."
        elif status == "full":
            message = "This nuke has already been fully claimed."
        elif status == "expired":
            message = "This nuke has expired."
        else:
            message = "This nuke reward is no longer available."
        await inter.response.send_message(f"❌ {message}", ephemeral=True)

# ─────────────────────────────────────────────────────────────────────────────
# COG
# ─────────────────────────────────────────────────────────────────────────────

class EconomyCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._nuke_expiry_tasks: set[asyncio.Task] = set()

    async def cog_load(self):
        await _init_db()
        now = int(time.time())
        active_nukes = await _fetchall(
            "SELECT nuke_id, channel_id, message_id, expires_at FROM economy_nukes "
            "WHERE message_id IS NOT NULL AND expires_at > ?",
            (now,),
        )
        for nuke in active_nukes:
            try:
                self.bot.add_view(
                    NukeClaimView(
                        str(nuke["nuke_id"]),
                    ),
                    message_id=int(nuke["message_id"]),
                )
                self._schedule_nuke_expiry(
                    str(nuke["nuke_id"]),
                    int(nuke["channel_id"]),
                    int(nuke["message_id"]),
                    max(1, int(nuke["expires_at"]) - now),
                )
            except (TypeError, ValueError, discord.ClientException):
                log.exception("[Economy] Failed to restore nuke claim button")

    async def cog_unload(self):
        for task in self._nuke_expiry_tasks:
            task.cancel()
        self._nuke_expiry_tasks.clear()

    def _schedule_nuke_expiry(
        self,
        nuke_id: str,
        channel_id: int,
        message_id: int,
        delay: int,
    ) -> None:
        task = asyncio.create_task(
            self._expire_nuke_message(nuke_id, channel_id, message_id, delay)
        )
        self._nuke_expiry_tasks.add(task)
        task.add_done_callback(self._nuke_expiry_tasks.discard)

    async def _expire_nuke_message(
        self,
        nuke_id: str,
        channel_id: int,
        message_id: int,
        delay: int,
    ) -> None:
        try:
            await asyncio.sleep(delay)
            channel = self.bot.get_channel(channel_id)
            if channel and hasattr(channel, "fetch_message"):
                message = await channel.fetch_message(message_id)
                await message.delete()
            await _execute(
                "UPDATE economy_nukes SET expires_at=? WHERE nuke_id=?",
                (int(time.time()), nuke_id),
            )
        except (discord.NotFound, discord.Forbidden, discord.HTTPException):
            return
        except asyncio.CancelledError:
            return
        except Exception:
            log.exception("[Economy] Failed to expire nuke %s", nuke_id)

    @app_commands.command(
        name="server-nuke",
        description="Launch a temporary claimable currency reward in a channel",
    )
    @app_commands.describe(
        channel="Channel where the nuke reward will appear",
        role="Role to ping when the nuke launches",
        amount="Currency each person receives",
        duration_minutes="How long the nuke stays claimable",
        claim_limit="Optional maximum number of people who can claim it",
    )
    async def server_nuke(
        self,
        inter: discord.Interaction,
        channel: discord.TextChannel,
        role: discord.Role,
        amount: int,
        duration_minutes: int,
        claim_limit: Optional[int] = None,
    ):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator permission is required."),
                ephemeral=True,
            )
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Invalid Reward", "The reward amount must be greater than 0."),
                ephemeral=True,
            )
        if duration_minutes <= 0 or duration_minutes > 10080:
            return await inter.response.send_message(
                embed=_err(inter, "Invalid Duration", "Choose a duration from 1 minute to 7 days."),
                ephemeral=True,
            )
        if claim_limit is not None and claim_limit <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Invalid Claim Limit", "The claim limit must be greater than 0."),
                ephemeral=True,
            )

        await inter.response.defer(ephemeral=True)
        guild_id = inter.guild.id
        currency = await _currency(guild_id)
        nuke_id = uuid.uuid4().hex
        now = int(time.time())
        expires_at = now + duration_minutes * 60
        limit_text = f"{claim_limit:,}" if claim_limit is not None else "Unlimited"

        await _execute(
            "INSERT INTO economy_nukes "
            "(nuke_id, guild_id, channel_id, message_id, role_id, launched_by, amount, "
            "currency, expires_at, claim_limit, claimed_count, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                nuke_id,
                guild_id,
                channel.id,
                None,
                role.id,
                inter.user.id,
                amount,
                currency,
                expires_at,
                claim_limit,
                0,
                now,
            ),
        )

        embed = discord.Embed(
            title="☢️ SERVER NUKE INCOMING",
            description=(
                f"**{amount:,} {currency}** for every claimant\n\n"
                f"⏳ Expires <t:{expires_at}:R>\n"
                f"👥 Claims: **0/{limit_text}**\n\n"
                f"💥 Launched by **{inter.user.display_name}**\n"
                "Be quick—one claim per person."
            ),
            color=0x2F3136,
        )
        embed.set_image(url=NUKE_GIF_URL)
        embed.set_footer(text="Nuclear fallout reward")

        view = NukeClaimView(nuke_id)
        try:
            message = await channel.send(
                content=role.mention,
                embed=embed,
                view=view,
                allowed_mentions=discord.AllowedMentions(
                    roles=True, users=False, everyone=False
                ),
            )
        except (discord.Forbidden, discord.HTTPException):
            await _execute("DELETE FROM economy_nukes WHERE nuke_id=?", (nuke_id,))
            return await inter.followup.send(
                embed=_err(
                    inter,
                    "Nuke Not Launched",
                    f"I couldn't post in {channel.mention}. Check my permissions there.",
                ),
                ephemeral=True,
            )

        await _execute(
            "UPDATE economy_nukes SET message_id=? WHERE nuke_id=?",
            (message.id, nuke_id),
        )
        self._schedule_nuke_expiry(
            nuke_id,
            channel.id,
            message.id,
            duration_minutes * 60,
        )
        await inter.followup.send(
            embed=_ok(
                inter,
                "Nuke Launched",
                f"Posted the claim panel in {channel.mention} and pinged {role.mention}.\n"
                f"Reward: **{amount:,} {currency}**\n"
                f"Duration: **{duration_minutes} minutes**\n"
                f"Claim limit: **{limit_text}**",
            ),
            ephemeral=True,
        )

    # ── RCON quick-chat listener ──────────────────────────────────────────────
    # Listens for "here, take this" typed in Rust quick-chat and
    # delivers pending orders to that player via RCON.
    # The bot dispatches one of these events when a chat message comes in.

    @commands.Cog.listener("on_rcon_chat")
    async def on_rcon_chat(self, *args, **kwargs):
        await self._handle_rcon_chat_event(*args, **kwargs)

    @commands.Cog.listener("on_rcon_message")
    async def on_rcon_message(self, *args, **kwargs):
        await self._handle_rcon_chat_event(*args, **kwargs)

    @commands.Cog.listener("on_game_chat")
    async def on_game_chat(self, *args, **kwargs):
        await self._handle_rcon_chat_event(*args, **kwargs)

    async def _handle_rcon_chat_event(self, *args, **kwargs):
        """
        Handles any RCON/game-chat event the bot dispatches.
        Tries to extract (gamertag, message, guild_id) from whatever args are passed.
        """
        gamertag = None
        message  = None
        guild_id = None

        # Common patterns:
        # (server_obj, player_name, message)
        # (player_name, message)
        # (message_str,)            — raw RCON JSON or plain string
        # keyword: player=, name=, message=, msg=, guild_id=, guild=
        if kwargs:
            gamertag = (kwargs.get("player") or kwargs.get("name")
                        or kwargs.get("gamertag") or kwargs.get("username"))
            message  = kwargs.get("message") or kwargs.get("msg") or kwargs.get("text")
            gid      = kwargs.get("guild_id") or kwargs.get("guild")
            if gid:
                guild_id = int(gid) if not isinstance(gid, discord.Guild) else gid.id

        if args:
            flat = [a for a in args if isinstance(a, str)]
            objs = [a for a in args if hasattr(a, "id")]
            if len(flat) >= 2 and not message:
                gamertag = gamertag or flat[0]
                message  = flat[1]
            elif len(flat) == 1 and not message:
                message  = flat[0]
            for obj in objs:
                if isinstance(obj, discord.Guild):
                    guild_id = obj.id
                elif hasattr(obj, "guild_id"):
                    guild_id = obj.guild_id

        # Try to parse raw RCON strings like "PlayerName : here, take this"
        if message and not gamertag:
            m = re.match(r"^(.+?)\s*:\s*(.+)$", message)
            if m:
                gamertag = m.group(1).strip()
                message  = m.group(2).strip()

        if not message:
            return
        if message.strip().lower().replace(",", "").replace(" ", "") not in \
                {t.replace(",", "").replace(" ", "") for t in QUICKCHAT_TRIGGERS}:
            return
        if not gamertag:
            return

        await self._quickchat_deliver(gamertag, guild_id)

    async def _quickchat_deliver(self, gamertag: str, guild_id: Optional[int]):
        """Deliver pending orders to a player who said 'here, take this' in-game."""
        discord_id = await _discord_id_from_gamertag(gamertag)
        if not discord_id:
            return

        # If we don't know the guild, search all guilds the bot is in
        guild_ids: list[int] = []
        if guild_id:
            guild_ids = [guild_id]
        else:
            guild_ids = [g.id for g in self.bot.guilds]

        for gid in guild_ids:
            orders = await _fetchall(
                "SELECT * FROM pending_orders WHERE guild_id=? AND user_id=? ORDER BY created_at",
                (gid, discord_id))
            if not orders:
                continue

            # Use the server name stored on the order if available, else first server
            servers = await _get_servers(gid)
            server_name = orders[0]["server_name"] if orders[0]["server_name"] else \
                          (servers[0]["name"] if servers else "")

            delivered, failed = await _deliver_orders(
                self.bot, gid, discord_id, server_name, gamertag)

            if delivered:
                # Try to DM the player in Discord
                guild = self.bot.get_guild(gid)
                if guild:
                    member = guild.get_member(discord_id)
                    if member:
                        try:
                            e = discord.Embed(
                                title="Here, Take This! 🎁",
                                description="Your pending shop items have been delivered in-game!\n\n"
                                            + "\n".join(f"• {d}" for d in delivered),
                                color=THEME_COLOR)
                            e.set_thumbnail(url=THUMB_OK)
                            e.timestamp = discord.utils.utcnow()
                            await member.send(embed=e)
                        except discord.Forbidden:
                            pass

    # /balance
    @app_commands.command(name="balance", description="Check your currency balance or another player's")
    @app_commands.describe(user="Player to check (leave blank for yourself)")
    async def balance(self, inter: discord.Interaction, user: Optional[discord.Member] = None):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        target = user or inter.user
        curr   = await _currency(inter.guild.id)
        bal    = await _get_bal(inter.guild.id, target.id)
        e = _ok(inter, f"Balance — {target.display_name}",
                f"**{target.display_name}** has **{bal:,} {curr}**.")
        e.set_thumbnail(url=target.display_avatar.url)
        await inter.response.send_message(embed=e)

    # /top
    @app_commands.command(name="top", description="View the server currency leaderboard")
    async def top(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        curr    = await _currency(inter.guild.id)
        title   = await _lb_title(inter.guild.id)
        entries = await _fetchall(
            "SELECT user_id, balance FROM economy_balances WHERE guild_id=? AND balance > 0 "
            "ORDER BY balance DESC", (inter.guild.id,))
        if not entries:
            return await inter.response.send_message(
                embed=_err(inter, title, "No players have any currency yet."), ephemeral=True)
        view = LeaderboardView(list(entries), inter.guild, title, curr)
        await inter.response.send_message(embed=view.build_embed(), view=view)

    # /daily
    @app_commands.command(name="daily", description="Claim your daily currency reward")
    async def daily(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        curr   = await _currency(guild_id)
        amount = await _daily_amt(guild_id)
        now    = int(time.time())
        row    = await _fetchone(
            "SELECT last_claim FROM economy_daily WHERE guild_id=? AND user_id=?",
            (guild_id, user_id))
        last   = int(row["last_claim"]) if row else 0
        if now - last < 86400:
            remaining = 86400 - (now - last); h, r = divmod(remaining, 3600); m = r // 60
            return await inter.response.send_message(
                embed=_err(inter, "Daily — Already Claimed", f"Come back in **{h}h {m}m**."),
                ephemeral=True)
        await _add_bal(guild_id, user_id, amount)
        await _execute(
            "INSERT OR REPLACE INTO economy_daily (guild_id, user_id, last_claim) VALUES (?,?,?)",
            (guild_id, user_id, now))
        new_bal = await _get_bal(guild_id, user_id)
        await inter.response.send_message(
            embed=_ok(inter, "Daily Reward",
                      f"You claimed **{amount:,} {curr}**!\n\n**New Balance:** {new_bal:,} {curr}"))

    # /transfer
    @app_commands.command(name="transfer", description="Send currency to another player")
    @app_commands.describe(user="Player to send to", amount="Amount to send")
    async def transfer(self, inter: discord.Interaction, user: discord.Member, amount: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id; curr = await _currency(guild_id)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        if user.id == user_id:
            return await inter.response.send_message(
                embed=_err(inter, "Transfer Failed", "You can't transfer to yourself."), ephemeral=True)
        if user.bot:
            return await inter.response.send_message(
                embed=_err(inter, "Transfer Failed", "You can't transfer to a bot."), ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Transfer Failed", "Amount must be greater than 0."), ephemeral=True)
        bal = await _get_bal(guild_id, user_id)
        if bal < amount:
            return await inter.response.send_message(
                embed=_err(inter, "Transfer Failed", f"You only have **{bal:,} {curr}**."),
                ephemeral=True)
        await _add_bal(guild_id, user_id, -amount)
        await _add_bal(guild_id, user.id,  amount)
        await inter.response.send_message(
            embed=_ok(inter, "Transfer Complete",
                      f"Sent **{amount:,} {curr}** to **{user.display_name}**.\n"
                      f"Your new balance: **{bal - amount:,} {curr}**"))

    # /shop
    @app_commands.command(name="shop", description="Browse the server shop and buy items")
    async def shop(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id
        if not await _is_linked(guild_id, inter.user.id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        view = ShopCategoryView(guild_id, self)
        cats = await view.load()
        if not cats:
            return await inter.response.send_message(
                embed=_err(inter, "Shop",
                           "No categories yet. Ask an admin to use **/shop-manage category add**."),
                ephemeral=True)
        curr = await _currency(guild_id)
        bal  = await _get_bal(guild_id, inter.user.id)
        e = discord.Embed(title="Shop — Categories", color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        e.description = f"Your balance: **{bal:,} {curr}**\n\nPick a category to browse."
        if inter.guild.icon:
            e.set_footer(text="Shop", icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        for cat in cats:
            row = await _fetchone("SELECT COUNT(*) as c FROM shop_items WHERE category_id=?", (cat["id"],))
            e.add_field(name=cat["name"], value=f"{row['c'] if row else 0} item(s)", inline=True)
        await inter.response.send_message(embed=e, view=view, ephemeral=True)

    # /take  — with server selection prompt
    @app_commands.command(name="take", description="Claim your pending shop items in-game")
    async def take(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id

        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)

        orders = await _fetchall(
            "SELECT * FROM pending_orders WHERE guild_id=? AND user_id=? ORDER BY created_at",
            (guild_id, user_id))
        if not orders:
            return await inter.response.send_message(
                embed=_err(inter, "Take — No Pending Items",
                           "You have no pending items. Buy something from **/shop** first!"),
                ephemeral=True)

        gamertag = await _get_gamertag(guild_id, user_id)
        if not gamertag:
            return await inter.response.send_message(
                embed=_err(inter, "Take — Gamertag Not Found",
                           "Could not find your in-game gamertag.\n\n"
                           "Please re-link with **/link** and make sure your gamertag is saved correctly."),
                ephemeral=True)

        servers = await _get_servers(guild_id)

        async def _do_take(select_inter: discord.Interaction, server_name: str):
            delivered, failed = await _deliver_orders(
                self.bot, guild_id, user_id, server_name, gamertag)
            desc = ""
            if delivered:
                desc += "**Delivered:**\n" + "\n".join(f"• {d}" for d in delivered)
            if failed:
                desc += "\n\n**Failed (try again):**\n" + "\n".join(f"• {f}" for f in failed)
            if server_name:
                desc = f"**Server:** {server_name}\n\n" + desc
            await select_inter.response.edit_message(
                embed=_ok(select_inter, "Here, Take This! 🎁", desc.strip()),
                view=None)

        if len(servers) <= 1:
            # Only one server — no need to prompt
            server_name = servers[0]["name"] if servers else ""
            await inter.response.defer(ephemeral=True)
            delivered, failed = await _deliver_orders(
                self.bot, guild_id, user_id, server_name, gamertag)
            desc = ""
            if delivered:
                desc += "**Delivered:**\n" + "\n".join(f"• {d}" for d in delivered)
            if failed:
                desc += "\n\n**Failed:**\n" + "\n".join(f"• {f}" for f in failed)
            if server_name:
                desc = f"**Server:** {server_name}\n\n" + desc
            await inter.followup.send(
                embed=_ok(inter, "Here, Take This! 🎁", desc.strip()), ephemeral=True)
        else:
            # Multiple servers — show the server prompt
            e = discord.Embed(
                title="Take — Select Your Server",
                description="Which server are you playing on right now?\nYour items will be delivered there.",
                color=THEME_COLOR)
            e.set_thumbnail(url=THUMB_OK)
            e.timestamp = discord.utils.utcnow()
            view = ServerSelectView(servers, _do_take, inter)
            await inter.response.send_message(embed=e, view=view, ephemeral=True)

    # /blackjack
    @app_commands.command(name="blackjack", description="Play interactive blackjack against the house")
    @app_commands.describe(bet="Amount to bet")
    async def blackjack(self, inter: discord.Interaction, bet: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id; curr = await _currency(guild_id)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        if bet <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Blackjack", "Bet must be greater than 0."), ephemeral=True)
        bal = await _get_bal(guild_id, user_id)
        if bal < bet:
            return await inter.response.send_message(
                embed=_err(inter, "Blackjack — Insufficient Funds",
                           f"You need **{bet:,}** but only have **{bal:,} {curr}**."),
                ephemeral=True)
        try: mult = float(await _get_setting(guild_id, "bj_multiplier", "2.0"))
        except ValueError: mult = 2.0

        view = BlackjackView(inter, bet, guild_id, user_id, curr, mult)
        # Check for instant blackjack (21 on deal)
        if _bj_val(view.player) == 21:
            winnings = int(bet * mult) - bet
            await _add_bal(guild_id, user_id, winnings)
            new_bal = await _get_bal(guild_id, user_id)
            e = view._build_embed(reveal_dealer=True, result_text="🎉 Blackjack!")
            e.description = f"Natural 21! You won **+{winnings:,} {curr}**!\nBalance: **{new_bal:,} {curr}**"
            return await inter.response.send_message(embed=e, ephemeral=True)

        await inter.response.send_message(
            embed=view._build_embed(), view=view, ephemeral=True)

    # /coinflip
    @app_commands.command(name="coinflip", description="Flip a coin — pick Heads or Tails!")
    @app_commands.describe(bet="Amount to bet")
    async def coinflip(self, inter: discord.Interaction, bet: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id; curr = await _currency(guild_id)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        if bet <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Coinflip", "Bet must be greater than 0."), ephemeral=True)
        bal = await _get_bal(guild_id, user_id)
        if bal < bet:
            return await inter.response.send_message(
                embed=_err(inter, "Coinflip — Insufficient Funds",
                           f"You need **{bet:,}** but only have **{bal:,} {curr}**."),
                ephemeral=True)
        try: mult = float(await _get_setting(guild_id, "cf_multiplier", "2.0"))
        except ValueError: mult = 2.0

        view = CoinflipView(inter, bet, guild_id, user_id, curr, mult)
        e = discord.Embed(
            title="🪙 Coinflip — Pick a Side!",
            description=f"**Bet:** {bet:,} {curr}\n\nPick **Heads** or **Tails**!",
            color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        e.timestamp = discord.utils.utcnow()
        await inter.response.send_message(embed=e, view=view, ephemeral=True)

    # /rps
    @app_commands.command(name="rps", description="Challenge another player to Rock Paper Scissors")
    @app_commands.describe(bet="Amount to put on the line")
    async def rps(self, inter: discord.Interaction, bet: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id; curr = await _currency(guild_id)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        if bet <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "RPS", "Bet must be greater than 0."), ephemeral=True)
        bal = await _get_bal(guild_id, user_id)
        if bal < bet:
            return await inter.response.send_message(
                embed=_err(inter, "RPS — Insufficient Funds",
                           f"You need **{bet:,}** but only have **{bal:,} {curr}**."),
                ephemeral=True)
        if not isinstance(inter.user, discord.Member):
            return await inter.response.send_message("Error.", ephemeral=True)
        view = RPSAcceptView(inter.user, bet, guild_id, curr)
        e = discord.Embed(
            title="Rock Paper Scissors — Open Challenge",
            description=(f"**{inter.user.mention}** is putting up **{bet:,} {curr}**!\n\n"
                         "Click **Accept Challenge** to go against them. Winner takes all!"),
            color=THEME_COLOR)
        e.set_thumbnail(url=THUMB_OK)
        if inter.guild.icon:
            e.set_footer(text="First to click claims the spot!", icon_url=inter.guild.icon.url)
        e.timestamp = discord.utils.utcnow()
        await inter.response.send_message(embed=e, view=view)

    # /swap
    @app_commands.command(name="swap", description="Move your currency to a different registered server")
    @app_commands.describe(amount="Amount to swap", server="Target server name")
    @app_commands.autocomplete(server=_server_ac)
    async def swap(self, inter: discord.Interaction, amount: int, server: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        guild_id = inter.guild.id; user_id = inter.user.id; curr = await _currency(guild_id)
        if not await _is_linked(guild_id, user_id):
            return await inter.response.send_message(embed=_not_linked(inter), ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Swap", "Amount must be greater than 0."), ephemeral=True)
        try:
            srv = await _fetchone(
                "SELECT * FROM game_servers WHERE guild_id=? AND name=?", (guild_id, server))
        except Exception:
            srv = None
        if not srv:
            return await inter.response.send_message(
                embed=_err(inter, "Swap — Not Found",
                           f"No server named **{server}** registered here."), ephemeral=True)
        bal = await _get_bal(guild_id, user_id)
        if bal < amount:
            return await inter.response.send_message(
                embed=_err(inter, "Swap — Insufficient Funds",
                           f"You only have **{bal:,} {curr}**."), ephemeral=True)
        try:
            target_gid = int(srv["server_id"])
        except (KeyError, ValueError, TypeError):
            target_gid = abs(hash(server)) % (10 ** 9)
        await _add_bal(guild_id, user_id,  -amount)
        await _add_bal(target_gid, user_id, amount)
        new_bal = await _get_bal(guild_id, user_id)
        await inter.response.send_message(
            embed=_ok(inter, "Swap Complete",
                      f"Moved **{amount:,} {curr}** to **{server}**.\n"
                      f"Your balance here: **{new_bal:,} {curr}**\n"
                      f"Your balance on **{server}**: **{amount:,} {curr}**"),
            ephemeral=True)

    # ── /currency group ───────────────────────────────────────────────────────
    currency_grp = app_commands.Group(name="currency", description="Manage player currency")

    @currency_grp.command(name="add", description="Add currency to a player (console key / admin)")
    @app_commands.describe(user="Player to add currency to", amount="Amount to add")
    async def currency_add(self, inter: discord.Interaction, user: discord.Member, amount: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role or administrator required."),
                ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Currency", "Amount must be greater than 0."), ephemeral=True)
        curr = await _currency(inter.guild.id)
        await _add_bal(inter.guild.id, user.id, amount)
        new_bal = await _get_bal(inter.guild.id, user.id)
        await inter.response.send_message(
            embed=_ok(inter, "Currency Added",
                      f"Added **{amount:,} {curr}** to **{user.display_name}**.\n"
                      f"Their balance: **{new_bal:,} {curr}**"))

    @currency_grp.command(name="add-all", description="Add currency to every member (console key / admin)")
    @app_commands.describe(amount="Amount to add to each member")
    async def currency_add_all(self, inter: discord.Interaction, amount: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role or administrator required."),
                ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Currency", "Amount must be greater than 0."), ephemeral=True)
        await inter.response.defer()
        curr    = await _currency(inter.guild.id)
        members = [m for m in inter.guild.members if not m.bot]
        for m in members:
            await _add_bal(inter.guild.id, m.id, amount)
        await inter.followup.send(
            embed=_ok(inter, "Currency — Added to All",
                      f"Added **{amount:,} {curr}** to **{len(members)}** members."))

    # ── /give and /give-all ───────────────────────────────────────────────────
    @app_commands.command(name="give", description="Give currency to a player (console key / admin)")
    @app_commands.describe(user="Player to give to", amount="Amount to give")
    async def give(self, inter: discord.Interaction, user: discord.Member, amount: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role or administrator required."),
                ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Give", "Amount must be greater than 0."), ephemeral=True)
        curr = await _currency(inter.guild.id)
        await _add_bal(inter.guild.id, user.id, amount)
        new_bal = await _get_bal(inter.guild.id, user.id)
        await inter.response.send_message(
            embed=_ok(inter, "Currency Given",
                      f"Gave **{amount:,} {curr}** to **{user.display_name}**.\n"
                      f"Their balance: **{new_bal:,} {curr}**"))

    @app_commands.command(name="give-all", description="Give currency to all members (console key / admin)")
    @app_commands.describe(amount="Amount to give each member")
    async def give_all(self, inter: discord.Interaction, amount: int):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role or administrator required."),
                ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Give All", "Amount must be greater than 0."), ephemeral=True)
        await inter.response.defer()
        curr    = await _currency(inter.guild.id)
        members = [m for m in inter.guild.members if not m.bot]
        for m in members:
            await _add_bal(inter.guild.id, m.id, amount)
        await inter.followup.send(
            embed=_ok(inter, "Currency — Given to All",
                      f"Gave **{amount:,} {curr}** to **{len(members)}** members."))

    # ── /shop-manage group ────────────────────────────────────────────────────
    shop_grp = app_commands.Group(name="shop-manage", description="Manage the server shop (console key only)")
    cat_grp  = app_commands.Group(name="category", description="Manage shop categories", parent=shop_grp)
    item_grp = app_commands.Group(name="item",     description="Manage shop items",      parent=shop_grp)

    @cat_grp.command(name="add", description="Create a new shop category")
    @app_commands.describe(name="Category name")
    async def cat_add(self, inter: discord.Interaction, name: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role required."), ephemeral=True)
        try:
            await _execute(
                "INSERT INTO shop_categories (guild_id, name) VALUES (?,?)",
                (inter.guild.id, name.strip()))
        except aiosqlite.IntegrityError:
            return await inter.response.send_message(
                embed=_err(inter, "Already Exists", f"A category named **{name}** already exists."),
                ephemeral=True)
        await inter.response.send_message(
            embed=_ok(inter, "Category Added", f"**{name}** added to the shop."), ephemeral=True)

    @cat_grp.command(name="remove", description="Remove a shop category and all its items")
    @app_commands.describe(name="Category to remove")
    @app_commands.autocomplete(name=_cat_ac)
    async def cat_remove(self, inter: discord.Interaction, name: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role required."), ephemeral=True)
        row = await _fetchone(
            "SELECT id FROM shop_categories WHERE guild_id=? AND name=?", (inter.guild.id, name))
        if not row:
            return await inter.response.send_message(
                embed=_err(inter, "Not Found", f"No category named **{name}**."), ephemeral=True)
        await _execute("DELETE FROM shop_items WHERE category_id=?",      (row["id"],))
        await _execute("DELETE FROM shop_categories WHERE id=?",           (row["id"],))
        await inter.response.send_message(
            embed=_ok(inter, "Category Removed",
                      f"**{name}** and all its items have been removed."), ephemeral=True)

    @item_grp.command(name="add", description="Add an item to a shop category")
    @app_commands.describe(
        category="Category to add the item to", name="Display name in shop",
        shortname="Rust item shortname — type to search",
        price="Cost in currency", amount="How many to deliver (default 1)")
    @app_commands.autocomplete(category=_cat_ac, shortname=_shortname_ac)
    async def item_add(self, inter: discord.Interaction,
                       category: str, name: str, shortname: str, price: int, amount: int = 1):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role required."), ephemeral=True)
        if price <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Item Add", "Price must be greater than 0."), ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Item Add", "Amount must be greater than 0."), ephemeral=True)
        cat_row = await _fetchone(
            "SELECT id FROM shop_categories WHERE guild_id=? AND name=?",
            (inter.guild.id, category))
        if not cat_row:
            return await inter.response.send_message(
                embed=_err(inter, "Category Not Found",
                           f"No category **{category}**. Create it first with **/shop-manage category add**."),
                ephemeral=True)
        curr = await _currency(inter.guild.id)
        await _execute(
            "INSERT INTO shop_items (guild_id, category_id, name, shortname, price, amount) "
            "VALUES (?,?,?,?,?,?)",
            (inter.guild.id, cat_row["id"], name.strip(), shortname.strip(), price, amount))
        display = SHORTNAME_TO_NAME.get(shortname, shortname)
        await inter.response.send_message(
            embed=_ok(inter, "Item Added",
                      f"Added **{amount}x {name}** to **{category}**\n"
                      f"**Price:** {price:,} {curr}\n"
                      f"**Shortname:** `{shortname}` ({display})"),
            ephemeral=True)

    @item_grp.command(name="remove", description="Remove an item from a shop category")
    @app_commands.describe(category="Category the item is in", name="Item name to remove")
    @app_commands.autocomplete(category=_cat_ac)
    async def item_remove(self, inter: discord.Interaction, category: str, name: str):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _has_console_key(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Permission Denied", "Console key role required."), ephemeral=True)
        cat_row = await _fetchone(
            "SELECT id FROM shop_categories WHERE guild_id=? AND name=?",
            (inter.guild.id, category))
        if not cat_row:
            return await inter.response.send_message(
                embed=_err(inter, "Not Found", f"No category **{category}**."), ephemeral=True)
        item_row = await _fetchone(
            "SELECT id FROM shop_items WHERE guild_id=? AND category_id=? AND LOWER(name)=LOWER(?)",
            (inter.guild.id, cat_row["id"], name))
        if not item_row:
            return await inter.response.send_message(
                embed=_err(inter, "Not Found", f"No item **{name}** in **{category}**."),
                ephemeral=True)
        await _execute("DELETE FROM shop_items WHERE id=?", (item_row["id"],))
        await inter.response.send_message(
            embed=_ok(inter, "Item Removed", f"Removed **{name}** from **{category}**."),
            ephemeral=True)

    # ── /eco-set group ────────────────────────────────────────────────────────
    eco_set = app_commands.Group(name="eco-set", description="Configure the economy system (admin only)")

    @eco_set.command(name="currency-name", description="Set the currency name (e.g. Scrap, RP, Coins)")
    @app_commands.describe(name="Currency name")
    async def set_currency_name(self, inter: discord.Interaction, name: str):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        await _set_setting(inter.guild.id, "currency_name", name.strip())
        await inter.response.send_message(
            embed=_ok(inter, "Updated", f"Currency is now called **{name}**."), ephemeral=True)

    @eco_set.command(name="daily-amount", description="Set the daily reward amount")
    @app_commands.describe(amount="Daily reward amount")
    async def set_daily(self, inter: discord.Interaction, amount: int):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        if amount <= 0:
            return await inter.response.send_message(
                embed=_err(inter, "Eco Set", "Amount must be greater than 0."), ephemeral=True)
        await _set_setting(inter.guild.id, "daily_amount", str(amount))
        curr = await _currency(inter.guild.id)
        await inter.response.send_message(
            embed=_ok(inter, "Updated", f"Daily reward is now **{amount:,} {curr}**."),
            ephemeral=True)

    @eco_set.command(name="leaderboard-title", description="Set the /top leaderboard title")
    @app_commands.describe(title="e.g. Ruin 6x Top Balances")
    async def set_lb(self, inter: discord.Interaction, title: str):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        await _set_setting(inter.guild.id, "leaderboard_title", title.strip())
        await inter.response.send_message(
            embed=_ok(inter, "Updated", f"Leaderboard title is now **{title}**."), ephemeral=True)

    @eco_set.command(name="console-role", description="Set the role that can manage the shop and give currency")
    @app_commands.describe(role="The console key role")
    async def set_console_role(self, inter: discord.Interaction, role: discord.Role):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        await _set_setting(inter.guild.id, "console_role", str(role.id))
        await inter.response.send_message(
            embed=_ok(inter, "Updated",
                      f"**{role.mention}** can now manage the shop and give currency."),
            ephemeral=True)

    @eco_set.command(name="blackjack-multiplier",
                     description="Set the blackjack win multiplier (e.g. 2.0 = double)")
    @app_commands.describe(multiplier="Must be greater than 1.0")
    async def set_bj(self, inter: discord.Interaction, multiplier: float):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        if multiplier <= 1.0:
            return await inter.response.send_message(
                embed=_err(inter, "Eco Set", "Multiplier must be greater than 1.0."), ephemeral=True)
        await _set_setting(inter.guild.id, "bj_multiplier", str(multiplier))
        await inter.response.send_message(
            embed=_ok(inter, "Updated",
                      f"Blackjack winners receive **{multiplier}x** their bet."), ephemeral=True)

    @eco_set.command(name="coinflip-multiplier",
                     description="Set the coinflip win multiplier (e.g. 2.0 = double)")
    @app_commands.describe(multiplier="Must be greater than 1.0")
    async def set_cf(self, inter: discord.Interaction, multiplier: float):
        if not inter.guild or not _is_admin(inter):
            return await inter.response.send_message(
                embed=_err(inter, "Admin Only", "Administrator required."), ephemeral=True)
        if multiplier <= 1.0:
            return await inter.response.send_message(
                embed=_err(inter, "Eco Set", "Multiplier must be greater than 1.0."), ephemeral=True)
        await _set_setting(inter.guild.id, "cf_multiplier", str(multiplier))
        await inter.response.send_message(
            embed=_ok(inter, "Updated",
                      f"Coinflip winners receive **{multiplier}x** their bet."), ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(EconomyCog(bot))
