from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import logging
import time
import uuid
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands

from db import DB_PATH

log = logging.getLogger("Economy")
THEME_COLOR = 0xCC5500
ITEMS_PER_PAGE = 10

# Deliberately restricted to harmless, non-combat Rust Console items.
# Admins can only add shop entries whose shortname is in this allow-list.
SAFE_ITEMS: dict[str, str] = {
    "wood": "Wood",
    "stones": "Stone",
    "metal.fragments": "Metal Fragments",
    "metal.ore": "Metal Ore",
    "charcoal": "Charcoal",
    "cloth": "Cloth",
    "leather": "Leather",
    "fat.animal": "Animal Fat",
    "scrap": "Scrap",
    "rope": "Rope",
    "sewingkit": "Sewing Kit",
    "gears": "Gears",
    "metalpipe": "Metal Pipe",
    "metalblade": "Metal Blade",
    "can.tuna": "Canned Tuna",
    "can.beans": "Canned Beans",
    "water.jug": "Water Jug",
    "water.purified": "Purified Water",
    "chicken.cooked": "Cooked Chicken",
    "food.apple": "Apple",
    "corn": "Corn",
    "mushroom": "Mushroom",
    "blueberries": "Blueberries",
    "granolabar": "Granola Bar",
    "sleepingbag": "Sleeping Bag",
    "campfire": "Camp Fire",
    "lantern": "Lantern",
    "map": "Map",
    "torch": "Torch",
    "flashlight.held": "Flashlight",
    "binoculars": "Binoculars",
    "fishing.rod": "Fishing Rod",
    "hoodie": "Hoodie",
    "pants": "Pants",
    "boots.project": "Boots",
    "jacket": "Jacket",
    "hat.boonie": "Boonie Hat",
    "hat.cap": "Baseball Cap",
    "burlap.shirt": "Burlap Shirt",
    "burlap.trousers": "Burlap Trousers",
}


def _embed(title: str, description: str = "", *, color: int = THEME_COLOR) -> discord.Embed:
    e = discord.Embed(title=title, description=description, color=color, timestamp=discord.utils.utcnow())
    return e


@asynccontextmanager
async def _connect():
    """Open one SQLite connection and always close it after the operation.

    aiosqlite connections are awaitable and start their worker thread when
    awaited. Returning an already-awaited connection and then entering it
    with ``async with`` starts that same thread a second time on Python 3.13.
    This context manager awaits the connection exactly once and owns cleanup.
    """
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    try:
        await db.execute("PRAGMA foreign_keys=ON")
        yield db
    finally:
        await db.close()


async def _init_db():
    async with _connect() as db:
        await db.executescript("""
        CREATE TABLE IF NOT EXISTS economy_balances (
            guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
            balance INTEGER NOT NULL DEFAULT 0 CHECK(balance >= 0),
            PRIMARY KEY(guild_id, user_id)
        );
        CREATE TABLE IF NOT EXISTS economy_settings (
            guild_id INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
            PRIMARY KEY(guild_id, key)
        );
        CREATE TABLE IF NOT EXISTS economy_daily (
            guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
            last_claim INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(guild_id, user_id)
        );
        CREATE TABLE IF NOT EXISTS shop_categories (
            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
            name TEXT NOT NULL, UNIQUE(guild_id, name)
        );
        CREATE TABLE IF NOT EXISTS shop_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
            category_id INTEGER NOT NULL, name TEXT NOT NULL,
            shortname TEXT NOT NULL, price INTEGER NOT NULL,
            amount INTEGER NOT NULL DEFAULT 1,
            FOREIGN KEY(category_id) REFERENCES shop_categories(id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS pending_orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL, shortname TEXT NOT NULL, item_name TEXT NOT NULL,
            amount INTEGER NOT NULL DEFAULT 1, server_name TEXT NOT NULL DEFAULT '',
            created_at INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_pending_orders_user
            ON pending_orders(guild_id, user_id, server_name);
        CREATE TABLE IF NOT EXISTS economy_nukes (
            nuke_id TEXT PRIMARY KEY, guild_id INTEGER NOT NULL, channel_id INTEGER NOT NULL,
            message_id INTEGER, role_id INTEGER NOT NULL, launched_by INTEGER NOT NULL,
            amount INTEGER NOT NULL, currency TEXT NOT NULL, expires_at INTEGER NOT NULL,
            claim_limit INTEGER, claimed_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS economy_nuke_claims (
            nuke_id TEXT NOT NULL, user_id INTEGER NOT NULL, claimed_at INTEGER NOT NULL,
            PRIMARY KEY(nuke_id, user_id)
        );
        """)
        # Migrate the old console-role setting to the user-facing admin-role key.
        await db.execute(
            """
            INSERT OR IGNORE INTO economy_settings(guild_id, key, value)
            SELECT guild_id, 'admin_role', value
            FROM economy_settings
            WHERE key='console_role'
            """
        )
        # Older versions may have a pending_orders table without server_name.
        cols = await (await db.execute("PRAGMA table_info(pending_orders)")).fetchall()
        if "server_name" not in {str(c[1]) for c in cols}:
            await db.execute("ALTER TABLE pending_orders ADD COLUMN server_name TEXT NOT NULL DEFAULT ''")
        await db.commit()


async def _one(sql: str, params=()):
    async with _connect() as db:
        cur = await db.execute(sql, params)
        return await cur.fetchone()


async def _all(sql: str, params=()):
    async with _connect() as db:
        cur = await db.execute(sql, params)
        return await cur.fetchall()


async def _setting(gid: int, key: str, default: str) -> str:
    row = await _one("SELECT value FROM economy_settings WHERE guild_id=? AND key=?", (gid, key))
    return str(row["value"]) if row else default


async def _set_setting(gid: int, key: str, value: str):
    async with _connect() as db:
        await db.execute("INSERT INTO economy_settings(guild_id,key,value) VALUES(?,?,?) "
                         "ON CONFLICT(guild_id,key) DO UPDATE SET value=excluded.value", (gid, key, value))
        await db.commit()


async def _currency(gid: int) -> str:
    return await _setting(gid, "currency_name", "Coins")


async def _daily_amount(gid: int) -> int:
    try:
        return max(1, int(await _setting(gid, "daily_amount", "500")))
    except ValueError:
        return 500


async def _balance(gid: int, uid: int) -> int:
    row = await _one("SELECT balance FROM economy_balances WHERE guild_id=? AND user_id=?", (gid, uid))
    return int(row["balance"]) if row else 0


async def _change_balance(gid: int, uid: int, delta: int):
    """Atomic balance update; negative updates cannot overdraw."""
    async with _connect() as db:
        await db.execute("BEGIN IMMEDIATE")
        row = await (await db.execute("SELECT balance FROM economy_balances WHERE guild_id=? AND user_id=?", (gid, uid))).fetchone()
        old = int(row["balance"]) if row else 0
        new = old + int(delta)
        if new < 0:
            await db.rollback()
            raise ValueError("insufficient_funds")
        await db.execute("INSERT INTO economy_balances(guild_id,user_id,balance) VALUES(?,?,?) "
                         "ON CONFLICT(guild_id,user_id) DO UPDATE SET balance=excluded.balance", (gid, uid, new))
        await db.commit()
        return old, new


async def _linked(gid: int, uid: int) -> bool:
    try:
        return await _one("SELECT 1 FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1", (gid, uid)) is not None
    except Exception:
        return False


async def _gamertag(gid: int, uid: int) -> Optional[str]:
    try:
        row = await _one("SELECT gamer_tag FROM player_links WHERE guild_id=? AND discord_id=? LIMIT 1", (gid, uid))
        return str(row["gamer_tag"]).strip() if row and row["gamer_tag"] else None
    except Exception:
        return None


async def _is_console(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    role = await _setting(
        inter.guild.id,
        "admin_role",
        await _setting(inter.guild.id, "console_role", ""),
    )
    return bool(role.isdigit() and any(r.id == int(role) for r in inter.user.roles))


async def _servers(gid: int):
    try:
        return await _all("SELECT server_id,name FROM game_servers WHERE guild_id=? ORDER BY name", (gid,))
    except Exception:
        return []


async def _deliver(bot: commands.Bot, gid: int, uid: int, server_name: str, gamertag: str):
    """Deliver only allow-listed non-combat goods; keep failed orders queued."""
    from helpers.rcon import get_rcon_connection

    server = await _one("SELECT server_id FROM game_servers WHERE guild_id=? AND name=? LIMIT 1", (gid, server_name))
    if not server:
        return [], ["No registered game server matched that selection."]
    rcon = await get_rcon_connection(gid, str(server["server_id"]))
    if not rcon:
        return [], ["RCON is not configured for that server. Your order is still saved."]

    orders = await _all("SELECT * FROM pending_orders WHERE guild_id=? AND user_id=? AND server_name=? ORDER BY id", (gid, uid, server_name))
    done, failed = [], []
    for order in orders:
        shortname = str(order["shortname"])
        if shortname not in SAFE_ITEMS:
            failed.append(f"{order['item_name']} — item is no longer permitted; contact an admin.")
            continue
        try:
            await rcon.send_command(f"inventory.giveto {gamertag} {shortname} {int(order['amount'])}", timeout=8.0)
            done.append(f"**{int(order['amount'])}x {order['item_name']}**")
            async with _connect() as db:
                await db.execute("DELETE FROM pending_orders WHERE id=?", (order["id"],))
                await db.commit()
        except Exception as exc:
            log.warning("RCON delivery failed for pending order %s: %s", order["id"], exc)
            failed.append(f"{int(order['amount'])}x {order['item_name']} — delivery failed; still queued")
    return done, failed


class CartView(discord.ui.View):
    def __init__(self, cog: "EconomyCog", inter: discord.Interaction, item, balance: int):
        super().__init__(timeout=180)
        self.cog, self.owner_id = cog, inter.user.id
        self.guild_id, self.item = inter.guild.id, dict(item)
        self.quantity = 1
        self.balance_before = balance
        self.currency = "Coins"
        self.message_interaction = inter

    async def interaction_check(self, inter: discord.Interaction) -> bool:
        if inter.user.id != self.owner_id:
            await inter.response.send_message("This cart belongs to another player.", ephemeral=True)
            return False
        return True

    def make_embed(self):
        total_units = int(self.item["amount"]) * self.quantity
        total_cost = int(self.item["price"]) * self.quantity
        e = _embed("Purchase Review", "Adjust your quantity, remove the item, or confirm when ready.")
        e.add_field(name="Item", value=f"{self.item['name']} (`{self.item['shortname']}`)", inline=False)
        e.add_field(name="Quantity", value=f"{self.quantity} order(s) · {total_units} item(s)", inline=True)
        e.add_field(name="Unit Price", value=f"{int(self.item['price']):,} {self.currency}", inline=True)
        e.add_field(name="Total", value=f"**{total_cost:,} {self.currency}**", inline=True)
        e.add_field(name="Balance", value=f"{self.balance_before:,} {self.currency} → {self.balance_before-total_cost:,} {self.currency}", inline=False)
        return e

    async def _refresh(self, inter: discord.Interaction):
        self.remove.disabled = self.quantity <= 1
        self.confirm.disabled = self.balance_before < int(self.item["price"]) * self.quantity
        await inter.response.edit_message(embed=self.make_embed(), view=self)

    @discord.ui.button(label="−", style=discord.ButtonStyle.secondary, row=0)
    async def decrease(self, inter: discord.Interaction, button: discord.ui.Button):
        self.quantity = max(1, self.quantity - 1)
        await self._refresh(inter)

    @discord.ui.button(label="+", style=discord.ButtonStyle.secondary, row=0)
    async def increase(self, inter: discord.Interaction, button: discord.ui.Button):
        if self.quantity < 100:
            self.quantity += 1
        await self._refresh(inter)

    @discord.ui.button(label="Remove Item", style=discord.ButtonStyle.danger, row=1)
    async def remove(self, inter: discord.Interaction, button: discord.ui.Button):
        self.stop()
        for child in self.children:
            child.disabled = True
        await inter.response.edit_message(embed=_embed("Cart Updated", "The item was removed. Reopen **/shop** to choose another item."), view=self)

    @discord.ui.button(label="Cancel Purchase", style=discord.ButtonStyle.secondary, row=1)
    async def cancel(self, inter: discord.Interaction, button: discord.ui.Button):
        self.stop()
        for child in self.children:
            child.disabled = True
        await inter.response.edit_message(embed=_embed("Purchase Cancelled", "No currency was deducted and no order was created."), view=self)

    @discord.ui.button(label="Confirm Purchase", style=discord.ButtonStyle.success, row=1)
    async def confirm(self, inter: discord.Interaction, button: discord.ui.Button):
        total = int(self.item["price"]) * self.quantity
        units = int(self.item["amount"]) * self.quantity
        try:
            # Debit and order creation are one SQLite transaction. A failed insert
            # cannot leave the player charged without a pending order.
            async with _connect() as db:
                await db.execute("BEGIN IMMEDIATE")
                row = await (await db.execute("SELECT balance FROM economy_balances WHERE guild_id=? AND user_id=?", (self.guild_id,self.owner_id))).fetchone()
                old = int(row["balance"]) if row else 0
                if old < total:
                    await db.rollback()
                    self.balance_before = old
                    return await inter.response.edit_message(embed=_embed("Insufficient Funds", f"Your current balance is {old:,} {self.currency}."), view=None)
                new = old-total
                await db.execute("UPDATE economy_balances SET balance=? WHERE guild_id=? AND user_id=?", (new,self.guild_id,self.owner_id))
                await db.execute("INSERT INTO pending_orders(guild_id,user_id,shortname,item_name,amount,server_name,created_at) VALUES(?,?,?,?,?,?,?)",
                                 (self.guild_id, self.owner_id, self.item["shortname"], self.item["name"], units, "", int(time.time())))
                await db.commit()
        except Exception:
            log.exception("Could not queue confirmed shop purchase")
            return await inter.response.edit_message(embed=_embed("Purchase Error", "The order could not be saved. No currency was deducted."), view=None)
        self.stop()
        for child in self.children:
            child.disabled = True
        e = _embed("Purchase Summary", "**Successful**\nYour purchase has been confirmed and added to your pending orders.")
        e.set_thumbnail(url=inter.user.display_avatar.url)
        e.add_field(name="Player", value=inter.user.mention, inline=False)
        e.add_field(name="Items", value=f"[{self.quantity}x] [{units}x {self.item['name']}]")
        e.add_field(
            name="Balance",
            value=f"Was: {old:,} {self.currency}\\nNow: {new:,} {self.currency}",
            inline=False,
        )
        e.set_footer(text="Use /take when automated delivery is supported, or contact an admin.")
        await inter.response.edit_message(embed=e, view=None)


class CategorySelect(discord.ui.Select):
    def __init__(self, categories, cog):
        self.cog = cog
        super().__init__(placeholder="Choose a shop category…", options=[discord.SelectOption(label=r["name"][:100], value=str(r["id"])) for r in categories[:25]])

    async def callback(self, inter: discord.Interaction):
        gid = inter.guild.id
        cat_id = int(self.values[0])
        items = await _all("SELECT * FROM shop_items WHERE guild_id=? AND category_id=? ORDER BY price", (gid, cat_id))
        if not items:
            return await inter.response.edit_message(embed=_embed("Shop", "This category has no items yet."), view=None)
        view = ItemSelectView(self.cog, items)
        e = _embed("Shop Items", "Choose an item to review its purchase.")
        for item in items[:20]:
            e.add_field(name=item["name"], value=f"{int(item['price']):,} {await _currency(gid)} · {int(item['amount'])}x", inline=True)
        await inter.response.edit_message(embed=e, view=view)


class CategoryView(discord.ui.View):
    def __init__(self, categories, cog):
        super().__init__(timeout=180)
        if categories:
            self.add_item(CategorySelect(categories, cog))


class ItemSelectView(discord.ui.View):
    def __init__(self, cog, items):
        super().__init__(timeout=180)
        self.cog = cog
        self.items = {str(r["id"]): dict(r) for r in items[:25]}
        self.add_item(discord.ui.Select(placeholder="Select an item…", options=[discord.SelectOption(label=r["name"][:100], value=str(r["id"]), description=f"{int(r['price']):,} coins") for r in items[:25]]))
        self.children[0].callback = self.choose

    async def choose(self, inter: discord.Interaction):
        if not inter.guild:
            return await inter.response.send_message("Server only.", ephemeral=True)
        item = self.items.get(self.children[0].values[0])
        if not item:
            return await inter.response.send_message("Item not found.", ephemeral=True)
        balance = await _balance(inter.guild.id, inter.user.id)
        view = CartView(self.cog, inter, item, balance)
        view.currency = await _currency(inter.guild.id)
        view.confirm.disabled = balance < int(item["price"])
        await inter.response.send_message(embed=view.make_embed(), view=view, ephemeral=True)


class ServerSelect(discord.ui.Select):
    def __init__(self, servers, callback):
        self.callback_fn = callback
        super().__init__(placeholder="Choose the server you are currently playing on…", options=[discord.SelectOption(label=s["name"][:100], value=s["name"]) for s in servers[:25]])

    async def callback(self, inter: discord.Interaction):
        await self.callback_fn(inter, self.values[0])


class ServerSelectView(discord.ui.View):
    def __init__(self, servers, callback):
        super().__init__(timeout=90)
        self.add_item(ServerSelect(servers, callback))


class LeaderboardView(discord.ui.View):
    def __init__(self, entries, guild, title, currency):
        super().__init__(timeout=120)
        self.entries, self.guild, self.title, self.currency = entries, guild, title, currency
        self.page = 0
        self.pages = max(1, (len(entries) + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)
        self._sync()

    def _sync(self):
        self.prev.disabled = self.page == 0
        self.next.disabled = self.page >= self.pages - 1

    def embed(self):
        e = _embed(self.title, f"Page {self.page+1}/{self.pages}")
        medals = {1: "🥇", 2: "🥈", 3: "🥉"}
        start = self.page * ITEMS_PER_PAGE
        lines = []
        for rank, row in enumerate(self.entries[start:start+ITEMS_PER_PAGE], start+1):
            member = self.guild.get_member(int(row["user_id"]))
            name = member.display_name if member else f"User {row['user_id']}"
            lines.append(f"{medals.get(rank, f'**{rank}.**')} {name} — **{int(row['balance']):,} {self.currency}**")
        e.description = "\n".join(lines) or "No balances yet."
        return e

    @discord.ui.button(label="Previous", style=discord.ButtonStyle.secondary)
    async def prev(self, inter: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page-1); self._sync()
        await inter.response.edit_message(embed=self.embed(), view=self)

    @discord.ui.button(label="Next", style=discord.ButtonStyle.secondary)
    async def next(self, inter: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.pages-1, self.page+1); self._sync()
        await inter.response.edit_message(embed=self.embed(), view=self)


class EconomyCog(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def cog_load(self):
        await _init_db()

    @app_commands.command(name="balance", description="Check your balance or another player's balance")
    async def balance(self, inter: discord.Interaction, user: Optional[discord.Member] = None):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        target = user or inter.user; curr = await _currency(inter.guild.id)
        bal = await _balance(inter.guild.id, target.id)
        e = _embed(f"Balance — {target.display_name}", f"**{bal:,} {curr}**")
        e.set_thumbnail(url=target.display_avatar.url)
        await inter.response.send_message(embed=e)

    @app_commands.command(name="top", description="View the server economy leaderboard")
    async def top(self, inter: discord.Interaction):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        rows = await _all("SELECT user_id,balance FROM economy_balances WHERE guild_id=? AND balance>0 ORDER BY balance DESC", (inter.guild.id,))
        if not rows: return await inter.response.send_message(embed=_embed("Top Balances", "No balances yet."), ephemeral=True)
        title = await _setting(inter.guild.id, "leaderboard_title", "Top Balances")
        view = LeaderboardView(rows, inter.guild, title, await _currency(inter.guild.id))
        await inter.response.send_message(embed=view.embed(), view=view)

    @app_commands.command(name="daily", description="Claim your daily currency reward")
    async def daily(self, inter: discord.Interaction):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        gid, uid, now = inter.guild.id, inter.user.id, int(time.time())
        if not await _linked(gid, uid): return await inter.response.send_message("Link your gamertag first with **/link**.", ephemeral=True)
        amount = await _daily_amount(gid); curr = await _currency(gid)
        async with _connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute("SELECT last_claim FROM economy_daily WHERE guild_id=? AND user_id=?", (gid, uid))).fetchone()
            last = int(row["last_claim"]) if row else 0
            if now-last < 86400:
                await db.rollback()
                remain = 86400-(now-last); h, rem = divmod(remain, 3600)
                return await inter.response.send_message(f"You already claimed daily. Come back in **{h}h {rem//60}m**.", ephemeral=True)
            await db.execute("INSERT INTO economy_daily(guild_id,user_id,last_claim) VALUES(?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET last_claim=excluded.last_claim", (gid,uid,now))
            await db.execute("INSERT INTO economy_balances(guild_id,user_id,balance) VALUES(?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET balance=balance+excluded.balance", (gid,uid,amount))
            await db.commit()
        bal = await _balance(gid,uid)
        await inter.response.send_message(embed=_embed("Daily Reward", f"You received **{amount:,} {curr}**.\nNew balance: **{bal:,} {curr}**"))

    @app_commands.command(name="transfer", description="Send currency to another player")
    async def transfer(self, inter: discord.Interaction, user: discord.Member, amount: app_commands.Range[int, 1, 1000000000]):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        gid, uid = inter.guild.id, inter.user.id
        if user.bot or user.id == uid: return await inter.response.send_message("Choose another human member.", ephemeral=True)
        if not await _linked(gid, uid): return await inter.response.send_message("Link your gamertag first with **/link**.", ephemeral=True)
        curr = await _currency(gid)
        async with _connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute("SELECT balance FROM economy_balances WHERE guild_id=? AND user_id=?", (gid,uid))).fetchone()
            bal = int(row["balance"]) if row else 0
            if bal < amount:
                await db.rollback(); return await inter.response.send_message(f"You only have **{bal:,} {curr}**.", ephemeral=True)
            await db.execute("UPDATE economy_balances SET balance=balance-? WHERE guild_id=? AND user_id=?", (amount,gid,uid))
            await db.execute("INSERT INTO economy_balances(guild_id,user_id,balance) VALUES(?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET balance=balance+excluded.balance", (gid,user.id,amount))
            await db.commit()
        await inter.response.send_message(embed=_embed("Transfer Complete", f"Sent **{amount:,} {curr}** to {user.mention}. Your balance: **{bal-amount:,} {curr}**"))

    @app_commands.command(name="shop", description="Browse the shop and review a purchase before confirming")
    async def shop(self, inter: discord.Interaction):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        if not await _linked(inter.guild.id, inter.user.id): return await inter.response.send_message("Link your gamertag first with **/link**.", ephemeral=True)
        cats = await _all("SELECT * FROM shop_categories WHERE guild_id=? ORDER BY name", (inter.guild.id,))
        if not cats: return await inter.response.send_message("The shop has no categories yet. Ask an admin to use **/shop-manage category add**.", ephemeral=True)
        e = _embed("Vandal Shop", f"Balance: **{await _balance(inter.guild.id,inter.user.id):,} {await _currency(inter.guild.id)}**\nSelect a category.")
        for cat in cats[:20]:
            count = await _one("SELECT COUNT(*) AS n FROM shop_items WHERE category_id=?", (cat["id"],))
            e.add_field(name=cat["name"], value=f"{int(count['n'])} item(s)", inline=True)
        await inter.response.send_message(embed=e, view=CategoryView(cats,self), ephemeral=True)

    @app_commands.command(name="take", description="Deliver your confirmed pending shop orders")
    async def take(self, inter: discord.Interaction):
        if not inter.guild: return await inter.response.send_message("Server only.", ephemeral=True)
        gid, uid = inter.guild.id, inter.user.id
        if not await _linked(gid,uid): return await inter.response.send_message("Link your gamertag first with **/link**.", ephemeral=True)
        gamertag = await _gamertag(gid,uid)
        if not gamertag: return await inter.response.send_message("I couldn't find your linked gamertag. Please relink using **/link**.", ephemeral=True)
        orders = await _all("SELECT DISTINCT server_name FROM pending_orders WHERE guild_id=? AND user_id=?", (gid,uid))
        if not orders: return await inter.response.send_message("You have no pending shop orders.", ephemeral=True)
        servers = await _servers(gid)
        if not servers: return await inter.response.send_message("No game servers are registered. Your orders remain saved.", ephemeral=True)
        async def deliver_for(sel_inter, server_name):
            # Orders purchased before a server was selected are assigned on /take.
            async with _connect() as db:
                await db.execute("UPDATE pending_orders SET server_name=? WHERE guild_id=? AND user_id=? AND server_name=''", (server_name,gid,uid)); await db.commit()
            done, failed = await _deliver(self.bot,gid,uid,server_name,gamertag)
            desc = ("**Delivered**\n"+"\n".join(done) if done else "")
            if failed: desc += ("\n\n" if desc else "")+"**Still pending**\n"+"\n".join(failed)
            await sel_inter.response.edit_message(embed=_embed("Shop Delivery", desc or "No matching orders for this server."), view=None)
        if len(servers)==1:
            server_name = str(servers[0]["name"])
            async with _connect() as db:
                await db.execute("UPDATE pending_orders SET server_name=? WHERE guild_id=? AND user_id=? AND server_name=''", (server_name,gid,uid))
                await db.commit()
            await inter.response.defer(ephemeral=True)
            done, failed = await _deliver(self.bot,gid,uid,server_name,gamertag)
            desc = ("**Delivered**\n"+"\n".join(done) if done else "")
            if failed: desc += ("\n\n" if desc else "")+"**Still pending**\n"+"\n".join(failed)
            await inter.followup.send(embed=_embed("Shop Delivery", desc or "No matching orders for this server."), ephemeral=True)
        else:
            await inter.response.send_message(embed=_embed("Choose Server", "Select the server you are currently playing on."), view=ServerSelectView(servers,deliver_for), ephemeral=True)

    # Admin economy controls — retain the original Vandal command names.
    currency_group = app_commands.Group(name="currency", description="Manage player currency")

    @currency_group.command(name="add", description="Add currency to a player (admin role / administrator)")
    async def currency_add(self, inter: discord.Interaction, user: discord.Member, amount: app_commands.Range[int,1,1000000000]):
        if not inter.guild or not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.", ephemeral=True)
        _,new = await _change_balance(inter.guild.id,user.id,amount)
        await inter.response.send_message(embed=_embed("Currency Added", f"Added **{amount:,} {await _currency(inter.guild.id)}** to {user.mention}. Balance: **{new:,}**"), ephemeral=True)

    @currency_group.command(name="add-all", description="Add currency to every non-bot member (admin role / administrator)")
    async def currency_add_all(self, inter: discord.Interaction, amount: app_commands.Range[int,1,1000000000]):
        if not inter.guild or not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.", ephemeral=True)
        members=[m for m in inter.guild.members if not m.bot]
        await inter.response.defer(ephemeral=True)
        async with _connect() as db:
            await db.executemany("INSERT INTO economy_balances(guild_id,user_id,balance) VALUES(?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET balance=balance+excluded.balance", [(inter.guild.id,m.id,amount) for m in members]); await db.commit()
        await inter.followup.send(embed=_embed("Currency Added", f"Added **{amount:,} {await _currency(inter.guild.id)}** to **{len(members)}** members."), ephemeral=True)

    @app_commands.command(name="give", description="Give currency to a player (admin role / administrator)")
    async def give(self, inter: discord.Interaction, user: discord.Member, amount: app_commands.Range[int,1,1000000000]):
        if not inter.guild or not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.", ephemeral=True)
        _,new=await _change_balance(inter.guild.id,user.id,amount)
        await inter.response.send_message(embed=_embed("Currency Given", f"Gave **{amount:,} {await _currency(inter.guild.id)}** to {user.mention}. New balance: **{new:,}**"), ephemeral=True)

    @app_commands.command(name="give-all", description="Give currency to all non-bot members (admin role / administrator)")
    async def give_all(self, inter: discord.Interaction, amount: app_commands.Range[int,1,1000000000]):
        if not inter.guild or not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.", ephemeral=True)
        members=[m for m in inter.guild.members if not m.bot]
        await inter.response.defer(ephemeral=True)
        async with _connect() as db:
            await db.executemany("INSERT INTO economy_balances(guild_id,user_id,balance) VALUES(?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET balance=balance+excluded.balance", [(inter.guild.id,m.id,amount) for m in members]); await db.commit()
        await inter.followup.send(embed=_embed("Currency Given", f"Gave **{amount:,} {await _currency(inter.guild.id)}** to **{len(members)}** members."), ephemeral=True)

    eco_set = app_commands.Group(name="eco-set", description="Configure the economy (administrator only)")

    @eco_set.command(name="currency-name", description="Set the currency display name")
    async def set_currency_name(self, inter: discord.Interaction, name: app_commands.Range[str,1,24]):
        if not inter.guild or not inter.user.guild_permissions.administrator: return await inter.response.send_message("Administrator permission required.", ephemeral=True)
        await _set_setting(inter.guild.id,"currency_name",name.strip())
        await inter.response.send_message(f"Currency name updated to **{name.strip()}**.", ephemeral=True)

    @eco_set.command(name="daily-amount", description="Set the daily reward amount")
    async def set_daily_amount(self, inter: discord.Interaction, amount: app_commands.Range[int,1,1000000000]):
        if not inter.guild or not inter.user.guild_permissions.administrator: return await inter.response.send_message("Administrator permission required.", ephemeral=True)
        await _set_setting(inter.guild.id,"daily_amount",str(amount))
        await inter.response.send_message(f"Daily reward set to **{amount:,} {await _currency(inter.guild.id)}**.", ephemeral=True)

    @eco_set.command(name="admin-role", description="Set the role allowed to manage the economy and shop")
    async def set_admin_role(self, inter: discord.Interaction, role: discord.Role):
        if not inter.guild or not inter.user.guild_permissions.administrator: return await inter.response.send_message("Administrator permission required.", ephemeral=True)
        await _set_setting(inter.guild.id, "admin_role", str(role.id))
        await inter.response.send_message(f"{role.mention} can now manage the economy and shop.", ephemeral=True)

    shop_manage = app_commands.Group(name="shop-manage", description="Administer the Vandal shop")
    category_group = app_commands.Group(name="category", description="Manage shop categories", parent=shop_manage)
    item_group = app_commands.Group(name="item", description="Manage safe shop items", parent=shop_manage)

    @category_group.command(name="add", description="Create a shop category")
    async def category_add(self, inter: discord.Interaction, name: app_commands.Range[str,1,50]):
        if not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.", ephemeral=True)
        try:
            async with _connect() as db:
                await db.execute("INSERT INTO shop_categories(guild_id,name) VALUES(?,?)",(inter.guild.id,name.strip())); await db.commit()
        except aiosqlite.IntegrityError:
            return await inter.response.send_message("That category already exists.",ephemeral=True)
        await inter.response.send_message(f"Created shop category **{name.strip()}**.",ephemeral=True)

    @category_group.command(name="remove", description="Remove a category and its shop entries")
    async def category_remove(self, inter: discord.Interaction, name: str):
        if not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.",ephemeral=True)
        row=await _one("SELECT id FROM shop_categories WHERE guild_id=? AND name=?",(inter.guild.id,name))
        if not row: return await inter.response.send_message("Category not found.",ephemeral=True)
        async with _connect() as db:
            await db.execute("DELETE FROM shop_items WHERE category_id=?",(row["id"],)); await db.execute("DELETE FROM shop_categories WHERE id=?",(row["id"],)); await db.commit()
        await inter.response.send_message(f"Removed category **{name}** and its items.",ephemeral=True)

    @item_group.command(name="add", description="Add a permitted non-combat item to a category")
    async def item_add(self, inter: discord.Interaction, category: str, name: str, shortname: str, price: app_commands.Range[int,1,1000000000], amount: app_commands.Range[int,1,10000]=1):
        if not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.",ephemeral=True)
        shortname=shortname.strip().lower()
        if shortname not in SAFE_ITEMS:
            return await inter.response.send_message("That shortname is not on the permitted non-combat item list.",ephemeral=True)
        cat=await _one("SELECT id FROM shop_categories WHERE guild_id=? AND name=?",(inter.guild.id,category))
        if not cat: return await inter.response.send_message("Category not found. Create it first.",ephemeral=True)
        async with _connect() as db:
            await db.execute("INSERT INTO shop_items(guild_id,category_id,name,shortname,price,amount) VALUES(?,?,?,?,?,?)",(inter.guild.id,cat["id"],name.strip(),shortname,price,amount)); await db.commit()
        await inter.response.send_message(f"Added **{amount}x {name}** (`{shortname}`) for **{price:,} {await _currency(inter.guild.id)}**.",ephemeral=True)

    @item_group.command(name="remove", description="Remove an item from a category")
    async def item_remove(self, inter: discord.Interaction, category: str, name: str):
        if not await _is_console(inter): return await inter.response.send_message("Admin role or administrator permission required.",ephemeral=True)
        cat=await _one("SELECT id FROM shop_categories WHERE guild_id=? AND name=?",(inter.guild.id,category))
        if not cat: return await inter.response.send_message("Category not found.",ephemeral=True)
        async with _connect() as db:
            cur=await db.execute("DELETE FROM shop_items WHERE guild_id=? AND category_id=? AND LOWER(name)=LOWER(?)",(inter.guild.id,cat["id"],name)); await db.commit()
        await inter.response.send_message("Item removed." if cur.rowcount else "Item not found.",ephemeral=True)

    @commands.Cog.listener("on_rcon_message")
    async def on_rcon_message(self, *args, **kwargs):
        await self.on_rcon_chat(*args, **kwargs)

    @commands.Cog.listener("on_game_chat")
    async def on_game_chat(self, *args, **kwargs):
        await self.on_rcon_chat(*args, **kwargs)

    @commands.Cog.listener("on_rcon_chat")
    async def on_rcon_chat(self, *args, **kwargs):
        # The old quick-chat trigger is retained, but only for orders already
        # assigned to a server and only for allow-listed non-combat items.
        try:
            text_value = " ".join(str(x) for x in args if isinstance(x,str))
            player = kwargs.get("player") or kwargs.get("gamertag") or kwargs.get("name")
            message = kwargs.get("message") or kwargs.get("msg") or text_value
            if not player and ":" in message:
                player, message = message.split(":",1); player=player.strip()
            if not player or str(message).strip().lower().replace(",", "") not in {"here take this","heretakethis"}:
                return
            row=await _one("SELECT guild_id,discord_id FROM player_links WHERE LOWER(gamer_tag)=LOWER(?) LIMIT 1",(str(player),))
            if not row: return
            gid,uid=int(row["guild_id"]),int(row["discord_id"])
            tag=await _gamertag(gid,uid)
            pending=await _all("SELECT DISTINCT server_name FROM pending_orders WHERE guild_id=? AND user_id=? AND server_name<>''",(gid,uid))
            for order_server in pending:
                done,failed=await _deliver(self.bot,gid,uid,str(order_server["server_name"]),tag)
                if done:
                    guild=self.bot.get_guild(gid); member=guild.get_member(uid) if guild else None
                    if member:
                        try: await member.send(embed=_embed("Shop Orders Delivered","\n".join(done)))
                        except discord.Forbidden: pass
        except Exception:
            log.exception("Quick-chat delivery handler failed")


async def setup(bot: commands.Bot):
    await bot.add_cog(EconomyCog(bot))
