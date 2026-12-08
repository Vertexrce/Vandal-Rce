from __future__ import annotations
import logging
import time
from contextlib import asynccontextmanager
from typing import Optional
import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands
from db import DB_PATH
log = logging.getLogger('Economy')
COLOR = 13391104
ITEMS = {'wood': 'Wood', 'stones': 'Stone', 'metal.fragments': 'Metal Fragments', 'metal.ore': 'Metal Ore', 'metal.refined': 'High Quality Metal', 'charcoal': 'Charcoal', 'cloth': 'Cloth', 'leather': 'Leather', 'fat.animal': 'Animal Fat', 'scrap': 'Scrap', 'lowgradefuel': 'Low Grade Fuel', 'rope': 'Rope', 'sewingkit': 'Sewing Kit', 'gears': 'Gears', 'metalpipe': 'Metal Pipe', 'metalblade': 'Metal Blade', 'can.tuna': 'Canned Tuna', 'can.beans': 'Canned Beans', 'water.jug': 'Water Jug', 'water.purified': 'Purified Water', 'chicken.cooked': 'Cooked Chicken', 'food.apple': 'Apple', 'corn': 'Corn', 'mushroom': 'Mushroom', 'blueberries': 'Blueberries', 'granolabar': 'Granola Bar', 'sleepingbag': 'Sleeping Bag', 'campfire': 'Camp Fire', 'lantern': 'Lantern', 'map': 'Map', 'torch': 'Torch', 'flashlight.held': 'Flashlight', 'binoculars': 'Binoculars', 'fishing.rod': 'Fishing Rod', 'hoodie': 'Hoodie', 'pants': 'Pants', 'boots.project': 'Boots', 'jacket': 'Jacket', 'hat.boonie': 'Boonie Hat', 'hat.cap': 'Baseball Cap', 'burlap.shirt': 'Burlap Shirt', 'burlap.trousers': 'Burlap Trousers'}

def emb(title: str, description: str='') -> discord.Embed:
    return discord.Embed(title=title, description=description, color=COLOR, timestamp=discord.utils.utcnow())

@asynccontextmanager
async def db_connect():
    """Yield one started aiosqlite connection and always close it safely.

    Do not await the returned connection a second time: aiosqlite starts its
    worker thread on the first await, and re-awaiting it raises
    RuntimeError("threads can only be started once").
    """
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    try:
        await db.execute('PRAGMA foreign_keys=ON')
        yield db
    finally:
        await db.close()

async def one(sql, params=()):
    async with db_connect() as db:
        cur = await db.execute(sql, params)
        return await cur.fetchone()

async def all_(sql, params=()):
    async with db_connect() as db:
        cur = await db.execute(sql, params)
        return await cur.fetchall()

async def init_db():
    async with db_connect() as db:
        await db.executescript("\n        CREATE TABLE IF NOT EXISTS economy_server_balances(\n            guild_id INTEGER NOT NULL, server_id TEXT NOT NULL, user_id INTEGER NOT NULL,\n            balance INTEGER NOT NULL DEFAULT 0 CHECK(balance >= 0),\n            PRIMARY KEY(guild_id, server_id, user_id));\n        CREATE TABLE IF NOT EXISTS economy_server_daily(\n            guild_id INTEGER NOT NULL, server_id TEXT NOT NULL, user_id INTEGER NOT NULL,\n            last_claim INTEGER NOT NULL DEFAULT 0,\n            PRIMARY KEY(guild_id, server_id, user_id));\n        CREATE TABLE IF NOT EXISTS economy_server_settings(\n            guild_id INTEGER NOT NULL, server_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,\n            PRIMARY KEY(guild_id, server_id, key));\n        CREATE TABLE IF NOT EXISTS eco_admin_roles(\n            guild_id INTEGER PRIMARY KEY, role_id INTEGER NOT NULL);\n        CREATE TABLE IF NOT EXISTS eco_categories(\n            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL, server_id TEXT NOT NULL,\n            name TEXT NOT NULL, parent_id INTEGER, UNIQUE(guild_id,server_id,name));\n        CREATE TABLE IF NOT EXISTS eco_products(\n            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL, server_id TEXT NOT NULL,\n            category_id INTEGER NOT NULL, name TEXT NOT NULL, shortname TEXT NOT NULL,\n            price INTEGER NOT NULL, quantity INTEGER NOT NULL DEFAULT 1, product_type TEXT NOT NULL DEFAULT 'item');\n        CREATE TABLE IF NOT EXISTS eco_orders(\n            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL, server_id TEXT NOT NULL,\n            user_id INTEGER NOT NULL, product_type TEXT NOT NULL, product_name TEXT NOT NULL,\n            shortname TEXT NOT NULL, amount INTEGER NOT NULL, created_at INTEGER NOT NULL);\n        CREATE TABLE IF NOT EXISTS eco_daily_claims(\n            guild_id INTEGER NOT NULL, server_id TEXT NOT NULL, user_id INTEGER NOT NULL,\n            last_claim INTEGER NOT NULL, PRIMARY KEY(guild_id,server_id,user_id));\n        CREATE TABLE IF NOT EXISTS eco_nuke_drops(\n            id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL, server_id TEXT NOT NULL,\n            channel_id INTEGER NOT NULL, amount INTEGER NOT NULL, claimed_by INTEGER, created_at INTEGER NOT NULL);\n        ")
        await db.commit()

async def server_rows(guild_id: int):
    try:
        return await all_('SELECT server_id,name FROM game_servers WHERE guild_id=? ORDER BY name', (guild_id,))
    except Exception:
        return []

async def server_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    rows = await server_rows(inter.guild.id)
    return [app_commands.Choice(name=str(r['name'])[:100], value=str(r['server_id'])) for r in rows if current.lower() in str(r['name']).lower()][:25]

async def category_autocomplete(inter: discord.Interaction, current: str):
    if not inter.guild:
        return []
    sid = getattr(inter.namespace, 'server', None)
    if not sid:
        sid = getattr(inter.namespace, 'from_server', None)
    if not sid:
        return []
    rows = await all_('SELECT name FROM eco_categories WHERE guild_id=? AND server_id=? ORDER BY name', (inter.guild.id, sid))
    return [app_commands.Choice(name=str(r['name'])[:100], value=str(r['name'])) for r in rows if current.lower() in str(r['name']).lower()][:25]

ITEM_TYPES = {
    'Resources': {'wood', 'stones', 'metal.fragments', 'metal.ore', 'metal.refined', 'charcoal', 'cloth', 'leather', 'fat.animal', 'scrap', 'lowgradefuel'},
    'Components': {'rope', 'sewingkit', 'gears', 'metalpipe', 'metalblade'},
    'Food & Drink': {'can.tuna', 'can.beans', 'water.jug', 'water.purified', 'chicken.cooked', 'food.apple', 'corn', 'mushroom', 'blueberries', 'granolabar'},
    'Clothing & Armor': {'hoodie', 'pants', 'boots.project', 'jacket', 'hat.boonie', 'hat.cap', 'burlap.shirt', 'burlap.trousers'},
    'Tools & Misc': {'sleepingbag', 'campfire', 'lantern', 'map', 'torch', 'flashlight.held', 'binoculars', 'fishing.rod'},
    'Weapons': set(),
    'Ammunition': set(),
    'Attachments': set(),
    'Medical': set(),
    'Building': set(),
    'Other': set(),
}

async def item_shortname_autocomplete(inter: discord.Interaction, current: str):
    selected_type = getattr(inter.namespace, 'item_type', None)
    selected_type = selected_type.value if isinstance(selected_type, app_commands.Choice) else selected_type
    allowed = ITEM_TYPES.get(selected_type, set()) if selected_type else set(ITEMS)
    matches = [(short, name) for short, name in ITEMS.items() if short in allowed and (current.lower() in short.lower() or current.lower() in name.lower())]
    return [app_commands.Choice(name=f'{name} ({short})'[:100], value=short) for short, name in matches[:25]]

async def server_name(gid: int, sid: str) -> str:
    row = await one('SELECT name FROM game_servers WHERE guild_id=? AND server_id=?', (gid, sid))
    return str(row['name']) if row else 'Unknown server'

async def get_balance(gid: int, sid: str, uid: int) -> int:
    row = await one('SELECT balance FROM economy_server_balances WHERE guild_id=? AND server_id=? AND user_id=?', (gid, sid, uid))
    return int(row['balance']) if row else 0

async def change_balance(gid: int, sid: str, uid: int, delta: int):
    async with db_connect() as db:
        await db.execute('BEGIN IMMEDIATE')
        row = await (await db.execute('SELECT balance FROM economy_server_balances WHERE guild_id=? AND server_id=? AND user_id=?', (gid, sid, uid))).fetchone()
        old = int(row['balance']) if row else 0
        new = old + int(delta)
        if new < 0:
            await db.rollback()
            raise ValueError('insufficient_funds')
        await db.execute('INSERT INTO economy_server_balances(guild_id,server_id,user_id,balance) VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,user_id) DO UPDATE SET balance=excluded.balance', (gid, sid, uid, new))
        await db.commit()
        return (old, new)

async def currency(gid: int, sid: str) -> str:
    row = await one("SELECT value FROM economy_server_settings WHERE guild_id=? AND server_id=? AND key='currency_name'", (gid, sid))
    return str(row['value']) if row else 'Points'

async def admin_allowed(inter: discord.Interaction) -> bool:
    if not inter.guild or not isinstance(inter.user, discord.Member):
        return False
    if inter.user.guild_permissions.administrator:
        return True
    row = await one('SELECT role_id FROM eco_admin_roles WHERE guild_id=?', (inter.guild.id,))
    return bool(row and any((role.id == int(row['role_id']) for role in inter.user.roles)))

async def linked_gamertag(gid: int, sid: str, uid: int) -> Optional[str]:
    try:
        row = await one('SELECT gamer_tag AS tag FROM player_links WHERE guild_id=? AND server_id=? AND discord_id=? LIMIT 1', (gid, sid, uid))
        if row and row['tag']:
            return str(row['tag'])
    except Exception:
        pass
    for table, user_col, tag_col in (('linked_users', 'discord_id', 'gamertag'),):
        try:
            row = await one(f'SELECT {tag_col} AS tag FROM {table} WHERE guild_id=? AND {user_col}=? LIMIT 1', (gid, uid))
            if row and row['tag']:
                return str(row['tag'])
        except Exception:
            continue
    return None

async def deliver_item(bot: commands.Bot, gid: int, sid: str, uid: int, order_id: int):
    order = await one('SELECT * FROM eco_orders WHERE id=? AND guild_id=? AND server_id=? AND user_id=?', (order_id, gid, sid, uid))
    if not order:
        return (False, 'That pending order could not be found.')
    if order['product_type'] == 'kit':
        kit_name = str(order['product_name'])
        tag = await linked_gamertag(gid, sid, uid)
        if not tag:
            return (False, 'Link your in-game name for this server first. Your purchase remains pending.')
        from helpers.rcon import get_rcon_connection
        rcon = await get_rcon_connection(gid, sid)
        if not rcon:
            return (False, 'No compatible command connection is available. Your kit order remains pending.')
        try:
            await rcon.send_command(f'kit givetoplayer "{kit_name}" "{tag}"', timeout=10.0)
            async with db_connect() as db:
                await db.execute('DELETE FROM eco_orders WHERE id=?', (order_id,))
                await db.commit()
            return (True, f'Delivered kit **{kit_name}** to **{tag}**.')
        except Exception as exc:
            log.warning('Kit shop delivery failed (%s): %s', order_id, exc)
            return (False, 'Kit delivery failed; the order is still pending.')
    tag = await linked_gamertag(gid, sid, uid)
    if not tag:
        return (False, 'Link your in-game name first with /link. Your purchase remains pending.')
    from helpers.rcon import get_rcon_connection
    rcon = await get_rcon_connection(gid, sid)
    if not rcon:
        return (False, 'No compatible command connection is available for this server. Your purchase remains pending.')
    try:
        await rcon.send_command(f"inventory.giveto {tag} {order['shortname']} {int(order['amount'])}", timeout=8.0)
        async with db_connect() as db:
            await db.execute('DELETE FROM eco_orders WHERE id=?', (order_id,))
            await db.commit()
        return (True, f"Delivered **{int(order['amount'])}x {order['product_name']}** to **{tag}**.")
    except Exception as exc:
        log.warning('Item delivery failed (%s): %s', order_id, exc)
        return (False, 'Delivery failed; the order is still pending.')

class DeliverNowView(discord.ui.View):

    def __init__(self, cog, gid, sid, uid, order_id):
        super().__init__(timeout=300)
        self.cog, self.gid, self.sid, self.uid, self.order_id = (cog, gid, sid, uid, order_id)

    @discord.ui.button(label='Deliver Now', style=discord.ButtonStyle.success, emoji='📦')
    async def deliver(self, inter: discord.Interaction, button: discord.ui.Button):
        if inter.user.id != self.uid:
            return await inter.response.send_message('This purchase belongs to another player.')
        await inter.response.defer()
        ok, message = await deliver_item(self.cog.bot, self.gid, self.sid, self.uid, self.order_id)
        await inter.followup.send(message)
        if ok:
            for child in self.children:
                child.disabled = True
            try:
                await inter.message.edit(view=self)
            except discord.HTTPException:
                pass

class CartView(discord.ui.View):

    BASKET_IMAGE = 'https://media.discordapp.net/ephemeral-attachments/1559810893561331732/1579721861577572432/basket.webp?ex=6b18de21&is=6b178ca1&hm=8c72b569fa03990778769822bb056d246288a727214a2b3d11f6fd56d3945460&format=webp&width=128&height=128'

    def __init__(self, cog, inter, server_id, product):
        super().__init__(timeout=240)
        self.cog, self.gid, self.sid, self.uid = (cog, inter.guild.id, server_id, inter.user.id)
        self.display_name = inter.user.display_name
        self.product = dict(product)
        self.quantity = 1
        self.currency_name = 'BASKET'

        remove_select = discord.ui.Select(
            placeholder='Select an item to remove',
            min_values=1, max_values=1, row=0,
            options=[discord.SelectOption(label=str(self.product['name'])[:100], value='remove')]
        )
        remove_select.callback = self.remove_selected
        self.remove_select = remove_select
        self.add_item(remove_select)

        quantity_options = [
            discord.SelectOption(label=f'{n}x', value=str(n), default=(n == self.quantity))
            for n in range(1, 26)
        ]
        quantity_select = discord.ui.Select(
            placeholder='Select an item to adjust quantity',
            min_values=1, max_values=1, row=1, options=quantity_options
        )
        quantity_select.callback = self.quantity_selected
        self.quantity_select = quantity_select
        self.add_item(quantity_select)

    async def interaction_check(self, inter):
        if inter.user.id != self.uid:
            await inter.response.send_message('This basket belongs to another player.')
            return False
        return True

    async def embed(self):
        balance = await get_balance(self.gid, self.sid, self.uid)
        total = int(self.product['price']) * self.quantity
        item_count = int(self.product['quantity']) * self.quantity
        e = emb(f"<@{self.uid}> 🔗's Basket")
        e.description = (
            f'**{self.quantity}x ({item_count}x {self.product["shortname"]})**\n\n'
            f'**START BALANCE: {balance:,} {self.currency_name}**\n'
            f'**BASKET COST: {total:,}**\n'
            f'**AFTER BALANCE: {balance - total:,}**'
        )
        e.set_thumbnail(url=self.BASKET_IMAGE)
        return e

    async def refresh(self, inter):
        bal = await get_balance(self.gid, self.sid, self.uid)
        total = int(self.product['price']) * self.quantity
        self.confirm.disabled = bal < total
        self.quantity_select.options = [
            discord.SelectOption(label=f'{n}x', value=str(n), default=(n == self.quantity))
            for n in range(1, 26)
        ]
        await inter.response.edit_message(embed=await self.embed(), view=self)

    async def remove_selected(self, inter):
        self.stop()
        await inter.response.edit_message(embed=emb('Basket', 'Your basket is empty.'), view=None)

    async def quantity_selected(self, inter):
        self.quantity = int(self.quantity_select.values[0])
        await self.refresh(inter)

    @discord.ui.button(label='Cancel Purchase', style=discord.ButtonStyle.secondary, row=2)
    async def cancel(self, inter, button):
        self.stop()
        await inter.response.edit_message(embed=emb('Purchase Cancelled', 'No points were deducted.'), view=None)

    @discord.ui.button(label='Confirm Purchase', style=discord.ButtonStyle.success, row=2)
    async def confirm(self, inter, button):
        await inter.response.defer()
        total = int(self.product['price']) * self.quantity
        amount = int(self.product['quantity']) * self.quantity
        try:
            async with db_connect() as db:
                await db.execute('BEGIN IMMEDIATE')
                row = await (await db.execute('SELECT balance FROM economy_server_balances WHERE guild_id=? AND server_id=? AND user_id=?', (self.gid, self.sid, self.uid))).fetchone()
                old = int(row['balance']) if row else 0
                if old < total:
                    await db.rollback()
                    return await inter.followup.send("You don't have enough points.")
                new = old - total
                await db.execute('UPDATE economy_server_balances SET balance=? WHERE guild_id=? AND server_id=? AND user_id=?', (new, self.gid, self.sid, self.uid))
                cur = await db.execute('INSERT INTO eco_orders(guild_id,server_id,user_id,product_type,product_name,shortname,amount,created_at) VALUES(?,?,?,?,?,?,?,?)', (self.gid, self.sid, self.uid, self.product['product_type'], self.product['name'], self.product['shortname'], amount, int(time.time())))
                await db.commit()
        except Exception:
            log.exception('Shop purchase transaction failed')
            return await inter.followup.send('Purchase could not be saved. No points were deducted.')
        self.stop()
        summary = emb('Purchase Summary', f'✅ **Purchase Successful**\n**{self.quantity}x ({amount}x {self.product["shortname"]})**')
        summary.add_field(name='Balance', value=f'{old:,} → {new:,} {self.currency_name}', inline=False)
        for child in self.children:
            child.disabled = True
        await inter.edit_original_response(embed=summary, view=None)

class CategorySelect(discord.ui.Select):

    def __init__(self, cog, gid, sid, categories):
        self.cog, self.gid, self.sid = (cog, gid, sid)
        super().__init__(placeholder='Select a category', options=[discord.SelectOption(label=str(r['name'])[:100], value=str(r['id'])) for r in categories[:25]])

    async def callback(self, inter):
        category_id = int(self.values[0])
        children = await all_('SELECT * FROM eco_categories WHERE guild_id=? AND server_id=? AND parent_id=? ORDER BY name', (self.gid, self.sid, category_id))
        products = await all_('SELECT * FROM eco_products WHERE guild_id=? AND server_id=? AND category_id=? ORDER BY name', (self.gid, self.sid, category_id))
        if children:
            view = CategoryView(self.cog, self.gid, self.sid, children, products)
            e = emb('Shop', 'Choose a subcategory or select an item in this category.')
            for r in products[:20]:
                e.add_field(name=r['name'], value=f"{int(r['price']):,} points · {int(r['quantity'])}x", inline=True)
            return await inter.response.edit_message(embed=e, view=view)
        if not products:
            return await inter.response.edit_message(embed=emb('Shop', 'This category is empty.'), view=None)
        view = ProductSelect(self.cog, self.sid, products)
        e = emb('Shop', 'Select an item to continue.')
        for r in products[:20]:
            e.add_field(name=r['name'], value=f"{int(r['price']):,} points · {int(r['quantity'])}x", inline=True)
        await inter.response.edit_message(embed=e, view=view)

class CategoryView(discord.ui.View):

    def __init__(self, cog, gid, sid, categories, products=None):
        super().__init__(timeout=180)
        self.add_item(CategorySelect(cog, gid, sid, categories))
        if products:
            product_view = ProductSelect(cog, sid, products)
            self.add_item(product_view.children[0])

class ProductSelect(discord.ui.View):

    def __init__(self, cog, sid, products):
        super().__init__(timeout=180)
        self.cog, self.sid = (cog, sid)
        self.products = {str(p['id']): dict(p) for p in products[:25]}
        select = discord.ui.Select(placeholder='Select an item', options=[discord.SelectOption(label=str(p['name'])[:100], value=str(p['id']), description=f"{int(p['price']):,} points") for p in products[:25]])
        select.callback = self.choose
        self.add_item(select)

    async def choose(self, inter):
        p = self.products.get(self.children[0].values[0])
        if not p:
            return await inter.response.send_message('Product not found.')
        view = CartView(self.cog, inter, self.sid, p)
        view.currency_name = await currency(inter.guild.id, self.sid)
        await inter.response.send_message(embed=await view.embed(), view=view)

class EconomyCog(commands.Cog):

    def __init__(self, bot):
        self.bot = bot

    async def cog_load(self):
        await init_db()

    @app_commands.command(name='balance', description='Check your points on a selected game server')
    @app_commands.describe(server='Choose the game server', target='Optional player')
    @app_commands.autocomplete(server=server_autocomplete)
    async def balance(self, inter: discord.Interaction, server: str, target: Optional[discord.Member]=None):
        if not inter.guild:
            return await inter.response.send_message('Server only.')
        member = target or inter.user
        bal = await get_balance(inter.guild.id, server, member.id)
        cur = await currency(inter.guild.id, server)
        e = emb(f'{member.display_name} — Balance', f'**{bal:,} {cur}**\nServer: **{await server_name(inter.guild.id, server)}**')
        e.set_thumbnail(url=member.display_avatar.url)
        await inter.response.send_message(embed=e)

    @app_commands.command(name='daily', description='Claim your daily points on a selected game server')
    @app_commands.describe(server='Choose the game server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def daily(self, inter: discord.Interaction, server: str):
        gid, uid = (inter.guild.id, inter.user.id)
        now = int(time.time())
        if not await linked_gamertag(gid, server, uid):
            return await inter.response.send_message('Link your in-game name with /link first.')
        async with db_connect() as db:
            await db.execute('BEGIN IMMEDIATE')
            row = await (await db.execute('SELECT last_claim FROM eco_daily_claims WHERE guild_id=? AND server_id=? AND user_id=?', (gid, server, uid))).fetchone()
            last = int(row['last_claim']) if row else 0
            if now - last < 86400:
                await db.rollback()
                rem = 86400 - (now - last)
                return await inter.response.send_message(f'Daily already claimed. Try again in {rem // 3600}h {rem % 3600 // 60}m.')
            setting = await (await db.execute("SELECT value FROM economy_server_settings WHERE guild_id=? AND server_id=? AND key='daily_amount'", (gid, server))).fetchone()
            amount = max(1, int(setting['value'])) if setting else 500
            await db.execute('INSERT INTO eco_daily_claims VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,user_id) DO UPDATE SET last_claim=excluded.last_claim', (gid, server, uid, now))
            await db.execute('INSERT INTO economy_server_balances VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,user_id) DO UPDATE SET balance=balance+excluded.balance', (gid, server, uid, amount))
            await db.commit()
        bal = await get_balance(gid, server, uid)
        cur = await currency(gid, server)
        await inter.response.send_message(embed=emb('Daily Reward', f'You received **{amount:,} {cur}** on **{await server_name(gid, server)}**.\nNew balance: **{bal:,} {cur}**'))

    @app_commands.command(name='transfer', description='Transfer points to another Discord user on a selected server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def transfer(self, inter: discord.Interaction, server: str, target: discord.Member, amount: app_commands.Range[int, 1, 1000000000]):
        if target.bot or target.id == inter.user.id:
            return await inter.response.send_message('Choose another member.')
        try:
            old, new = await change_balance(inter.guild.id, server, inter.user.id, -amount)
        except ValueError:
            return await inter.response.send_message("You don't have enough points.")
        await change_balance(inter.guild.id, server, target.id, amount)
        await inter.response.send_message(embed=emb('Transfer Complete', f'Transferred **{amount:,}** to {target.mention}.\nYour balance: **{new:,}**'))

    @app_commands.command(name='topbalances', description='Show the top point balances on a selected server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def topbalances(self, inter: discord.Interaction, server: str):
        rows = await all_('SELECT user_id,balance FROM economy_server_balances WHERE guild_id=? AND server_id=? AND balance>0 ORDER BY balance DESC LIMIT 50', (inter.guild.id, server))
        lines = []
        for i, r in enumerate(rows, 1):
            m = inter.guild.get_member(int(r['user_id']))
            lines.append(f"**{i}.** {(m.display_name if m else 'Unknown user')} — {int(r['balance']):,}")
        await inter.response.send_message(embed=emb('Top Balances — ' + await server_name(inter.guild.id, server), '\n'.join(lines) or 'No balances yet.'))

    @app_commands.command(name='add-points-player', description='Add points to a player on a selected server (admin role)')
    @app_commands.autocomplete(server=server_autocomplete)
    async def add_points_player(self, inter: discord.Interaction, server: str, target: discord.Member, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        old, new = await change_balance(inter.guild.id, server, target.id, amount)
        await inter.response.send_message(f'Added **{amount:,}** points to {target.mention}. Balance: **{new:,}** on **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='add-points-role', description='Add points to all linked players with a role')
    @app_commands.autocomplete(server=server_autocomplete)
    async def add_points_role(self, inter: discord.Interaction, server: str, role: discord.Role, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        count = 0
        for m in role.members:
            if await linked_gamertag(inter.guild.id, server, m.id):
                await change_balance(inter.guild.id, server, m.id, amount)
                count += 1
        await inter.response.send_message(f'Added **{amount:,}** points to **{count}** linked players on **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='add-points-server', description='Add points to all linked players on a selected server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def add_points_server(self, inter: discord.Interaction, server: str, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        rows = await all_('SELECT discord_id FROM player_links WHERE guild_id=? AND server_id=?', (inter.guild.id, server))
        count = 0
        for r in rows:
            await change_balance(inter.guild.id, server, int(r['discord_id']), amount)
            count += 1
        await inter.response.send_message(f'Added **{amount:,}** points to **{count}** linked players on **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='sub-points-player', description='Remove points from a player (admin role)')
    @app_commands.autocomplete(server=server_autocomplete)
    async def sub_points_player(self, inter: discord.Interaction, server: str, target: discord.Member, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        try:
            old, new = await change_balance(inter.guild.id, server, target.id, -amount)
        except ValueError:
            return await inter.response.send_message('That player does not have enough points.')
        await inter.response.send_message(f'Removed **{amount:,}** points from {target.mention}. New balance: **{new:,}**.')

    @app_commands.command(name='sub-points-server', description='Remove points from all linked players on a server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def sub_points_server(self, inter: discord.Interaction, server: str, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        rows = await all_('SELECT user_id,balance FROM economy_server_balances WHERE guild_id=? AND server_id=?', (inter.guild.id, server))
        count = 0
        async with db_connect() as db:
            await db.execute('BEGIN IMMEDIATE')
            for r in rows:
                new = max(0, int(r['balance']) - amount)
                await db.execute('UPDATE economy_server_balances SET balance=? WHERE guild_id=? AND server_id=? AND user_id=?', (new, inter.guild.id, server, int(r['user_id'])))
                count += 1
            await db.commit()
        await inter.response.send_message(f'Removed up to **{amount:,}** points from **{count}** balances on **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='swap', description='Swap points between two configured servers')
    @app_commands.autocomplete(from_server=server_autocomplete, to_server=server_autocomplete)
    async def swap(self, inter: discord.Interaction, from_server: str, to_server: str, amount: app_commands.Range[int, 1, 1000000000]):
        if from_server == to_server:
            return await inter.response.send_message('Choose two different servers.')
        try:
            await change_balance(inter.guild.id, from_server, inter.user.id, -amount)
        except ValueError:
            return await inter.response.send_message('Not enough points on the source server.')
        await change_balance(inter.guild.id, to_server, inter.user.id, amount)
        await inter.response.send_message(f'Swapped **{amount:,}** points from **{await server_name(inter.guild.id, from_server)}** to **{await server_name(inter.guild.id, to_server)}**.')

    @app_commands.command(name='whogot', description='Check which Discord user is linked to an in-game name')
    @app_commands.autocomplete(server=server_autocomplete)
    async def whogot(self, inter: discord.Interaction, server: str, ign: str):
        row = await one('SELECT discord_id FROM player_links WHERE guild_id=? AND server_id=? AND LOWER(gamer_tag)=LOWER(?) LIMIT 1', (inter.guild.id, server, ign.strip()))
        if not row:
            return await inter.response.send_message(f'No linked Discord account found for **{ign}**.')
        member = inter.guild.get_member(int(row['discord_id']))
        await inter.response.send_message(f"**{ign}** is linked to {(member.mention if member else '<@' + str(row['discord_id']) + '>')}.")

    @app_commands.command(name='admin-shop-add-category', description='Add a category to a selected server shop')
    @app_commands.autocomplete(server=server_autocomplete)
    async def admin_shop_add_category(self, inter: discord.Interaction, server: str, name: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        try:
            async with db_connect() as db:
                await db.execute('INSERT INTO eco_categories(guild_id,server_id,name) VALUES(?,?,?)', (inter.guild.id, server, name.strip()))
                await db.commit()
        except aiosqlite.IntegrityError:
            return await inter.response.send_message('That category already exists.')
        await inter.response.send_message(f'Created **{name}** on **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='admin-shop-add-subcategory', description='Create a subcategory under a shop category')
    @app_commands.autocomplete(server=server_autocomplete)
    @app_commands.autocomplete(category=category_autocomplete)
    async def admin_shop_add_subcategory(self, inter: discord.Interaction, server: str, category: str, name: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        parent = await one('SELECT id FROM eco_categories WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (inter.guild.id, server, category))
        if not parent:
            return await inter.response.send_message('Parent category not found.')
        async with db_connect() as db:
            await db.execute('INSERT INTO eco_categories(guild_id,server_id,name,parent_id) VALUES(?,?,?,?)', (inter.guild.id, server, name.strip(), parent['id']))
            await db.commit()
        await inter.response.send_message(f'Created subcategory **{name}** under **{category}**.')

    @app_commands.command(name='admin-shop-add-item', description='Add a Rust item to a selected server shop')
    @app_commands.autocomplete(server=server_autocomplete)
    @app_commands.autocomplete(category=category_autocomplete)
    @app_commands.choices(item_type=[app_commands.Choice(name=name, value=name) for name in ITEM_TYPES])
    @app_commands.autocomplete(shortname=item_shortname_autocomplete)
    async def admin_shop_add_item(self, inter: discord.Interaction, server: str, category: str, item_type: app_commands.Choice[str], name: str, shortname: str, price: app_commands.Range[int, 1, 1000000000], quantity: app_commands.Range[int, 1, 10000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        shortname = shortname.strip().lower()
        if shortname not in ITEMS:
            return await inter.response.send_message("That shortname is not in the available Rust Console Edition item catalog.")
        cat = await one('SELECT id FROM eco_categories WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (inter.guild.id, server, category))
        if not cat:
            return await inter.response.send_message('Category not found.')
        async with db_connect() as db:
            await db.execute("INSERT INTO eco_products(guild_id,server_id,category_id,name,shortname,price,quantity,product_type) VALUES(?,?,?,?,?,?,?,'item')", (inter.guild.id, server, cat['id'], name, shortname, price, quantity))
            await db.commit()
        await inter.response.send_message(f'Added **{quantity}x {name}** (`{shortname}`) for **{price:,} {await currency(inter.guild.id, server)}**.')

    @app_commands.command(name='admin-shop-add-kit', description='Add a kit already configured in Kit Manager to the shop')
    @app_commands.autocomplete(server=server_autocomplete)
    @app_commands.autocomplete(category=category_autocomplete)
    async def admin_shop_add_kit(self, inter: discord.Interaction, server: str, category: str, kit_name: str, price: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        kit = await one('SELECT kit_name FROM kit_configs WHERE guild_id=? AND server_id=? AND LOWER(kit_name)=LOWER(?)', (inter.guild.id, server, kit_name))
        if not kit:
            return await inter.response.send_message("That kit isn't configured in Kit Manager for this server. Configure it there first.")
        cat = await one('SELECT id FROM eco_categories WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (inter.guild.id, server, category))
        if not cat:
            return await inter.response.send_message('Category not found.')
        async with db_connect() as db:
            await db.execute("INSERT INTO eco_products(guild_id,server_id,category_id,name,shortname,price,quantity,product_type) VALUES(?,?,?,?,?,?,1,'kit')", (inter.guild.id, server, cat['id'], kit['kit_name'], f"kit:{kit['kit_name']}", price))
            await db.commit()
        await inter.response.send_message(f"Added configured kit **{kit['kit_name']}** to the shop. Kit redemption uses the Kit Manager's configured trigger.")

    @app_commands.command(name='admin-shop-edit-product', description="Edit a shop product's price or quantity")
    @app_commands.autocomplete(server=server_autocomplete)
    async def admin_shop_edit_product(self, inter: discord.Interaction, server: str, product: str, price: app_commands.Range[int, 1, 1000000000], quantity: app_commands.Range[int, 1, 10000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        async with db_connect() as db:
            cur = await db.execute('UPDATE eco_products SET price=?,quantity=? WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (price, quantity, inter.guild.id, server, product))
            await db.commit()
        await inter.response.send_message('Product updated.' if cur.rowcount else 'Product not found.')

    @app_commands.command(name='admin-shop-remove-product', description='Remove a product from a selected server shop')
    @app_commands.autocomplete(server=server_autocomplete)
    async def admin_shop_remove_product(self, inter: discord.Interaction, server: str, product: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        async with db_connect() as db:
            cur = await db.execute('DELETE FROM eco_products WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (inter.guild.id, server, product))
            await db.commit()
        await inter.response.send_message('Product removed.' if cur.rowcount else 'Product not found.')

    @app_commands.command(name='admin-shop-remove-category', description='Remove a category and its products')
    @app_commands.autocomplete(server=server_autocomplete)
    @app_commands.autocomplete(category=category_autocomplete)
    async def admin_shop_remove_category(self, inter: discord.Interaction, server: str, category: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        cat = await one('SELECT id FROM eco_categories WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (inter.guild.id, server, category))
        if not cat:
            return await inter.response.send_message('Category not found.')
        async with db_connect() as db:
            await db.execute('DELETE FROM eco_products WHERE category_id=?', (cat['id'],))
            await db.execute('DELETE FROM eco_categories WHERE id=? OR parent_id=?', (cat['id'], cat['id']))
            await db.commit()
        await inter.response.send_message('Category and its products removed.')

    @app_commands.command(name='admin-shop-rename-category', description='Rename a category or subcategory')
    @app_commands.autocomplete(server=server_autocomplete)
    @app_commands.autocomplete(category=category_autocomplete)
    async def admin_shop_rename_category(self, inter: discord.Interaction, server: str, category: str, new_name: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        async with db_connect() as db:
            cur = await db.execute('UPDATE eco_categories SET name=? WHERE guild_id=? AND server_id=? AND LOWER(name)=LOWER(?)', (new_name, inter.guild.id, server, category))
            await db.commit()
        await inter.response.send_message('Category renamed.' if cur.rowcount else 'Category not found.')

    @app_commands.command(name='admin-shop-wipe-shop', description='Clear all products and categories from a selected server shop')
    @app_commands.autocomplete(server=server_autocomplete)
    async def admin_shop_wipe_shop(self, inter: discord.Interaction, server: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        async with db_connect() as db:
            await db.execute('DELETE FROM eco_products WHERE guild_id=? AND server_id=?', (inter.guild.id, server))
            await db.execute('DELETE FROM eco_categories WHERE guild_id=? AND server_id=?', (inter.guild.id, server))
            await db.commit()
        await inter.response.send_message(f'Shop wiped for **{await server_name(inter.guild.id, server)}**.')

    @app_commands.command(name='admin-shop-set-role', description='Choose the role allowed to manage economy commands')
    async def admin_shop_set_role(self, inter: discord.Interaction, role: discord.Role):
        if not inter.guild or not inter.user.guild_permissions.administrator:
            return await inter.response.send_message('Only a Discord administrator can set this role.')
        async with db_connect() as db:
            await db.execute('INSERT INTO eco_admin_roles(guild_id,role_id) VALUES(?,?) ON CONFLICT(guild_id) DO UPDATE SET role_id=excluded.role_id', (inter.guild.id, role.id))
            await db.commit()
        await inter.response.send_message(f'{role.mention} can now use the economy admin commands.')

    @app_commands.command(name='shop', description='Open the shop for a selected game server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def shop(self, inter: discord.Interaction, server: str):
        cats = await all_('SELECT * FROM eco_categories WHERE guild_id=? AND server_id=? AND parent_id IS NULL ORDER BY name', (inter.guild.id, server))
        if not cats:
            return await inter.response.send_message("This server's shop has no categories yet.")
        bal = await get_balance(inter.guild.id, server, inter.user.id)
        cur = await currency(inter.guild.id, server)
        await inter.response.send_message(embed=emb('Shop', f'Balance: **{bal:,} {cur}**\nServer: **{await server_name(inter.guild.id, server)}**\nSelect a category to view products.'), view=CategoryView(self, inter.guild.id, server, cats))

    @app_commands.command(name='trigger-nuke', description='Run the configured nuke event command on a selected server')
    @app_commands.autocomplete(server=server_autocomplete)
    async def trigger_nuke(self, inter: discord.Interaction, server: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        row = await one("SELECT value FROM economy_server_settings WHERE guild_id=? AND server_id=? AND key='nuke_command'", (inter.guild.id, server))
        if not row or not str(row['value']).strip():
            return await inter.response.send_message("No nuke command is configured for this server. An admin must run /set-nuke-command first with the exact command supported by the server's event plugin.")
        from helpers.rcon import get_rcon_connection
        rcon = await get_rcon_connection(inter.guild.id, server)
        if not rcon:
            return await inter.response.send_message('No compatible command connection is available for this server.')
        try:
            await rcon.send_command(str(row['value']), timeout=10.0)
            await inter.response.send_message(f'☢️ Nuke event command sent to **{await server_name(inter.guild.id, server)}**.')
        except Exception as exc:
            log.warning('Nuke trigger failed: %s', exc)
            await inter.response.send_message('The server did not accept the configured nuke command.')

    @app_commands.command(name='set-nuke-command', description='Configure the server plugin command used by /trigger-nuke')
    @app_commands.autocomplete(server=server_autocomplete)
    async def set_nuke_command(self, inter: discord.Interaction, server: str, command: str):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        command = command.strip()
        if not command or len(command) > 180:
            return await inter.response.send_message('Enter a valid server plugin command (1–180 characters).')
        async with db_connect() as db:
            await db.execute('INSERT INTO economy_server_settings(guild_id,server_id,key,value) VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,key) DO UPDATE SET value=excluded.value', (inter.guild.id, server, 'nuke_command', command))
            await db.commit()
        await inter.response.send_message(f'Nuke event command saved for **{await server_name(inter.guild.id, server)}**.')

    @commands.Cog.listener('on_rcon_chat')
    async def on_rcon_chat(self, *args, **kwargs):
        try:
            raw = ' '.join((str(x) for x in args if isinstance(x, str)))
            trigger = str(kwargs.get('trigger') or kwargs.get('command') or kwargs.get('message') or kwargs.get('msg') or raw).casefold()
            if 'd11_quick_chat_orders_slot_6' not in trigger and 'here, take this' not in trigger and ('here take this' not in trigger):
                return
            player = kwargs.get('player') or kwargs.get('gamertag') or kwargs.get('name')
            if not player and ':' in raw:
                player = raw.split(':', 1)[0].strip()
            if not player:
                return
            links = await all_('SELECT guild_id,server_id,discord_id FROM player_links WHERE LOWER(gamer_tag)=LOWER(?)', (str(player).strip(),))
            for link in links:
                orders = await all_('SELECT id FROM eco_orders WHERE guild_id=? AND server_id=? AND user_id=? ORDER BY id', (int(link['guild_id']), str(link['server_id']), int(link['discord_id'])))
                for order in orders:
                    ok, msg = await deliver_item(self.bot, int(link['guild_id']), str(link['server_id']), int(link['discord_id']), int(order['id']))
                    if ok:
                        guild = self.bot.get_guild(int(link['guild_id']))
                        member = guild.get_member(int(link['discord_id'])) if guild else None
                        if member:
                            try:
                                await member.send(msg)
                            except discord.Forbidden:
                                pass
        except Exception:
            log.exception('Economy quick-chat delivery listener failed')

    @app_commands.command(name='set-daily', description='Set daily reward amount for a server (admin role)')
    @app_commands.autocomplete(server=server_autocomplete)
    async def set_daily(self, inter: discord.Interaction, server: str, amount: app_commands.Range[int, 1, 1000000000]):
        if not await admin_allowed(inter):
            return await inter.response.send_message('Admin role required.')
        async with db_connect() as db:
            await db.execute('INSERT INTO economy_server_settings VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,key) DO UPDATE SET value=excluded.value', (inter.guild.id, server, 'daily_amount', str(amount)))
            await db.commit()
        await inter.response.send_message(f'Daily reward set to **{amount:,}** for **{await server_name(inter.guild.id, server)}**.')

class NukeClaimView(discord.ui.View):

    def __init__(self, gid, sid, drop_id, amount):
        super().__init__(timeout=300)
        self.gid, self.sid, self.drop_id, self.amount = (gid, sid, drop_id, amount)

    @discord.ui.button(label='Claim Drop', style=discord.ButtonStyle.success, emoji='☢️')
    async def claim(self, inter, button):
        async with db_connect() as db:
            await db.execute('BEGIN IMMEDIATE')
            row = await (await db.execute('SELECT claimed_by FROM eco_nuke_drops WHERE id=?', (self.drop_id,))).fetchone()
            if not row or row['claimed_by'] is not None:
                await db.rollback()
                return await inter.response.send_message('This drop has already been claimed.')
            await db.execute('UPDATE eco_nuke_drops SET claimed_by=? WHERE id=?', (inter.user.id, self.drop_id))
            await db.execute('INSERT INTO economy_server_balances VALUES(?,?,?,?) ON CONFLICT(guild_id,server_id,user_id) DO UPDATE SET balance=balance+excluded.balance', (self.gid, self.sid, inter.user.id, self.amount))
            await db.commit()
        self.stop()
        for c in self.children:
            c.disabled = True
        await inter.response.edit_message(embed=emb('☢️ Drop Claimed', f'{inter.user.mention} claimed **{self.amount:,} points**.'), view=self)

async def setup(bot: commands.Bot):
    await bot.add_cog(EconomyCog(bot))
