"""Private HTTP bridge for the VANDAL website.

The website calls this API server-to-server. It never receives the bot token or
the bridge secret. Keep RCE_WEB_API_SECRET private and use HTTPS for RCE_API_URL.
"""

from __future__ import annotations

import hmac
import logging
import os
import re
import secrets
import time

import aiosqlite
import discord
from aiohttp import web

from db import DB_PATH
from cogs.clans import create_clan_for_website, join_clan_with_code, _get_user_clan

log = logging.getLogger("website-api")
API_SECRET = os.getenv("RCE_WEB_API_SECRET", "")
ADMIN_ROLE_ID = os.getenv("DISCORD_ADMIN_ROLE_ID", "1569519586166972497")


def _json_error(message: str, status: int) -> web.Response:
    return web.json_response({"error": message}, status=status)


@web.middleware
async def _auth_middleware(request: web.Request, handler):
    if len(API_SECRET) < 32:
        return _json_error("Website bridge is not configured.", 503)
    supplied = request.headers.get("Authorization", "")
    expected = f"Bearer {API_SECRET}"
    if not hmac.compare_digest(supplied, expected):
        return _json_error("Unauthorized.", 401)
    try:
        return await handler(request)
    except web.HTTPException as error:
        return _json_error(error.text or "The bot could not complete that request.", error.status)
    except ValueError as error:
        return _json_error(str(error), 400)
    except Exception:
        log.exception("Website API request failed: %s %s", request.method, request.path)
        return _json_error("The bot could not complete that request. Check the bot service logs.", 500)


def _bot(request: web.Request):
    return request.app["bot"]


def _guild(request: web.Request, guild_id: str) -> discord.Guild:
    if not str(guild_id).isdigit():
        raise web.HTTPBadRequest(text="A valid Discord guild ID is required.")
    guild = _bot(request).get_guild(int(guild_id))
    if guild is None:
        raise web.HTTPServiceUnavailable(text="The bot is not connected to the configured Discord server.")
    return guild


async def _server(guild_id: int, server_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM game_servers WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, str(server_id)),
        )
        return await cur.fetchone()


def _display_name(guild, user_id: int) -> str:
    member = guild.get_member(int(user_id))
    return member.display_name if member else f"Discord user {user_id}"


async def _is_website_admin(guild, user_id: int) -> bool:
    member = guild.get_member(int(user_id))
    if member is None:
        try:
            member = await guild.fetch_member(int(user_id))
        except Exception:
            return False
    return (
        member.guild_permissions.administrator
        or any(str(role.id) == ADMIN_ROLE_ID for role in member.roles)
    )


async def _get_server_setup(guild_id: int, server_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM clan_server_config WHERE guild_id=? AND server_id=? LIMIT 1",
            (guild_id, str(server_id)),
        )
        return await cur.fetchone()


async def health(request: web.Request):
    bot = _bot(request)
    return web.json_response({"ok": True, "discordReady": bot.is_ready()})


async def clan_servers(request: web.Request):
    guild = _guild(request, request.query.get("guildId", ""))
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            """SELECT gs.server_id, gs.name, gs.region, c.active_clans_channel_id,
                      c.role_creation, c.channel_creation
               FROM game_servers gs
               LEFT JOIN clan_server_config c
                 ON c.guild_id=gs.guild_id AND c.server_id=gs.server_id
               WHERE gs.guild_id=?
               ORDER BY gs.name COLLATE NOCASE""",
            (guild.id,),
        )
        rows = await cur.fetchall()
    return web.json_response([
        {
            "id": str(row["server_id"]),
            "name": str(row["name"]),
            "region": str(row["region"] or ""),
            "clanConfigured": bool(
                row["active_clans_channel_id"]
                and row["role_creation"]
                and row["channel_creation"]
            ),
        }
        for row in rows
    ])


async def clan_list(request: web.Request):
    guild = _guild(request, request.query.get("guildId", ""))
    server_id = str(request.query.get("serverId") or "").strip()
    if not server_id or not await _server(guild.id, server_id):
        raise web.HTTPNotFound(text="This game server is not registered with the RCE bot.")
    setup = await _get_server_setup(guild.id, server_id)
    if (
        not setup
        or not setup["active_clans_channel_id"]
        or not setup["role_creation"]
        or not setup["channel_creation"]
    ):
        return web.json_response({"configured": False, "clans": [], "myClanId": None})

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            """SELECT c.*, COUNT(cm.user_id) AS member_count
               FROM clans c LEFT JOIN clan_members cm ON cm.clan_id=c.id
               WHERE c.guild_id=? AND c.server_id=?
               GROUP BY c.id ORDER BY member_count DESC, c.name COLLATE NOCASE""",
            (guild.id, server_id),
        )
        rows = await cur.fetchall()

    user_id = request.query.get("userId", "")
    my_clan = None
    if user_id.isdigit():
        my_clan = await _get_user_clan(guild.id, server_id, int(user_id))
    result = []
    for row in rows:
        result.append({
            "id": str(row["id"]),
            "name": row["name"],
            "tag": row["clantag"],
            "color": row["color"] or "#ffffff",
            "description": row["description"] or "",
            "imageUrl": row["image_url"] if "image_url" in row.keys() else None,
            "ownerId": str(row["owner_id"]),
            "ownerName": _display_name(guild, row["owner_id"]),
            "memberCount": int(row["member_count"] or 0),
            "isMine": bool(my_clan and int(my_clan["id"]) == int(row["id"])),
        })
    return web.json_response({
        "configured": True,
        "clans": result,
        "myClanId": str(my_clan["id"]) if my_clan else None,
    })


async def clan_details(request: web.Request):
    guild = _guild(request, request.query.get("guildId", ""))
    server_id = str(request.query.get("serverId") or "").strip()
    clan_id = request.match_info.get("clan_id", "")
    if not clan_id.isdigit() or not await _server(guild.id, server_id):
        raise web.HTTPNotFound(text="Clan or game server not found.")
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM clans WHERE guild_id=? AND server_id=? AND id=?",
            (guild.id, server_id, int(clan_id)),
        )
        clan = await cur.fetchone()
        if not clan:
            raise web.HTTPNotFound(text="Clan not found.")
        cur = await db.execute(
            "SELECT user_id, clan_role, joined_at FROM clan_members WHERE clan_id=? ORDER BY clan_role, joined_at",
            (int(clan_id),),
        )
        members = await cur.fetchall()

    user_id = request.query.get("userId", "")
    viewer = None
    if user_id.isdigit():
        viewer = await _get_user_clan(guild.id, server_id, int(user_id))
    is_manager = bool(
        viewer
        and int(viewer["id"]) == int(clan_id)
        and (int(viewer["owner_id"]) == int(user_id) or viewer["clan_role"] in ("owner", "co-leader"))
    )
    invite = None
    if is_manager:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT code, expires_at, max_uses, current_uses FROM clan_invite_codes WHERE guild_id=? AND clan_id=?",
                (guild.id, int(clan_id)),
            )
            row = await cur.fetchone()
        if row and int(row["expires_at"]) >= int(time.time()) and (
            not row["max_uses"] or int(row["current_uses"]) < int(row["max_uses"])
        ):
            invite = {
                "code": row["code"],
                "expiresAt": int(row["expires_at"]),
                "maxUses": row["max_uses"],
                "currentUses": int(row["current_uses"]),
            }

    return web.json_response({
        "id": str(clan["id"]),
        "name": clan["name"],
        "tag": clan["clantag"],
        "color": clan["color"] or "#ffffff",
        "description": clan["description"] or "",
        "imageUrl": clan["image_url"] if "image_url" in clan.keys() else None,
        "ownerId": str(clan["owner_id"]),
        "ownerName": _display_name(guild, clan["owner_id"]),
        "createdAt": int(clan["created_at"]),
        "memberCount": len(members),
        "isMine": bool(viewer and int(viewer["id"]) == int(clan_id)),
        "canManage": is_manager,
        "invite": invite,
        "members": [
            {
                "id": str(member["user_id"]),
                "name": _display_name(guild, member["user_id"]),
                "role": member["clan_role"],
                "joinedAt": int(member["joined_at"]),
            }
            for member in members[:100]
        ],
    })


async def clan_create(request: web.Request):
    body = await request.json()
    guild = _guild(request, str(body.get("guildId", "")))
    server_id = str(body.get("serverId") or "").strip()
    owner_id = body.get("ownerId")
    if not str(owner_id or "").isdigit() or not server_id:
        raise web.HTTPBadRequest(text="A game server and signed-in Discord user are required.")
    clan = await create_clan_for_website(
        _bot(request), guild, server_id, int(owner_id), body,
    )
    return web.json_response({
        "ok": True,
        "id": str(clan["id"]),
        "name": clan["name"],
        "tag": clan["clantag"],
    }, status=201)


async def clan_join(request: web.Request):
    body = await request.json()
    guild = _guild(request, str(body.get("guildId", "")))
    server_id = str(body.get("serverId") or "").strip()
    user_id = body.get("userId")
    if not str(user_id or "").isdigit() or not server_id:
        raise web.HTTPBadRequest(text="A game server and signed-in Discord user are required.")
    clan = await join_clan_with_code(guild, server_id, int(user_id), body.get("code", ""))
    return web.json_response({
        "ok": True,
        "id": str(clan["id"]),
        "name": clan["name"],
        "tag": clan["clantag"],
    })


async def clan_create_invite(request: web.Request):
    body = await request.json()
    guild = _guild(request, str(body.get("guildId", "")))
    server_id = str(body.get("serverId") or "").strip()
    clan_id = request.match_info.get("clan_id", "")
    user_id = body.get("userId")
    if not clan_id.isdigit() or not str(user_id or "").isdigit() or not server_id:
        raise web.HTTPBadRequest(text="A clan, server, and signed-in Discord user are required.")
    clan = await _get_user_clan(guild.id, server_id, int(user_id))
    if not clan or int(clan["id"]) != int(clan_id) or clan["clan_role"] not in ("owner", "co-leader"):
        raise web.HTTPForbidden(text="Only the clan owner or a co-leader can create an invite code.")

    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT code, expires_at, max_uses, current_uses FROM clan_invite_codes WHERE guild_id=? AND clan_id=?",
            (guild.id, int(clan_id)),
        )
        existing = await cur.fetchone()
        if existing and int(existing["expires_at"]) >= now and (
            not existing["max_uses"] or int(existing["current_uses"]) < int(existing["max_uses"])
        ):
            return web.json_response({"code": existing["code"], "expiresAt": int(existing["expires_at"])})
        await db.execute("DELETE FROM clan_invite_codes WHERE guild_id=? AND clan_id=?", (guild.id, int(clan_id)))
        code = ""
        for _ in range(5):
            candidate = secrets.token_hex(5)
            cur = await db.execute(
                "SELECT 1 FROM clan_invite_codes WHERE guild_id=? AND code=?",
                (guild.id, candidate),
            )
            if not await cur.fetchone():
                code = candidate
                break
        if not code:
            raise web.HTTPServiceUnavailable(text="Could not generate a unique invite code. Try again.")
        expires_at = now + 24 * 60 * 60
        await db.execute(
            """INSERT INTO clan_invite_codes
               (code, guild_id, server_id, clan_id, created_by, created_at, expires_at, max_uses, current_uses)
               VALUES (?,?,?,?,?,?,?,?,0)""",
            (code, guild.id, server_id, int(clan_id), int(user_id), now, expires_at, None),
        )
        await db.commit()
    return web.json_response({"code": code, "expiresAt": expires_at}, status=201)


async def kit_give(request: web.Request):
    body = await request.json()
    guild = _guild(request, str(body.get("guildId", "")))
    server_id = str(body.get("serverId") or "").strip()
    kit_name = str(body.get("kitName") or "").strip()
    gamertag = str(body.get("gamertag") or "").strip()
    actor_id = body.get("actorId")
    if not str(actor_id or "").isdigit() or not server_id:
        raise web.HTTPBadRequest(text="A game server and dashboard admin are required.")
    if not re.fullmatch(r"[A-Za-z0-9 _.-]{1,64}", kit_name):
        raise web.HTTPBadRequest(text="The configured in-game kit name contains unsupported characters.")
    if not re.fullmatch(r"[A-Za-z0-9 _.-]{2,32}", gamertag):
        raise web.HTTPBadRequest(text="Enter a valid in-game username.")
    if not await _is_website_admin(guild, int(actor_id)):
        raise web.HTTPForbidden(text="The requesting Discord account does not have the VANDAL admin role.")
    if not await _server(guild.id, server_id):
        raise web.HTTPNotFound(text="This game server is not registered with the RCE bot.")

    from cogs.kits import _rcon

    ok, response = await _rcon(_bot(request), server_id, f'kit givetoplayer "{kit_name}" "{gamertag}"')
    if not ok:
        raise web.HTTPBadGateway(text="The RCE bot could not give this kit. Check the game server connection and bot logs.")
    log.info("Website admin %s issued store kit %s to %s on server %s", actor_id, kit_name, gamertag, server_id)
    return web.json_response({"ok": True, "message": f"{kit_name} was sent to {gamertag}.", "response": str(response or "")[:300]})


def create_app(bot) -> web.Application:
    app = web.Application(middlewares=[_auth_middleware], client_max_size=128 * 1024)
    app["bot"] = bot
    app.router.add_get("/v1/health", health)
    app.router.add_get("/v1/clans/servers", clan_servers)
    app.router.add_get("/v1/clans", clan_list)
    app.router.add_get("/v1/clans/{clan_id}", clan_details)
    app.router.add_post("/v1/clans", clan_create)
    app.router.add_post("/v1/clans/join", clan_join)
    app.router.add_post("/v1/clans/{clan_id}/invites", clan_create_invite)
    app.router.add_post("/v1/kits/give", kit_give)
    return app


async def start_web_api(bot):
    if len(API_SECRET) < 32:
        log.warning("RCE website bridge disabled: set RCE_WEB_API_SECRET (32+ characters) to enable it.")
        return None
    host = os.getenv("RCE_API_HOST", "0.0.0.0")
    try:
        port = int(os.getenv("RCE_API_PORT") or os.getenv("PORT") or "8081")
    except ValueError:
        raise RuntimeError("RCE_API_PORT must be a valid TCP port.")
    runner = web.AppRunner(create_app(bot), access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    log.info("Private website bridge listening on %s:%s", host, port)
    return runner


async def stop_web_api(runner):
    if runner:
        await runner.cleanup()
