"""Public Rust Console Edition playtime lookup.

The Rust Guard website's public Hour Checker is used as the data source.
Its lookup endpoint is browser-facing rather than a documented public API;
keep requests modest, honor its rate limits, and cache successful lookups.
"""

from __future__ import annotations

import asyncio
import re
import time
from html.parser import HTMLParser
from typing import Any
from urllib.parse import quote

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands

BASE_URL = "https://rust-guard.net"
HOURS_PAGE_URL = f"{BASE_URL}/tools/hour-checker"
LOOKUP_URL = f"{BASE_URL}/includes/ajax/"
PSN_PROFILE_BASE_URL = "https://psnprofiles.com"
XBOX_PROFILE_BASE_URL = "https://www.xbox.com/en-GB/play/user"
USER_AGENT = (
    "Mozilla/5.0 (compatible; StormPopulationHours/1.0; "
    "+https://rust-guard.net/tools/hour-checker)"
)
LOOKUP_TIMEOUT = aiohttp.ClientTimeout(total=20)
USER_COOLDOWN_SECONDS = 12
CACHE_TTL_SECONDS = 300
GLOBAL_LOOKUP_GAP_SECONDS = 1.5
GAMERTAG_RE = re.compile(r"[A-Za-z0-9_ -]{1,50}\Z")

_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_last_user_lookup: dict[int, float] = {}
_lookup_lock = asyncio.Lock()
_next_provider_request_at = 0.0


class _MetaTokenParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tokens: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "meta":
            return
        values = dict(attrs)
        name = values.get("name")
        content = values.get("content")
        if name in {"csrf-token", "request-token"} and content:
            self.tokens[name] = content


class ProfileNotFound(Exception):
    """The source did not find a public profile for the supplied gamertag."""


class ProviderUnavailable(Exception):
    """The external hour-checker could not be reached or did not return data."""


def _minutes(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return max(0, int(float(value)))
    except (TypeError, ValueError, OverflowError):
        return None


def _format_duration(value: Any) -> str:
    minutes = _minutes(value)
    if minutes is None:
        return "Unavailable / private"
    hours, remaining = divmod(minutes, 60)
    return f"{hours:,}h {remaining}m"


def _format_total(value: Any) -> str:
    minutes = _minutes(value)
    if minutes is None:
        return "Unavailable / private"
    return f"{minutes / 60:,.1f} hours\n{minutes:,} minutes played"


async def _fetch_profile(gamertag: str, platform: str) -> dict[str, Any]:
    """Use the same public lookup request as Rust Guard's Hour Checker page."""
    global _next_provider_request_at

    key = (platform, gamertag.casefold())
    now = time.monotonic()
    cached = _cache.get(key)
    if cached and now - cached[0] < CACHE_TTL_SECONDS:
        return cached[1]
    if cached:
        _cache.pop(key, None)

    # Serialize upstream requests and leave a small gap to avoid hammering the
    # public checker. The endpoint itself can also return HTTP 429.
    async with _lookup_lock:
        now = time.monotonic()
        cached = _cache.get(key)
        if cached and now - cached[0] < CACHE_TTL_SECONDS:
            return cached[1]
        delay = max(0.0, _next_provider_request_at - now)
        if delay:
            await asyncio.sleep(delay)
        _next_provider_request_at = time.monotonic() + GLOBAL_LOOKUP_GAP_SECONDS

        headers = {
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/json",
        }
        try:
            async with aiohttp.ClientSession(timeout=LOOKUP_TIMEOUT) as session:
                async with session.get(HOURS_PAGE_URL, headers=headers) as page:
                    if page.status != 200:
                        raise ProviderUnavailable(
                            f"Hour Checker page returned HTTP {page.status}."
                        )
                    parser = _MetaTokenParser()
                    parser.feed(await page.text())

                csrf = parser.tokens.get("csrf-token")
                request_token = parser.tokens.get("request-token")
                if not csrf or not request_token:
                    raise ProviderUnavailable(
                        "Hour Checker did not provide the required lookup tokens."
                    )

                lookup_headers = {
                    **headers,
                    "Accept": "application/json, text/javascript, */*; q=0.01",
                    "X-CSRF-Token": csrf,
                    "X-Request-Token": request_token,
                    "X-Requested-With": "XMLHttpRequest",
                    "Origin": BASE_URL,
                    "Referer": HOURS_PAGE_URL,
                    "Sec-Fetch-Site": "same-origin",
                    "Sec-Fetch-Mode": "cors",
                    "Sec-Fetch-Dest": "empty",
                }
                async with session.get(
                    LOOKUP_URL,
                    params={
                        "action": "test",
                        "gamertag": gamertag,
                        "platform": platform,
                    },
                    headers=lookup_headers,
                ) as response:
                    if response.status == 429:
                        raise ProviderUnavailable(
                            "The public hour checker is rate-limiting lookups. Try again later."
                        )
                    if response.status != 200:
                        raise ProviderUnavailable(
                            f"Hour Checker lookup returned HTTP {response.status}."
                        )
                    try:
                        payload = await response.json(content_type=None)
                    except (aiohttp.ContentTypeError, ValueError) as exc:
                        raise ProviderUnavailable(
                            "Hour Checker returned an unreadable response."
                        ) from exc
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUnavailable(
                "Could not reach the public Rust Console hour checker."
            ) from exc

    if not isinstance(payload, dict):
        raise ProviderUnavailable("Hour Checker returned an unexpected response.")
    if not payload.get("onlineId"):
        raise ProfileNotFound

    # Cache only the fields the Discord embed needs, not the rest of the
    # profile payload returned by the provider.
    playtime = payload.get("playtime")
    result = {
        "onlineId": str(payload["onlineId"]),
        "avatarUrl": payload.get("avatarUrl"),
        "playtime": playtime if isinstance(playtime, dict) else {},
    }
    _cache[key] = (time.monotonic(), result)
    if len(_cache) > 256:
        cutoff = time.monotonic() - CACHE_TTL_SECONDS
        for cached_key, (cached_at, _) in list(_cache.items()):
            if cached_at < cutoff or len(_cache) > 192:
                _cache.pop(cached_key, None)
    return result


def _safe_avatar(value: Any) -> str | None:
    if not isinstance(value, str) or not value.startswith("https://"):
        return None
    return value


def _profile_url(platform: str, online_id: str) -> str:
    encoded_id = quote(online_id.strip(), safe="")
    if platform == "psn":
        return f"{PSN_PROFILE_BASE_URL}/{encoded_id}"
    return f"{XBOX_PROFILE_BASE_URL}/{encoded_id}"


def _make_embed(
    result: dict[str, Any],
    platform: str,
    requested_by: discord.abc.User,
) -> tuple[discord.Embed, discord.ui.View]:
    online_id = discord.utils.escape_markdown(str(result["onlineId"]))[:100]
    playtime = result.get("playtime")
    if not isinstance(playtime, dict):
        playtime = {}

    platform_name = "PlayStation" if platform == "psn" else "Xbox"
    embed = discord.Embed(
        title="⌚ Rust Console Hours",
        description=f"**{online_id}** · {platform_name}",
        color=0x168BEA,
        url=_profile_url(platform, str(result["onlineId"])),
    )

    avatar = _safe_avatar(result.get("avatarUrl"))
    if avatar:
        embed.set_thumbnail(url=avatar)

    embed.add_field(name="Total Played", value=_format_total(playtime.get("total")), inline=False)
    if platform == "psn":
        embed.add_field(
            name="Old Gen · PS4",
            value=_format_duration(playtime.get("ps4")),
            inline=True,
        )
        embed.add_field(
            name="New Gen · PS5",
            value=_format_duration(playtime.get("ps5")),
            inline=True,
        )
        embed.add_field(
            name="Main / PTB",
            value=(
                f"Main: {_format_duration(playtime.get('main'))}\n"
                f"PTB: {_format_duration(playtime.get('ptb'))}"
            ),
            inline=False,
        )
    else:
        embed.add_field(name="Main", value=_format_duration(playtime.get("main")), inline=True)
        embed.add_field(name="PTB", value=_format_duration(playtime.get("ptb")), inline=True)
        embed.add_field(
            name="Generation breakdown",
            value=(
                "The lookup source reports Xbox Main/PTB hours, but does not provide "
                "a separate Xbox One vs. Xbox Series X|S split."
            ),
            inline=False,
        )

    embed.set_footer(
        text=f"Requested by {requested_by.display_name} · Data via Rust Guard Hour Checker"
    )
    embed.timestamp = discord.utils.utcnow()

    view = discord.ui.View()
    view.add_item(
        discord.ui.Button(
            label=f"{platform_name} profile",
            style=discord.ButtonStyle.link,
            url=_profile_url(platform, str(result["onlineId"])),
        )
    )
    return embed, view


class HoursCog(commands.Cog):
    """Look up public Rust Console Edition playtime by console gamertag."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    @app_commands.command(
        name="hours",
        description="Check a Rust Console player's public playtime",
    )
    @app_commands.describe(
        platform="Choose the console account platform",
        gamertag="The player's PlayStation ID or Xbox gamertag",
    )
    @app_commands.choices(
        platform=[
            app_commands.Choice(name="PlayStation", value="psn"),
            app_commands.Choice(name="Xbox", value="xbox"),
        ]
    )
    @app_commands.guild_only()
    async def hours(
        self,
        interaction: discord.Interaction,
        platform: app_commands.Choice[str],
        gamertag: str,
    ) -> None:
        tag = gamertag.strip()
        if not GAMERTAG_RE.fullmatch(tag):
            await interaction.response.send_message(
                "Use a gamertag with only letters, numbers, spaces, `_`, or `-` "
                "(up to 50 characters).",
                ephemeral=True,
            )
            return

        now = time.monotonic()
        previous = _last_user_lookup.get(interaction.user.id)
        if previous is not None and now - previous < USER_COOLDOWN_SECONDS:
            remaining = max(1, int(USER_COOLDOWN_SECONDS - (now - previous)))
            await interaction.response.send_message(
                f"Please wait {remaining} seconds before running another lookup.",
                ephemeral=True,
            )
            return
        _last_user_lookup[interaction.user.id] = now
        if len(_last_user_lookup) > 1000:
            cutoff = now - USER_COOLDOWN_SECONDS
            for user_id, last_lookup in list(_last_user_lookup.items()):
                if last_lookup < cutoff:
                    _last_user_lookup.pop(user_id, None)

        await interaction.response.defer(thinking=True)
        try:
            result = await _fetch_profile(tag, platform.value)
        except ProfileNotFound:
            await interaction.followup.send(
                f"Couldn't find a public **{platform.name}** profile for `{tag}`. "
                "Double-check the gamertag and the account's privacy settings.",
                ephemeral=True,
            )
            return
        except ProviderUnavailable as exc:
            await interaction.followup.send(
                f"Couldn't complete the lookup: {exc}",
                ephemeral=True,
            )
            return

        embed, view = _make_embed(result, platform.value, interaction.user)
        # Intentionally public, matching the requested server-wide checker.
        await interaction.followup.send(embed=embed, view=view)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(HoursCog(bot))
