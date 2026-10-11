"""Public Rust Console Edition playtime lookup.

PS Playtime supplies PlayStation generation-specific hours. Rust Guard's public
Hour Checker supplies Xbox playtime. Both providers are cached and rate-limited.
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

RUSTGUARD_BASE_URL = "https://rust-guard.net"
HOURS_PAGE_URL = f"{RUSTGUARD_BASE_URL}/tools/hour-checker"
LOOKUP_URL = f"{RUSTGUARD_BASE_URL}/includes/ajax/"
PSPLAYTIME_URL = "https://psplaytime.com/dashboard"
PSN_PROFILE_BASE_URL = "https://psnprofiles.com"
XBOX_PROFILE_BASE_URL = "https://www.xbox.com/en-GB/play/user"
PSPLAYTIME_USER_AGENT = "RustConsoleHoursDiscordBot/1.0"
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


class _PSPlaytimeParser(HTMLParser):
    """Read Rust Console Edition per-platform playtime from PS Playtime cards."""

    def __init__(self) -> None:
        super().__init__()
        self.games: list[dict[str, str | None]] = []
        self._game: dict[str, str | None] | None = None
        self._game_depth = 0
        self._capture: str | None = None
        self._captured_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if (
            self._game is None
            and tag.lower() == "div"
            and "game-item" in (values.get("class") or "").split()
        ):
            self._game = {
                "name": "",
                "platform": "",
                "seconds": values.get("data-playtime-seconds"),
            }
            self._game_depth = 1
            return

        if self._game is None:
            return
        if tag.lower() == "div":
            self._game_depth += 1
        if tag.lower() == "h4":
            self._capture = "name"
            self._captured_text = []
        elif tag.lower() == "span":
            self._capture = "platform"
            self._captured_text = []

    def handle_data(self, data: str) -> None:
        if self._game is not None and self._capture:
            self._captured_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if self._game is None:
            return

        if tag.lower() == "h4" and self._capture == "name":
            self._game["name"] = " ".join("".join(self._captured_text).split())
            self._capture = None
            self._captured_text = []
        elif tag.lower() == "span" and self._capture == "platform":
            platform = " ".join("".join(self._captured_text).split()).upper()
            if platform in {"PS4", "PS5"}:
                self._game["platform"] = platform
            self._capture = None
            self._captured_text = []

        if tag.lower() == "div":
            self._game_depth -= 1
            if self._game_depth == 0:
                self.games.append(self._game)
                self._game = None


class NoRustPlaytime(Exception):
    """The public PSN lookup did not return Rust Console Edition playtime."""


class ProfileNotFound(Exception):
    """The public Xbox lookup did not find a profile for the gamertag."""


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


def _ps4_minutes(playtime: dict[str, Any]) -> int | None:
    """Use the explicit PS4 value, or derive it when total includes more than PS5."""
    ps4 = _minutes(playtime.get("ps4"))
    total = _minutes(playtime.get("total"))
    ps5 = _minutes(playtime.get("ps5"))
    if (
        (ps4 is None or ps4 == 0)
        and total is not None
        and ps5 is not None
        and total > ps5
    ):
        return total - ps5
    return ps4


async def _fetch_rust_guard_profile(
    session: aiohttp.ClientSession,
    gamertag: str,
    platform: str,
) -> dict[str, Any]:
    """Fetch Xbox hours through Rust Guard's public Hour Checker page endpoint."""
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/json",
    }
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
        "Origin": RUSTGUARD_BASE_URL,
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

    if payload is None or (isinstance(payload, dict) and not payload.get("onlineId")):
        raise ProfileNotFound
    if not isinstance(payload, dict):
        raise ProviderUnavailable("Hour Checker returned an unexpected response.")

    playtime = payload.get("playtime")
    return {
        "onlineId": str(payload["onlineId"]),
        "avatarUrl": payload.get("avatarUrl"),
        "playtime": playtime if isinstance(playtime, dict) else {},
    }


async def _fetch_psplaytime_profile(
    session: aiohttp.ClientSession,
    gamertag: str,
) -> dict[str, Any]:
    """Read per-generation Rust playtime from PS Playtime's public profile page."""
    headers = {
        "User-Agent": PSPLAYTIME_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
        "Referer": "https://psplaytime.com/",
    }
    async with session.get(
        PSPLAYTIME_URL,
        params={"player_name": gamertag},
        headers=headers,
    ) as response:
        if response.status == 429:
            raise ProviderUnavailable(
                "PS Playtime is rate-limiting lookups. Try again later."
            )
        if response.status != 200:
            raise ProviderUnavailable(
                f"PS Playtime lookup returned HTTP {response.status}."
            )
        html = await response.text()

    parser = _PSPlaytimeParser()
    parser.feed(html)
    rust_games = [
        game
        for game in parser.games
        if (game.get("name") or "").casefold() == "rust console edition"
    ]
    if not rust_games:
        raise NoRustPlaytime

    seconds_by_platform: dict[str, int] = {}
    for game in rust_games:
        game_platform = game.get("platform")
        if game_platform not in {"PS4", "PS5"}:
            continue
        try:
            seconds = max(0, int(float(game.get("seconds") or "")))
        except (TypeError, ValueError, OverflowError):
            continue
        seconds_by_platform[game_platform] = max(
            seconds_by_platform.get(game_platform, 0),
            seconds,
        )

    if not seconds_by_platform:
        raise ProviderUnavailable(
            "PS Playtime returned Rust without readable playtime values."
        )

    ps4_seconds = seconds_by_platform.get("PS4", 0)
    ps5_seconds = seconds_by_platform.get("PS5", 0)
    return {
        "onlineId": gamertag,
        "avatarUrl": None,
        "playtime": {
            "ps4": ps4_seconds // 60,
            "ps5": ps5_seconds // 60,
            "total": (ps4_seconds + ps5_seconds) // 60,
        },
    }


async def _fetch_profile(gamertag: str, platform: str) -> dict[str, Any]:
    """Fetch PlayStation or Xbox playtime from its public lookup provider."""
    global _next_provider_request_at

    cache_name = gamertag if platform == "psn" else gamertag.casefold()
    key = (platform, cache_name)
    now = time.monotonic()
    cached = _cache.get(key)
    if cached and now - cached[0] < CACHE_TTL_SECONDS:
        return cached[1]
    if cached:
        _cache.pop(key, None)

    # Serialize upstream requests, cache successful lookups, and keep a gap
    # between requests to the public lookup services.
    async with _lookup_lock:
        now = time.monotonic()
        cached = _cache.get(key)
        if cached and now - cached[0] < CACHE_TTL_SECONDS:
            return cached[1]
        delay = max(0.0, _next_provider_request_at - now)
        if delay:
            await asyncio.sleep(delay)
        _next_provider_request_at = time.monotonic() + GLOBAL_LOOKUP_GAP_SECONDS

        try:
            async with aiohttp.ClientSession(timeout=LOOKUP_TIMEOUT) as session:
                if platform == "psn":
                    result = await _fetch_psplaytime_profile(session, gamertag)
                else:
                    result = await _fetch_rust_guard_profile(
                        session,
                        gamertag,
                        platform,
                    )
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            provider = "PS Playtime" if platform == "psn" else "Rust Guard"
            raise ProviderUnavailable(f"Could not reach {provider}.") from exc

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
            value=_format_duration(_ps4_minutes(playtime)),
            inline=True,
        )
        embed.add_field(
            name="New Gen · PS5",
            value=_format_duration(playtime.get("ps5")),
            inline=True,
        )
    else:
        embed.add_field(
            name="Generation breakdown",
            value=(
                "The lookup source does not provide a separate Xbox One vs. "
                "Xbox Series X|S split."
            ),
            inline=False,
        )

    data_source = "PS Playtime" if platform == "psn" else "Rust Guard Hour Checker"
    embed.set_footer(
        text=f"Requested by {requested_by.display_name} · Data via {data_source}"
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
        except NoRustPlaytime:
            await interaction.followup.send(
                f"Player **{tag}**'s profile is private or public Rust Console "
                "hours aren't available. Check the account's gaming activity settings.",
                ephemeral=True,
            )
            return
        except ProfileNotFound:
            await interaction.followup.send(
                f"Player **{tag}**'s profile couldn't be found. "
                "Double-check the username and profile visibility.",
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
