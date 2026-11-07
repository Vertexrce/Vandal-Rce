import os

def _int(name: str, default: int = 0) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        return default

SERVER_NAME   = os.getenv("SERVER_NAME",  "My Server")
SERVER_SLUG   = os.getenv("SERVER_SLUG",  "my_server")
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "")
GUILD_ID      = _int("GUILD_ID") or None
RCON_HOST     = os.getenv("RCON_HOST",     "")
RCON_PORT     = _int("RCON_PORT", 0)
RCON_PASSWORD = os.getenv("RCON_PASSWORD", "")
RCON_PROTO    = os.getenv("RCON_PROTO",    "websocket")
LOG_LEVEL     = os.getenv("LOG_LEVEL",     "INFO")

# ── Branding ──────────────────────────────────────────────────────────────────
THEME_COLOR   = 0xFF2400

_domain       = os.getenv("REPLIT_DEV_DOMAIN", "")
THUMBNAIL_URL = (
    f"https://{_domain}/api/assets/raze-r.gif"
    if _domain
    else "https://cdn.discordapp.com/banners/1475232515211006003/29b8e465618aa8f6af56a479e3f17e39.webp?size=480"
)
