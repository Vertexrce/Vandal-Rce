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
THEME_COLOR   = 0xCC5500

_domain       = os.getenv("REPLIT_DEV_DOMAIN", "https://cdn.discordapp.com/attachments/1510091748909781057/1579630886608183316/7021A563-14F9-4AD3-A07F-D5BCA730D7C7.gif?ex=6b188967&is=6b1737e7&hm=2de4ba8028afac2eba07ddea713baba7a0383f83de35d68ee3818a1b1b80900b")
THUMBNAIL_URL = (
    f"https://{_domain}/api/assets/raze-r.gif"
    if _domain
    else "https://cdn.discordapp.com/attachments/1510091748909781057/1579630886608183316/7021A563-14F9-4AD3-A07F-D5BCA730D7C7.gif?ex=6b188967&is=6b1737e7&hm=2de4ba8028afac2eba07ddea713baba7a0383f83de35d68ee3818a1b1b80900b"
)
