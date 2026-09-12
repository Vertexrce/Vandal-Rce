# cogs/server_info.py
# Separate server-info command that uses PopCog's tracked server connection.

from __future__ import annotations

import json

import discord
from discord import app_commands
from discord.ext import commands

from cogs.pop import PopulationState, PopCog


async def _server_autocomplete(inter: discord.Interaction, current: str):
    cog = inter.client.get_cog("PopCog")
    if not isinstance(cog, PopCog):
        return []
    return [
        app_commands.Choice(name=state.name, value=state.server_id)
        for state in cog.states.values()
        if current.lower() in state.name.lower()
    ][:25]


def _format_response(response: str) -> str:
    response = str(response or "").strip()
    if not response:
        return "The server returned no information."
    try:
        return json.dumps(json.loads(response), indent=2, ensure_ascii=False)
    except (TypeError, json.JSONDecodeError):
        return response


class ServerInfoCog(commands.Cog):
    """Run global.serverinfo through the connection managed by PopCog."""

    def __init__(self, bot: commands.Bot):
        self.bot = bot

    def _get_state(self, server: str) -> PopulationState | None:
        pop_cog = self.bot.get_cog("PopCog")
        if not isinstance(pop_cog, PopCog):
            return None
        if server in pop_cog.states:
            return pop_cog.states[server]
        server_lower = server.strip().lower()
        return next(
            (
                state
                for state in pop_cog.states.values()
                if state.name.lower() == server_lower
            ),
            None,
        )

    @app_commands.command(
        name="server-info",
        description="Show detailed server information from global.serverinfo",
    )
    @app_commands.describe(server="The tracked server to query")
    @app_commands.autocomplete(server=_server_autocomplete)
    @app_commands.guild_only()
    async def server_info(self, inter: discord.Interaction, server: str) -> None:
        await inter.response.defer()

        state = self._get_state(server)
        if state is None:
            return await inter.followup.send(
                "❌ That server is not currently tracked by the population cog.",
                ephemeral=True,
            )

        pop_cog = self.bot.get_cog("PopCog")
        if not isinstance(pop_cog, PopCog):
            return await inter.followup.send(
                "❌ Population tracking is not loaded.",
                ephemeral=True,
            )

        try:
            response = await pop_cog.run_rcon_command(
                state,
                "global.serverinfo",
            )
        except Exception as exc:
            return await inter.followup.send(
                f"❌ Could not run `global.serverinfo`: `{str(exc)[:1000]}`",
                ephemeral=True,
            )

        embed = discord.Embed(
            title=f"📡 {state.name}",
            description=f"```json\n{_format_response(response)[:3900]}\n```",
            color=0x00FFFF,
        )
        embed.set_footer(text="RCON command: global.serverinfo")
        await inter.followup.send(embed=embed)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(ServerInfoCog(bot))