            ephemeral=True,
        )

    # ── Button callback — show ALL leaderboards at once ──────────────────────

    async def _send_leaderboards(self, inter: discord.Interaction, server_name: str):
        # Acknowledge immediately so database reads cannot cause an interaction timeout.
        if not inter.response.is_done():
            await inter.response.defer(ephemeral=True)

        try:
            if not inter.guild:
                return await inter.followup.send(
                    "❌ This button can only be used inside the server.",
                    ephemeral=True,
                )

            row = await _get_server(inter.guild.id, server_name)
            if not row:
                return await inter.followup.send(
                    f'❌ Server **"{server_name}"** no longer exists.',
                    ephemeral=True,
                )

            server_id = str(row["server_id"])
            icon = inter.guild.icon.url if inter.guild.icon else None

            file = _gif()
            embeds = [
                _lb_embed(
                    await _get_lb_entries(inter.guild.id, server_id, event_type),
                    label, emoji, server_name, icon, with_gif=file is not None,
                )
                for label, event_type, emoji in EVENT_TYPES
            ]

            kwargs = {"embeds": embeds, "ephemeral": True}
            if file:
                kwargs["file"] = file
            await inter.followup.send(**kwargs)

        except Exception as exc:
            # Log the full exception for the bot owner, but show users a useful response.
            print(
                f"[LeaderboardPanel] Button failed for server "
                f"{server_name!r}: {type(exc).__name__}: {exc}"
            )
            try:
                await inter.followup.send(
                    "❌ I couldn't load the leaderboards. The bot logged the error; "
                    "please contact an administrator.",
                    ephemeral=True,
                )
            except discord.HTTPException:
                pass

    # ── Error handler ─────────────────────────────────────────────────────────

    async def cog_app_command_error(
        self, inter: discord.Interaction, error: app_commands.AppCommandError
    ):
        msg = "An unexpected error occurred."
        if isinstance(error, app_commands.CheckFailure):
            msg = "❌ Administrator only."
        if inter.response.is_done():
            await inter.followup.send(msg, ephemeral=True)
        else:
            await inter.response.send_message(msg, ephemeral=True)


# ── Confirm-wipe view ─────────────────────────────────────────────────────────

class _ConfirmWipeView(discord.ui.View):
    def __init__(
        self,
        guild_id: int,
        server_id: str,
        server_name: str,
        event_type: Optional[str],
        scope_label: str,
    ):
        super().__init__(timeout=60)
        self.guild_id    = guild_id
        self.server_id   = server_id
        self.server_name = server_name
        self.event_type  = event_type
        self.scope_label = scope_label

    @discord.ui.button(label="Yes, Wipe It", style=discord.ButtonStyle.danger, emoji="🗑️")
    async def confirm(self, inter: discord.Interaction, button: discord.ui.Button):
        await inter.response.defer(ephemeral=True)
        try:
            deleted = await _wipe_lb_entries(self.guild_id, self.server_id, self.event_type)
        except Exception as e:
            await inter.followup.send(
                embed=_err_embed("Wipe Failed", str(e)), ephemeral=True)
            self.stop()
            return

        self.stop()
        await inter.followup.send(
            embed=discord.Embed(
                title="✅ Leaderboard Wiped",
                description=(
                    f"Deleted **{deleted}** row(s) of {self.scope_label} data "
                    f"for server **{self.server_name}**."
                ),
                color=0x00CC66,
            ),
            ephemeral=True,
        )

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, inter: discord.Interaction, button: discord.ui.Button):
        self.stop()
        await inter.response.edit_message(
            embed=discord.Embed(
                title="Cancelled",
                description="Leaderboard wipe cancelled. No data was deleted.",
                color=0x888888,
            ),
            view=None,
        )


async def setup(bot: commands.Bot):
    await bot.add_cog(DeployLeaderboardPanelCog(bot))
