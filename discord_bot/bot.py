"""The Discord client and the slash commands."""

import asyncio
import logging

import discord
from discord import app_commands

from discord_bot.replies import player_reply, stats_reply
from loaders.dlt_utils import open_read_connection

logger = logging.getLogger(__name__)

BUTTON_TIMEOUT_SECONDS = 300


def _query(build_reply, *args) -> list[str]:
    """Run one reply builder on its own read-only connection."""
    con = open_read_connection()
    try:
        return build_reply(con, *args)
    finally:
        con.close()


class Pages(discord.ui.View):
    """Previous and Next buttons over a list of messages."""

    def __init__(self, pages: list[str]):
        super().__init__(timeout=BUTTON_TIMEOUT_SECONDS)
        self.pages = pages
        self.index = 0
        self.message: discord.Message | None = None
        self._update_buttons()

    def _update_buttons(self):
        self.previous_page.disabled = self.index == 0
        self.next_page.disabled = self.index == len(self.pages) - 1

    async def _show(self, interaction: discord.Interaction, index: int):
        self.index = index
        self._update_buttons()
        await interaction.response.edit_message(content=self.pages[index], view=self)

    @discord.ui.button(label='Previous')
    async def previous_page(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._show(interaction, self.index - 1)

    @discord.ui.button(label='Next')
    async def next_page(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._show(interaction, self.index + 1)

    async def on_timeout(self):
        for item in self.children:
            item.disabled = True
        if self.message:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                logger.warning('Could not disable the page buttons', exc_info=True)


async def _respond(interaction: discord.Interaction, build_reply, *args):
    # Discord drops a command that gets no answer in 3 seconds.
    await interaction.response.defer()
    try:
        # DuckDB blocks, so keep it off the event loop.
        pages = await asyncio.to_thread(_query, build_reply, *args)
    except Exception:
        logger.exception('Query failed')
        await interaction.followup.send('Something went wrong. Check the bot logs.')
        return

    if len(pages) == 1:
        await interaction.followup.send(pages[0])
        return
    view = Pages(pages)
    view.message = await interaction.followup.send(pages[0], view=view, wait=True)


class StatsBot(discord.Client):
    def __init__(self, guild_id: int):
        super().__init__(intents=discord.Intents.default(), allowed_mentions=discord.AllowedMentions.none())
        # Register on one server only: server commands show up at once.
        self.guild = discord.Object(id=guild_id)
        self.tree = app_commands.CommandTree(self)
        self._add_commands()

    def _add_commands(self):
        @self.tree.command(name='player', description='Find a player and their ID', guild=self.guild)
        @app_commands.describe(name='Full or partial name')
        async def player(interaction: discord.Interaction, name: str):
            await _respond(interaction, player_reply, name)

        @self.tree.command(name='batting', description='Batting stats by season', guild=self.guild)
        @app_commands.describe(player='Name or ID', season='One season, for example 2024')
        async def batting(interaction: discord.Interaction, player: str, season: int | None = None):
            await _respond(interaction, stats_reply, 'batting', player, season)

        @self.tree.command(name='pitching', description='Pitching stats by season', guild=self.guild)
        @app_commands.describe(player='Name or ID', season='One season, for example 2024')
        async def pitching(interaction: discord.Interaction, player: str, season: int | None = None):
            await _respond(interaction, stats_reply, 'pitching', player, season)

    async def setup_hook(self):
        await self.tree.sync(guild=self.guild)

    async def on_ready(self):
        logger.info('Logged in as %s', self.user)
