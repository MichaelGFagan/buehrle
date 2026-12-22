"""The Discord client and the slash commands."""

import asyncio
import io
import logging

import discord
from discord import app_commands

from discord_bot.format import split_long_message
from discord_bot.metrics import MetricLayer
from discord_bot.queries import MAX_LEADERS
from discord_bot.replies import leaders_reply, player_reply, stats_reply
from loaders.dlt_utils import open_read_connection

logger = logging.getLogger(__name__)


def _query(build_reply, *args) -> str:
    """Run one reply builder on its own read-only connection."""
    con = open_read_connection()
    try:
        return build_reply(con, *args)
    finally:
        con.close()


async def _respond(interaction: discord.Interaction, build_reply, *args):
    # Discord drops a command that gets no answer in 3 seconds.
    await interaction.response.defer()
    try:
        # DuckDB blocks, so keep it off the event loop.
        message = await asyncio.to_thread(_query, build_reply, *args)
    except Exception:
        logger.exception('Query failed')
        await interaction.followup.send('Something went wrong. Check the bot logs.')
        return

    content, file_text = split_long_message(message)
    if file_text is None:
        await interaction.followup.send(content)
        return
    attachment = discord.File(io.BytesIO(file_text.encode()), filename='stats.txt')
    await interaction.followup.send(content, file=attachment)


class StatsBot(discord.Client):
    def __init__(self, guild_id: int, layer: MetricLayer):
        super().__init__(intents=discord.Intents.default(), allowed_mentions=discord.AllowedMentions.none())
        self.layer = layer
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

        @self.tree.command(name='leaders', description='Top players for a stat', guild=self.guild)
        @app_commands.describe(
            stat='For example home runs, avg, era',
            mode='Add up the seasons (default), or rank single seasons',
            from_year='First year. Alone, it means that year only',
            to_year='Last year',
            limit='Number of players (default 10)',
        )
        @app_commands.choices(mode=[app_commands.Choice(name=mode, value=mode) for mode in ('total', 'single season')])
        async def leaders(
            interaction: discord.Interaction,
            stat: str,
            mode: str = 'total',
            from_year: int | None = None,
            to_year: int | None = None,
            limit: app_commands.Range[int, 1, MAX_LEADERS] = 10,
        ):
            await _respond(interaction, leaders_reply, self.layer, stat, mode, from_year, to_year, limit)

        @leaders.autocomplete('stat')
        async def stat_autocomplete(interaction: discord.Interaction, current: str):
            return [
                app_commands.Choice(name=stat.label, value=stat.metric)
                for stat in self.layer.catalog.search(current)
            ]

    async def setup_hook(self):
        await self.tree.sync(guild=self.guild)

    async def on_ready(self):
        logger.info('Logged in as %s', self.user)
