"""Start the bot: uv run python -m discord_bot"""

import os
import sys

# Importing the bot imports loaders.dlt_utils, which loads the repo's .env.
from discord_bot.bot import StatsBot
from discord_bot.metrics import MetricLayer
from loaders.dbt_run import run_dbt


def main():
    token = os.environ.get('BUEHRLE_DISCORD_TOKEN')
    guild_id = os.environ.get('BUEHRLE_DISCORD_GUILD_ID')
    if not token or not guild_id:
        sys.exit('Set BUEHRLE_DISCORD_TOKEN and BUEHRLE_DISCORD_GUILD_ID in .env.')
    # MetricFlow reads the metrics from the last dbt parse, so make it current.
    if run_dbt(['parse']) != 0:
        sys.exit('dbt parse failed.')
    StatsBot(int(guild_id), MetricLayer()).run(token, root_logger=True)


if __name__ == '__main__':
    main()
