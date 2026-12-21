"""Start the bot: uv run python -m discord_bot"""

import os
import sys

# Importing the bot imports loaders.dlt_utils, which loads the repo's .env.
from discord_bot.bot import StatsBot


def main():
    token = os.environ.get('BUEHRLE_DISCORD_TOKEN')
    guild_id = os.environ.get('BUEHRLE_DISCORD_GUILD_ID')
    if not token or not guild_id:
        sys.exit('Set BUEHRLE_DISCORD_TOKEN and BUEHRLE_DISCORD_GUILD_ID in .env.')
    StatsBot(int(guild_id)).run(token, root_logger=True)


if __name__ == '__main__':
    main()
