# Plan: Discord bot for batting and pitching stats

This plan is written in ASD-STE100 Simplified Technical English.

## 1. Purpose

Make a Discord bot that shows batting and pitching stats from the dbt marts.
Users on one private Discord server use slash commands to find a player and see the player's stats.

## 2. Decisions

- Use fixed slash commands only. Users cannot send SQL.
- Make three commands: `/player`, `/batting`, and `/pitching`. Do not make a `/career` command.
- Do not make leaderboards in this version.
- Use the FanGraphs ID (`fangraphs_id`) as the player ID.
  Do not use the Chadwick ID (`chadwick_person_key`) in this version. See section 3.
- Sort player lists by fWAR, highest first.
- Put the code in a new `discord_bot/` folder at the repo root.
- Run the bot on the `buehrle` server, the same server as the nightly loads.
- Use the DuckLake backend. Read the data through `loaders.dlt_utils.open_read_connection()`, which is read-only.
- Use the bot on one private Discord server only.

## 3. Facts about the data

These facts come from the local DuckLake data.

- `marts.batting_careers` has 20,799 players. `marts.pitching_careers` has 12,114 players.
- All players have a `fangraphs_id`. All `fangraphs_id` values contain digits only.
- 2,422 batters and 1,191 pitchers have no `chadwick_person_key`. Most of these are Negro League players,
  for example Josh Gibson and Oscar Charleston. This is why the bot uses the FanGraphs ID.
- 510 batters have no bWAR. All players have fWAR. This is why lists sort by fWAR.
- 720 names (after the bot removes case and accents) belong to more than one player.
- Some names in the marts have accents, for example "Martín Dihigo".
- The most teams for one player is 14.
- The longest career is 27 seasons.
- `marts.batting_seasons` and `marts.pitching_seasons` have one row for each player and season.
  A player with more than one team in a season has one total row, with `team` set to `2TM`, `3TM`, and so on.

## 4. Commands

### 4.1 `/player <name>`

- Find all players whose name matches. See section 5.
- Show a maximum of 10 players, highest fWAR first.
- For each player, show:
  - the full name
  - the first season and the last season
  - the teams
  - the FanGraphs ID
- Get players from batting and pitching. A player who batted and pitched shows one time.
- fWAR for the sort is batting fWAR plus pitching fWAR.
  If you use batting fWAR only, a pitcher sorts too low.
- Get the teams from `marts.batting_team_seasons` and `marts.pitching_team_seasons`.
  Put the teams in the order the player first played for them.
- If more than 10 players match, show the 10 players and the total number of matches.
- If no player matches, show "No player found."

### 4.2 `/batting <name or ID> [season]`

- If the input contains digits only, use it as a FanGraphs ID. If not, use it as a name.
- If a name matches more than one player, show the same list as `/player`. Do not show stats.
- If a name matches one player, show the stats for that player.
- If you do not give a season:
  - show one row for each season, from `marts.batting_seasons`
  - show the career row from `marts.batting_careers` below the seasons
- If you give a season, show the row for that season only. Do not show the career row.
- Columns: Year, Team, G, PA, HR, AVG, OBP, SLG, wRC+, bWAR, fWAR.
- If the player has no batting rows, show "No batting stats for <name>."
- If the player did not bat in the season, show "<name> did not bat in <season>."

### 4.3 `/pitching <name or ID> [season]`

- Use the same rules as `/batting`, with `marts.pitching_seasons` and `marts.pitching_careers`.
- Columns: Year, Team, G, IP, SO/9, BB/9, H/9, ERA, ERA+, FIP, bWAR, fWAR.
- The mart columns for SO/9, BB/9, and H/9 are `k_9`, `bb_9`, and `h_9`.
- Show IP in baseball notation, as the mart does. The value 221.1 means 221 and 1/3 innings.

## 5. Name match

- Remove case and accents from the input and from the player name. Then compare them.
  Use DuckDB `lower(strip_accents(...))`.
- Remove periods from the input and from the player name. Then "jr" is equal to "Jr.".
- Split the input and the player name into words.
  A player matches if each word in the input is the start of a word in the player name.
  Examples:
  - "trout" finds Mike Trout.
  - "mike trout" finds Mike Trout.
  - "mike" finds all players with the word "mike" in the name.
  - "griffey" finds Ken Griffey and Ken Griffey Jr.
  - "dihigo" finds Martín Dihigo.
  - "trou" finds Mike Trout.
  - "griffey jr" finds Ken Griffey Jr. only.
- The middle or the end of a word does not match. For example, "rout" does not find Mike Trout.
- Do not use fuzzy match. A name with a spelling error does not match.

## 6. Output format

- Show tables in a Discord code block, so the columns align.
- Show rates (AVG, OBP, SLG) with three decimal places and no leading zero, for example `.312`.
- Show ERA, FIP, SO/9, BB/9, and H/9 with two decimal places.
- Show WAR with one decimal place.
- Discord messages have a limit of 2,000 characters.
  A long career with 10 or more columns is longer than this limit.
- Show a maximum of 10 seasons on one page. Add Previous and Next buttons to change the page.
- Show the career row at the bottom of each page.
- Use the `discord.ui.View` class of discord.py for the buttons.
  After the view times out, disable the buttons.

## 7. Technical items

- Use discord.py 2.x: https://discordpy.readthedocs.io/
- Add `discord.py` to `dependencies` in `pyproject.toml`.
  Add `discord_bot` to `packages` in `[tool.hatch.build.targets.wheel]`.
- Discord requires an answer to a command in 3 seconds.
  Call `interaction.response.defer()` first, then send the result.
- DuckDB queries block. Run them with `asyncio.to_thread` so the bot does not stop while a query runs.
- Open one read connection for each command. Close it after the query.
  If this is too slow, keep one connection open and measure again.
- Use query parameters for all user input. Do not put user input into SQL text.
- Register the commands on the private Discord server only, not globally.
  Discord shows server commands immediately. Global commands can take up to one hour.
- Put these values in the `.env` file on the server:
  - `BUEHRLE_DISCORD_TOKEN`: the bot token from the Discord Developer Portal
  - `BUEHRLE_DISCORD_GUILD_ID`: the ID of the private Discord server
- Add `discord_bot/__main__.py` so `uv run python -m discord_bot` starts the bot.
- Add `deploy/systemd/buehrle-discord-bot.service`:
  - `Type=simple`
  - `Restart=on-failure`
  - `Requires=docker.service`, because the DuckLake catalog runs in Docker
  - `EnvironmentFile=@REPO@/.env`
- Change `deploy/install-systemd.sh` to install and enable the new service.

## 8. Files

| File | Contents |
|---|---|
| `discord_bot/__init__.py` | Empty |
| `discord_bot/__main__.py` | Starts the bot |
| `discord_bot/bot.py` | The Discord client and the three commands |
| `discord_bot/queries.py` | SQL and name match. No Discord code |
| `discord_bot/format.py` | Makes the text tables and the pages. No Discord code |
| `tests/discord_bot/` | Tests for `queries.py` and `format.py` |
| `deploy/systemd/buehrle-discord-bot.service` | The systemd service |

Keep the Discord code in `bot.py` only. Then you can test the queries and the format without Discord.

## 9. Tests

- Test the name match with case, accents, and a name that matches more than one player.
- Test that one word matches the first name or the last name.
- Test that the start of a word matches ("trou") and the middle of a word does not match ("rout").
- Test that "griffey jr" matches "Ken Griffey Jr.".
- Test that an input with digits only is used as an ID.
- Test the sort by fWAR, and that a player who batted and pitched shows one time.
- Test the pages: 27 seasons make 3 pages, and the career row is on each page.
- Test that each page is shorter than 2,000 characters.
- Test the `2TM` row for a player who changed teams in a season.

## 10. Open items

- Use the Chadwick ID as the player ID. First, fill in the Chadwick ID for Negro League players in dbt.
- Leaderboards.
- Fuzzy match, for names with spelling errors.
- Tables with 12 columns are wide. They can wrap on a phone. Check this on a phone after the first build.
