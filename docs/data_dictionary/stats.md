# Data dictionary

Generated from `stats.yml` by `build.py`. Do not edit by hand.

## Display formats

| Format | Example | Description |
|---|---|---|
| `int` | 1,234 | Whole number with thousands separators. |
| `rate3` | .312 | Three decimals with the leading zero dropped (batting rates). |
| `decimal1` | 4.5 | One decimal place. |
| `decimal2` | 3.45 | Two decimal places (ERA |
| `decimal3` | 0.325 | Three decimals with the leading zero kept. |
| `pct1` | 22.4% | Fraction (0-1) shown as a percentage with one decimal. |
| `index` | 128 | Whole number on a 100-is-average scale (wRC+ |
| `ip` | 182.1 | Innings pitched in baseball notation (.1 = one out |
| `signed1` | +2.3 | One decimal with an explicit sign (WAR |
| `mph1` | 94.2 | Speed in mph |
| `fps1` | 28.5 | Speed in feet per second |
| `rpm0` | 2,310 | Spin rate in rpm |
| `inches1` | 17.4 | Length in inches |
| `feet0` | 412 | Distance in feet |
| `degrees1` | 12.5 | Angle in degrees |
| `seconds2` | 1.92 | Time in seconds |
| `percentile` | 87 | Percentile rank 0-100 |
| `money0` | $1,500,000 | Whole dollars. |
| `date` | 2024-04-06 | ISO date. |
| `text` | Aaron Judge | Free text. |
| `id` | 15640 | Identifier. Never formatted with separators. |

## Identifiers

### `fangraphs_id`

**FanGraphs player ID.** FanGraphs' internal player ID. Text in the FanGraphs API, and sometimes non-numeric for minor leaguers.

Sources: `fangraphs.batting.playerid`, `fangraphs.pitching.playerid`, `fangraphs.fielding.playerid`, `chadwick_register.people.key_fangraphs`

### `mlbam_id`

**MLBAM ID.** MLB Advanced Media player ID, used by the MLB Stats API and Baseball Savant.

Several Statcast leaderboards name this column id, entity_id, or resp_fielder_id. All are MLBAM IDs.

Sources: `fangraphs.batting.mlbamid`, `fangraphs.pitching.mlbamid`, `fangraphs.fielding.mlbamid`, `baseball_reference_war.war_batting.mlb_id`, `baseball_reference_war.war_pitching.mlb_id`, `chadwick_register.people.key_mlbam`, `statcast_batting_leaderboards.expected_stats.player_id`, `statcast_pitching_leaderboards.expected_stats.player_id`, `statcast_pitches.pitches.batter`, `statcast_pitches.pitches.pitcher`

### `bbref_id`

**Baseball Reference player ID.** Baseball Reference's player slug, such as judgeaa01.

Sources: `baseball_reference_war.war_batting.player_id`, `baseball_reference_war.war_pitching.player_id`, `chadwick_register.people.key_bbref`, `lahman.people.bbrefid`

### `retro_id`

**Retrosheet player ID.** Retrosheet's player ID, such as judga001.

Sources: `retrosheet_rosters.rosters.player_id`, `chadwick_register.people.key_retro`, `lahman.people.retroid`

### `lahman_id`

**Lahman player ID.** The Lahman database's playerID, such as judgeaa01. Usually equal to the Baseball Reference ID, but they are separate columns.

Sources: `lahman.batting.playerid`, `lahman.pitching.playerid`, `lahman.people.playerid`

### `chadwick_person_key`

**Chadwick person key.** The Chadwick Register's own permanent person key. Every other ID maps to it, so joins between sources go through it.

Sources: `chadwick_register.people.key_person`

## Stats

### Context

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `season` | Season | Season | The calendar year of the season. | `id` | `fangraphs.batting.season`, `fangraphs.pitching.season`, `fangraphs.fielding.season`, `baseball_reference_war.war_batting.year_id`, `baseball_reference_war.war_pitching.year_id`, `lahman.batting.yearid`, `lahman.pitching.yearid`, `lahman.teams.yearid`, `mlb_statsapi_schedules.schedules.season` |
| `age` | Age | [Age](https://library.fangraphs.com/) | The player's age during the season. FanGraphs and Baseball Reference use the age on June 30. | `int` | `fangraphs.batting.age`, `fangraphs.pitching.age`, `baseball_reference_war.war_batting.age`, `baseball_reference_war.war_pitching.age`, `statcast_running_leaderboards.sprint_speed.age` |
| `team` | Team | Team | Team abbreviation for the stat line. Each source uses its own abbreviations, so marts map them through a team crosswalk. | `text` | `fangraphs.batting.team`, `fangraphs.pitching.team`, `fangraphs.fielding.team`, `baseball_reference_war.war_batting.team_id`, `lahman.batting.teamid`, `statcast_running_leaderboards.sprint_speed.team` |
| `league` | Lg | League | League of the stat line (AL, NL, or a historical league). | `text` | `baseball_reference_war.war_batting.lg_id`, `baseball_reference_war.war_pitching.lg_id`, `lahman.batting.lgid`, `lahman.pitching.lgid`, `lahman.teams.lgid` |
| `team_count` | Tm# | Team count | Number of teams the player batted or pitched for in the season. | `int` | none |
| `first_season` | First | First season | The first season in which the player has a batting row. | `id` | none |
| `last_season` | Last | Last season | The most recent season in which the player has a batting row. | `id` | none |
| `season_count` | Seasons | Season count | Number of seasons in which the player has a batting row. | `int` | none |
| `stint` | Stint | [Stint](https://sabr.org/lahman-database/) | Order of a player's stints with different teams within one season (1 is the first team). | `int` | `baseball_reference_war.war_batting.stint_id`, `baseball_reference_war.war_pitching.stint_id`, `lahman.batting.stint`, `lahman.pitching.stint` |
| `bats` | Bats | Bats | Which side of the plate the player bats from (L, R, or S for switch). | `text` | `fangraphs.batting.bats`, `lahman.people.bats`, `retrosheet_rosters.rosters.bats`, `statcast_running_leaderboards.running_splits.bat_side` |
| `throws` | Throws | Throws | Which hand the player throws with (L or R). | `text` | `fangraphs.pitching.throws`, `lahman.people.throws`, `retrosheet_rosters.rosters.throws` |
| `player_name` | Name | Player name | The player's full name as FanGraphs shows it. | `text` | `fangraphs.batting.name`, `fangraphs.pitching.name`, `fangraphs.fielding.name` |
| `birth_date` | Born | Birth date | The player's date of birth. | `date` | none |
| `first_mlb_season` | Debut | First MLB season | The first season in which the player appeared in a major league game. | `id` | `chadwick_register.people.mlb_played_first` |
| `last_mlb_season` | Last | Last MLB season | The most recent season in which the player appeared in a major league game. | `id` | `chadwick_register.people.mlb_played_last` |
| `leg` | Leg | Season leg | Which part of the season a stat line covers. REG is the regular season. WC, DS, CS, and WS are the wild card series, division series, league championship series, and World Series. | `text` | `fangraphs.batting.leg`, `fangraphs.pitching.leg`, `fangraphs.fielding.leg` |
| `is_postseason` | Post | Postseason flag | True when the stat line is from the postseason, false for the regular season. | `text` | `fangraphs.batting.is_postseason`, `fangraphs.pitching.is_postseason`, `fangraphs.fielding.is_postseason` |
| `er_lg` | ER(lg) | League earned runs | Earned runs the average league pitcher would allow over the same innings, with a park adjustment. 100 * er_lg / er gives ERA+. | `decimal1` | `baseball_reference_war.war_pitching.er_lg` |
| `outs` | Outs | Outs recorded | Innings pitched converted to outs (221.1 IP is 664 outs). | `int` | none |
| `pos` | Pos | [Positions](https://www.baseball-reference.com/about/bat_glossary.shtml) | Positions played, most games first, in the Baseball Reference style: 1-9 fielding positions, D designated hitter, H pinch hitter, R pinch runner. * means at least two thirds of team games, and positions after / have fewer than 10 games. Built from Lahman, so it is blank after 2025. | `text` | `lahman.appearances.g_all` |
| `awards` | Awards | [Awards](https://www.baseball-reference.com/about/bat_glossary.shtml) | All-Star selection, MVP, Cy Young and Rookie of the Year vote finish, Gold Glove, and Silver Slugger. Built from Lahman, so it is blank after 2025. | `text` | `lahman.awards_players.awardid`, `lahman.award_shares_players.awardid`, `lahman.all_star_full.playerid` |

Notes:

- `team_count`: Computed in the marts. A season with team_count above 1 shows team as 2TM, 3TM, and so on.
- `first_season`: Computed in the career mart.
- `last_season`: Computed in the career mart.
- `season_count`: Computed in the career mart.
- `player_name`: FanGraphs returns this as an HTML link, so staging strips the markup. Chadwick has name_first and name_last as a fallback.
- `birth_date`: Built from Chadwick birth_year, birth_month, and birth_day. It is null when any part is missing.
- `leg`: Added by the FanGraphs loader, not returned by the FanGraphs API.
- `is_postseason`: Added by the FanGraphs loader, not returned by the FanGraphs API.
- `er_lg`: Kept in the marts so season and career ERA+ can be computed from sums.
- `outs`: Computed from ip. Used to add innings exactly, since ip uses .1 and .2 for thirds.

### Counting

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `g` | G | [Games](https://www.mlb.com/glossary/standard-stats/games-played) | Games in which the player appeared. | `int` | `fangraphs.batting.g`, `fangraphs.pitching.g`, `fangraphs.fielding.g`, `baseball_reference_war.war_batting.g`, `baseball_reference_war.war_pitching.g`, `lahman.batting.g`, `lahman.pitching.g` |
| `gs` | GS | [Games started](https://www.mlb.com/glossary/standard-stats/games-started) | Games in which the player was in the starting lineup (batters) or was the starting pitcher (pitchers). | `int` | `fangraphs.pitching.gs`, `fangraphs.fielding.gs`, `baseball_reference_war.war_pitching.gs`, `lahman.pitching.gs` |
| `pa` | PA | [Plate appearances](https://www.mlb.com/glossary/standard-stats/plate-appearances) | Completed trips to the plate, including walks, hit-by-pitches, sacrifices, and reaching on interference. | `int` | `fangraphs.batting.pa`, `baseball_reference_war.war_batting.pa`, `statcast_batting_leaderboards.expected_stats.pa` |
| `ab` | AB | [At-bats](https://www.mlb.com/glossary/standard-stats/at-bats) | Plate appearances that do not end in a walk, hit-by-pitch, sacrifice, or interference. | `int` | `fangraphs.batting.ab`, `lahman.batting.ab`, `lahman.teams.ab` |
| `h` | H | [Hits](https://www.mlb.com/glossary/standard-stats/hits) | Times a batter reaches base on a batted ball without an error or fielder's choice. For pitchers, hits allowed. | `int` | `fangraphs.batting.h`, `fangraphs.pitching.h`, `lahman.batting.h`, `lahman.pitching.h`, `lahman.teams.h` |
| `singles` | 1B | [Singles](https://www.mlb.com/glossary/standard-stats/single) | Hits on which the batter reaches first base safely. Named in full because a column cannot start with a digit. | `int` | `fangraphs.batting._1b` |
| `doubles` | 2B | [Doubles](https://www.mlb.com/glossary/standard-stats/double) | Hits on which the batter reaches second base safely. | `int` | `fangraphs.batting._2b`, `lahman.batting._2b`, `lahman.teams._2b` |
| `triples` | 3B | [Triples](https://www.mlb.com/glossary/standard-stats/triple) | Hits on which the batter reaches third base safely. | `int` | `fangraphs.batting._3b`, `lahman.batting._3b`, `lahman.teams._3b` |
| `hr` | HR | [Home runs](https://www.mlb.com/glossary/standard-stats/home-run) | Hits that allow the batter to circle the bases without a fielding error. For pitchers, home runs allowed. | `int` | `fangraphs.batting.hr`, `fangraphs.pitching.hr`, `lahman.batting.hr`, `lahman.pitching.hr`, `lahman.teams.hr` |
| `r` | R | [Runs](https://www.mlb.com/glossary/standard-stats/runs) | Times a player crosses home plate. For pitchers, all runs allowed (earned or not). | `int` | `fangraphs.batting.r`, `fangraphs.pitching.r`, `lahman.batting.r`, `lahman.pitching.r`, `lahman.teams.r` |
| `er` | ER | [Earned runs](https://www.mlb.com/glossary/standard-stats/earned-run) | Runs allowed that scored without the help of an error or passed ball. | `int` | `fangraphs.pitching.er`, `lahman.pitching.er` |
| `rbi` | RBI | [Runs batted in](https://www.mlb.com/glossary/standard-stats/runs-batted-in) | Runs that score because of a batter's plate appearance, such as a hit, walk with bases loaded, or sacrifice fly. | `int` | `fangraphs.batting.rbi`, `lahman.batting.rbi` |
| `bb` | BB | [Walks](https://www.mlb.com/glossary/standard-stats/walk) | Plate appearances in which the batter is awarded first base after four balls (intentional walks included). For pitchers, walks allowed. | `int` | `fangraphs.batting.bb`, `fangraphs.pitching.bb`, `lahman.batting.bb`, `lahman.pitching.bb`, `lahman.teams.bb` |
| `tb` | TB | [Total bases](https://www.mlb.com/glossary/standard-stats/total-bases) | Hits plus doubles, plus two times triples, plus three times home runs. A single counts one base, a double two, a triple three, and a home run four. | `int` | none |
| `ibb` | IBB | [Intentional walks](https://www.mlb.com/glossary/standard-stats/intentional-walk) | Walks issued deliberately by the defense. | `int` | `fangraphs.batting.ibb`, `fangraphs.pitching.ibb`, `lahman.batting.ibb`, `lahman.pitching.ibb` |
| `so` | SO | [Strikeouts](https://www.mlb.com/glossary/standard-stats/strikeout) | Plate appearances that end on a third strike. For pitchers, strikeouts recorded. | `int` | `fangraphs.batting.so`, `fangraphs.pitching.so`, `lahman.batting.so`, `lahman.pitching.so`, `lahman.teams.so` |
| `hbp` | HBP | [Hit by pitch](https://www.mlb.com/glossary/standard-stats/hit-by-pitch) | Times a batter is awarded first base after being hit by a pitch. For pitchers, batters hit. | `int` | `fangraphs.batting.hbp`, `fangraphs.pitching.hbp`, `lahman.batting.hbp`, `lahman.pitching.hbp` |
| `sf` | SF | [Sacrifice flies](https://www.mlb.com/glossary/standard-stats/sacrifice-fly) | Fly outs that score a runner from third base. | `int` | `fangraphs.batting.sf`, `lahman.batting.sf`, `lahman.pitching.sf` |
| `sh` | SH | [Sacrifice hits](https://www.mlb.com/glossary/standard-stats/sacrifice-bunt) | Sacrifice bunts that advance a runner. | `int` | `fangraphs.batting.sh`, `lahman.batting.sh`, `lahman.pitching.sh` |
| `gdp` | GDP | [Grounded into double plays](https://www.mlb.com/glossary/standard-stats/grounded-into-double-play) | Times a batter hits into a double play on a ground ball. | `int` | `fangraphs.batting.gdp`, `lahman.batting.gidp` |
| `sb` | SB | [Stolen bases](https://www.mlb.com/glossary/standard-stats/stolen-base) | Bases a runner advances on his own while the pitcher is delivering the ball. | `int` | `fangraphs.batting.sb`, `lahman.batting.sb`, `lahman.teams.sb` |
| `cs` | CS | [Caught stealing](https://www.mlb.com/glossary/standard-stats/caught-stealing) | Times a runner is thrown out or tagged out while trying to steal. | `int` | `fangraphs.batting.cs`, `lahman.batting.cs`, `lahman.teams.cs` |
| `pitches` | Pitches | [Pitches seen or thrown](https://library.fangraphs.com/offense/plate-discipline/) | Pitches seen by the batter, or thrown by the pitcher. | `int` | `fangraphs.batting.pitches`, `fangraphs.pitching.pitches` |
| `w` | W | [Wins](https://www.mlb.com/glossary/standard-stats/win) | Pitcher wins. | `int` | `fangraphs.pitching.w`, `lahman.pitching.w` |
| `l` | L | [Losses](https://www.mlb.com/glossary/standard-stats/loss) | Pitcher losses. | `int` | `fangraphs.pitching.l`, `lahman.pitching.l` |
| `sv` | SV | [Saves](https://www.mlb.com/glossary/standard-stats/save) | Games a relief pitcher finishes while protecting a lead under the official save rules. | `int` | `fangraphs.pitching.sv`, `lahman.pitching.sv` |
| `hld` | HLD | [Holds](https://www.mlb.com/glossary/standard-stats/hold) | Relief appearances in which a pitcher enters in a save situation, records at least one out, and leaves with the lead without finishing the game. | `int` | `fangraphs.pitching.hld` |
| `bs` | BS | [Blown saves](https://www.mlb.com/glossary/standard-stats/blown-save) | Save opportunities in which the pitcher allows the tying or go-ahead run. | `int` | `fangraphs.pitching.bs` |
| `cg` | CG | [Complete games](https://www.mlb.com/glossary/standard-stats/complete-game) | Games a pitcher starts and finishes. | `int` | `fangraphs.pitching.cg`, `lahman.pitching.cg` |
| `sho` | ShO | [Shutouts](https://www.mlb.com/glossary/standard-stats/shutout) | Complete games in which the pitcher allows no runs. | `int` | `fangraphs.pitching.sho`, `lahman.pitching.sho` |
| `qs` | QS | [Quality starts](https://www.mlb.com/glossary/standard-stats/quality-start) | Starts in which the pitcher goes at least six innings and allows three or fewer earned runs. | `int` | `fangraphs.pitching.qs` |
| `ip` | IP | [Innings pitched](https://www.mlb.com/glossary/standard-stats/innings-pitched) | Outs recorded by a pitcher divided by three, written with .1 and .2 for one and two extra outs. | `ip` | `fangraphs.pitching.ip`, `lahman.pitching.ipouts` |
| `tbf` | TBF | [Total batters faced](https://www.mlb.com/glossary/standard-stats/batters-faced) | Number of plate appearances against a pitcher. | `int` | `fangraphs.pitching.tbf`, `lahman.pitching.bfp` |
| `bk` | BK | [Balks](https://www.mlb.com/glossary/standard-stats/balk) | Illegal pitching motions that let baserunners advance one base. | `int` | `fangraphs.pitching.bk` |
| `wp` | WP | [Wild pitches](https://www.mlb.com/glossary/standard-stats/wild-pitch) | Pitches so far from the catcher's reach that a baserunner advances. | `int` | `fangraphs.pitching.wp` |

Notes:

- `singles`: Lahman has no singles column. A staging model derives it as h - doubles - triples - hr.
- `tb`: Computed in the marts from hits and extra-base hits. No loader column holds it.
- `sb`: fangraphs.fielding.sb is steals against a catcher. That is a different stat, see sb_against.
- `cs`: fangraphs.fielding.cs is runners caught by a catcher. See cs_by_catcher.
- `ip`: Lahman stores outs (ipouts). A staging model converts to innings.

### Rate

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `avg` | AVG | [Batting average](https://www.mlb.com/glossary/standard-stats/batting-average) | A player's hits divided by their at-bats. For pitchers, the batting average of opposing hitters. | `rate3` | `fangraphs.batting.avg`, `fangraphs.pitching.avg`, `lahman.pitching.baopp` |
| `obp` | OBP | [On-base percentage](https://www.mlb.com/glossary/standard-stats/on-base-percentage) | How often a batter reaches base, calculated as (H + BB + HBP) / (AB + BB + HBP + SF). | `rate3` | `fangraphs.batting.obp` |
| `slg` | SLG | [Slugging percentage](https://www.mlb.com/glossary/standard-stats/slugging-percentage) | Total bases divided by at-bats, so extra-base hits count for more. | `rate3` | `fangraphs.batting.slg` |
| `ops` | OPS | [On-base plus slugging](https://www.mlb.com/glossary/standard-stats/on-base-plus-slugging) | OBP plus SLG. | `rate3` | `fangraphs.batting.ops` |
| `iso` | ISO | [Isolated power](https://library.fangraphs.com/offense/iso/) | Slugging percentage minus batting average. Measures extra-base power. | `rate3` | `fangraphs.batting.iso` |
| `babip` | BABIP | [Batting average on balls in play](https://library.fangraphs.com/offense/babip/) | Batting average counting only balls put in play, calculated as (H - HR) / (AB - SO - HR + SF). For pitchers, the same figure for batters they faced. | `rate3` | `fangraphs.batting.babip`, `fangraphs.pitching.babip` |
| `bb_pct` | BB% | [Walk rate](https://library.fangraphs.com/offense/rate-stats/) | Walks divided by plate appearances. For pitchers, walks divided by batters faced. | `pct1` | `fangraphs.batting.bb_pct`, `fangraphs.pitching.bb_pct` |
| `k_pct` | K% | [Strikeout rate](https://library.fangraphs.com/offense/rate-stats/) | Strikeouts divided by plate appearances. For pitchers, strikeouts divided by batters faced. | `pct1` | `fangraphs.batting.k_pct`, `fangraphs.pitching.k_pct` |
| `bb_k` | BB/K | [Walk-to-strikeout ratio](https://library.fangraphs.com/offense/rate-stats/) | Walks divided by strikeouts. | `decimal2` | `fangraphs.batting.bb_per_k` |
| `woba` | wOBA | [Weighted on-base average](https://library.fangraphs.com/offense/woba/) | An on-base average that weights each way of reaching base by its run value, scaled to look like OBP. | `rate3` | `fangraphs.batting.w_oba`, `statcast_batting_leaderboards.expected_stats.woba` |
| `wrc_plus` | wRC+ | [Weighted runs created plus](https://library.fangraphs.com/offense/wrc/) | Total offensive value per plate appearance, adjusted for park and league. 100 is league average and each point above is one percent better. | `index` | `fangraphs.batting.w_rc_plus` |
| `ops_plus` | OPS+ | [OPS plus](https://www.baseball-reference.com/about/bat_glossary.shtml) | OPS adjusted for park and league, scaled so 100 is average. Baseball Reference's version, which is calculated differently from wRC+. | `index` | `baseball_reference_war.war_batting.ops_plus` |
| `avg_plus` | AVG+ | [Batting average plus (needs review)](https://library.fangraphs.com/offense/rate-stats/) | Batting average relative to the league, scaled so 100 is average. All FanGraphs "plus" rates (BB%+, K%+, OBP+, SLG+, ISO+, BABIP+) follow the same idea. | `index` | `fangraphs.batting.avg_plus`, `fangraphs.pitching.avg_plus` |
| `win_pct` | W-L% | [Win-loss percentage](https://www.baseball-reference.com/about/pitch_glossary.shtml) | Wins divided by wins plus losses. | `rate3` | none |
| `era` | ERA | [Earned run average](https://www.mlb.com/glossary/standard-stats/earned-run-average) | Earned runs allowed per nine innings pitched. | `decimal2` | `fangraphs.pitching.era`, `lahman.pitching.era` |
| `whip` | WHIP | [Walks plus hits per inning pitched](https://www.mlb.com/glossary/standard-stats/walks-and-hits-per-inning-pitched) | Walks plus hits allowed, divided by innings pitched. | `decimal2` | `fangraphs.pitching.whip` |
| `k_9` | K/9 | [Strikeouts per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | Strikeouts per nine innings pitched. | `decimal2` | `fangraphs.pitching.k_per_9` |
| `bb_9` | BB/9 | [Walks per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | Walks per nine innings pitched. | `decimal2` | `fangraphs.pitching.bb_per_9` |
| `h_9` | H/9 | [Hits per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | Hits allowed per nine innings pitched. | `decimal2` | `fangraphs.pitching.h_per_9` |
| `hr_9` | HR/9 | [Home runs per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | Home runs allowed per nine innings pitched. | `decimal2` | `fangraphs.pitching.hr_per_9` |
| `k_bb` | K/BB | [Strikeout-to-walk ratio](https://library.fangraphs.com/pitching/rate-stats/) | Strikeouts divided by walks. | `decimal2` | `fangraphs.pitching.k_per_bb` |
| `lob_pct` | LOB% | [Left on base percentage](https://library.fangraphs.com/pitching/lob/) | Share of baserunners a pitcher strands. | `pct1` | `fangraphs.pitching.lob_pct` |
| `fip` | FIP | [Fielding independent pitching](https://library.fangraphs.com/pitching/fip/) | An ERA-scale estimate of pitcher performance using only strikeouts, walks, hit batters, and home runs. | `decimal2` | `fangraphs.pitching.fip` |
| `xfip` | xFIP | [Expected fielding independent pitching](https://library.fangraphs.com/pitching/xfip/) | FIP with the pitcher's home runs replaced by the league-average rate per fly ball. | `decimal2` | `fangraphs.pitching.x_fip` |
| `siera` | SIERA | [Skill-interactive ERA](https://library.fangraphs.com/pitching/siera/) | An ERA estimator that uses strikeouts, walks, and batted-ball mix, and accounts for how those interact. | `decimal2` | `fangraphs.pitching.siera` |
| `tera` | tERA | [True average runs ERA](https://library.fangraphs.com/pitching/tera/) | ERA estimate based on the type and direction of each batted ball a pitcher allowed. | `decimal2` | `fangraphs.pitching.t_era` |
| `xera` | xERA | [Expected ERA](https://www.mlb.com/glossary/statcast/expected-era) | ERA estimated from the quality of contact allowed (exit velocity and launch angle) plus walks and strikeouts, from Statcast. | `decimal2` | `fangraphs.pitching.x_era`, `statcast_pitching_leaderboards.expected_stats.xera` |
| `era_minus` | ERA- | [ERA minus (needs review)](https://library.fangraphs.com/pitching/era-fip-xfip-/) | ERA adjusted for park and league, where 100 is average and lower is better. | `index` | `fangraphs.pitching.era_minus` |
| `fip_minus` | FIP- | [FIP minus (needs review)](https://library.fangraphs.com/pitching/era-fip-xfip-/) | FIP adjusted for park and league, where 100 is average and lower is better. | `index` | `fangraphs.pitching.fip_minus` |
| `era_plus` | ERA+ | [ERA plus](https://www.baseball-reference.com/about/pitch_glossary.shtml) | ERA adjusted for park and league, where 100 is average and higher is better. Baseball Reference's version. | `index` | `baseball_reference_war.war_pitching.era_plus` |
| `era_minus_fip` | E-F | [ERA minus FIP](https://library.fangraphs.com/pitching/fip/) | The gap between a pitcher's ERA and FIP. A positive number means ERA is worse than FIP suggests. | `decimal2` | `fangraphs.pitching.era_minus_fip` |

Notes:

- `avg`: Lahman has no batting average column for batters. A staging model derives it as h / ab.
- `bb_pct`: The live database was loaded under an older naming convention that wrote this column as bbx. Reload FanGraphs to get bb_pct.
- `avg_plus`: The sibling columns (bb_pct_plus, k_pct_plus, obp_plus, slg_plus, iso_plus, babip_plus) are covered by the same definition. Add individual entries when a mart uses them.
- `win_pct`: Computed in the marts from w and l.

### Value

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `wraa` | wRAA | [Weighted runs above average](https://library.fangraphs.com/offense/wraa/) | Runs a batter contributed above a league-average hitter, based on wOBA. | `signed1` | `fangraphs.batting.w_raa` |
| `wrc` | wRC | [Weighted runs created](https://library.fangraphs.com/offense/wrc/) | Runs a batter created, based on wOBA and plate appearances. | `int` | `fangraphs.batting.w_rc` |
| `tob_lg` | TOB lg | [League times on base](https://www.baseball-reference.com/about/bat_glossary.shtml) | Times on base (hits, walks, and hit-by-pitches) by the league's batters, scaled to the player's plate appearances. It is the league baseline in the OPS+ formula. | `decimal1` | `baseball_reference_war.war_batting.tob_lg` |
| `tb_lg` | TB lg | [League total bases](https://www.baseball-reference.com/about/bat_glossary.shtml) | Total bases by the league's batters, scaled to the player's at-bats. It is the league slugging baseline in the OPS+ formula. | `decimal1` | `baseball_reference_war.war_batting.tb_lg` |
| `spd` | Spd | [Speed score](https://library.fangraphs.com/offense/spd/) | Bill James' speed score, from stolen base frequency and success, triples, runs scored, and double plays avoided. | `decimal1` | `fangraphs.batting.spd` |
| `bsr` | BsR | [Base running runs (needs review)](https://library.fangraphs.com/offense/bsr/) | Runs above average from all base running: stolen bases (wSB), ultimate base running (UBR), and grounding into double plays (wGDP). | `signed1` | `fangraphs.batting.base_running` |
| `wsb` | wSB | [Weighted stolen base runs (needs review)](https://library.fangraphs.com/offense/wsb/) | Runs above average from stolen bases and caught stealing. | `signed1` | `fangraphs.batting.w_bs_r` |
| `ubr` | UBR | [Ultimate base running](https://library.fangraphs.com/offense/ubr/) | Runs above average from non-stolen-base running, such as taking extra bases on hits. | `signed1` | `fangraphs.batting.ubr` |
| `wgdp` | wGDP | [Grounded into double play runs (needs review)](https://library.fangraphs.com/offense/wgdp/) | Runs above average from avoiding (or hitting into) double plays. | `signed1` | `fangraphs.batting.gdp_runs` |
| `fwar` | fWAR | [Wins above replacement (FanGraphs)](https://library.fangraphs.com/misc/war/) | Wins a player added beyond a replacement-level player, using FanGraphs' method (wRC-based offense, UZR/DRS-based defense, FIP-based pitching). | `signed1` | `fangraphs.batting.war`, `fangraphs.pitching.war` |
| `bwar` | bWAR | [Wins above replacement (Baseball Reference)](https://www.baseball-reference.com/about/war_explained.shtml) | Wins a player added beyond a replacement-level player, using Baseball Reference's method. | `signed1` | `baseball_reference_war.war_batting.war`, `baseball_reference_war.war_pitching.war` |
| `bwar_off` | oWAR | [Offensive WAR (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_position.shtml) | The part of bWAR from batting and base running, before the positional adjustment. | `signed1` | `baseball_reference_war.war_batting.war_off` |
| `bwar_def` | dWAR | [Defensive WAR (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_position.shtml) | The part of bWAR from fielding. | `signed1` | `baseball_reference_war.war_batting.war_def` |
| `bwar_rep` | WAR_rep | [Replacement-level wins (Baseball Reference) (needs review)](https://www.baseball-reference.com/about/war_explained.shtml) | Wins credited for playing time against a replacement-level baseline, included in bWAR. | `signed1` | `baseball_reference_war.war_batting.war_rep`, `baseball_reference_war.war_pitching.war_rep` |
| `bwar_waa` | WAA | [Wins above average (Baseball Reference)](https://www.baseball-reference.com/about/war_explained.shtml) | Wins above a league-average player, instead of a replacement-level one. | `signed1` | `baseball_reference_war.war_batting.waa`, `baseball_reference_war.war_pitching.waa` |
| `bwar_runs_bat` | Rbat | [Batting runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_wraa.shtml) | Runs above average from hitting, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_bat` |
| `bwar_runs_br` | Rbaser | [Base running runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_wraa.shtml) | Runs above average from base running, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_br` |
| `bwar_runs_dp` | Rdp | [Double play runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_wraa.shtml) | Runs above average from avoiding grounding into double plays, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_dp` |
| `bwar_runs_field` | Rfield | [Fielding runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_glossary.shtml) | Runs above average from fielding, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_field` |
| `bwar_runs_position` | Rpos | [Positional adjustment runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_position.shtml) | Runs credited or debited for the difficulty of the position played, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_position` |
| `bwar_runs_replacement` | Rrep | [Replacement runs (Baseball Reference)](https://www.baseball-reference.com/about/war_explained.shtml) | Runs a replacement-level player would add over the same playing time, used in bWAR. | `signed1` | `baseball_reference_war.war_batting.runs_replacement` |
| `bat_runs` | Batting | [Batting runs (FanGraphs) (needs review)](https://library.fangraphs.com/war/war-position-players/) | Runs above average from hitting and base running, the offense input to fWAR before the positional adjustment. | `signed1` | `fangraphs.batting.batting` |
| `fld_runs` | Fielding | [Fielding runs (FanGraphs)](https://library.fangraphs.com/war/war-position-players/) | Runs above average from fielding, the defense input to fWAR. | `signed1` | `fangraphs.batting.fielding` |
| `rep_runs` | Replacement | [Replacement runs (FanGraphs)](https://library.fangraphs.com/war/war-position-players/) | Runs added by playing time against a replacement-level baseline, an input to fWAR. | `signed1` | `fangraphs.batting.replacement` |
| `pos_runs` | Positional | [Positional adjustment runs (FanGraphs)](https://library.fangraphs.com/war/war-position-players/) | Runs credited or debited for the difficulty of the position played, an input to fWAR. | `signed1` | `fangraphs.batting.positional` |
| `lg_runs` | wLeague | [League adjustment runs (FanGraphs) (needs review)](https://library.fangraphs.com/war/war-position-players/) | Run adjustment that sets the league average to the right replacement baseline, an input to fWAR. | `signed1` | `fangraphs.batting.w_league` |
| `off_runs` | False | [Offensive runs (FanGraphs)](https://library.fangraphs.com/war/war-position-players/) | Batting runs plus base running runs. | `signed1` | `fangraphs.batting.offense` |
| `def_runs` | Def | [Defensive runs (FanGraphs)](https://library.fangraphs.com/war/war-position-players/) | Fielding runs plus the positional adjustment. | `signed1` | `fangraphs.batting.defense` |
| `rar` | RAR | [Runs above replacement](https://library.fangraphs.com/misc/war/) | Runs a player added beyond a replacement-level player. WAR is RAR divided by the runs-per-win figure for the season. | `signed1` | `fangraphs.batting.rar`, `fangraphs.pitching.rar` |
| `ra9_war` | RA9-WAR | [Runs allowed per nine WAR (needs review)](https://library.fangraphs.com/misc/war/) | Pitcher WAR computed from runs allowed per nine innings instead of FIP. | `signed1` | `fangraphs.pitching.ra9_wins` |

Notes:

- `tob_lg`: Summed across a player's stints, seasons, and careers to recompute OPS+.
- `tb_lg`: Summed across a player's stints, seasons, and careers to recompute OPS+.
- `wsb`: The loaded column comes from the FanGraphs API key wBsR. Confirm it is the stolen-base component before building a mart on it.
- `fwar`: Not the same stat as bwar. The two use different run values, defense, and replacement levels.
- `ra9_war`: The loaded column comes from the FanGraphs API key RA9-Wins. Confirm it is RA9-WAR before building a mart on it.

### Situational

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `wpa` | WPA | [Win probability added](https://library.fangraphs.com/misc/wpa/) | Sum of the change in the team's win probability across a player's plate appearances (or batters faced). | `signed1` | `fangraphs.batting.wpa`, `fangraphs.pitching.wpa` |
| `re24` | RE24 | [Run expectancy based on 24 base-out states](https://library.fangraphs.com/misc/re24/) | Runs a player added or cost, based on the change in run expectancy across the 24 base-out states. | `signed1` | `fangraphs.batting.re24`, `fangraphs.pitching.re24` |
| `rew` | REW | [Run expectancy wins](https://library.fangraphs.com/misc/re24/) | RE24 converted to wins. | `signed1` | `fangraphs.batting.rew`, `fangraphs.pitching.rew` |
| `p_li` | pLI | [Average leverage index](https://library.fangraphs.com/misc/li/) | How high-pressure the situations a player faced were on average. 1.0 is an average situation. | `decimal2` | `fangraphs.batting.p_li`, `fangraphs.pitching.p_li` |
| `clutch` | Clutch | [Clutch](https://library.fangraphs.com/misc/clutch/) | How much better or worse a player performed in high-leverage situations than in a neutral context. | `decimal2` | `fangraphs.batting.clutch`, `fangraphs.pitching.clutch` |
| `wpa_per_li` | WPA/LI | [Context-neutral win probability added (needs review)](https://library.fangraphs.com/misc/wpa/) | WPA divided by the leverage of each situation, which removes the effect of when the plays happened. | `signed1` | `fangraphs.batting.wpa_per_li`, `fangraphs.pitching.wpa_per_li` |
| `gm_li` | gmLI | [Leverage index at game entry](https://library.fangraphs.com/misc/li/) | Average leverage index when a reliever enters the game. | `decimal2` | `fangraphs.pitching.gm_li` |

### Batted ball

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `gb_pct` | GB% | [Ground ball rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play that are ground balls. For pitchers, ground balls induced. | `pct1` | `fangraphs.batting.gb_pct`, `fangraphs.pitching.gb_pct` |
| `ld_pct` | LD% | [Line drive rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play that are line drives. | `pct1` | `fangraphs.batting.ld_pct`, `fangraphs.pitching.ld_pct` |
| `fb_pct` | FB% | [Fly ball rate (needs review)](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play that are fly balls. FanGraphs also returns fastball usage under the similar name FB%1, which the loader names fastball_pct. | `pct1` | `fangraphs.batting.fb_pct`, `fangraphs.pitching.fb_pct` |
| `gb_fb` | GB/FB | [Ground ball to fly ball ratio](https://library.fangraphs.com/offense/batted-ball/) | Ground balls divided by fly balls. | `decimal2` | `fangraphs.batting.gb_per_fb`, `fangraphs.pitching.gb_per_fb` |
| `hr_fb` | HR/FB | [Home run per fly ball rate](https://library.fangraphs.com/offense/batted-ball/) | Share of fly balls that become home runs. | `pct1` | `fangraphs.batting.hr_per_fb`, `fangraphs.pitching.hr_per_fb` |
| `iffb_pct` | IFFB% | [Infield fly ball rate](https://library.fangraphs.com/offense/batted-ball/) | Share of fly balls that are infield pop-ups. | `pct1` | `fangraphs.batting.iffb_pct`, `fangraphs.pitching.iffb_pct` |
| `pull_pct` | Pull% | [Pull rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit to the pull side. | `pct1` | `fangraphs.batting.pull_pct`, `fangraphs.pitching.pull_pct` |
| `cent_pct` | Cent% | [Center rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit to center field. | `pct1` | `fangraphs.batting.cent_pct`, `fangraphs.pitching.cent_pct` |
| `oppo_pct` | Oppo% | [Opposite field rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit to the opposite field. | `pct1` | `fangraphs.batting.oppo_pct`, `fangraphs.pitching.oppo_pct` |
| `soft_pct` | Soft% | [Soft contact rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit softly, per FanGraphs' (Inside Edge) contact classification. | `pct1` | `fangraphs.batting.soft_pct`, `fangraphs.pitching.soft_pct` |
| `med_pct` | Med% | [Medium contact rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit with medium contact. | `pct1` | `fangraphs.batting.med_pct`, `fangraphs.pitching.med_pct` |
| `hard_pct` | Hard% | [Hard contact rate](https://library.fangraphs.com/offense/batted-ball/) | Share of balls in play hit hard. | `pct1` | `fangraphs.batting.hard_pct`, `fangraphs.pitching.hard_pct` |
| `gb` | GB | [Ground balls](https://library.fangraphs.com/offense/batted-ball/) | Batted balls hit on the ground. | `int` | `fangraphs.batting.gb`, `fangraphs.pitching.gb` |
| `fb` | FB | [Fly balls](https://library.fangraphs.com/offense/batted-ball/) | Batted balls hit in the air as fly balls. | `int` | `fangraphs.batting.fb`, `fangraphs.pitching.fb` |
| `ld` | LD | [Line drives](https://library.fangraphs.com/offense/batted-ball/) | Batted balls hit on a line. | `int` | `fangraphs.batting.ld`, `fangraphs.pitching.ld` |
| `iffb` | IFFB | [Infield fly balls](https://library.fangraphs.com/offense/batted-ball/) | Fly balls that stay in the infield. | `int` | `fangraphs.batting.iffb`, `fangraphs.pitching.iffb` |
| `ifh` | IFH | [Infield hits](https://library.fangraphs.com/offense/batted-ball/) | Hits that stay in the infield. | `int` | `fangraphs.batting.ifh`, `fangraphs.pitching.ifh` |
| `bu` | BU | [Bunts](https://library.fangraphs.com/offense/batted-ball/) | Bunted balls. | `int` | `fangraphs.batting.bu`, `fangraphs.pitching.bu` |
| `buh` | BUH | [Bunt hits](https://library.fangraphs.com/offense/batted-ball/) | Hits on bunts. | `int` | `fangraphs.batting.buh`, `fangraphs.pitching.buh` |
| `pull` | Pull | [Pulled balls](https://library.fangraphs.com/offense/batted-ball/) | Balls in play hit to the batter's pull side. | `int` | `fangraphs.batting.pull`, `fangraphs.pitching.pull` |
| `cent` | Cent | [Balls to center](https://library.fangraphs.com/offense/batted-ball/) | Balls in play hit to the middle of the field. | `int` | `fangraphs.batting.cent`, `fangraphs.pitching.cent` |
| `oppo` | Oppo | [Opposite field balls](https://library.fangraphs.com/offense/batted-ball/) | Balls in play hit to the opposite field. | `int` | `fangraphs.batting.oppo`, `fangraphs.pitching.oppo` |
| `soft` | Soft | [Soft-hit balls](https://library.fangraphs.com/offense/batted-ball/) | Balls in play classed as soft contact. | `int` | `fangraphs.batting.soft`, `fangraphs.pitching.soft` |
| `med` | Med | [Medium-hit balls](https://library.fangraphs.com/offense/batted-ball/) | Balls in play classed as medium contact. | `int` | `fangraphs.batting.med`, `fangraphs.pitching.med` |
| `hard` | Hard | [Hard-hit balls (batted ball data)](https://library.fangraphs.com/offense/batted-ball/) | Balls in play classed as hard contact by the batted ball data provider. Not the same as Statcast hard-hit balls. | `int` | `fangraphs.batting.hard`, `fangraphs.pitching.hard` |
| `ifh_pct` | IFH% | [Infield hit rate](https://library.fangraphs.com/offense/batted-ball/) | Infield hits divided by ground balls. | `pct1` | `fangraphs.batting.ifh_pct`, `fangraphs.pitching.ifh_pct` |
| `buh_pct` | BUH% | [Bunt hit rate](https://library.fangraphs.com/offense/batted-ball/) | Bunt hits divided by bunts. | `pct1` | `fangraphs.batting.buh_pct`, `fangraphs.pitching.buh_pct` |

### Plate discipline

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `o_swing_pct` | O-Swing% | [Chase rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of pitches outside the strike zone that the batter swings at. | `pct1` | `fangraphs.batting.o_swing_pct`, `fangraphs.pitching.o_swing_pct` |
| `z_swing_pct` | Z-Swing% | [Zone swing rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of pitches inside the strike zone that the batter swings at. | `pct1` | `fangraphs.batting.z_swing_pct`, `fangraphs.pitching.z_swing_pct` |
| `swing_pct` | Swing% | [Swing rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of all pitches the batter swings at. | `pct1` | `fangraphs.batting.swing_pct`, `fangraphs.pitching.swing_pct` |
| `o_contact_pct` | O-Contact% | [Chase contact rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of swings at pitches outside the zone that make contact. | `pct1` | `fangraphs.batting.o_contact_pct`, `fangraphs.pitching.o_contact_pct` |
| `z_contact_pct` | Z-Contact% | [Zone contact rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of swings at pitches inside the zone that make contact. | `pct1` | `fangraphs.batting.z_contact_pct`, `fangraphs.pitching.z_contact_pct` |
| `contact_pct` | Contact% | [Contact rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of swings that make contact. | `pct1` | `fangraphs.batting.contact_pct`, `fangraphs.pitching.contact_pct` |
| `zone_pct` | Zone% | [Zone rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of pitches thrown inside the strike zone. | `pct1` | `fangraphs.batting.zone_pct`, `fangraphs.pitching.zone_pct` |
| `f_strike_pct` | F-Strike% | [First-pitch strike rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of plate appearances that begin with a strike. | `pct1` | `fangraphs.batting.f_strike_pct`, `fangraphs.pitching.f_strike_pct` |
| `swstr_pct` | SwStr% | [Swinging strike rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of all pitches that are swinging strikes. | `pct1` | `fangraphs.batting.sw_str_pct`, `fangraphs.pitching.sw_str_pct` |
| `cstr_pct` | CStr% | [Called strike rate](https://library.fangraphs.com/offense/plate-discipline/) | Share of all pitches that are called strikes. | `pct1` | `fangraphs.batting.c_str_pct`, `fangraphs.pitching.c_str_pct` |
| `csw_pct` | CSW% | [Called plus swinging strike rate](https://library.fangraphs.com/offense/plate-discipline/) | Called strikes plus whiffs, divided by total pitches. | `pct1` | `fangraphs.batting.c_plus_sw_str_pct`, `fangraphs.pitching.c_plus_sw_str_pct` |
| `balls` | Balls | [Balls](https://library.fangraphs.com/offense/plate-discipline/) | Pitches called balls, including walks and hit batters as the data provider counts them. | `int` | `fangraphs.batting.balls`, `fangraphs.pitching.balls` |
| `strikes` | Strikes | [Strikes](https://library.fangraphs.com/offense/plate-discipline/) | Pitches that counted as strikes, including balls put in play. | `int` | `fangraphs.batting.strikes`, `fangraphs.pitching.strikes` |
| `sc_h_zone_pct` | SC H Zone% | [Statcast heart zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the heart region, from Statcast. | `pct1` | `fangraphs.batting.sc_h_zone_pct`, `fangraphs.pitching.sc_h_zone_pct` |
| `sc_h_swing_pct` | SC H Swing% | [Statcast heart zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the heart region, from Statcast. | `pct1` | `fangraphs.batting.sc_h_swing_pct`, `fangraphs.pitching.sc_h_swing_pct` |
| `sc_h_contact_pct` | SC H Contact% | [Statcast heart zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the heart region, from Statcast. | `pct1` | `fangraphs.batting.sc_h_contact_pct`, `fangraphs.pitching.sc_h_contact_pct` |
| `sc_s_zone_pct` | SC S Zone% | [Statcast shadow zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_s_zone_pct`, `fangraphs.pitching.sc_s_zone_pct` |
| `sc_s_swing_pct` | SC S Swing% | [Statcast shadow zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_s_swing_pct`, `fangraphs.pitching.sc_s_swing_pct` |
| `sc_s_contact_pct` | SC S Contact% | [Statcast shadow zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_s_contact_pct`, `fangraphs.pitching.sc_s_contact_pct` |
| `sc_c_zone_pct` | SC C Zone% | [Statcast chase zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the chase region, from Statcast. | `pct1` | `fangraphs.batting.sc_c_zone_pct`, `fangraphs.pitching.sc_c_zone_pct` |
| `sc_c_swing_pct` | SC C Swing% | [Statcast chase zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the chase region, from Statcast. | `pct1` | `fangraphs.batting.sc_c_swing_pct`, `fangraphs.pitching.sc_c_swing_pct` |
| `sc_c_contact_pct` | SC C Contact% | [Statcast chase zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the chase region, from Statcast. | `pct1` | `fangraphs.batting.sc_c_contact_pct`, `fangraphs.pitching.sc_c_contact_pct` |
| `sc_w_zone_pct` | SC W Zone% | [Statcast waste zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the waste region, from Statcast. | `pct1` | `fangraphs.batting.sc_w_zone_pct`, `fangraphs.pitching.sc_w_zone_pct` |
| `sc_w_swing_pct` | SC W Swing% | [Statcast waste zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the waste region, from Statcast. | `pct1` | `fangraphs.batting.sc_w_swing_pct`, `fangraphs.pitching.sc_w_swing_pct` |
| `sc_w_contact_pct` | SC W Contact% | [Statcast waste zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the waste region, from Statcast. | `pct1` | `fangraphs.batting.sc_w_contact_pct`, `fangraphs.pitching.sc_w_contact_pct` |
| `sc_si_zone_pct` | SC Si Zone% | [Statcast inner shadow zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the inner shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_si_zone_pct`, `fangraphs.pitching.sc_si_zone_pct` |
| `sc_si_swing_pct` | SC Si Swing% | [Statcast inner shadow zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the inner shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_si_swing_pct`, `fangraphs.pitching.sc_si_swing_pct` |
| `sc_si_contact_pct` | SC Si Contact% | [Statcast inner shadow zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the inner shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_si_contact_pct`, `fangraphs.pitching.sc_si_contact_pct` |
| `sc_so_zone_pct` | SC So Zone% | [Statcast outer shadow zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the outer shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_so_zone_pct`, `fangraphs.pitching.sc_so_zone_pct` |
| `sc_so_swing_pct` | SC So Swing% | [Statcast outer shadow zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the outer shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_so_swing_pct`, `fangraphs.pitching.sc_so_swing_pct` |
| `sc_so_contact_pct` | SC So Contact% | [Statcast outer shadow zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the outer shadow region, from Statcast. | `pct1` | `fangraphs.batting.sc_so_contact_pct`, `fangraphs.pitching.sc_so_contact_pct` |
| `sc_z_zone_pct` | SC Z Zone% | [Statcast strike zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the strike region, from Statcast. | `pct1` | `fangraphs.batting.sc_z_zone_pct`, `fangraphs.pitching.sc_z_zone_pct` |
| `sc_z_swing_pct` | SC Z Swing% | [Statcast strike zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the strike region, from Statcast. | `pct1` | `fangraphs.batting.sc_z_swing_pct`, `fangraphs.pitching.sc_z_swing_pct` |
| `sc_z_contact_pct` | SC Z Contact% | [Statcast strike zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the strike region, from Statcast. | `pct1` | `fangraphs.batting.sc_z_contact_pct`, `fangraphs.pitching.sc_z_contact_pct` |
| `sc_o_zone_pct` | SC O Zone% | [Statcast outside-the-zone zone rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Share of pitches in the outside-the-zone region, from Statcast. | `pct1` | `fangraphs.batting.sc_o_zone_pct`, `fangraphs.pitching.sc_o_zone_pct` |
| `sc_o_swing_pct` | SC O Swing% | [Statcast outside-the-zone zone swing rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Swings divided by pitches in the outside-the-zone region, from Statcast. | `pct1` | `fangraphs.batting.sc_o_swing_pct`, `fangraphs.pitching.sc_o_swing_pct` |
| `sc_o_contact_pct` | SC O Contact% | [Statcast outside-the-zone zone contact rate](https://baseballsavant.mlb.com/leaderboard/swing-take) | Contact divided by swings in the outside-the-zone region, from Statcast. | `pct1` | `fangraphs.batting.sc_o_contact_pct`, `fangraphs.pitching.sc_o_contact_pct` |
| `pi_o_swing_pct` | PI O-Swing% | [Pitch Info O-Swing%](https://library.fangraphs.com/offense/plate-discipline/) | Swings at pitches outside the zone, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_o_swing_pct`, `fangraphs.pitching.pi_o_swing_pct` |
| `pi_z_swing_pct` | PI Z-Swing% | [Pitch Info Z-Swing%](https://library.fangraphs.com/offense/plate-discipline/) | Swings at pitches in the zone, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_z_swing_pct`, `fangraphs.pitching.pi_z_swing_pct` |
| `pi_swing_pct` | PI Swing% | [Pitch Info Swing%](https://library.fangraphs.com/offense/plate-discipline/) | Swing rate, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_swing_pct`, `fangraphs.pitching.pi_swing_pct` |
| `pi_o_contact_pct` | PI O-Contact% | [Pitch Info O-Contact%](https://library.fangraphs.com/offense/plate-discipline/) | Contact on swings outside the zone, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_o_contact_pct`, `fangraphs.pitching.pi_o_contact_pct` |
| `pi_z_contact_pct` | PI Z-Contact% | [Pitch Info Z-Contact%](https://library.fangraphs.com/offense/plate-discipline/) | Contact on swings in the zone, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_z_contact_pct`, `fangraphs.pitching.pi_z_contact_pct` |
| `pi_contact_pct` | PI Contact% | [Pitch Info Contact%](https://library.fangraphs.com/offense/plate-discipline/) | Contact rate, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_contact_pct`, `fangraphs.pitching.pi_contact_pct` |
| `pi_zone_pct` | PI Zone% | [Pitch Info Zone%](https://library.fangraphs.com/offense/plate-discipline/) | Share of pitches in the zone, measured with Pitch Info data. | `pct1` | `fangraphs.batting.pi_zone_pct`, `fangraphs.pitching.pi_zone_pct` |

### Pitch quality

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `stuff_plus` | Stuff+ | [Stuff plus (needs review)](https://library.fangraphs.com/pitching/stuff-location-and-pitching-primer/) | A model score for the physical quality of a pitcher's pitches (velocity, movement, release), where 100 is average. | `index` | `fangraphs.pitching.sp_stuff` |
| `pitchingbot_overall` | PB Overall | [PitchingBot overall grade (needs review)](https://library.fangraphs.com/pitching/pitchingbot-pitch-modeling-primer/) | Overall grade for a pitcher from the PitchingBot model, on a 20-80 scouting scale. | `int` | `fangraphs.pitching.pb_overall` |

Notes:

- `stuff_plus`: FanGraphs also publishes the sp_location and sp_pitching columns (Location+ and Pitching+). Add entries when a mart uses them.

### Statcast

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `ev` | EV | [Average exit velocity](https://baseballsavant.mlb.com/csv-docs) | Average speed of the ball off the bat on batted balls, in mph. | `mph1` | `statcast_batting_leaderboards.exit_velo_barrels.avg_hit_speed`, `statcast_pitching_leaderboards.exit_velo_barrels.avg_hit_speed`, `fangraphs.batting.ev`, `fangraphs.pitching.ev` |
| `max_ev` | maxEV | [Maximum exit velocity](https://baseballsavant.mlb.com/csv-docs) | Hardest-hit ball of the season, in mph. | `mph1` | `statcast_batting_leaderboards.exit_velo_barrels.max_hit_speed`, `statcast_pitching_leaderboards.exit_velo_barrels.max_hit_speed`, `fangraphs.batting.max_ev`, `fangraphs.pitching.max_ev` |
| `la` | LA | [Average launch angle](https://baseballsavant.mlb.com/csv-docs) | Average vertical angle of the ball off the bat, in degrees. | `degrees1` | `statcast_batting_leaderboards.exit_velo_barrels.avg_hit_angle`, `statcast_pitching_leaderboards.exit_velo_barrels.avg_hit_angle`, `fangraphs.batting.la`, `fangraphs.pitching.la` |
| `ev50` | EV50 | [Average of the hardest 50% of batted balls (needs review)](https://baseballsavant.mlb.com/csv-docs) | Average exit velocity on a player's hardest-hit half of batted balls, in mph. | `mph1` | `statcast_batting_leaderboards.exit_velo_barrels.ev50`, `statcast_pitching_leaderboards.exit_velo_barrels.ev50` |
| `ev_fbld` | FB/LD EV | [Average exit velocity on fly balls and line drives (needs review)](https://baseballsavant.mlb.com/csv-docs) | Average exit velocity on balls classified as fly balls or line drives, in mph. | `mph1` | `statcast_batting_leaderboards.exit_velo_barrels.fbld`, `statcast_pitching_leaderboards.exit_velo_barrels.fbld` |
| `ev_gb` | GB EV | [Average exit velocity on ground balls (needs review)](https://baseballsavant.mlb.com/csv-docs) | Average exit velocity on ground balls, in mph. | `mph1` | `statcast_batting_leaderboards.exit_velo_barrels.gb`, `statcast_pitching_leaderboards.exit_velo_barrels.gb` |
| `hard_hit_pct` | HardHit% | [Hard-hit rate](https://www.mlb.com/glossary/statcast/hard-hit-rate) | Share of batted balls hit at 95 mph or harder. | `pct1` | `statcast_batting_leaderboards.exit_velo_barrels.ev95percent`, `statcast_pitching_leaderboards.exit_velo_barrels.ev95percent`, `fangraphs.batting.hard_hit_pct`, `fangraphs.pitching.hard_hit_pct` |
| `hard_hit` | HardHit | [Hard-hit balls](https://www.mlb.com/glossary/statcast/hard-hit-rate) | Count of batted balls hit at 95 mph or harder. | `int` | `statcast_batting_leaderboards.exit_velo_barrels.ev95plus`, `statcast_pitching_leaderboards.exit_velo_barrels.ev95plus`, `fangraphs.batting.hard_hit`, `fangraphs.pitching.hard_hit` |
| `barrels` | Barrels | [Barrels](https://www.mlb.com/glossary/statcast/barrel) | Batted balls with the exit velocity and launch angle combination that historically produces at least a .500 average and 1.500 slugging. | `int` | `statcast_batting_leaderboards.exit_velo_barrels.barrels`, `statcast_pitching_leaderboards.exit_velo_barrels.barrels`, `fangraphs.batting.barrels`, `fangraphs.pitching.barrels` |
| `barrel_pct` | Barrel% | [Barrel rate](https://www.mlb.com/glossary/statcast/barrel) | Barrels divided by batted ball events. | `pct1` | `statcast_batting_leaderboards.exit_velo_barrels.brl_percent`, `statcast_pitching_leaderboards.exit_velo_barrels.brl_percent`, `fangraphs.batting.barrel_pct`, `fangraphs.pitching.barrel_pct` |
| `barrel_pa_pct` | Brl/PA | [Barrels per plate appearance (needs review)](https://www.mlb.com/glossary/statcast/barrel) | Barrels divided by plate appearances. | `pct1` | `statcast_batting_leaderboards.exit_velo_barrels.brl_pa`, `statcast_pitching_leaderboards.exit_velo_barrels.brl_pa` |
| `sweet_spot_pct` | SwSp% | [Sweet spot rate](https://www.mlb.com/glossary/statcast/sweet-spot) | Share of batted balls with a launch angle between 8 and 32 degrees. | `pct1` | `statcast_batting_leaderboards.exit_velo_barrels.anglesweetspotpercent`, `statcast_pitching_leaderboards.exit_velo_barrels.anglesweetspotpercent` |
| `bbe` | BBE | [Batted ball events (needs review)](https://baseballsavant.mlb.com/csv-docs) | Tracked batted balls (attempts) with exit velocity and launch angle. | `int` | `statcast_batting_leaderboards.exit_velo_barrels.attempts`, `statcast_pitching_leaderboards.exit_velo_barrels.attempts`, `fangraphs.batting.events`, `fangraphs.pitching.events` |
| `max_distance` | Max Dist | [Maximum hit distance](https://baseballsavant.mlb.com/csv-docs) | Longest batted ball distance of the season, in feet. | `feet0` | `statcast_batting_leaderboards.exit_velo_barrels.max_distance`, `statcast_pitching_leaderboards.exit_velo_barrels.max_distance` |
| `avg_hr_distance` | Avg HR Dist | [Average home run distance](https://baseballsavant.mlb.com/csv-docs) | Average distance of home runs, in feet. | `feet0` | `statcast_batting_leaderboards.exit_velo_barrels.avg_hr_distance`, `statcast_pitching_leaderboards.exit_velo_barrels.avg_hr_distance` |
| `xba` | xBA | [Expected batting average](https://www.mlb.com/glossary/statcast/expected-batting-average) | Batting average a batter should have, given the exit velocity and launch angle (and for some balls, sprint speed) of each batted ball. | `rate3` | `statcast_batting_leaderboards.expected_stats.est_ba`, `statcast_pitching_leaderboards.expected_stats.est_ba`, `fangraphs.batting.x_avg` |
| `xslg` | xSLG | [Expected slugging percentage](https://www.mlb.com/glossary/statcast/expected-slugging-percentage) | Slugging percentage a batter should have, based on the quality of contact. | `rate3` | `statcast_batting_leaderboards.expected_stats.est_slg`, `statcast_pitching_leaderboards.expected_stats.est_slg`, `fangraphs.batting.x_slg` |
| `xwoba` | xwOBA | [Expected weighted on-base average](https://www.mlb.com/glossary/statcast/expected-woba) | wOBA a batter should have, based on quality of contact plus actual walks and strikeouts. | `rate3` | `statcast_batting_leaderboards.expected_stats.est_woba`, `statcast_pitching_leaderboards.expected_stats.est_woba`, `fangraphs.batting.xw_oba` |
| `xba_diff` | BA - xBA | [Batting average minus expected batting average (needs review)](https://www.mlb.com/glossary/statcast/expected-batting-average) | Actual batting average minus xBA. Positive means the player has outperformed his contact quality. | `rate3` | `statcast_batting_leaderboards.expected_stats.est_ba_minus_ba_diff`, `statcast_pitching_leaderboards.expected_stats.est_ba_minus_ba_diff` |
| `xera_diff` | ERA - xERA | [ERA minus expected ERA](https://www.mlb.com/glossary/statcast/expected-era) | Actual ERA minus xERA. | `decimal2` | `statcast_pitching_leaderboards.expected_stats.era_minus_xera_diff` |
| `sprint_speed` | Sprint Speed | [Sprint speed](https://www.mlb.com/glossary/statcast/sprint-speed) | Feet per second covered in a player's fastest one-second window on competitive runs. | `fps1` | `statcast_running_leaderboards.sprint_speed.sprint_speed` |
| `bolts` | Bolts | [Bolts](https://www.mlb.com/glossary/statcast/sprint-speed) | Competitive runs at a sprint speed of 30 ft/s or faster. | `int` | `statcast_running_leaderboards.sprint_speed.bolts` |
| `competitive_runs` | Comp Runs | [Competitive runs](https://www.mlb.com/glossary/statcast/sprint-speed) | Runs that count toward sprint speed (maximum effort, not routine). | `int` | `statcast_running_leaderboards.sprint_speed.competitive_runs` |
| `hp_to_1b` | HP to 1B | [Home plate to first base time](https://baseballsavant.mlb.com/csv-docs) | Seconds for a right- or left-handed batter to reach first base on competitive runs. | `seconds2` | `statcast_running_leaderboards.sprint_speed.hp_to_1b` |
| `avg_bat_speed` | Bat Speed | [Average bat speed](https://www.mlb.com/glossary/statcast/bat-speed) | Average speed of the sweet spot of the bat on competitive swings, in mph. | `mph1` | `statcast_batting_leaderboards.bat_tracking.avg_bat_speed`, `fangraphs.batting.avg_bat_speed`, `fangraphs.pitching.avg_bat_speed` |
| `swing_length` | Swing Length | [Average swing length](https://www.mlb.com/glossary/statcast/swing-length) | Average distance the head of the bat travels during a swing, in feet. | `decimal1` | `statcast_batting_leaderboards.bat_tracking.swing_length`, `fangraphs.batting.swing_length`, `fangraphs.pitching.swing_length` |
| `hard_swing_rate` | Fast Swing% | [Fast swing rate (needs review)](https://www.mlb.com/glossary/statcast/bat-speed) | Share of competitive swings at 75 mph or faster. | `pct1` | `statcast_batting_leaderboards.bat_tracking.hard_swing_rate`, `fangraphs.batting.fast_swing_pct`, `fangraphs.pitching.fast_swing_pct` |
| `squared_up_per_swing` | Squared-Up/Swing | [Squared-up rate per swing](https://www.mlb.com/glossary/statcast/squared-up) | Share of swings that square up the ball (contact at or near the best possible exit velocity for the swing). | `pct1` | `statcast_batting_leaderboards.bat_tracking.squared_up_per_swing`, `fangraphs.batting.squared_up_swing_pct`, `fangraphs.pitching.squared_up_swing_pct` |
| `squared_up_per_contact` | Squared-Up/Contact | [Squared-up rate per bat contact](https://www.mlb.com/glossary/statcast/squared-up) | Share of contacts that square up the ball. | `pct1` | `statcast_batting_leaderboards.bat_tracking.squared_up_per_bat_contact`, `fangraphs.batting.squared_up_contact_pct`, `fangraphs.pitching.squared_up_contact_pct` |
| `blast_per_swing` | Blast/Swing | [Blast rate per swing](https://www.mlb.com/glossary/statcast/blast) | Share of swings that are blasts (squared-up and fast). | `pct1` | `statcast_batting_leaderboards.bat_tracking.blast_per_swing`, `fangraphs.batting.blast_swing_pct`, `fangraphs.pitching.blast_swing_pct` |
| `blast_per_contact` | Blast/Contact | [Blast rate per bat contact](https://www.mlb.com/glossary/statcast/blast) | Share of contacts that are blasts. | `pct1` | `statcast_batting_leaderboards.bat_tracking.blast_per_bat_contact`, `fangraphs.batting.blast_contact_pct`, `fangraphs.pitching.blast_contact_pct` |
| `swords` | Swords | [Swords (needs review)](https://www.mlb.com/glossary/statcast/swords) | Swings where the batter misses by a wide margin, a measure of awkward swings. | `int` | `statcast_batting_leaderboards.bat_tracking.swords`, `fangraphs.batting.swords`, `fangraphs.pitching.swords` |
| `whiff_pct` | Whiff% | [Whiff rate](https://www.mlb.com/glossary/statcast/whiff-rate) | Share of swings that miss. | `pct1` | `statcast_batting_leaderboards.bat_tracking.whiff_per_swing` |
| `ev90` | EV90 | [90th percentile exit velocity](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Exit velocity that only the hardest 10 percent of batted balls exceed. Blank on total rows. | `mph1` | `fangraphs.batting.ev90`, `fangraphs.pitching.ev90` |
| `competitive_swings` | Comp Swings | [Competitive swings](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Swings tracked for bat tracking, leaving out check swings and other non-competitive swings. | `int` | `fangraphs.batting.competitive_swings`, `fangraphs.pitching.competitive_swings` |
| `tilt` | Tilt | [Swing path tilt](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Angle of the swing path relative to the ground, in degrees. | `degrees1` | `fangraphs.batting.tilt`, `fangraphs.pitching.tilt` |
| `attack_angle` | Attack Angle | [Attack angle](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Vertical angle the bat is moving at contact, in degrees. | `degrees1` | `fangraphs.batting.attack_angle`, `fangraphs.pitching.attack_angle` |
| `attack_direction` | Attack Dir | [Attack direction](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Horizontal angle the bat is moving at contact, in degrees. | `degrees1` | `fangraphs.batting.attack_direction`, `fangraphs.pitching.attack_direction` |
| `ideal_attack_angle_pct` | Ideal AA% | [Ideal attack angle rate](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | Share of competitive swings with an attack angle between 5 and 20 degrees. | `pct1` | `fangraphs.batting.ideal_attack_angle_pct`, `fangraphs.pitching.ideal_attack_angle_pct` |
| `depth_in_box` | Depth | [Depth in the box](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | How deep in the batter's box the batter stands, in inches. | `inches1` | `fangraphs.batting.depth_in_box`, `fangraphs.pitching.depth_in_box` |
| `distance_off_plate` | Off Plate | [Distance off the plate](https://baseballsavant.mlb.com/leaderboard/bat-tracking) | How far from home plate the batter stands, in inches. | `inches1` | `fangraphs.batting.distance_off_plate`, `fangraphs.pitching.distance_off_plate` |

Notes:

- `xba_diff`: Despite the column name, Savant defines this as xBA minus BA. Check the sign before showing it.

### Fielding

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `oaa` | OAA | [Outs above average](https://www.mlb.com/glossary/statcast/outs-above-average) | Outs a fielder converted beyond what an average fielder would, given the difficulty of each play. | `signed1` | `statcast_fielding_leaderboards.outs_above_average.outs_above_average`, `statcast_fielding_leaderboards.outfield_catch_prob.oaa`, `fangraphs.fielding.oaa` |
| `fielding_runs_prevented` | FRP | [Fielding runs prevented (needs review)](https://www.mlb.com/glossary/statcast/outs-above-average) | Statcast's OAA converted into runs. | `signed1` | `statcast_fielding_leaderboards.outs_above_average.fielding_runs_prevented` |
| `framing_runs` | Framing Runs | [Catcher framing runs (needs review)](https://www.mlb.com/glossary/statcast/catcher-framing) | Runs a catcher saved or cost by getting more or fewer strike calls than average on borderline pitches. | `signed1` | `statcast_fielding_leaderboards.catcher_framing.rv_tot`, `statcast_fielding_leaderboards.fielding_run_value.framing_runs`, `fangraphs.fielding.c_framing` |
| `pop_time_2b` | Pop Time 2B | [Pop time to second base](https://www.mlb.com/glossary/statcast/pop-time) | Seconds from the pitch reaching the catcher's mitt to the ball reaching the second baseman's glove on steal attempts. | `seconds2` | `statcast_fielding_leaderboards.catcher_poptime.pop_2b_sba` |
| `inn` | Inn | [Innings played in the field (needs review)](https://library.fangraphs.com/defense/) | Innings played at the position. | `ip` | `fangraphs.fielding.inn`, `baseball_reference_war.war_batting.inn` |
| `po` | PO | [Putouts](https://www.mlb.com/glossary/standard-stats/putout) | Outs a fielder records by catching a ball, tagging a runner, or forcing a runner out. | `int` | `fangraphs.fielding.po` |
| `a` | A | [Assists](https://www.mlb.com/glossary/standard-stats/assist) | Times a fielder throws or deflects the ball in a way that leads to an out. | `int` | `fangraphs.fielding.a` |
| `e` | E | [Errors](https://www.mlb.com/glossary/standard-stats/error) | Misplays by a fielder that allow a batter or runner to advance when the play should have been made. | `int` | `fangraphs.fielding.e` |
| `dp` | DP | [Double plays](https://www.mlb.com/glossary/standard-stats/double-play) | Double plays a fielder takes part in. | `int` | `fangraphs.fielding.dp` |
| `fp` | FP | [Fielding percentage](https://www.mlb.com/glossary/standard-stats/fielding-percentage) | Chances handled without an error, calculated as (PO + A) / (PO + A + E). | `rate3` | `fangraphs.fielding.fp` |
| `drs` | DRS | [Defensive runs saved](https://library.fangraphs.com/defense/drs/) | Runs a fielder saved or cost compared to an average fielder at the position, from Sports Info Solutions. | `signed1` | `fangraphs.fielding.drs` |
| `uzr` | UZR | [Ultimate zone rating](https://library.fangraphs.com/defense/uzr/) | Runs a fielder saved or cost compared to an average fielder at the position, from range, arm, double plays, and errors. | `signed1` | `fangraphs.fielding.uzr` |
| `uzr_150` | UZR/150 | [UZR per 150 games](https://library.fangraphs.com/defense/uzr/) | UZR scaled to 150 defensive games. | `signed1` | `fangraphs.fielding.uzr_per_150` |
| `tz` | TZ | [Total zone (needs review)](https://library.fangraphs.com/defense/tz/) | Older play-by-play fielding runs estimate, used for seasons before UZR and DRS. | `signed1` | `fangraphs.fielding.tz` |
| `rng_r` | RngR | [UZR range runs](https://library.fangraphs.com/defense/uzr/) | The range component of UZR. | `signed1` | `fangraphs.fielding.rng_r` |
| `err_r` | ErrR | [UZR error runs](https://library.fangraphs.com/defense/uzr/) | The error component of UZR. | `signed1` | `fangraphs.fielding.err_r` |
| `arm_runs` | ARM | [UZR outfield arm runs (needs review)](https://library.fangraphs.com/defense/uzr/) | The outfield arm component of UZR. | `signed1` | `fangraphs.fielding.arm` |
| `dpr` | DPR | [UZR double play runs](https://library.fangraphs.com/defense/uzr/) | The double play component of UZR (for infielders). | `signed1` | `fangraphs.fielding.dpr` |
| `rzr` | RZR | [Revised zone rating](https://library.fangraphs.com/defense/rzr/) | Share of balls hit into a fielder's zone that he turns into outs. | `rate3` | `fangraphs.fielding.rzr` |
| `pb` | PB | [Passed balls](https://www.mlb.com/glossary/standard-stats/passed-ball) | Pitches a catcher should have caught that allow runners to advance. | `int` | `fangraphs.fielding.pb` |
| `sb_against` | SB | [Stolen bases allowed (catcher)](https://www.mlb.com/glossary/standard-stats/stolen-base) | Stolen bases by opposing runners while this player was catching. | `int` | `fangraphs.fielding.sb` |
| `cs_by_catcher` | CS | [Runners caught stealing (catcher)](https://www.mlb.com/glossary/standard-stats/caught-stealing) | Runners thrown out stealing while this player was catching. | `int` | `fangraphs.fielding.cs` |

Notes:

- `inn`: Baseball Reference reports innings at all positions combined, and the unit may differ. Verify before merging.

### Batting

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `hr_pct` | HR% | [Home run rate](https://www.baseball-reference.com/about/bat_glossary.shtml) | Home runs divided by plate appearances. | `pct1` | none |
| `sb_pct` | SB% | [Stolen base percentage](https://www.baseball-reference.com/about/bat_glossary.shtml) | Stolen bases divided by stolen base attempts. Total rows use only seasons that recorded caught stealing. | `pct1` | none |
| `tto_pct` | TTO% | [Three true outcomes rate](https://library.fangraphs.com/) | Home runs, walks, and strikeouts divided by plate appearances or batters faced. | `pct1` | `fangraphs.batting.tto_pct`, `fangraphs.pitching.tto_pct` |

### Baserunning

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `xbr` | XBR | [Extra base running runs](https://library.fangraphs.com/offense/baserunning/) | Runs above average from taking extra bases, measured with Statcast tracking. FanGraphs publishes it from 2016. | `signed1` | `fangraphs.batting.xbr` |

### War

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `dollars` | Dollars | [FanGraphs dollar value](https://library.fangraphs.com/misc/war/converting-runs-to-wins/) | Estimated free agent market value of the season, in millions of dollars, based on WAR. | `decimal1` | `fangraphs.batting.dollars`, `fangraphs.pitching.dollars` |
| `bwar_raa` | RAA | [Runs above average (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_position.shtml) | Runs better than an average player, from batting, baserunning, double plays, fielding, and position. | `signed1` | `baseball_reference_war.war_batting.runs_above_avg`, `baseball_reference_war.war_pitching.runs_above_avg` |
| `bwar_rar` | RAR | [Runs above replacement (Baseball Reference)](https://www.baseball-reference.com/about/war_explained_position.shtml) | Runs better than a replacement-level player, using Baseball Reference WAR components. | `signed1` | `baseball_reference_war.war_batting.runs_above_rep`, `baseball_reference_war.war_pitching.runs_above_rep` |
| `bwar_waa_win_pct` | waaWL% | [WAA win percentage](https://www.baseball-reference.com/about/war_explained_position.shtml) | Expected winning percentage of an average team with this player added. Total rows are averaged by games. | `rate3` | `baseball_reference_war.war_batting.waa_win_perc`, `baseball_reference_war.war_pitching.waa_win_perc` |
| `lob_wins` | LOB-Wins | [Left on base wins](https://library.fangraphs.com/misc/war/) | Wins from stranding more or fewer runners than FIP expects. Part of the gap between RA9-WAR and FIP-based WAR. | `signed1` | `fangraphs.pitching.lob_wins` |
| `bip_wins` | BIP-Wins | [Balls in play wins](https://library.fangraphs.com/misc/war/) | Wins from allowing fewer or more hits on balls in play than FIP expects. Part of the gap between RA9-WAR and FIP-based WAR. | `signed1` | `fangraphs.pitching.bip_wins` |
| `starting` | Starting | [Runs as a starter](https://library.fangraphs.com/misc/war/) | FanGraphs pitching runs above replacement earned as a starter. | `signed1` | `fangraphs.pitching.starting` |
| `relieving` | Relieving | [Runs as a reliever](https://library.fangraphs.com/misc/war/) | FanGraphs pitching runs above replacement earned as a reliever. | `signed1` | `fangraphs.pitching.relieving` |
| `bwar_waa_adj` | WAAadj | [WAA adjustment](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Adjustment to wins above average for the importance of relief innings. | `signed1` | `baseball_reference_war.war_pitching.waa_adj` |
| `bwar_ra9` | RA9 | [Runs allowed per nine innings](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | All runs allowed, earned or not, per nine innings. | `decimal2` | `baseball_reference_war.war_pitching.ra` |
| `bwar_ra9_opp` | RA9opp | [Opponent RA9](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Runs per nine innings an average pitcher would allow against the same opponents. | `decimal2` | `baseball_reference_war.war_pitching.x_ra` |
| `bwar_ra9_def` | RA9def | [Defense RA9 adjustment](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Runs per nine innings of support from the team defense behind the pitcher. | `decimal2` | `baseball_reference_war.war_pitching.x_ra_def_pitcher` |
| `bwar_ra9_role` | RA9role | [Role RA9 adjustment](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Runs per nine innings adjustment for pitching as a starter or reliever. | `decimal2` | `baseball_reference_war.war_pitching.x_ra_sprp_adj` |
| `bwar_ppf` | PPFp | [Pitcher park factor](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Park factor for the parks the pitcher worked in. 100 is neutral and higher favors hitters. | `index` | `baseball_reference_war.war_pitching.ppf_custom` |
| `bwar_ra9_avg` | RA9avg | [Average pitcher RA9](https://www.baseball-reference.com/about/war_explained_pitch.shtml) | Runs per nine innings an average pitcher would allow with the same opponents, defense, role, and parks. | `decimal2` | `baseball_reference_war.war_pitching.x_ra_final` |

### Win probability

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `pos_wpa` | +WPA | [Positive win probability added](https://library.fangraphs.com/misc/wpa/) | Sum of the win probability added by plays that helped the team. | `signed1` | `fangraphs.batting.pos_wpa`, `fangraphs.pitching.pos_wpa` |
| `neg_wpa` | -WPA | [Negative win probability added](https://library.fangraphs.com/misc/wpa/) | Sum of the win probability lost on plays that hurt the team. | `signed1` | `fangraphs.batting.neg_wpa`, `fangraphs.pitching.neg_wpa` |
| `in_li` | inLI | [Inning leverage index](https://library.fangraphs.com/misc/li/) | Average leverage index at the start of each inning the pitcher worked. | `decimal2` | `fangraphs.pitching.in_li` |
| `ex_li` | exLI | [Exit leverage index](https://library.fangraphs.com/misc/li/) | Average leverage index when the pitcher left the game. | `decimal2` | `fangraphs.pitching.ex_li` |
| `sd` | SD | [Shutdowns](https://library.fangraphs.com/pitching/shutdowns-meltdowns/) | Relief appearances that add at least 6 percent win probability. | `int` | `fangraphs.pitching.sd` |
| `md` | MD | [Meltdowns](https://library.fangraphs.com/pitching/shutdowns-meltdowns/) | Relief appearances that lose at least 6 percent win probability. | `int` | `fangraphs.pitching.md` |

### League adjusted

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `bb_pct_plus` | BB%+ | [League-adjusted walk rate](https://library.fangraphs.com/offense/rate-stats/) | The walk rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.bb_pct_plus`, `fangraphs.pitching.bb_pct_plus` |
| `k_pct_plus` | K%+ | [League-adjusted strikeout rate](https://library.fangraphs.com/offense/rate-stats/) | The strikeout rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.k_pct_plus`, `fangraphs.pitching.k_pct_plus` |
| `obp_plus` | OBP+ | [League-adjusted on-base percentage](https://library.fangraphs.com/offense/rate-stats/) | The on-base percentage compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.obp_plus` |
| `slg_plus` | SLG+ | [League-adjusted slugging percentage](https://library.fangraphs.com/offense/rate-stats/) | The slugging percentage compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.slg_plus` |
| `iso_plus` | ISO+ | [League-adjusted isolated power](https://library.fangraphs.com/offense/rate-stats/) | The isolated power compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.iso_plus` |
| `babip_plus` | BABIP+ | [League-adjusted batting average on balls in play](https://library.fangraphs.com/offense/rate-stats/) | The batting average on balls in play compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.babip_plus`, `fangraphs.pitching.babip_plus` |
| `ld_pct_plus` | LD%+ | [League-adjusted line drive rate](https://library.fangraphs.com/offense/rate-stats/) | The line drive rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.ld_pct_plus`, `fangraphs.pitching.ld_pct_plus` |
| `gb_pct_plus` | GB%+ | [League-adjusted ground ball rate](https://library.fangraphs.com/offense/rate-stats/) | The ground ball rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.gb_pct_plus`, `fangraphs.pitching.gb_pct_plus` |
| `fb_pct_plus` | FB%+ | [League-adjusted fly ball rate](https://library.fangraphs.com/offense/rate-stats/) | The fly ball rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.fb_pct_plus`, `fangraphs.pitching.fb_pct_plus` |
| `hrfb_pct_plus` | HR/FB%+ | [League-adjusted home runs per fly ball](https://library.fangraphs.com/offense/rate-stats/) | The home runs per fly ball compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.hrfb_pct_plus`, `fangraphs.pitching.hrfb_pct_plus` |
| `pull_pct_plus` | Pull%+ | [League-adjusted pull rate](https://library.fangraphs.com/offense/rate-stats/) | The pull rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.pull_pct_plus`, `fangraphs.pitching.pull_pct_plus` |
| `cent_pct_plus` | Cent%+ | [League-adjusted center rate](https://library.fangraphs.com/offense/rate-stats/) | The center rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.cent_pct_plus`, `fangraphs.pitching.cent_pct_plus` |
| `oppo_pct_plus` | Oppo%+ | [League-adjusted opposite field rate](https://library.fangraphs.com/offense/rate-stats/) | The opposite field rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.oppo_pct_plus`, `fangraphs.pitching.oppo_pct_plus` |
| `soft_pct_plus` | Soft%+ | [League-adjusted soft contact rate](https://library.fangraphs.com/offense/rate-stats/) | The soft contact rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.soft_pct_plus`, `fangraphs.pitching.soft_pct_plus` |
| `med_pct_plus` | Med%+ | [League-adjusted medium contact rate](https://library.fangraphs.com/offense/rate-stats/) | The medium contact rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.med_pct_plus`, `fangraphs.pitching.med_pct_plus` |
| `hard_pct_plus` | Hard%+ | [League-adjusted hard contact rate](https://library.fangraphs.com/offense/rate-stats/) | The hard contact rate compared with the league average, scaled so 100 is average. A higher number means a higher rate than average. | `index` | `fangraphs.batting.hard_pct_plus`, `fangraphs.pitching.hard_pct_plus` |
| `k_9_plus` | K/9+ | [League-adjusted strikeouts per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | The strikeouts per nine innings compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.k_per_9_plus` |
| `bb_9_plus` | BB/9+ | [League-adjusted walks per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | The walks per nine innings compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.bb_per_9_plus` |
| `k_bb_plus` | K/BB+ | [League-adjusted strikeout-to-walk ratio](https://library.fangraphs.com/pitching/rate-stats/) | The strikeout-to-walk ratio compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.k_per_bb_plus` |
| `h_9_plus` | H/9+ | [League-adjusted hits per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | The hits per nine innings compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.h_per_9_plus` |
| `hr_9_plus` | HR/9+ | [League-adjusted home runs per nine innings](https://library.fangraphs.com/pitching/rate-stats/) | The home runs per nine innings compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.hr_per_9_plus` |
| `whip_plus` | WHIP+ | [League-adjusted WHIP](https://library.fangraphs.com/pitching/rate-stats/) | The WHIP compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.whip_plus` |
| `lob_pct_plus` | LOB%+ | [League-adjusted left on base rate](https://library.fangraphs.com/pitching/rate-stats/) | The left on base rate compared with the league average, scaled so 100 is average. A higher number means a higher value than average. | `index` | `fangraphs.pitching.lob_pct_plus` |

### Pitching

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `k_bb_pct` | K-BB% | [Strikeout minus walk rate](https://library.fangraphs.com/pitching/rate-stats/) | Strikeout rate minus walk rate. | `pct1` | `fangraphs.pitching.k_bb_pct` |
| `kw_era` | kwERA | [Strikeout-walk ERA estimator](https://library.fangraphs.com/pitching/) | ERA estimated from strikeouts, walks, and batters faced only. Total rows are averaged by innings, so they are approximate. | `decimal2` | `fangraphs.pitching.kw_era` |
| `xfip_minus` | xFIP- | [xFIP minus](https://library.fangraphs.com/pitching/era-fip-xfip/) | xFIP compared with the league average, scaled so 100 is average. Lower is better. | `index` | `fangraphs.pitching.x_fip_minus` |
| `start_ip` | Start-IP | [Innings as a starter](https://library.fangraphs.com/misc/war/) | Innings pitched in games started. | `ip` | `fangraphs.pitching.start_ip` |
| `relief_ip` | Relief-IP | [Innings as a reliever](https://library.fangraphs.com/misc/war/) | Innings pitched in relief. | `ip` | `fangraphs.pitching.relief_ip` |
| `rs` | RS | [Run support](https://library.fangraphs.com/) | Runs the pitcher's team scored while he was in the game. | `int` | `fangraphs.pitching.rs` |
| `rs_per_9` | RS/9 | [Run support per nine innings](https://library.fangraphs.com/) | Run support per nine innings pitched. | `decimal2` | `fangraphs.pitching.rs_per_9` |
| `gf` | GF | [Games finished](https://www.baseball-reference.com/about/bat_glossary.shtml) | Games in which the pitcher was the last one in for his team without starting. From Lahman, so it is blank after 2025. | `int` | `lahman.pitching.gf` |

### Pitch model

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `location_plus` | Location+ | [Location+](https://library.fangraphs.com/pitching/stuff-location-and-pitching-primer/) | Model grade of pitch location, scaled so 100 is average. Blank on total rows. | `index` | `fangraphs.pitching.sp_location` |
| `pitching_plus` | Pitching+ | [Pitching+](https://library.fangraphs.com/pitching/stuff-location-and-pitching-primer/) | Model grade of pitch quality and location together, scaled so 100 is average. Blank on total rows. | `index` | `fangraphs.pitching.sp_pitching` |
| `pitchingbot_stuff` | botStf | [PitchingBot stuff grade](https://library.fangraphs.com/pitching/pitchingbot-pitch-modeling-primer/) | PitchingBot grade of pitch quality on the 20-80 scouting scale. | `int` | `fangraphs.pitching.pb_stuff` |
| `pitchingbot_command` | botCmd | [PitchingBot command grade](https://library.fangraphs.com/pitching/pitchingbot-pitch-modeling-primer/) | PitchingBot grade of pitch location on the 20-80 scouting scale. | `int` | `fangraphs.pitching.pb_command` |
| `pitchingbot_era` | botERA | [PitchingBot expected ERA](https://library.fangraphs.com/pitching/pitchingbot-pitch-modeling-primer/) | ERA expected from PitchingBot pitch grades. | `decimal2` | `fangraphs.pitching.pb_era` |
| `pitchingbot_xrv100` | botxRV100 | [PitchingBot expected run value per 100](https://library.fangraphs.com/pitching/pitchingbot-pitch-modeling-primer/) | Expected run value per 100 pitches from PitchingBot. Negative is better for the pitcher. | `decimal2` | `fangraphs.pitching.pb_x_rv100` |

### Pace

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `pi_pace` | PI Pace | [Pitch Info pace](https://library.fangraphs.com/) | Average seconds between pitches, measured with Pitch Info data. | `decimal1` | `fangraphs.batting.pi_pace`, `fangraphs.pitching.pi_pace` |

### Rules

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `pptv` | PPTV | [Pitch timer violations by the pitcher (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of pitch timer violations by the pitcher in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.pptv`, `fangraphs.pitching.pptv` |
| `r_pptv` | rPPTV | [Run value of pitch timer violations by the pitcher (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from pitch timer violations by the pitcher. | `signed1` | `fangraphs.batting.r_pptv`, `fangraphs.pitching.r_pptv` |
| `cptv` | CPTV | [Pitch timer violations by the catcher (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of pitch timer violations by the catcher in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.cptv`, `fangraphs.pitching.cptv` |
| `r_cptv` | rCPTV | [Run value of pitch timer violations by the catcher (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from pitch timer violations by the catcher. | `signed1` | `fangraphs.batting.r_cptv`, `fangraphs.pitching.r_cptv` |
| `bptv` | BPTV | [Pitch timer violations by the batter (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of pitch timer violations by the batter in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.bptv`, `fangraphs.pitching.bptv` |
| `r_bptv` | rBPTV | [Run value of pitch timer violations by the batter (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from pitch timer violations by the batter. | `signed1` | `fangraphs.batting.r_bptv`, `fangraphs.pitching.r_bptv` |
| `dsv` | DSV | [Defensive shift violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of defensive shift violations in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.dsv`, `fangraphs.pitching.dsv` |
| `r_dsv` | rDSV | [Run value of defensive shift violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from defensive shift violations. | `signed1` | `fangraphs.batting.r_dsv`, `fangraphs.pitching.r_dsv` |
| `dgv` | DGV | [Disengagement violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of disengagement violations in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.dgv`, `fangraphs.pitching.dgv` |
| `r_dgv` | rDGV | [Run value of disengagement violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from disengagement violations. | `signed1` | `fangraphs.batting.r_dgv`, `fangraphs.pitching.r_dgv` |
| `btv` | BTV | [Batter timeout violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Number of batter timeout violations in the player's plate appearances or batters faced. | `int` | `fangraphs.batting.btv`, `fangraphs.pitching.btv` |
| `r_btv` | rBTV | [Run value of batter timeout violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Runs gained or lost from batter timeout violations. | `signed1` | `fangraphs.batting.r_btv`, `fangraphs.pitching.r_btv` |
| `ebv` | EBV | [Automatic balls from violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Automatic balls from violations. | `int` | `fangraphs.batting.ebv`, `fangraphs.pitching.ebv` |
| `esv` | ESV | [Automatic strikes from violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Automatic strikes from violations. | `int` | `fangraphs.batting.esv`, `fangraphs.pitching.esv` |
| `r_f_team_v` | rFTeamV | [Run value of fielding team violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Run value of fielding team violations. | `signed1` | `fangraphs.batting.r_f_team_v`, `fangraphs.pitching.r_f_team_v` |
| `r_b_team_v` | rBTeamV | [Run value of batting team violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Run value of batting team violations. | `signed1` | `fangraphs.batting.r_b_team_v`, `fangraphs.pitching.r_b_team_v` |
| `r_tv` | rTV | [Run value of all timing and positioning violations (needs review)](https://www.mlb.com/glossary/rules/pitch-timer) | Run value of all timing and positioning violations. | `signed1` | `fangraphs.batting.r_tv`, `fangraphs.pitching.r_tv` |

### Challenges

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `b_review` | B Challenges | [Ball-strike challenges by the player as batter (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Ball-strike calls challenged by the player as batter. | `int` | `fangraphs.batting.br_eview`, `fangraphs.pitching.br_eview` |
| `b_overturned` | B Overturned | [Challenges overturned for the player as batter (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Challenges by the player as batter that changed the call. | `int` | `fangraphs.batting.bo_verturned`, `fangraphs.pitching.bo_verturned` |
| `b_correct_pct` | B Correct% | [Challenge success rate for the player as batter (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Overturned challenges divided by challenges by the player as batter. | `pct1` | `fangraphs.batting.bc_orrect_pct`, `fangraphs.pitching.bc_orrect_pct` |
| `w_b_review` | wB Challenge | [Run value of challenges by the player as batter (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Runs gained or lost from challenges by the player as batter. | `signed1` | `fangraphs.batting.w_br_eview`, `fangraphs.pitching.w_br_eview` |
| `p_review` | P Challenges | [Ball-strike challenges by the player as pitcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Ball-strike calls challenged by the player as pitcher. | `int` | `fangraphs.batting.pr_eview`, `fangraphs.pitching.pr_eview` |
| `p_overturned` | P Overturned | [Challenges overturned for the player as pitcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Challenges by the player as pitcher that changed the call. | `int` | `fangraphs.batting.po_verturned`, `fangraphs.pitching.po_verturned` |
| `p_correct_pct` | P Correct% | [Challenge success rate for the player as pitcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Overturned challenges divided by challenges by the player as pitcher. | `pct1` | `fangraphs.batting.pc_orrect_pct`, `fangraphs.pitching.pc_orrect_pct` |
| `w_p_review` | wP Challenge | [Run value of challenges by the player as pitcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Runs gained or lost from challenges by the player as pitcher. | `signed1` | `fangraphs.batting.w_pr_eview`, `fangraphs.pitching.w_pr_eview` |
| `c_review` | C Challenges | [Ball-strike challenges by the player as catcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Ball-strike calls challenged by the player as catcher. | `int` | `fangraphs.batting.cr_eview`, `fangraphs.pitching.cr_eview` |
| `c_overturned` | C Overturned | [Challenges overturned for the player as catcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Challenges by the player as catcher that changed the call. | `int` | `fangraphs.batting.co_verturned`, `fangraphs.pitching.co_verturned` |
| `c_correct_pct` | C Correct% | [Challenge success rate for the player as catcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Overturned challenges divided by challenges by the player as catcher. | `pct1` | `fangraphs.batting.cc_orrect_pct`, `fangraphs.pitching.cc_orrect_pct` |
| `w_c_review` | wC Challenge | [Run value of challenges by the player as catcher (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Runs gained or lost from challenges by the player as catcher. | `signed1` | `fangraphs.batting.w_cr_eview`, `fangraphs.pitching.w_cr_eview` |
| `as_c_review` | AS C Challenges | [Ball-strike challenges by catchers while the player batted (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Ball-strike calls challenged by catchers while the player batted. | `int` | `fangraphs.batting.as_cr_eview` |
| `as_c_overturned` | AS C Overturned | [Challenges overturned for catchers while the player batted (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Challenges by catchers while the player batted that changed the call. | `int` | `fangraphs.batting.as_co_verturned` |
| `as_c_correct_pct` | AS C Correct% | [Challenge success rate for catchers while the player batted (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Overturned challenges divided by challenges by catchers while the player batted. | `pct1` | `fangraphs.batting.as_cc_orrect_pct` |
| `w_as_c_review` | wAS C Challenge | [Run value of challenges by catchers while the player batted (needs review)](https://www.mlb.com/glossary/rules/abs-challenge-system) | Runs gained or lost from challenges by catchers while the player batted. | `signed1` | `fangraphs.batting.w_as_cr_eview` |

### Pitch type

| Column | Abbr | Name | Definition | Format | Sources |
|---|---|---|---|---|---|
| `tracking_system` | System | [Pitch tracking system](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Source of the pitch classification: sports_info (Sports Info Solutions), pitchfx, pitch_info, or pitch_models (Stuff+ and PitchingBot grades). | `text` | none |
| `pitch_type` | Pitch | [Pitch type](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Pitch type code as the tracking system names it, such as FA (four-seam), FB (fastball), SL, or CH. | `text` | none |
| `usage_pct` | Usage% | [Pitch usage](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Share of pitches that were this pitch type, thrown by the pitcher or seen by the batter. | `pct1` | `fangraphs.batting.fastball_pct`, `fangraphs.batting.sl_pct`, `fangraphs.batting.ct_pct`, `fangraphs.batting.cb_pct`, `fangraphs.batting.ch_pct`, `fangraphs.batting.sf_pct`, `fangraphs.batting.kn_pct`, `fangraphs.batting.xx_pct`, `fangraphs.batting.po_pct`, `fangraphs.batting.pfx_fa_pct`, `fangraphs.batting.pfx_fc_pct`, `fangraphs.batting.pfx_fs_pct`, `fangraphs.batting.pfx_fo_pct`, `fangraphs.batting.pfx_si_pct`, `fangraphs.batting.pfx_sl_pct`, `fangraphs.batting.pfx_cu_pct`, `fangraphs.batting.pfx_kc_pct`, `fangraphs.batting.pfx_ep_pct`, `fangraphs.batting.pfx_ch_pct`, `fangraphs.batting.pfx_sc_pct`, `fangraphs.batting.pfx_kn_pct`, `fangraphs.batting.pfx_un_pct`, `fangraphs.batting.pfx_slo_pct`, `fangraphs.batting.pfx_st_pct`, `fangraphs.batting.pfx_cuo_pct`, `fangraphs.batting.pfx_cv_pct`, `fangraphs.batting.pi_ch_pct`, `fangraphs.batting.pi_cs_pct`, `fangraphs.batting.pi_cu_pct`, `fangraphs.batting.pi_fa_pct`, `fangraphs.batting.pi_fc_pct`, `fangraphs.batting.pi_fs_pct`, `fangraphs.batting.pi_kn_pct`, `fangraphs.batting.pi_sb_pct`, `fangraphs.batting.pi_si_pct`, `fangraphs.batting.pi_sl_pct`, `fangraphs.batting.pi_xx_pct`, `fangraphs.pitching.fastball_pct`, `fangraphs.pitching.sl_pct`, `fangraphs.pitching.ct_pct`, `fangraphs.pitching.cb_pct`, `fangraphs.pitching.ch_pct`, `fangraphs.pitching.sf_pct`, `fangraphs.pitching.kn_pct`, `fangraphs.pitching.xx_pct`, `fangraphs.pitching.po_pct`, `fangraphs.pitching.pfx_fa_pct`, `fangraphs.pitching.pfx_fc_pct`, `fangraphs.pitching.pfx_fs_pct`, `fangraphs.pitching.pfx_fo_pct`, `fangraphs.pitching.pfx_si_pct`, `fangraphs.pitching.pfx_sl_pct`, `fangraphs.pitching.pfx_cu_pct`, `fangraphs.pitching.pfx_kc_pct`, `fangraphs.pitching.pfx_ep_pct`, `fangraphs.pitching.pfx_ch_pct`, `fangraphs.pitching.pfx_sc_pct`, `fangraphs.pitching.pfx_kn_pct`, `fangraphs.pitching.pfx_un_pct`, `fangraphs.pitching.pfx_slo_pct`, `fangraphs.pitching.pfx_st_pct`, `fangraphs.pitching.pfx_cuo_pct`, `fangraphs.pitching.pfx_cv_pct`, `fangraphs.pitching.pi_ch_pct`, `fangraphs.pitching.pi_cs_pct`, `fangraphs.pitching.pi_cu_pct`, `fangraphs.pitching.pi_fa_pct`, `fangraphs.pitching.pi_fc_pct`, `fangraphs.pitching.pi_fs_pct`, `fangraphs.pitching.pi_kn_pct`, `fangraphs.pitching.pi_sb_pct`, `fangraphs.pitching.pi_si_pct`, `fangraphs.pitching.pi_sl_pct`, `fangraphs.pitching.pi_xx_pct` |
| `velocity` | Velo | [Pitch velocity](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Average velocity of the pitch type, in mph. | `mph1` | `fangraphs.batting.fb_v`, `fangraphs.batting.sl_v`, `fangraphs.batting.ct_v`, `fangraphs.batting.cb_v`, `fangraphs.batting.ch_v`, `fangraphs.batting.sf_v`, `fangraphs.batting.kn_v`, `fangraphs.batting.pfxv_fa`, `fangraphs.batting.pfxv_fc`, `fangraphs.batting.pfxv_fs`, `fangraphs.batting.pfxv_fo`, `fangraphs.batting.pfxv_si`, `fangraphs.batting.pfxv_sl`, `fangraphs.batting.pfxv_cu`, `fangraphs.batting.pfxv_kc`, `fangraphs.batting.pfxv_ep`, `fangraphs.batting.pfxv_ch`, `fangraphs.batting.pfxv_sc`, `fangraphs.batting.pfxv_kn`, `fangraphs.batting.pfxv_slo`, `fangraphs.batting.pfxv_st`, `fangraphs.batting.pfxv_cuo`, `fangraphs.batting.pfxv_cv`, `fangraphs.batting.piv_ch`, `fangraphs.batting.piv_cs`, `fangraphs.batting.piv_cu`, `fangraphs.batting.piv_fa`, `fangraphs.batting.piv_fc`, `fangraphs.batting.piv_fs`, `fangraphs.batting.piv_kn`, `fangraphs.batting.piv_sb`, `fangraphs.batting.piv_si`, `fangraphs.batting.piv_sl`, `fangraphs.batting.piv_xx`, `fangraphs.pitching.fb_v`, `fangraphs.pitching.sl_v`, `fangraphs.pitching.ct_v`, `fangraphs.pitching.cb_v`, `fangraphs.pitching.ch_v`, `fangraphs.pitching.sf_v`, `fangraphs.pitching.kn_v`, `fangraphs.pitching.pfxv_fa`, `fangraphs.pitching.pfxv_fc`, `fangraphs.pitching.pfxv_fs`, `fangraphs.pitching.pfxv_fo`, `fangraphs.pitching.pfxv_si`, `fangraphs.pitching.pfxv_sl`, `fangraphs.pitching.pfxv_cu`, `fangraphs.pitching.pfxv_kc`, `fangraphs.pitching.pfxv_ep`, `fangraphs.pitching.pfxv_ch`, `fangraphs.pitching.pfxv_sc`, `fangraphs.pitching.pfxv_kn`, `fangraphs.pitching.pfxv_slo`, `fangraphs.pitching.pfxv_st`, `fangraphs.pitching.pfxv_cuo`, `fangraphs.pitching.pfxv_cv`, `fangraphs.pitching.piv_ch`, `fangraphs.pitching.piv_cs`, `fangraphs.pitching.piv_cu`, `fangraphs.pitching.piv_fa`, `fangraphs.pitching.piv_fc`, `fangraphs.pitching.piv_fs`, `fangraphs.pitching.piv_kn`, `fangraphs.pitching.piv_sb`, `fangraphs.pitching.piv_si`, `fangraphs.pitching.piv_sl`, `fangraphs.pitching.piv_xx` |
| `horizontal_movement` | HMov | [Horizontal movement](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Average horizontal movement of the pitch type, in inches. | `inches1` | `fangraphs.batting.pfx_fa_x`, `fangraphs.batting.pfx_fc_x`, `fangraphs.batting.pfx_fs_x`, `fangraphs.batting.pfx_fo_x`, `fangraphs.batting.pfx_si_x`, `fangraphs.batting.pfx_sl_x`, `fangraphs.batting.pfx_cu_x`, `fangraphs.batting.pfx_kc_x`, `fangraphs.batting.pfx_ep_x`, `fangraphs.batting.pfx_ch_x`, `fangraphs.batting.pfx_sc_x`, `fangraphs.batting.pfx_kn_x`, `fangraphs.batting.pfx_slo_x`, `fangraphs.batting.pfx_st_x`, `fangraphs.batting.pfx_cuo_x`, `fangraphs.batting.pfx_cv_x`, `fangraphs.batting.pi_ch_x`, `fangraphs.batting.pi_cs_x`, `fangraphs.batting.pi_cu_x`, `fangraphs.batting.pi_fa_x`, `fangraphs.batting.pi_fc_x`, `fangraphs.batting.pi_fs_x`, `fangraphs.batting.pi_kn_x`, `fangraphs.batting.pi_sb_x`, `fangraphs.batting.pi_si_x`, `fangraphs.batting.pi_sl_x`, `fangraphs.batting.pi_xx_x`, `fangraphs.pitching.pfx_fa_x`, `fangraphs.pitching.pfx_fc_x`, `fangraphs.pitching.pfx_fs_x`, `fangraphs.pitching.pfx_fo_x`, `fangraphs.pitching.pfx_si_x`, `fangraphs.pitching.pfx_sl_x`, `fangraphs.pitching.pfx_cu_x`, `fangraphs.pitching.pfx_kc_x`, `fangraphs.pitching.pfx_ep_x`, `fangraphs.pitching.pfx_ch_x`, `fangraphs.pitching.pfx_sc_x`, `fangraphs.pitching.pfx_kn_x`, `fangraphs.pitching.pfx_slo_x`, `fangraphs.pitching.pfx_st_x`, `fangraphs.pitching.pfx_cuo_x`, `fangraphs.pitching.pfx_cv_x`, `fangraphs.pitching.pi_ch_x`, `fangraphs.pitching.pi_cs_x`, `fangraphs.pitching.pi_cu_x`, `fangraphs.pitching.pi_fa_x`, `fangraphs.pitching.pi_fc_x`, `fangraphs.pitching.pi_fs_x`, `fangraphs.pitching.pi_kn_x`, `fangraphs.pitching.pi_sb_x`, `fangraphs.pitching.pi_si_x`, `fangraphs.pitching.pi_sl_x`, `fangraphs.pitching.pi_xx_x` |
| `vertical_movement` | VMov | [Vertical movement](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Average vertical movement of the pitch type, in inches. | `inches1` | `fangraphs.batting.pfx_fa_z`, `fangraphs.batting.pfx_fc_z`, `fangraphs.batting.pfx_fs_z`, `fangraphs.batting.pfx_fo_z`, `fangraphs.batting.pfx_si_z`, `fangraphs.batting.pfx_sl_z`, `fangraphs.batting.pfx_cu_z`, `fangraphs.batting.pfx_kc_z`, `fangraphs.batting.pfx_ep_z`, `fangraphs.batting.pfx_ch_z`, `fangraphs.batting.pfx_sc_z`, `fangraphs.batting.pfx_kn_z`, `fangraphs.batting.pfx_slo_z`, `fangraphs.batting.pfx_st_z`, `fangraphs.batting.pfx_cuo_z`, `fangraphs.batting.pfx_cv_z`, `fangraphs.batting.pi_ch_z`, `fangraphs.batting.pi_cs_z`, `fangraphs.batting.pi_cu_z`, `fangraphs.batting.pi_fa_z`, `fangraphs.batting.pi_fc_z`, `fangraphs.batting.pi_fs_z`, `fangraphs.batting.pi_kn_z`, `fangraphs.batting.pi_sb_z`, `fangraphs.batting.pi_si_z`, `fangraphs.batting.pi_sl_z`, `fangraphs.batting.pi_xx_z`, `fangraphs.pitching.pfx_fa_z`, `fangraphs.pitching.pfx_fc_z`, `fangraphs.pitching.pfx_fs_z`, `fangraphs.pitching.pfx_fo_z`, `fangraphs.pitching.pfx_si_z`, `fangraphs.pitching.pfx_sl_z`, `fangraphs.pitching.pfx_cu_z`, `fangraphs.pitching.pfx_kc_z`, `fangraphs.pitching.pfx_ep_z`, `fangraphs.pitching.pfx_ch_z`, `fangraphs.pitching.pfx_sc_z`, `fangraphs.pitching.pfx_kn_z`, `fangraphs.pitching.pfx_slo_z`, `fangraphs.pitching.pfx_st_z`, `fangraphs.pitching.pfx_cuo_z`, `fangraphs.pitching.pfx_cv_z`, `fangraphs.pitching.pi_ch_z`, `fangraphs.pitching.pi_cs_z`, `fangraphs.pitching.pi_cu_z`, `fangraphs.pitching.pi_fa_z`, `fangraphs.pitching.pi_fc_z`, `fangraphs.pitching.pi_fs_z`, `fangraphs.pitching.pi_kn_z`, `fangraphs.pitching.pi_sb_z`, `fangraphs.pitching.pi_si_z`, `fangraphs.pitching.pi_sl_z`, `fangraphs.pitching.pi_xx_z` |
| `spin_rate` | Spin | [Spin rate (needs review)](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Average spin rate of the pitch type. | `rpm0` | `fangraphs.batting.pfxsp_fa`, `fangraphs.batting.pfxsp_fc`, `fangraphs.batting.pfxsp_fs`, `fangraphs.batting.pfxsp_fo`, `fangraphs.batting.pfxsp_si`, `fangraphs.batting.pfxsp_sl`, `fangraphs.batting.pfxsp_cu`, `fangraphs.batting.pfxsp_kc`, `fangraphs.batting.pfxsp_ep`, `fangraphs.batting.pfxsp_ch`, `fangraphs.batting.pfxsp_sc`, `fangraphs.batting.pfxsp_kn`, `fangraphs.batting.pfxsp_slo`, `fangraphs.batting.pfxsp_st`, `fangraphs.batting.pfxsp_cuo`, `fangraphs.batting.pfxsp_cv`, `fangraphs.pitching.pfxsp_fa`, `fangraphs.pitching.pfxsp_fc`, `fangraphs.pitching.pfxsp_fs`, `fangraphs.pitching.pfxsp_fo`, `fangraphs.pitching.pfxsp_si`, `fangraphs.pitching.pfxsp_sl`, `fangraphs.pitching.pfxsp_cu`, `fangraphs.pitching.pfxsp_kc`, `fangraphs.pitching.pfxsp_ep`, `fangraphs.pitching.pfxsp_ch`, `fangraphs.pitching.pfxsp_sc`, `fangraphs.pitching.pfxsp_kn`, `fangraphs.pitching.pfxsp_slo`, `fangraphs.pitching.pfxsp_st`, `fangraphs.pitching.pfxsp_cuo`, `fangraphs.pitching.pfxsp_cv` |
| `arm_angle` | Arm Angle | [Arm angle (needs review)](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Average arm angle of the pitcher on this pitch type, in degrees. | `degrees1` | `fangraphs.batting.pfxaa_fa`, `fangraphs.batting.pfxaa_fc`, `fangraphs.batting.pfxaa_fs`, `fangraphs.batting.pfxaa_fo`, `fangraphs.batting.pfxaa_si`, `fangraphs.batting.pfxaa_sl`, `fangraphs.batting.pfxaa_cu`, `fangraphs.batting.pfxaa_kc`, `fangraphs.batting.pfxaa_ep`, `fangraphs.batting.pfxaa_ch`, `fangraphs.batting.pfxaa_sc`, `fangraphs.batting.pfxaa_kn`, `fangraphs.batting.pfxaa_slo`, `fangraphs.batting.pfxaa_st`, `fangraphs.batting.pfxaa_cuo`, `fangraphs.batting.pfxaa_cv`, `fangraphs.pitching.pfxaa_fa`, `fangraphs.pitching.pfxaa_fc`, `fangraphs.pitching.pfxaa_fs`, `fangraphs.pitching.pfxaa_fo`, `fangraphs.pitching.pfxaa_si`, `fangraphs.pitching.pfxaa_sl`, `fangraphs.pitching.pfxaa_cu`, `fangraphs.pitching.pfxaa_kc`, `fangraphs.pitching.pfxaa_ep`, `fangraphs.pitching.pfxaa_ch`, `fangraphs.pitching.pfxaa_sc`, `fangraphs.pitching.pfxaa_kn`, `fangraphs.pitching.pfxaa_slo`, `fangraphs.pitching.pfxaa_st`, `fangraphs.pitching.pfxaa_cuo`, `fangraphs.pitching.pfxaa_cv` |
| `run_value` | Run Value | [Pitch type run value](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Runs above average on this pitch type. Positive is good for the player in that mart: the batter in batting marts, the pitcher in pitching marts. | `signed1` | `fangraphs.batting.w_fb`, `fangraphs.batting.w_sl`, `fangraphs.batting.w_ct`, `fangraphs.batting.w_cb`, `fangraphs.batting.w_ch`, `fangraphs.batting.w_sf`, `fangraphs.batting.w_kn`, `fangraphs.batting.pfxw_fa`, `fangraphs.batting.pfxw_fc`, `fangraphs.batting.pfxw_fs`, `fangraphs.batting.pfxw_fo`, `fangraphs.batting.pfxw_si`, `fangraphs.batting.pfxw_sl`, `fangraphs.batting.pfxw_cu`, `fangraphs.batting.pfxw_kc`, `fangraphs.batting.pfxw_ep`, `fangraphs.batting.pfxw_ch`, `fangraphs.batting.pfxw_sc`, `fangraphs.batting.pfxw_kn`, `fangraphs.batting.pfxw_slo`, `fangraphs.batting.pfxw_st`, `fangraphs.batting.pfxw_cuo`, `fangraphs.batting.pfxw_cv`, `fangraphs.batting.piw_ch`, `fangraphs.batting.piw_cs`, `fangraphs.batting.piw_cu`, `fangraphs.batting.piw_fa`, `fangraphs.batting.piw_fc`, `fangraphs.batting.piw_fs`, `fangraphs.batting.piw_kn`, `fangraphs.batting.piw_sb`, `fangraphs.batting.piw_si`, `fangraphs.batting.piw_sl`, `fangraphs.batting.piw_xx`, `fangraphs.pitching.w_fb`, `fangraphs.pitching.w_sl`, `fangraphs.pitching.w_ct`, `fangraphs.pitching.w_cb`, `fangraphs.pitching.w_ch`, `fangraphs.pitching.w_sf`, `fangraphs.pitching.w_kn`, `fangraphs.pitching.pfxw_fa`, `fangraphs.pitching.pfxw_fc`, `fangraphs.pitching.pfxw_fs`, `fangraphs.pitching.pfxw_fo`, `fangraphs.pitching.pfxw_si`, `fangraphs.pitching.pfxw_sl`, `fangraphs.pitching.pfxw_cu`, `fangraphs.pitching.pfxw_kc`, `fangraphs.pitching.pfxw_ep`, `fangraphs.pitching.pfxw_ch`, `fangraphs.pitching.pfxw_sc`, `fangraphs.pitching.pfxw_kn`, `fangraphs.pitching.pfxw_slo`, `fangraphs.pitching.pfxw_st`, `fangraphs.pitching.pfxw_cuo`, `fangraphs.pitching.pfxw_cv`, `fangraphs.pitching.piw_ch`, `fangraphs.pitching.piw_cs`, `fangraphs.pitching.piw_cu`, `fangraphs.pitching.piw_fa`, `fangraphs.pitching.piw_fc`, `fangraphs.pitching.piw_fs`, `fangraphs.pitching.piw_kn`, `fangraphs.pitching.piw_sb`, `fangraphs.pitching.piw_si`, `fangraphs.pitching.piw_sl`, `fangraphs.pitching.piw_xx` |
| `run_value_per_100` | RV/100 | [Pitch type run value per 100 pitches](https://library.fangraphs.com/pitching/pitch-type-linear-weights/) | Run value per 100 pitches of the type. | `signed1` | `fangraphs.batting.w_fb_per_c`, `fangraphs.batting.w_sl_per_c`, `fangraphs.batting.w_ct_per_c`, `fangraphs.batting.w_cb_per_c`, `fangraphs.batting.w_ch_per_c`, `fangraphs.batting.w_sf_per_c`, `fangraphs.batting.w_kn_per_c`, `fangraphs.batting.pfxw_fa_per_c`, `fangraphs.batting.pfxw_fc_per_c`, `fangraphs.batting.pfxw_fs_per_c`, `fangraphs.batting.pfxw_fo_per_c`, `fangraphs.batting.pfxw_si_per_c`, `fangraphs.batting.pfxw_sl_per_c`, `fangraphs.batting.pfxw_cu_per_c`, `fangraphs.batting.pfxw_kc_per_c`, `fangraphs.batting.pfxw_ep_per_c`, `fangraphs.batting.pfxw_ch_per_c`, `fangraphs.batting.pfxw_sc_per_c`, `fangraphs.batting.pfxw_kn_per_c`, `fangraphs.batting.pfxw_slo_per_c`, `fangraphs.batting.pfxw_st_per_c`, `fangraphs.batting.pfxw_cuo_per_c`, `fangraphs.batting.pfxw_cv_per_c`, `fangraphs.batting.piw_ch_per_c`, `fangraphs.batting.piw_cs_per_c`, `fangraphs.batting.piw_cu_per_c`, `fangraphs.batting.piw_fa_per_c`, `fangraphs.batting.piw_fc_per_c`, `fangraphs.batting.piw_fs_per_c`, `fangraphs.batting.piw_kn_per_c`, `fangraphs.batting.piw_sb_per_c`, `fangraphs.batting.piw_si_per_c`, `fangraphs.batting.piw_sl_per_c`, `fangraphs.batting.piw_xx_per_c`, `fangraphs.pitching.w_fb_per_c`, `fangraphs.pitching.w_sl_per_c`, `fangraphs.pitching.w_ct_per_c`, `fangraphs.pitching.w_cb_per_c`, `fangraphs.pitching.w_ch_per_c`, `fangraphs.pitching.w_sf_per_c`, `fangraphs.pitching.w_kn_per_c`, `fangraphs.pitching.pfxw_fa_per_c`, `fangraphs.pitching.pfxw_fc_per_c`, `fangraphs.pitching.pfxw_fs_per_c`, `fangraphs.pitching.pfxw_fo_per_c`, `fangraphs.pitching.pfxw_si_per_c`, `fangraphs.pitching.pfxw_sl_per_c`, `fangraphs.pitching.pfxw_cu_per_c`, `fangraphs.pitching.pfxw_kc_per_c`, `fangraphs.pitching.pfxw_ep_per_c`, `fangraphs.pitching.pfxw_ch_per_c`, `fangraphs.pitching.pfxw_sc_per_c`, `fangraphs.pitching.pfxw_kn_per_c`, `fangraphs.pitching.pfxw_slo_per_c`, `fangraphs.pitching.pfxw_st_per_c`, `fangraphs.pitching.pfxw_cuo_per_c`, `fangraphs.pitching.pfxw_cv_per_c`, `fangraphs.pitching.piw_ch_per_c`, `fangraphs.pitching.piw_cs_per_c`, `fangraphs.pitching.piw_cu_per_c`, `fangraphs.pitching.piw_fa_per_c`, `fangraphs.pitching.piw_fc_per_c`, `fangraphs.pitching.piw_fs_per_c`, `fangraphs.pitching.piw_kn_per_c`, `fangraphs.pitching.piw_sb_per_c`, `fangraphs.pitching.piw_si_per_c`, `fangraphs.pitching.piw_sl_per_c`, `fangraphs.pitching.piw_xx_per_c` |

## Column families not yet defined

A mart that uses one of these columns needs a dictionary entry first.

- **fangraphs_pitch_type_pfx** (`pfx_*, pfxv_*, pfxw_*, pfxaa_*, pfxsp_*`): PITCHf/x pitch-type columns on FanGraphs batting and pitching tables (usage, velocity, movement, run values, plate discipline by pitch type).
- **fangraphs_pitch_type_pi** (`pi_*, piv_*, piw_*`): Pitch Info pitch-type columns on FanGraphs tables, the same idea as pfx_* from the Pitch Info feed.
- **fangraphs_statcast_pitch_type** (`sc_*`): Statcast-era pitch-type plate discipline columns on FanGraphs tables.
- **fangraphs_pitch_values** (`w_fb*, w_sl*, w_cb*, w_ch*, w_sf*, w_kn*, w_ct*, *_v (fb_v, sl_v, ...), c_*v`): Pitch-type run values (wFB, wSL, wCB, wCH, wSF and per-100 versions) and velocities (vFA, FBv and similar).
- **fangraphs_pitchingbot_stuff** (`pb_*, sp_*`): PitchingBot (pb_*) and Stuff+ (sp_*) grades by pitch type. pb_overall is defined in stats. The rest are by pitch type.
- **fangraphs_plus_rates** (`*_plus (except w_rc_plus, stuff/location/pitching plus)`): Park- and league-adjusted "plus" versions of rate stats (BB%+, K%+, OBP+, SLG+, ISO+, BABIP+, LD%+, GB%+, and the pitching equivalents).
- **fangraphs_fielding_frp** (`frp, *_frp, prob*, made*`): Fielding runs prevented components (FRP, BFRP, DFRP, TFRP, FFRP, AFRP, CFRP, RFRP) and ball-in-zone probability columns (prob0-prob100, made0-made100).
- **fangraphs_umpire_reviews** (`b_review, b_overturned, p_review, c_review, as_c_review, w_*_review, *_correct_pct`): Challenge and review columns (B-Review, P-Review, C-Review and their overturned and correct rates).
- **fangraphs_run_value_misc** (`dollars, *_tv, *_sv, *_v, tilt, attack_*, depth_*, distance_off_plate`): Other FanGraphs run-value and tracking columns (dollar value, pptv, cptv, bptv, dsv, btv, ebv, esv and their r_* versions, tilt, attack_angle, attack_direction, depth_in_box, distance_off_plate).
- **statcast_percentile_ranks** (`statcast_*_leaderboards.percentile_ranks.*`): Baseball Savant percentile ranks (0-100) for hitters and pitchers. Each column is the percentile of the stat with the same name. They are rank, not a rate, so marts name them with a _pctile suffix.
- **statcast_pitch_arsenal** (`pitch_arsenal_stats.*, pitch_arsenals.*, pitch_movement.*, active_spin.*`): Pitch arsenal statistics by pitch type (run value, usage, whiff rate, put-away rate, expected stats), plus average speed, spin, and break per pitch type.
- **statcast_fielding_detail** (`outfield_catch_prob.*, outfield_directional_oaa.*, outfielder_jump.*, fielding_run_value.*, catcher_framing.*`): Savant fielding detail beyond OAA headline numbers (outfield catch probability by star rating, outfield directional OAA, outfielder jump, fielding run value breakdown, catcher framing by zone, arm strength).
- **statcast_running_splits** (`running_splits.seconds_since_hit_*`): Time to reach each 5-foot mark after contact (running_splits.seconds_since_hit_000 through _090).
- **bbref_war_pitching_detail** (`war_pitching.*`): Baseball Reference pitching WAR inputs (xRA, park factor, balls in play, leverage, replacement runs).
- **lahman_other_tables** (`lahman.*`): Lahman tables that are not season stat lines (awards, all-star games, Hall of Fame, managers, parks, salaries, schools, post-season, fielding by position).

## Game-level and pitch-level sources

- **statcast_pitches** (`statcast_pitches.pitches`): One row per pitch from Baseball Savant (pitch type, release, movement, location, batted-ball outcome, win expectancy, bat tracking). Pitch-level drill-down is deferred.
- **retrosheet_game_logs** (`retrosheet.game_logs`): One row per game with the score, linescore, starters, umpires, and team batting, pitching, and fielding totals.
- **retrosheet_events** (`retrosheet_events.retrosheet_game_logs_{box,deduced,full}`): One row per play, parsed with Chadwick from Retrosheet event files, in three levels of data completeness.
- **retrosheet_schedules** (`retrosheet_schedules.schedules`): Season schedules, one row per scheduled game.
- **retrosheet_rosters** (`retrosheet_rosters.rosters`): Player, team, season, bats, throws, and position rows from Retrosheet rosters.
- **retrosheet_umpires** (`retrosheet_umpires.umpires`): Umpire IDs and names by season.
- **mlb_statsapi_schedules** (`mlb_statsapi_schedules.{schedules,schedules_linescore_innings,schedules_officials}`): One row per game from the MLB Stats API schedule endpoint, with a child table of inning-by-inning linescores and one of officials.
- **baseball_reference_draft** (`baseball_reference_draft.draft_results`): Draft picks by year with signing bonus and career totals.
- **chadwick_register** (`chadwick_register.people`): One row per person with IDs across systems, birth and death dates, and debut and final-game dates.
