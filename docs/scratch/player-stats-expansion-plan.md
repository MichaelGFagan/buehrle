# Plan: expand the player batting and pitching marts

## 1. Purpose

Add as many stats as possible from the Baseball-Reference (B-R) and FanGraphs player pages to these marts:

- `batting_team_seasons`, `batting_seasons`, `batting_careers`
- `pitching_team_seasons`, `pitching_seasons`, `pitching_careers`

The `*_team_seasons` marts hold one row per player, season, and team. The season and career marts are built from them, so every new column starts there.

Almost all of these stats are already in the staging models. No new loads are needed.

## 2. Open decisions

These are recommendations. Michael has not confirmed them yet.

1. **Pitch-type stats go in new marts.** They would add over 200 columns to each player model. The new marts have one row per player, season, tracking system, and pitch type, plus career versions.
2. **Totals are blank when we can't rebuild them well.** This affects EV90, Spd, Stuff+, Location+, and Pitching+ for careers and multi-team seasons. A season with one team keeps the FanGraphs value. SIERA, tERA, xERA, and kwERA stay, and their descriptions say that totals are approximate.
3. **New columns may show up unrounded in the display views.** The views use `select *`, so they pick up new columns on the next build even though their files don't change.

## 3. How each step works

- Work happens on a branch, with one commit per step, in the order below.
- Each step covers one group of stats across all three marts for batting or pitching.
- Each step includes the `stats.yml` entries (added first), a regenerated `stats.md`, the SQL, the YAML column descriptions, and tests.
- After each step, run `uv run buehrle dbt build` on DuckLake and compare the existing columns with the baseline from step 1. They must not change.
- Do not edit or add files in `models/marts/display/`.
- Do not add leaderboard metrics for the Discord bot.

## 4. Steps

### Setup

1. Save a baseline of the six marts outside the repo. Add a shared weighted-average macro.

### Batting

2. Simple rates: 1B, ISO, BABIP, BB%, K%, BB/K, HR%, SB%, TTO%
3. FanGraphs value: wRC, wRAA, batting runs, BsR, wSB, UBR, XBR, wGDP, fielding, positional, replacement, and league runs, Off, Def, RAR, dollars, Spd
4. B-R value: oWAR, dWAR, WAA, RAA, RAR, WAA win percentage, and runs from batting, baserunning, double plays, fielding, position, and replacement
5. Win probability: WPA, +WPA, -WPA, RE24, REW, pLI, WPA/LI, Clutch
6. Batted balls: GB, FB, LD, IFFB, infield hit, bunt, pull/center/opposite, and soft/medium/hard counts and rates, plus GB/FB and HR/FB
7. Plate discipline: pitches, balls, strikes, swing, contact, zone, first-pitch strike, SwStr%, CStr%, CSW%
8. Statcast: batted ball events, EV, max EV, EV90, launch angle, barrels, hard-hit, xBA, xSLG, xwOBA, bat tracking
9. League-adjusted rates: AVG+, BB%+, K%+, OBP+, SLG+, ISO+, BABIP+, and the batted ball versions

### Pitching

10. Simple rates and counts: K%, BB%, K-BB%, AVG, BABIP, LOB%, TTO%, QS, HLD, BS
11. Run estimators: xFIP, SIERA, xERA, tERA, kwERA, ERA-, FIP-, xFIP-, E-F
12. FanGraphs value: RAR, RA9-WAR, LOB wins, BIP wins, dollars, starter and reliever runs and innings, run support
13. B-R value: WAA, adjusted WAA, RAA, RAR, WAA win percentage, and RA9 with its opponent, defense, role, and park adjustments
14. Win probability: the stats in step 5, plus gmLI, inLI, exLI, shutdowns, meltdowns
15. Batted balls and plate discipline: the stats in steps 6 and 7
16. Statcast (the stats in step 8 that apply to pitchers), Stuff+, Location+, Pitching+, and overall PitchingBot grades
17. League-adjusted rates: K/9+, BB/9+, K/BB+, H/9+, HR/9+, AVG+, WHIP+, BABIP+, LOB%+, K%+, BB%+, and the batted ball versions

### Both

18. From Lahman: Pos, Awards, and GF. Join on `bbref_id` through `stg_lahman__people`.
19. Smaller FanGraphs tables: Statcast and Pitch Info plate discipline, pitch-clock violations, ball-strike challenges. Rename the garbled challenge columns in staging (`br_eview`, `bo_verturned`).
20. Batting by pitch type (new marts): usage, velocity, movement, run value
21. Pitching by pitch type (new marts): the same, plus Stuff+ and PitchingBot grades by pitch
22. Update `buehrle_dbt/README.md`, spot-check known players against both sites, and write a review summary

## 5. Formulas for total rows

A total row is a career, a season with more than one team, or a team season that combines two FanGraphs teams with one B-R code. As the marts do now, keep the FanGraphs value when a team season comes from one source row.

| Stats | Formula |
|---|---|
| Counts, run values, WAR parts, WPA, RE24, REW, WPA/LI | Sum |
| Rates with counts available (BB%, ISO, BABIP, GB%, HR/FB, HardHit%) | Recompute from the summed counts |
| Clutch | `wpa / p_li - wpa_per_li`, from the totals. Do not sum. |
| pLI | Average weighted by PA or TBF |
| gmLI | Average weighted by games |
| Swing%, Zone%, SwStr%, CStr% | Average weighted by pitches |
| O-Swing%, Z-Swing% | Average weighted by pitches outside or inside the zone |
| Contact% | Average weighted by swings |
| O-Contact%, Z-Contact% | Average weighted by swings outside or inside the zone |
| F-Strike% | Average weighted by PA or TBF |
| EV, launch angle | Average weighted by batted ball events |
| Max EV | Maximum |
| xBA, xSLG | Average weighted by AB |
| xwOBA | Average weighted by the wOBA denominator |
| Bat tracking | Average weighted by competitive swings |
| xFIP, SIERA, xERA, tERA, kwERA, ERA-, FIP-, xFIP- | Average weighted by innings (from outs) |
| League-adjusted rates | Weighted average. BB%+ uses PA or TBF, K/9+ uses innings, and Pull%+ uses balls in play. |
| Pitch usage | Average weighted by pitches. Count a blank usage as 0. |
| Pitch velocity and movement | Average weighted by pitches of that type |
| Pitch run value per 100 | Recompute from summed run value and pitches of that type |

## 6. Facts about the source data

- I compared 2021-24 totals built from our rows with live FanGraphs totals for about 390 batters and 390 pitchers, taken from the top 400 of each leaderboard. Most stats matched exactly or to within rounding.
- These totals did not rebuild well (largest error): Stuff+ 9.3, Location+ 9.2, Pitching+ 8.6, EV90 1.1 mph, Spd 0.9.
- SIERA, tERA, xERA, and kwERA were within 0.1 for 95% of pitchers. The largest error was 0.39, for xERA.
- PitchingBot stuff matched for at least 95% of pitchers, with a largest error of 1.5.
- Barrels, hard-hit balls, and batted ball events are 0 before 2015, not blank. Make them blank.
- UBR and wGDP are blank after 2024.
- Batted ball and plate discipline data starts in 2002, win probability in 1974, Statcast in 2015, Stuff+ and PitchingBot in 2020, and bat tracking in 2023.
- TBF is blank before 1916, so K% and BB% for pitchers are too.
- Lahman ends at 2025. Pos, Awards, and GF are blank for 2026.

## 7. Tests

- The existing key, total, and known-value tests still pass.
- Existing columns match the step 1 baseline.
- For each step, add up at least one new count from the team seasons and compare it with the season mart.
- For each step, add known values for one single-team season, one multi-team season, and one career.
- Rates stored as fractions fall in their valid range.
- Clutch, a weighted rate, and a blank Stuff+ career total each have a test.
- The new pitch-type marts have unique keys.

## 8. Not in this version

- Fielding tables. They need their own models, with one row per position.
- cWPA, XBT%, and inherited runners. I found no ready-made source for them.
- Salary, postseason rows, and 162-game averages.
- New or edited display views.

## 9. Separate problem: the FanGraphs loader

FanGraphs now returns at most 200 rows per request, whatever page size we ask for. The loader read only the first page, so a rerun would have loaded partial data with no error. It now reads every page and fails if the row count does not match the total FanGraphs reports. The loader already sent `pos` and `lg`, which the API requires. The loaded data already includes 2026 and came from a load before the cap affected us, so this does not block the plan.
