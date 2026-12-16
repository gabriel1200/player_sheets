# Time of possession in these files

`TIME_OF_POSS` (minutes) and `AVG_SEC_PER_TOUCH` are **not always the number the NBA serves today.** From 2024-25 on they hold a value kept on the scale every earlier season uses. The NBA's own number sits beside them in the game logs, as `TIME_OF_POSS_NBA` and `AVG_SEC_PER_TOUCH_NBA`.

| Season | `TIME_OF_POSS` | `TIME_OF_POSS_NBA` |
|---|---|---|
| 2013-14 to 2023-24 | the NBA's number | (no column: it is the same number) |
| 2024-25, 2025-26 | what the NBA served before it changed the stat, saved at the time | what the NBA serves now |
| 2026-27 on | the NBA's number converted to the earlier scale | what the NBA serves now |

## Why

Through 2023-24 the NBA's number is steady at about 21 minutes per team-game. In 2026 the NBA changed what it serves for 2024-25 on:

1. **Until November 19, 2026 it was broken.** Random player-games carried about 3.7 extra minutes. The league read 35.0 minutes per team-game in 2024-25 and 24.1 in 2025-26.
2. **On November 19, 2026 the NBA fixed it, on a lower scale.** The extra minutes are gone, and it now reads 16.5 (2024-25), 16.2 (2025-26) and 16.3 (2026-27). Compared as is with 2023-24, every player would seem to lose a fifth of his time on the ball.

## The conversion (2026-27 on)

    minutes = (1.0022 x NBA minutes + 0.0114 x touches + 0.0149) x player factor

- 0.0114 minutes is about 0.7 seconds per touch.
- Fit on 52,221 player-games of 2024-25 and 2025-26, where both versions of the same games exist.
- **Player factor:** `factor_nba` in `top_factors.csv`. The player's saved minutes over converted minutes in 2025-26 (2024-25 if he didn't play then), shrunk toward 1 by 20 games. Fixed for good, because the saved numbers stop at 2025-26. New players get 1.
- **`AVG_SEC_PER_TOUCH`** is the result over touches, x 0.92, because the NBA now counts about 8% fewer touches in the same games. So touches x seconds per touch does not multiply back exactly.
- **Team-games and season totals** are the sum of the players.

**How close it is.** Set on one of the two seasons and tested on the other: a season average is off by 0.06 to 0.07 minutes a game, a single game by about 0.15 to 0.17, and a player's year-to-year change in on-ball % by about half a point.

**Fallback.** If the NBA has no number for a player, or a date's level leaves the corrected scale (NBA minutes outside 0.70 to 0.92 of the touches-and-dribbles estimate), those rows use the estimate instead: `1.42 s x touches + 0.88 s x dribbles - 2.77 s`, times `factor`. The daily run prints a warning when that happens. No row uses it as of December 15, 2026. From November 5 to December 15, 2026 this estimate was the 2026-27 value.

## Using it

- Comparing across seasons: use `TIME_OF_POSS`.
- What the NBA shows today: use `TIME_OF_POSS_NBA`, and don't compare it with 2023-24 or earlier.
- Season files: `year_totals/` carries only `TIME_OF_POSS`; `team_totals/` carries both from 2026-27; `gen_totals/<year>_avg.csv` is the NBA's season answer as scraped, before the conversion. `game_report/year_files/` and `teamgame_report/year_files/*_teamgames.csv` hold the NBA's number as served.

Code: `top_default.py`.

## Drives, 2026-27

The NBA has also lowered drive counts it served earlier. Where tracking of the same game supports the earlier count, the earlier count is kept (DAL-SAS, 2026-11-04: 80 and 63), and the scraper refuses an update that takes away more than 15% of a team's drives. Drives in about a third of games since mid-November 2026 look undercounted at the source. Season totals for 2026-27 come from the NBA's own season request, so they run lower than the sum of the game logs (54 against 58 per team-game on December 15).
