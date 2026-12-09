"""Rebuild year_files/all_games_<yr>[ps] (and games/<yr>/) for past seasons with all_games_build.build_all_games, from the NBA
tracking team-games already in year_files/ (no scraping) and the schedule in shot_data/team.

    python rebuild_all_games.py 2014 2027              # regular seasons
    python rebuild_all_games.py 2014 2026 --ps         # playoffs
    python rebuild_all_games.py 2019 --logs-dir ../game_report/team --work /tmp/x   # old pbpstats logs, written under /tmp/x

pbpstats retirement Phase 2, step 1 (2026-12-08): every season switches to the engine's logs at once (D5).
"""
import argparse, os, shutil, sys

import pandas as pd
from nba_api.stats.static import teams

HERE = os.path.dirname(os.path.abspath(__file__))
# the teamgame_report folder holding year_files/ (and the private fourfactors.py); another checkout's for testing a branch
SRC = os.path.abspath(os.environ.get('TEAMGAME_REPORT_DIR', HERE))
sys.path.insert(0, HERE)
sys.path.insert(0, SRC)
from all_games_build import ENGINE_LOGS, build_all_games  # noqa: E402


# Time of possession is ours from 2024-25 on (player_sheets/top_default.py). 2024-25 and 2025-26 hold the values saved
# before the NBA's revision, applied once by nba-pipeline tools/top_default/apply_saved.py, which the daily post-step
# (top_default.py teams, 2026-27 on) never redoes: a rebuild carries them over from the file it replaces.
CARRY = ['TIME_OF_POSS', 'AVG_SEC_PER_TOUCH', 'TIME_OF_POSS_NBA', 'AVG_SEC_PER_TOUCH_NBA']
FIRST_ESTIMATED = 2027  # = top_default.FIRST_ESTIMATED


def carry_time_of_possession(d, keep, year, trail):
    m = d[['GameId', 'TEAM_ID']].merge(keep, on=['GameId', 'TEAM_ID'], how='left')
    if m[CARRY[0]].notna().sum() < keep[CARRY[0]].notna().sum():
        raise SystemExit(f'{year}{trail}: carrying time of possession would lose values; nothing rewritten past the build')
    for c in CARRY:
        d[c] = m[c].values
    d.to_csv(f"year_files/all_games_{year}{trail}.csv", index=False)
    d.to_parquet(f"year_files/all_games_{year}{trail}.parquet", index=False)
    print(f'   carried time of possession for {m[CARRY[0]].notna().sum()} team-games', flush=True)


def get_dates(year, ps):
    """The season's schedule (TEAM_ID, GAME_DATE, GAME_ID, year) from shot_data's team files, as teamgame_report_scrape does."""
    trail = 'ps' if ps else ''
    out = []
    for team in teams.get_teams():
        path = os.path.join(HERE, '..', '..', 'shot_data', 'team', f'{year}{trail}', f"{team['id']}.csv")
        if os.path.exists(path):
            df = pd.read_csv(path)[['TEAM_ID', 'GAME_DATE', 'GAME_ID']].sort_values('GAME_DATE').drop_duplicates()
            df['year'] = year
            out.append(df)
    if not out:
        raise SystemExit(f'{year}{trail}: no shot_data team files')
    return pd.concat(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('first', type=int); ap.add_argument('last', type=int, nargs='?')
    ap.add_argument('--ps', action='store_true'); ap.add_argument('--logs-dir', default=ENGINE_LOGS)
    ap.add_argument('--work', help='write under this folder instead of here (copies the year_files inputs it needs)')
    a = ap.parse_args()
    years = range(a.first, (a.last or a.first) + 1)
    logs = os.path.abspath(a.logs_dir)
    if a.work:
        os.makedirs(os.path.join(a.work, 'year_files'), exist_ok=True)
        for y in years:
            f = f"{y}{'ps' if a.ps else ''}_teamgames.csv"
            shutil.copyfile(os.path.join(SRC, 'year_files', f), os.path.join(a.work, 'year_files', f))
        os.chdir(a.work)
    else:
        os.chdir(SRC)
    for y in years:
        trail = 'ps' if a.ps else ''
        old = os.path.join(SRC, 'year_files', f'all_games_{y}{trail}.parquet')
        keep = None
        if os.path.exists(old):  # read before the build overwrites it (in place)
            o = pd.read_parquet(old)
            if 'TIME_OF_POSS_NBA' in o.columns:
                keep = o[['GameId', 'TEAM_ID'] + CARRY].drop_duplicates(['GameId', 'TEAM_ID'])
        d = build_all_games(y, a.ps, get_dates(y, a.ps), logs_dir=logs)
        print(f"{y}{trail}: {len(d)} team-games, {d.GameId.nunique()} games, {d.shape[1]} columns", flush=True)
        if keep is not None and y < FIRST_ESTIMATED:
            carry_time_of_possession(d, keep, y, trail)
        elif not a.work:  # in place: the time-of-possession default, as daily_scrape.sh runs after the build (2024-25 on)
            sys.path.insert(0, os.path.join(SRC, '..'))
            import top_default
            top_default.apply_teams(y, a.ps)


if __name__ == '__main__':
    main()
