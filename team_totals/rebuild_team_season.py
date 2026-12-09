"""Rebuild every season's team_totals files with team_season_build (pbpstats retirement Phase 2 #2, 2026-12-09).

    python rebuild_team_season.py                    # in place: engine season totals for every season, then every build
    python rebuild_team_season.py --work /tmp/x      # the same, written under /tmp/x (inputs copied there first)
    python rebuild_team_season.py --work /tmp/x --keep-source   # rebuild from the season totals already there (no engine
                                                                # copy): reproduces today's files, the refactor's check

Seasons: regular seasons 2000-01 to the current one, playoffs 2000-01 to last season (team_season_build.FIRST_YEAR).
"""
import argparse
import glob
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# the team_totals folder holding the data (and the private fourfactors.py); another checkout's for testing a branch
SRC = os.path.abspath(os.environ.get('TEAM_TOTALS_DIR', HERE))
sys.path.insert(0, HERE)
sys.path.insert(0, SRC)
import pandas as pd  # noqa: E402

SEASON_YEAR = int(os.environ.get('NBA_SEASON_YEAR') or 0) or None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--work')
    ap.add_argument('--keep-source', action='store_true')
    ap.add_argument('--season', type=int, default=SEASON_YEAR)
    a = ap.parse_args()
    if not a.season:
        import datetime as dt
        t = dt.date.today()
        a.season = t.year + (t.month >= 10)
    if a.work:
        os.makedirs(a.work, exist_ok=True)
        pats = ['[0-9][0-9][0-9][0-9]*.csv', '16106127[0-9][0-9]*.csv', 'team_averages*.csv']
        for pat in pats:
            for f in glob.glob(os.path.join(SRC, pat)):
                shutil.copyfile(f, os.path.join(a.work, os.path.basename(f)))
        # the private fourfactors.py reads the league rows next to itself: a copy in the work folder reads the rebuilt ones
        shutil.copyfile(os.path.join(SRC, 'fourfactors.py'), os.path.join(a.work, 'fourfactors.py'))
        sys.path.insert(0, os.path.abspath(a.work))
        os.chdir(a.work)
    else:
        os.chdir(SRC)
    global tsb
    import team_season_build as tsb
    rs_years = range(tsb.FIRST_YEAR, a.season + 1)
    ps_years = range(tsb.FIRST_YEAR, a.season)
    if not a.keep_source:
        for y in rs_years:
            tsb.copy_engine_season(y, False)
        for y in ps_years:
            tsb.copy_engine_season(y, True)
    tsb.build_team_averages(a.season)
    print('team_averages:', len(pd.read_csv('team_averages.csv')), 'rs seasons,', len(pd.read_csv('team_averages_ps.csv')), 'ps', flush=True)
    end_rs = a.season + 1 if tsb.has_current(a.season) else a.season
    for ps, years in ((False, range(tsb.FIRST_YEAR, end_rs)), (True, ps_years)):
        playtypes = tsb.get_playtype_summary(ps)
        for y in years:
            t = tsb.build_team_totals(y, ps, playtypes)
            print(f"{y}{'ps' if ps else ''}_team_totals: {len(t)} teams, {t.shape[1]} columns", flush=True)
    tsb.build_all_teamyears(a.season, web_app_data=None if a.work else os.path.join(SRC, tsb.WEB_APP_DATA))
    if not a.work:  # this season's time of possession default, as daily_scrape.sh's `top_default.py teams` sets it
        sys.path.insert(0, os.path.join(SRC, '..'))
        import top_default
        if a.season >= top_default.FIRST_ESTIMATED:
            top_default.apply_team_totals(a.season, '')


if __name__ == '__main__':
    main()
