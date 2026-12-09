#!/usr/bin/env python
"""This season's five-man lineup files, from the play-by-play engine (pbpstats retirement Phase 2 #4, 2026-12-09).

    python lineups.py [--year 2027] [--src ~/basketball/engine_totals/lineups/data]

Copies engine_totals' lineups/data/<yr>/<team_id>[_vs][_ps].csv into data/<yr>/, same names and layout (regular season and,
once there are any, playoff files). engine_totals is built earlier in the daily run (nba-pipeline tools/engine_totals/daily.sh).
It replaced the pbpstats get-wowy-stats pull (Team and Opponent per team; git history before 2026-12-09), which capped each
team at 500 lineups and left zero counts blank (the engine writes 0, decision 4). Every lineup is kept, including ones on the
floor for 0 seconds (a free throw or a possession at a substitution: their counts belong in the sums the breakdown pages take).

A file is refused (the saved copy stays) if it doesn't parse, has no rows, lacks EntityId, names a different team or season,
repeats a lineup, or has under two thirds of the saved copy's lineups. Missing source folder: nothing copied, exit 0.
"""
import argparse, glob, os, sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.environ.get('ENGINE_LINEUPS_DIR', os.path.expanduser('~/basketball/engine_totals/lineups/data'))


def season_year():
    import datetime as dt
    t = dt.date.today()
    return int(os.environ.get('NBA_SEASON_YEAR') or t.year + (t.month >= 10))   # end year: 2027 = 2026-27 (season.sh)


def problem(src, dst, year):
    """Why src must not replace dst (str), or None."""
    name = os.path.basename(src)
    try:
        d = pd.read_csv(src, low_memory=False)
    except Exception as e:
        return f'does not parse ({type(e).__name__})'
    if len(d) == 0: return 'no rows'
    if 'EntityId' not in d: return 'no EntityId column'
    team = name.split('_')[0].split('.')[0]
    if 'TeamId' in d and d.TeamId.nunique() == 1 and str(int(d.TeamId.iloc[0])) != team:
        return f'TeamId {int(d.TeamId.iloc[0])} is not {team}'
    if 'year' in d and set(d.year.astype(str)) != {str(year)}: return f'year {sorted(set(d.year.astype(str)))} is not {year}'
    if d.EntityId.duplicated().any(): return f'{int(d.EntityId.duplicated().sum())} repeated lineups'
    if os.path.exists(dst):
        old = len(pd.read_csv(dst, usecols=['EntityId']))
        if len(d) < old * 2 / 3: return f'{len(d)} lineups against {old} saved'
    return None


def copy_season(year, src_root=SRC, dst_root=os.path.join(HERE, 'data')):
    """Copy one season's lineup files; returns (copied, refused)."""
    files = sorted(glob.glob(os.path.join(src_root, str(year), '*.csv')))
    if not files:
        print(f'{year}: no engine lineup files in {src_root}/{year}; the saved files stay')
        return 0, 0
    os.makedirs(os.path.join(dst_root, str(year)), exist_ok=True)
    copied = refused = 0
    for src in files:
        dst = os.path.join(dst_root, str(year), os.path.basename(src))
        why = problem(src, dst, year)
        if why:
            print(f'{year}/{os.path.basename(src)}: NOT copied, {why}'); refused += 1; continue
        tmp = dst + '.tmp'
        with open(src, 'rb') as a, open(tmp, 'wb') as b: b.write(a.read())
        os.replace(tmp, dst); copied += 1        # one atomic replace: a quick_commit never sees half a file
    print(f'{year}: engine lineup files copied ({copied} files{f", {refused} refused" if refused else ""})')
    return copied, refused


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--year', type=int, nargs='+', default=[season_year()])
    ap.add_argument('--src', default=SRC)
    a = ap.parse_args()
    bad = sum(copy_season(y, a.src)[1] for y in a.year)
    sys.exit(1 if bad else 0)
