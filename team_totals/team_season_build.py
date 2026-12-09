"""Team season files (team_totals/) from the engine's season totals (pbpstats retirement Phase 2 #2, 2026-12-09).

The season totals ({yr}.csv, {yr}vs.csv, {yr}_league.csv; ps for playoffs) used to be pulled from pbpstats' get-totals
(Team / Opponent). They now come from ~/basketball/engine_totals/team_totals/ (nba-pipeline tools/engine_totals, built in
all_scrapes.sh before player_sheets), same layout and column names (D7); every season switches at once (D5). The rest is
the notebook's own build, moved here unchanged: league averages (team_averages[_ps].csv), {yr}[ps]_team_totals.csv (four
factors from the private fourfactors.py, the NBA's team stats {yr}[ps]_team_games.csv from 2013-14, Synergy play types),
all_teamyears[_ps].csv and team_threes[_ps].csv.

    team_average_scrape.ipynb      daily: copy_engine_season(current) then the builds
    rebuild_team_season.py         every season (one-time switch, or after an engine rule change)
"""
import os
import shutil

import pandas as pd

from fourfactors import four_factors_data

ENGINE_TEAM_TOTALS = os.path.expanduser(os.environ.get('ENGINE_TEAM_TOTALS_DIR', '~/basketball/engine_totals/team_totals'))
FIRST_YEAR = 2001
WEB_APP_DATA = '../../web_app/data'


def _write_csv(df, path):
    tmp = path + '.tmp'
    df.to_csv(tmp, index=False)
    os.replace(tmp, path)


def copy_engine_season(year, ps, src=ENGINE_TEAM_TOTALS):
    """{year}{ps}.csv, {year}vs{ps}.csv, {year}_league{ps}.csv from the engine, and the season's rows in the per-team history
    files ({TeamId}{ps}.csv, {TeamId}vs{ps}.csv). Returns False (nothing written) when the engine has no rows for it yet."""
    carry = 'ps' if ps else ''
    names = [f'{year}{carry}.csv', f'{year}vs{carry}.csv', f'{year}_league{carry}.csv']
    frames = {}
    for n in names:
        p = os.path.join(src, n)
        if not os.path.exists(p):
            print(f'engine has no {n}: left as is')
            return False
        frames[n] = pd.read_csv(p)
        if frames[n].empty:
            print(f'engine {n} is empty: left as is')
            return False
    if len(frames[names[0]]) != len(frames[names[1]]):
        raise SystemExit(f'{year}{carry}: engine team and opponent files differ in teams')
    for n in names:
        shutil.copyfile(os.path.join(src, n), n + '.tmp')
        os.replace(n + '.tmp', n)
    for n, suffix in ((names[0], ''), (names[1], 'vs')):
        df = frames[n]
        df['TeamId'] = df['TeamId'].astype(int)
        for team_id, teamdf in df.groupby('TeamId'):
            hist = f'{team_id}{suffix}{carry}.csv'
            if os.path.exists(hist):
                old = pd.read_csv(hist)
                teamdf = pd.concat([old[~old.year.isin(teamdf.year.unique())], teamdf])
            _write_csv(teamdf.drop_duplicates(), hist)
    print(f'{year}{carry}: engine season totals copied ({len(frames[names[0]])} teams)')
    return True


def has_current(season_year):
    return os.path.exists(f'{season_year}.csv') and not pd.read_csv(f'{season_year}.csv').empty


def get_playtype_summary(ps=False):
    url_regular = 'https://raw.githubusercontent.com/gabriel1200/site_Data/refs/heads/master/teamplay.csv'
    url_playoffs = 'https://raw.githubusercontent.com/gabriel1200/site_Data/refs/heads/master/teamplay_p.csv'
    df = pd.read_csv(url_playoffs if ps else url_regular)
    df = df[['Team', 'year', 'playtype', 'PPP', 'POSS', 'FREQ%']]
    pivoted = df.pivot_table(index=['Team', 'year'], columns='playtype', values=['PPP', 'POSS', 'FREQ%'])
    pivoted.columns = [f"{stat}_{ptype}" for stat, ptype in pivoted.columns]
    return pivoted.reset_index()


def league_averages(years, trail):
    """One row per season: league ortg, oreb% and the sums the four factors use."""
    rows = []
    for year in years:
        df = pd.read_csv(f"{year}{trail}.csv")
        opp = pd.read_csv(f"{year}vs{trail}.csv")
        opp_def_rebounds = opp['DefRebounds'].sum()
        oreb = df['OffRebounds'].sum()
        fg_miss = (df['FG2A'] - df['FG2M'] + df['FG3A'] - df['FG3M']).sum()
        rows.append({
            'year': year,
            'season': str(year - 1) + '-' + str(year)[-2:],
            'ortg': df['Points'].sum() / df['OffPoss'].sum(),
            'oreb%': oreb / (opp_def_rebounds + oreb),
            'total_points': df['Points'].sum(),
            'total_fg_miss': fg_miss,
            'total_oreb': oreb,
            'total_opp_dreb': opp_def_rebounds,
            'total_off_poss': df['OffPoss'].sum(),
            'total_opp_ft_dreb': opp['FTDefRebounds'].sum(),
            'total_ftoreb': df['FTOffRebounds'].sum(),
            'total_fgoreb': (df['OffThreePtRebounds'] + df['OffTwoPtRebounds']).sum(),
            'total_opp_fgdreb': opp['DefThreePtRebounds'].sum() + opp['DefTwoPtRebounds'].sum(),
        })
    return pd.DataFrame(rows)


def build_team_averages(season_year):
    """team_averages.csv (regular seasons 2000-01 on, the current one once it has rows) and team_averages_ps.csv
    (playoffs through last season)."""
    end_rs = season_year + 1 if has_current(season_year) else season_year
    _write_csv(league_averages(range(FIRST_YEAR, end_rs), ''), 'team_averages.csv')
    _write_csv(league_averages(range(FIRST_YEAR, season_year), 'ps'), 'team_averages_ps.csv')


def build_team_totals(year, ps, playtype_df=None):
    """{year}{ps}_team_totals.csv: the season totals with four factors, pace and ratings; from 2013-14 the NBA's team stats
    and Synergy play types joined on."""
    trail = 'ps' if ps else ''
    pbp = pd.read_csv(str(year) + trail + '.csv')
    pbpvs = pd.read_csv(str(year) + 'vs' + trail + '.csv')
    # playoff seasons against the playoff league averages, as the published ps files have it (the notebook had ps=False)
    pbp = four_factors_data(pbp, pbpvs, year, ps=ps)
    pbpvs = four_factors_data(pbpvs, pbp, year, ps=ps)

    columns = ['ft_factor', 'oreb_factor', 'turnover_factor', '2shooting_factor',
               '3shooting_factor', 'rimfactor', 'nonrim2factor', 'morey_factor', 'TeamId']
    oppcolumns = {c: 'opp_' + c for c in columns if c != 'TeamId'}
    vsframe = pbpvs[columns].reset_index(drop=True)
    vsframe.rename(columns=oppcolumns, inplace=True)

    pbp = pbp.merge(vsframe, on='TeamId')
    pbp['OffMinutes'] = (pbp['SecondsPerPossOff'] * pbp['OffPoss']) / 60
    pbp['DefMinutes'] = (pbp['SecondsPerPossDef'] * pbp['DefPoss']) / 60
    pbp['OPace'] = 48 * (pbp['OffPoss']) / (2 * pbp['OffMinutes'])
    pbp['DPace'] = 48 * (pbp['DefPoss']) / (2 * pbp['DefMinutes'])
    pbp['o_rating'] = 100 * pbp['Points'] / pbp['OffPoss']
    pbp['d_rating'] = 100 * pbp['OpponentPoints'] / pbp['DefPoss']
    pbp['3p_rate'] = 100 * pbp['FG3A'] / pbp['FGA']
    pbp['TEAM_ID'] = pbp['TeamId']

    if year >= 2014:
        nba = pd.read_csv(str(year) + trail + '_team_games.csv')
        nba['opp_3p_rate'] = 100 * nba['OPP_FG3A'] / nba['OPP_FGA']
        keepcol = [col for col in nba.columns if col not in pbp.columns]
        keepcol.append('TEAM_ID')
        total = pbp.merge(nba[keepcol], on='TEAM_ID')
        if playtype_df is None:
            playtype_df = get_playtype_summary(ps)
        playtype_df = playtype_df[playtype_df['year'] == year]
        if 'TeamAbbreviation' in total.columns:
            playtype_df = playtype_df.rename(columns={'Team': 'TeamAbbreviation'})
            total = total.merge(playtype_df, how='left', on=['TeamAbbreviation', 'year'])
    else:
        total = pbp.reset_index()

    total.rename(columns={'3SecondViolations': 'ThreeSecondViolations'}, inplace=True)
    _write_csv(total, str(year) + trail + '_team_totals.csv')
    return total


SHOOTING_COLUMNS = [
    "TeamId", "TEAM_NAME", "TeamAbbreviation", "GamesPlayed", "OffPoss", "DefPoss", "FG3M", "FG3A",
    "tight_FG3A", "tight_FG3M", "tight_FG3_PCT", "tight_FG3A_FREQUENCY",
    "very_tight_FG3A", "very_tight_FG3M", "very_tight_FG3_PCT", "very_tight_FG3A_FREQUENCY",
    "wide_open_FG3A_FREQUENCY", "wide_open_FG3A", "wide_open_FG3M", "wide_open_FG3_PCT",
    "open_FG3M", "open_FG3A_FREQUENCY", "open_FG3A", "open_FG3_PCT",
    "PULL_UP_FG3A", "PULL_UP_FG3M", "PULL_UP_FG3_PCT",
    "opp_very_tight_FG3A", "opp_very_tight_FG3M", "opp_very_tight_FG3_PCT", "opp_very_tight_FG3A_FREQUENCY",
    "opp_tight_FG3A_FREQUENCY", "opp_tight_FG3A", "opp_tight_FG3_PCT", "opp_tight_FG3M",
    "opp_open_FG3A", "opp_open_FG3M", "opp_open_FG3_PCT", "opp_open_FG3A_FREQUENCY",
    "opp_wide_open_FG3M", "opp_wide_open_FG3_PCT", "opp_wide_open_FG3A", "opp_wide_open_FG3A_FREQUENCY",
    "year",
]


def build_all_teamyears(season_year, web_app_data=WEB_APP_DATA):
    """all_teamyears[_ps].csv (every season's team totals) and team_threes[_ps].csv (also copied to web_app/data)."""
    end_year = season_year + 1 if has_current(season_year) else season_year
    for trail, suffix in (('', ''), ('ps', '_ps')):
        frames = []
        for year in range(FIRST_YEAR, end_year):
            path = str(year) + trail + '_team_totals.csv'
            if not os.path.exists(path):
                continue  # no playoff totals until that season's playoffs
            df = pd.read_csv(path)
            df['year'] = year
            frames.append(df)
        master = pd.concat(frames)
        _write_csv(master, f'all_teamyears{suffix}.csv')
        shooting = master[SHOOTING_COLUMNS]
        _write_csv(shooting, f'team_threes{suffix}.csv')
        if web_app_data and os.path.isdir(web_app_data):
            _write_csv(shooting, os.path.join(web_app_data, f'team_threes{suffix}.csv'))
