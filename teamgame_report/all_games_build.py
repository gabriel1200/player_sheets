"""The all_games_<yr>[ps] build (team dashboard, trends, Team Factors' season files, stat win rate, Box factors): the NBA's tracking
team-games (year_files/<yr>[ps]_teamgames.csv, scraped by teamgame_report_scrape) joined with the team play-by-play game logs and
the four factors, then year_files/all_games_<yr>[ps].csv/.parquet and games/<yr>/<gid>.csv.

Moved out of teamgame_report_scrape.ipynb's last cell on 2026-12-08 (same code, as a function) so every season can be rebuilt:
pbpstats retirement Phase 2, step 1. The game logs now come from the engine (the private repo gabriel1200/engine_totals, checkout
~/basketball/engine_totals, refreshed by all_scrapes.sh before player_sheets); they had been pbpstats' (../game_report/team/).
TEAM_GAME_LOGS_DIR overrides the folder. Rebuild past seasons with rebuild_all_games.py.
"""
import os

import numpy as np
import pandas as pd

from fourfactors import four_factors_data

ENGINE_LOGS = os.path.expanduser(os.environ.get('TEAM_GAME_LOGS_DIR', '~/basketball/engine_totals/game_report/team'))
# the four factors' league rows come from the same engine build (fourfactors.py reads TEAM_AVERAGES_CSV when set)
os.environ.setdefault('TEAM_AVERAGES_CSV', os.path.expanduser('~/basketball/engine_totals/team_totals/team_averages.csv'))

inverted_team_dict = {
    '1610612760': 'OKC',
    '1610612749': 'MIL',
    '1610612758': 'SAC',
    '1610612747': 'LAL',
    '1610612738': 'BOS',
    '1610612743': 'DEN',
    '1610612750': 'MIN',
    '1610612752': 'NYK',
    '1610612756': 'PHX',
    '1610612753': 'ORL',
    '1610612766': 'CHA',
    '1610612739': 'CLE',
    '1610612746': 'LAC',
    '1610612737': 'ATL',
    '1610612748': 'MIA',
    '1610612742': 'DAL',
    '1610612765': 'DET',
    '1610612763': 'MEM',
    '1610612761': 'TOR',
    '1610612741': 'CHI',
    '1610612754': 'IND',
    '1610612759': 'SAS',
    '1610612745': 'HOU',
    '1610612751': 'BKN',
    '1610612764': 'WAS',
    '1610612744': 'GSW',
    '1610612755': 'PHI',
    '1610612762': 'UTA',
    '1610612757': 'POR',
    '1610612740': 'NOP'
}


def build_all_games(year, ps, dateframe, logs_dir=ENGINE_LOGS):
    """Write year_files/all_games_<year>[ps] and games/<year>/ for one season; returns the frame."""
    trail = 'ps' if ps else ''
    # Read CSV files for each year
    pbp = pd.read_csv(os.path.join(logs_dir, str(year), "all_logs.csv"))
    pbp_vs = pd.read_csv(os.path.join(logs_dir, str(year), "vs_all_logs.csv"))
    if ps ==False:
        pbp=pbp[pbp.SeasonType!='Playoffs']


        pbp_vs=pbp_vs[pbp_vs.SeasonType!='Playoffs']

    else:
        pbp=pbp[pbp.SeasonType=='Playoffs']

        print(pbp.SeasonType.unique())

        pbp_vs=pbp_vs[pbp_vs.SeasonType=='Playoffs']

        pbp.dropna(subset='GameId',inplace=True)
        pbp_vs.dropna(subset='GameId',inplace=True)

        pbp.dropna(subset='TeamId',inplace=True)
        pbp_vs.dropna(subset='TeamId',inplace=True)
        # For pbp DataFrame
        non_infinite_pbp = pbp.select_dtypes(include=['float64', 'int64']).apply(lambda x: x[~np.isinf(x)])

        # For pbp_vs DataFrame
        non_infinite_pbp_vs = pbp_vs.select_dtypes(include=['float64', 'int64']).apply(lambda x: x[~np.isinf(x)])

        # Print the results




    nba = pd.read_csv(f"year_files/{year}{trail}_teamgames.csv")
    nba['TEAM_ABBREVIATION'] = nba.apply(lambda row: inverted_team_dict.get(str(row['TEAM_ID'])) if pd.isnull(row['TEAM_ABBREVIATION']) else row['TEAM_ABBREVIATION'], axis=1)

    missing=nba[nba.TEAM_ABBREVIATION.isna()]
    missing.to_csv(f"{year}_missing.csv",index=False)

    pbp.dropna(subset='GameId',inplace=True)
    pbp_vs.dropna(subset='GameId',inplace=True)

    pbp['date'] = pbp['Date'].str.replace('-', '', regex=False)
    pbp_vs['date'] = pbp_vs['Date'].str.replace('-', '', regex=False)

    # Apply four_factors_data function

    pbp = four_factors_data(pbp, pbp_vs, year, ps=ps)

    pbp_vs = four_factors_data(pbp_vs, pbp, year, ps=ps)





    columns = ['ft_factor', 'oreb_factor', 'morey_factor','turnover_factor', '2shooting_factor', '3shooting_factor','rimfactor','nonrim2factor', 'TeamId','date','GameId']
    oppcolumns = {c: 'opp_' + c for c in columns if c != 'TeamId' and c != 'date' and c != 'GameId'}
    columns.append('Points')

    vsframe = pbp_vs[columns].reset_index(drop=True)

    vsframe.rename(columns=oppcolumns, inplace=True)
    vsframe.rename(columns={'Points':'OpponentPoints'},inplace=True)

    # Merge pbp and vsframe
    pbp = pbp.merge(vsframe, on=['TeamId','date','GameId'])
    pbp.rename(columns={'TeamId': 'TEAM_ID'},inplace=True)
    # Calculate additional metrics
    pbp['OffMinutes'] = (pbp['SecondsPerPossOff'] * pbp['OffPoss']) / 60
    pbp['DefMinutes'] = (pbp['SecondsPerPossDef'] * pbp['DefPoss']) / 60
    pbp['OPace'] = 48 * ((pbp['OffPoss']) / (2 * (pbp['OffMinutes'])))
    pbp['DPace'] = 48 * ((pbp['DefPoss']) / (2 * (pbp['DefMinutes'])))
    pbp['o_rating'] = 100 * pbp['Points'] / pbp['OffPoss']
    pbp['d_rating'] = 100 * pbp['OpponentPoints'] / pbp['DefPoss']
    pbp['3p_rate'] = 100 * pbp['FG3A'] / pbp['FGA']


    # Format date

    nba['date'] = nba['date'].astype(str)




    to_keep=[col for col in pbp.columns if col not in nba.columns]

    id_col=['date','TEAM_ID']
    to_keep = to_keep +id_col
    pbp=pbp[to_keep]
    # Merge pbp and nba data
    merged_data = pd.merge(nba, pbp, on=['TEAM_ID', 'date'], how='left')
    merged_data['AtRimFG3A']=merged_data['AtRimFGA'] +merged_data['FG3A']
    merged_data['FGA']=merged_data['FG2A']+merged_data['FG3A']
    merged_data['FGM']=merged_data['FG2M']+merged_data['FG3M']
    merged_data['FG_missed']=merged_data['FGA']-merged_data['FGM']
    # Retain NBA tracking rows when PBP Stats has not published this game's logs.
    # The local schedule supplies only the GameId; PBP-derived fields stay null.
    schedule = dateframe.loc[dateframe['year'] == year, ['GAME_DATE', 'TEAM_ID', 'GAME_ID']].copy()
    schedule['date'] = schedule['GAME_DATE'].astype(str)
    schedule = schedule.rename(columns={'GAME_ID': 'scheduled_GameId'})[
        ['date', 'TEAM_ID', 'scheduled_GameId']
    ].drop_duplicates()
    if schedule.duplicated(['date', 'TEAM_ID']).any():
        raise ValueError(f"Ambiguous schedule game for {year} team/date")
    merged_data = merged_data.merge(schedule, on=['date', 'TEAM_ID'], how='left', validate='one_to_one')
    missing_pbp = merged_data['GameId'].isna()
    if missing_pbp.any():
        print(f"{year}: retaining {missing_pbp.sum()} team games without PBP Stats logs")
    merged_data['GameId'] = merged_data['GameId'].fillna(merged_data['scheduled_GameId'])
    if merged_data['GameId'].isna().any():
        raise ValueError(f"{year}: team game missing both PBP Stats and scheduled GameId")
    merged_data.drop(columns=['scheduled_GameId'], inplace=True)
    merged_data['GameId']=merged_data['GameId'].astype(int)
    # The PBP log also supplies Opponent. Recover it from the paired NBA row.
    teams_per_game = merged_data.groupby('GameId')['TEAM_ABBREVIATION'].nunique()
    if (teams_per_game != 2).any():
        raise ValueError(f"{year}: expected two teams per game before opponent merge")
    abbr = merged_data.groupby('GameId')['TEAM_ABBREVIATION']
    first, last = abbr.transform('first'), abbr.transform('last')
    scheduled_opponent = pd.Series(np.where(merged_data['TEAM_ABBREVIATION'].eq(first), last, first), index=merged_data.index)
    merged_data['Opponent'] = merged_data['Opponent'].fillna(scheduled_opponent)
    merged_data['date']=merged_data['date'].astype(int)
    merged_data.sort_values(by=['date','GameId'],inplace=True)

    # Create a deep copy of merged_data
    copied_data = merged_data.copy(deep=True)
    copied_data.sort_values(by=['date','GameId'],inplace=True)



# Swap the column names
    copied_data.rename(columns={'Opponent': 'TEAM_ABBREVIATION', 'TEAM_ABBREVIATION': 'Opponent'},inplace=True)
    opp_dict = {
        "very_tight_FG3A_FREQUENCY": "opp_very_tight_FG3A_FREQUENCY",
        "very_tight_FG3A": "opp_very_tight_FG3A",
        "very_tight_FG3M": "opp_very_tight_FG3M",
        "very_tight_FG3_PCT": "opp_very_tight_FG3_PCT",
        "tight_FG3M": "opp_tight_FG3M",
        "tight_FG3A": "opp_tight_FG3A",
        "tight_FG3A_FREQUENCY": "opp_tight_FG3A_FREQUENCY",
        "tight_FG3_PCT": "opp_tight_FG3_PCT",
        "open_FG3A_FREQUENCY": "opp_open_FG3A_FREQUENCY",
        "open_FG3A": "opp_open_FG3A",
        "open_FG3_PCT": "opp_open_FG3_PCT",
        "open_FG3M": "opp_open_FG3M",
        "wide_open_FG3_PCT": "opp_wide_open_FG3_PCT",
        "wide_open_FG3M": "opp_wide_open_FG3M",
        "wide_open_FG3A": "opp_wide_open_FG3A",
        "wide_open_FG3A_FREQUENCY": "opp_wide_open_FG3A_FREQUENCY",
        "FG_missed":"opp_FG_missed",
        "OREB":"opp_OREB",
        "DREB":"opp_DREB"
    }
    copied_data.rename(columns=opp_dict,inplace=True)

    col_list = [
        'opp_very_tight_FG3A_FREQUENCY',
        'opp_very_tight_FG3A',
        'opp_very_tight_FG3M',
        'opp_very_tight_FG3_PCT',
        'opp_tight_FG3M',
        'opp_tight_FG3A',
        'opp_tight_FG3A_FREQUENCY',
        'opp_tight_FG3_PCT',
        'opp_open_FG3A_FREQUENCY',
        'opp_open_FG3A',
        'opp_open_FG3_PCT',
        'opp_open_FG3M',
        'opp_wide_open_FG3_PCT',
        'opp_wide_open_FG3M',
        'opp_wide_open_FG3A',
        'opp_wide_open_FG3A_FREQUENCY',
        'opp_FG_missed',
        'TEAM_ABBREVIATION',
        "opp_OREB",
        "opp_DREB",

        'GameId'
    ]

    copied_data=copied_data[col_list].reset_index()



    merged_data=merged_data.merge(copied_data,how='inner',on=['TEAM_ABBREVIATION','GameId'])
    merged_data["team_oreb_chances"]=merged_data["OREB"]+merged_data["opp_DREB"]
    merged_data["team_dreb_chances"]=merged_data["DREB"]+merged_data["opp_OREB"]

    ranked=[col for col in merged_data.columns if 'rank' in col.lower()]

    merged_data.drop(columns=ranked,inplace=True)

    merged_data.drop_duplicates(subset=['GameId','TEAM_ID'],inplace=True)
    merged_data.to_csv(f"year_files/all_games_{year}{trail}.csv",index=False)
    merged_data.to_parquet(f"year_files/all_games_{year}{trail}.parquet",index=False)
    # Create folder for the year if it doesn't exist
    year_folder = f"games/{year}"
    os.makedirs(year_folder, exist_ok=True)

    # Save each game's data to its own file
    for game_id in merged_data['GameId'].unique():
        game_df = merged_data[merged_data['GameId'] == game_id]
        game_df.to_csv(f"{year_folder}/{game_id}.csv", index=False)
    return merged_data
