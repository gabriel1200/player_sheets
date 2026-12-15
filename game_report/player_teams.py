"""Which team each player-game belongs to, from the NBA's own game log (2026-12-15).

The per-date player dashboards list a traded player under his CURRENT team. A date scraped the next morning is right, but
a date re-fetched after a trade (game_checks) puts his old games under the new team. The build then picks the game from
(TEAM_ID, date), so a player can land in a game he wasn't in: Nique Clifford's 2026-11-06 game for SAC was filed in OKC's.
leaguegamelog keeps the team and game he played for. Past seasons got the same correction from build_all_games.py's spine.

game_report_scrape.py relabels the whole year file on every run, before the re-fetch checks (they sum drives by team, so a
wrong label also re-fetched its date every day) and after the new dates are added.
"""
import pandas as pd

LOG_URL = ('https://stats.nba.com/stats/leaguegamelog?Counter=0&DateFrom=&DateTo=&Direction=DESC&LeagueID=00&PlayerOrTeam=P'
           '&Season={season}&SeasonType={stype}&Sorter=DATE')


def game_log(pull, season, stype):
    """One row per player-game: PLAYER_ID, date (YYYYMMDD int), LOG_TEAM_ID, LOG_TEAM, LOG_GAME_ID. None if the pull failed.

    pull(url) returns the endpoint's frame (game_report_scrape.pull_data)."""
    try:
        raw = pull(LOG_URL.format(season=season, stype=stype))
        log = pd.DataFrame({'PLAYER_ID': raw['PLAYER_ID'].astype(int),
                            'date': raw['GAME_DATE'].str.replace('-', '').astype(int),
                            'LOG_TEAM_ID': raw['TEAM_ID'].astype(int),
                            'LOG_TEAM': raw['TEAM_ABBREVIATION'],
                            'LOG_GAME_ID': raw['GAME_ID'].astype(int)})
    except Exception as e:
        print(f'PLAYER TEAMS: game log pull failed ({e!r}); teams stay as saved, the next run corrects them')
        return None
    return log.drop_duplicates(['PLAYER_ID', 'date'])


def relabel(frame, log):
    """frame with each player-game's team taken from the log: TEAM_ID, TEAM_ABBREVIATION, TEAM_ABBR and team_poss (the
    day's possessions, looked up by team). Rows the log doesn't have are left as they are."""
    if log is None or frame.empty:
        return frame
    frame = frame.reset_index(drop=True)
    m = frame[['PLAYER_ID', 'date']].astype(int).merge(log, on=['PLAYER_ID', 'date'], how='left')
    wrong = m['LOG_TEAM_ID'].notna() & (m['LOG_TEAM_ID'] != frame['TEAM_ID'])
    if not wrong.any():
        return frame
    for i in frame.index[wrong]:
        print(f"PLAYER TEAMS: {frame.at[i, 'PLAYER_NAME']} {frame.at[i, 'date']}: "
              f"{frame.at[i, 'TEAM_ABBREVIATION']} -> {m.at[i, 'LOG_TEAM']}")
    if 'team_poss' in frame:
        right = frame[~wrong].drop_duplicates(['date', 'TEAM_ID']).set_index(['date', 'TEAM_ID'])['team_poss']
        keys = zip(frame.loc[wrong, 'date'].astype(int), m.loc[wrong, 'LOG_TEAM_ID'].astype(int))
        frame.loc[wrong, 'team_poss'] = [right.get(k) for k in keys]
    frame.loc[wrong, 'TEAM_ID'] = m.loc[wrong, 'LOG_TEAM_ID'].astype(int)
    for col in ('TEAM_ABBREVIATION', 'TEAM_ABBR'):
        if col in frame:
            frame.loc[wrong, col] = m.loc[wrong, 'LOG_TEAM']
    return frame


def check(all_games, log):
    """Print and return the number of finished player-games whose team or game disagrees with the log."""
    if log is None:
        print('PLAYER TEAMS: not checked (no game log)')
        return None
    m = all_games[['PLAYER_ID', 'PLAYER_NAME', 'date', 'TEAM_ID', 'GAME_ID']].astype({'PLAYER_ID': int, 'date': int}) \
        .merge(log, on=['PLAYER_ID', 'date'])
    bad = m[(m['TEAM_ID'].astype(int) != m['LOG_TEAM_ID']) | (m['GAME_ID'].astype(int) != m['LOG_GAME_ID'])]
    missing = len(all_games) - len(m)
    print(f'PLAYER TEAMS: {len(m)} player-games checked against the NBA game log, {len(bad)} wrong, {missing} not in the log')
    if len(bad):
        print('WARNING: player-games under the wrong team or game:')
        print(bad.head(20).to_string(index=False))
    return len(bad)
