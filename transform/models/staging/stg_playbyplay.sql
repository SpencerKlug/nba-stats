-- Play-by-play events from stats.nba.com playbyplayv3 (one row per action per game)
select
    game_id,
    actionid as action_id,
    actionnumber as action_number,
    clock,
    period,
    teamid as team_id,
    teamtricode as team,
    personid as player_id,
    playername as player_name,
    xlegacy as x_legacy,
    ylegacy as y_legacy,
    shotdistance as shot_distance,
    shotresult as shot_result,
    isfieldgoal as is_field_goal,
    scorehome as score_home_raw,
    scoreaway as score_away_raw,
    pointstotal as points_total,
    location,
    description,
    actiontype as action_type,
    subtype as action_subtype,
    shotvalue as shot_value,
    videoavailable as video_available,
    season,
    season_type
from {{ source("raw", "playbyplay") }}
where game_id is not null
  and actionid is not null
