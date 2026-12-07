-- Team-game grain from ESPN SportsDataverse team box scores
select
    cast(game_id as varchar) as game_id,
    cast(game_date as date) as game_date,
    cast(season as varchar) as season,
    (cast(cast(season as integer) - 1 as varchar) || '-' || right(cast(season as varchar), 2)) as season_label,
    coalesce(season_type, 'Regular Season') as season_type,
    team_id,
    team_abbreviation as team,
    coalesce(team_display_name, team_name) as team_name,
    cast(null as varchar) as matchup,
    case
        when team_winner = true then 'W'
        when team_winner = false then 'L'
        else null
    end as wl,
    cast(null as double) as min,
    team_score as pts,
    (coalesce(offensive_rebounds, 0) + coalesce(defensive_rebounds, 0)) as reb,
    assists as ast,
    steals as stl,
    blocks as blk,
    coalesce(team_turnovers, turnovers) as tov,
    cast(null as double) as plus_minus
from {{ source("raw", "sdv_team_boxscore") }}
where game_id is not null
  and team_id is not null
