-- Player game logs from SportsDataverse stats.nba.com Parquet mirror
select
    cast(game_id as varchar) as game_id,
    cast(game_date as date) as game_date,
    cast(season as varchar) as season,
    (cast(cast(season as integer) - 1 as varchar) || '-' || right(cast(season as varchar), 2)) as season_label,
    coalesce(season_type, 'Regular Season') as season_type,
    player_id,
    player_name as player,
    team_id,
    team_abbreviation as team,
    team_name,
    min,
    pts,
    reb,
    ast,
    stl,
    blk,
    tov,
    fgm,
    fga,
    fg_pct,
    fg3m,
    fg3a,
    fg3_pct,
    ftm,
    fta,
    ft_pct,
    oreb,
    dreb,
    pf
from {{ source("raw", "sdv_stats_player_game_logs") }}
where game_id is not null
  and player_id is not null
