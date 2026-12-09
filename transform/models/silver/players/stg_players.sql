-- Player list derived from SportsDataverse ESPN rosters
select
    cast(athlete_id as varchar) as player_id,
    coalesce(display_name, full_name) as player_name,
    coalesce(short_name, display_name, full_name) as player_name_sort,
    coalesce(cast(team_id as varchar), '') as team_id,
    coalesce(team_abbreviation, '') as team_abbrev,
    cast(null as varchar) as team_city,
    team_display_name as team_name,
    cast(null as varchar) as from_year,
    cast(null as varchar) as to_year,
    coalesce(status_name, '') as rosterstatus,
    cast(season as varchar) as season,
    (cast(cast(season as integer) - 1 as varchar) || '-' || right(cast(season as varchar), 2)) as season_label
from {{ source("raw", "sdv_rosters") }}
where athlete_id is not null
