-- Team roster rows from SportsDataverse ESPN rosters
select
    jersey as jersey_no,
    coalesce(display_name, full_name) as player,
    coalesce(position_abbreviation, position_name) as pos,
    cast(height as varchar) as height,
    cast(weight as varchar) as weight,
    cast(date_of_birth as varchar) as birth_date,
    coalesce(experience_display_value, cast(experience_years as varchar)) as experience,
    cast(null as varchar) as college,
    team_id,
    team_abbreviation as team_abbrev,
    cast(season as varchar) as season,
    (cast(cast(season as integer) - 1 as varchar) || '-' || right(cast(season as varchar), 2)) as season_label
from {{ source("raw", "sdv_rosters") }}
where coalesce(display_name, full_name) is not null
