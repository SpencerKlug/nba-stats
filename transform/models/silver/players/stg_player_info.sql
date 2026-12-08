-- Player bio from SportsDataverse ESPN rosters (replaces commonplayerinfo)
select
    athlete_id as player_id,
    first_name,
    last_name,
    cast(date_of_birth as varchar) as birthdate,
    cast(null as varchar) as college,
    birth_place_country as country,
    cast(height as varchar) as height,
    cast(weight as varchar) as weight,
    coalesce(position_name, position_abbreviation) as position,
    jersey,
    cast(null as varchar) as draft_year,
    cast(null as varchar) as draft_round,
    cast(null as varchar) as draft_pick,
    cast(season as varchar) as season
from {{ source("raw", "sdv_rosters") }}
where athlete_id is not null
