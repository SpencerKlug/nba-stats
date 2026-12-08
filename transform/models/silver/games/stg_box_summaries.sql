-- Compatibility stub: SportsDataverse has no box_summaries table.
-- Reuse schedule fields so int_game_schedule can still coalesce metadata.
select
    cast(id as varchar) as game_id,
    cast(coalesce(try_cast(date as date), try_cast(start_date as date)) as date) as game_date,
    cast(status_type_id as integer) as game_status_id,
    coalesce(status_type_description, status_type_name, '') as game_status_text,
    home_id as home_team_id,
    away_id as visitor_team_id,
    coalesce(venue_full_name, '') as arena_name,
    cast(season as varchar) as season,
    coalesce(season_type, 'Regular Season') as season_type
from {{ source("raw", "sdv_schedule") }}
where id is not null
