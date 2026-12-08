-- One row per team from SportsDataverse team box scores
select
    team_id,
    any_value(team_abbreviation) as team_abbreviation,
    any_value(coalesce(team_display_name, team_name)) as team_name
from {{ source("raw", "sdv_team_boxscore") }}
where team_id is not null
group by team_id
order by team_abbreviation
