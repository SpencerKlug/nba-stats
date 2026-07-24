-- Shot attempts derived from play-by-play (field goals and free throws)
select
    game_id,
    action_id,
    game_date,
    season,
    season_type,
    period,
    clock,
    team_id,
    team,
    player_id,
    player_name,
    action_type,
    action_subtype,
    description,
    shot_distance,
    shot_result,
    shot_value,
    is_field_goal,
    is_made_shot,
    is_free_throw,
    score_home,
    score_away,
    location,
    x_legacy,
    y_legacy
from {{ ref("int_playbyplay") }}
where is_shot_attempt
   or is_free_throw
order by game_date desc, game_id, action_number, action_id
