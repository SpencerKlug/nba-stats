-- Enriched play-by-play with parsed clock/scores and game context
with events as (
    select
        *,
        try_cast(nullif(trim(score_home_raw), '') as integer) as score_home,
        try_cast(nullif(trim(score_away_raw), '') as integer) as score_away,
        coalesce(
            try_cast(split_part(replace(clock, 'PT', ''), 'M', 1) as integer) * 60
            + coalesce(try_cast(split_part(split_part(clock, 'M', 2), 'S', 1) as double), 0),
            0
        ) as period_seconds_remaining,
        action_type in ('Made Shot', 'Missed Shot') as is_shot_attempt,
        action_type = 'Made Shot' as is_made_shot,
        action_type = 'Turnover' as is_turnover,
        action_type = 'Foul' as is_foul,
        action_type = 'Rebound' as is_rebound,
        action_type = 'Free Throw' as is_free_throw,
        action_type in ('Made Shot', 'Missed Shot', 'Free Throw') as is_scoring_play,
        action_type in ('period', 'Timeout', 'Substitution', 'Instant Replay', 'Jump Ball')
            or coalesce(action_type, '') = '' as is_meta_event
    from {{ ref("stg_playbyplay") }}
),
games as (
    select distinct
        game_id,
        game_date,
        season,
        season_type
    from {{ ref("stg_games") }}
)
select
    e.game_id,
    e.action_id,
    e.action_number,
    g.game_date,
    e.season,
    e.season_type,
    e.period,
    e.clock,
    e.period_seconds_remaining,
    e.team_id,
    e.team,
    e.player_id,
    e.player_name,
    e.action_type,
    e.action_subtype,
    e.description,
    e.shot_distance,
    e.shot_result,
    e.shot_value,
    e.is_field_goal,
    e.is_shot_attempt,
    e.is_made_shot,
    e.is_turnover,
    e.is_foul,
    e.is_rebound,
    e.is_free_throw,
    e.is_scoring_play,
    e.is_meta_event,
    e.score_home,
    e.score_away,
    e.points_total,
    e.location,
    e.x_legacy,
    e.y_legacy,
    e.video_available
from events e
left join games g
    on e.game_id = g.game_id
   and e.season = g.season
   and e.season_type = g.season_type
