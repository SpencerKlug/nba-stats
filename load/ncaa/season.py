"""NCAA season orchestration: load one season of MBB data into raw tables."""

from __future__ import annotations

import logging

import pandas as pd

from load.ncaa import box_score, scoreboard, team_list
from load.ncaa.core import DIVISION_I

log = logging.getLogger(__name__)

# Minimum fraction of contest_ids that must have box-score schedule rows
# before we trust schedule_from_box over the scoreboard games_df.
SCHEDULE_COMPLETENESS_RATIO = 0.9


def _choose_schedule(
    games_df: pd.DataFrame,
    schedule_from_box: pd.DataFrame,
    contest_ids: list[str],
) -> pd.DataFrame:
    """Pick the best schedule DataFrame when box score metadata may be incomplete."""
    n_contests = len(contest_ids)
    n_scoreboard = len(games_df) if not games_df.empty else 0
    n_box = len(schedule_from_box) if not schedule_from_box.empty else 0

    log.info(
        "  schedule candidates: scoreboard=%d rows, box_score=%d rows, contest_ids=%d",
        n_scoreboard,
        n_box,
        n_contests,
    )

    if schedule_from_box.empty:
        if not games_df.empty:
            log.info("  schedule source: scoreboard (box score schedule empty)")
            return games_df
        log.info("  schedule source: none (no rows from scoreboard or box scores)")
        return pd.DataFrame()

    min_complete = max(1, int(n_contests * SCHEDULE_COMPLETENESS_RATIO))
    if n_contests == 0 or n_box >= min_complete:
        log.info(
            "  schedule source: box_score (%d/%d games)",
            n_box,
            n_contests,
        )
        return schedule_from_box

    if not games_df.empty and n_scoreboard > n_box:
        log.warning(
            "  schedule source: scoreboard fallback (box score schedule incomplete: "
            "%d/%d games; scoreboard has %d rows)",
            n_box,
            n_contests,
            n_scoreboard,
        )
        return games_df

    log.warning(
        "  schedule source: box_score partial (incomplete: %d/%d games; "
        "scoreboard not better)",
        n_box,
        n_contests,
    )
    return schedule_from_box


def load_ncaa_mbb_season(
    season: str,
    division: str = DIVISION_I,
    include_team_list: bool = True,
    include_games: bool = True,
    include_box_scores: bool = True,
    use_team_schedules: bool = False,
    limit: int | None = None,
) -> dict[str, pd.DataFrame]:
    """Load one season of NCAA men's basketball data into raw tables."""
    result: dict[str, pd.DataFrame] = {}

    if include_team_list:
        teams = team_list.load_team_list(season=season, division=division)
        if not teams.empty:
            result["teams"] = teams

    if include_games or include_box_scores:
        games_df, contest_ids = scoreboard.load_game_list(
            season=season,
            division=division,
            use_team_schedules=use_team_schedules,
            limit=limit,
        )
        log.info(
            "  game list loaded: %d contest_ids, scoreboard table=%d rows",
            len(contest_ids),
            len(games_df) if not games_df.empty else 0,
        )
        if contest_ids:
            if include_box_scores:
                box_df, schedule_from_box = box_score.load_player_box_scores_and_schedule(
                    contest_ids, season, limit=limit
                )
                log.info(
                    "  box score load complete: player_rows=%d, schedule_rows=%d",
                    len(box_df),
                    len(schedule_from_box),
                )
                if not box_df.empty:
                    result["player_box_scores"] = box_df
                if include_games:
                    schedule = _choose_schedule(games_df, schedule_from_box, contest_ids)
                    if not schedule.empty:
                        result["schedule"] = schedule
                        log.info("  final schedule: %d rows", len(schedule))
            elif include_games and not games_df.empty:
                result["schedule"] = games_df
                log.info("  final schedule: %d rows (scoreboard only)", len(games_df))

    return result
