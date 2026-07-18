"""NCAA season orchestration: load one season of MBB data into raw tables."""

from __future__ import annotations

import os

import pandas as pd

from load.ncaa import box_score, scoreboard, team_list
from load.ncaa.core import DIVISION_I, ncaa_playwright_fetch


def _load_ncaa_mbb_season_impl(
    season: str,
    division: str,
    include_team_list: bool,
    include_games: bool,
    include_box_scores: bool,
    use_team_schedules: bool,
    limit: int | None,
) -> dict[str, pd.DataFrame]:
    """Inner load (runs under requests or Playwright via get() override)."""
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
        if contest_ids:
            if include_box_scores:
                box_df, schedule_from_box = box_score.load_player_box_scores_and_schedule(
                    contest_ids, season, limit=limit
                )
                if not box_df.empty:
                    result["player_box_scores"] = box_df
                if include_games:
                    # Prefer metadata parsed from box score pages; fall back to scoreboard
                    # when box fetches fail (e.g. Akamai) or return no game info rows.
                    if not schedule_from_box.empty:
                        result["schedule"] = schedule_from_box
                    elif not games_df.empty:
                        result["schedule"] = games_df
            elif include_games and not games_df.empty:
                result["schedule"] = games_df

    return result


def load_ncaa_mbb_season(
    season: str,
    division: str = DIVISION_I,
    include_team_list: bool = True,
    include_games: bool = True,
    include_box_scores: bool = True,
    use_team_schedules: bool = True,
    limit: int | None = None,
    use_playwright: bool | None = None,
    *,
    playwright_headless: bool = True,
) -> dict[str, pd.DataFrame]:
    """Load one season of NCAA men's basketball data into raw tables.

    Args:
        use_playwright: If True (default), use Playwright for all NCAA HTTP requests.
            Plain ``requests`` are often blocked by Akamai; ncaa2 uses this approach.
            Set False to use requests only, or set env ``NCAA_USE_PLAYWRIGHT=0``.
        use_team_schedules: If True (default), build the game list by scraping each
            team's schedule (full season). If False, use the scoreboard page only
            (**one day** of games).
        playwright_headless: Passed to the browser (False can help stubborn bot checks).
    """
    if use_playwright is None:
        use_playwright = os.environ.get("NCAA_USE_PLAYWRIGHT", "1").lower() in (
            "1",
            "true",
            "yes",
        )

    kwargs = {
        "season": season,
        "division": division,
        "include_team_list": include_team_list,
        "include_games": include_games,
        "include_box_scores": include_box_scores,
        "use_team_schedules": use_team_schedules,
        "limit": limit,
    }

    if use_playwright:
        with ncaa_playwright_fetch(headless=playwright_headless):
            return _load_ncaa_mbb_season_impl(**kwargs)
    return _load_ncaa_mbb_season_impl(**kwargs)
