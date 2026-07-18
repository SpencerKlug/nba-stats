"""NCAA scoreboard page: fetch and parse /contests/scoreboards."""

from __future__ import annotations

import logging
import re

import pandas as pd

from load.modules import utils
from load.ncaa import team_list as ncaa_team_list
from load.ncaa import team_season
from load.ncaa.core import (
    DIVISION_I,
    SPORT_CODE_MBB,
    academic_year_from_season,
    get,
    parse_contest_ids_from_html,
    soup,
    table_to_df,
)

log = logging.getLogger(__name__)

_SAMPLE_N = 5


def _log_schedule_extract_sample(
    games_df: pd.DataFrame,
    contest_ids: list[str],
    *,
    source: str,
) -> None:
    """Log a small sample so runs visibly show what will go to DuckDB."""
    if not contest_ids:
        log.info("  [%s] schedule extract sample: no contest_ids", source)
        return
    head_ids = contest_ids[:_SAMPLE_N]
    log.info("  [%s] schedule extract sample contest_ids (first %d): %s", source, _SAMPLE_N, head_ids)
    if not games_df.empty:
        try:
            rec = games_df.head(3).to_dict("records")
            log.info("  [%s] schedule extract sample rows (first 3 cols subset): %s", source, rec)
        except Exception as e:
            log.debug("schedule sample log failed: %s", e)


def get_scoreboard_page(
    division: str = DIVISION_I,
    sport_code: str = SPORT_CODE_MBB,
    academic_year: str | None = None,
    conf_id: str = "-1",
) -> str:
    """Fetch the scoreboard page listing games for the sport/division/year."""
    params: dict[str, str] = {
        "division": division,
        "sport_code": sport_code,
        "conf_id": conf_id,
    }
    if academic_year:
        params["academic_year"] = str(academic_year)
    return get("/contests/scoreboards", params=params)


def parse_scoreboard_to_games(html: str) -> pd.DataFrame:
    """Parse scoreboard page table into games DataFrame (contest_id, game_date, teams, score, etc.)."""
    s = soup(html)
    df = table_to_df(s)
    if df.empty:
        return df
    contest_ids: list[str | None] = []
    for tr in s.select("table tr")[1:]:
        cid = None
        for a in tr.find_all("a", href=True):
            m = re.search(r"/contests/(\d+)(?:/|$|\?)", a.get("href", ""))
            if m:
                cid = m.group(1)
                break
        contest_ids.append(cid)
    if contest_ids:
        df["contest_id"] = contest_ids
    return df


def contest_ids_from_scoreboard_table(html: str) -> list[str]:
    """Contest IDs in scoreboard table row order (avoids nav/footer links on the page)."""
    games_df = parse_scoreboard_to_games(html)
    if not games_df.empty and "contest_id" in games_df.columns:
        out = games_df["contest_id"].dropna().astype(str).tolist()
        return [c for c in out if c]
    return []


def load_game_list(
    season: str,
    division: str = DIVISION_I,
    sport_code: str = SPORT_CODE_MBB,
    use_team_schedules: bool = True,
    limit: int | None = None,
) -> tuple[pd.DataFrame, list[str]]:
    """Load list of games (contest IDs) for the season.

    By default (``use_team_schedules=True``), walks every team's schedule page and
    collects unique contest IDs — this yields **all games in the season**. The
    scoreboard endpoint (``use_team_schedules=False``) only lists **one day** of games.
    """
    academic_year = academic_year_from_season(season)
    log.info("Loading NCAA game list season=%s", season)
    contest_ids: list[str] = []

    if not use_team_schedules:
        html = get_scoreboard_page(
            division=division,
            sport_code=sport_code,
            academic_year=academic_year,
        )
        games_df = parse_scoreboard_to_games(html)
        contest_ids = contest_ids_from_scoreboard_table(html)
        if not contest_ids:
            contest_ids = parse_contest_ids_from_html(html)
        if contest_ids:
            if not games_df.empty:
                games_df = utils.normalize_columns(games_df)
            else:
                games_df = pd.DataFrame({"contest_id": contest_ids})
            games_df["season"] = season
            games_df["division"] = division
            games_df["sport_code"] = sport_code
            if limit:
                contest_ids = contest_ids[:limit]
                games_df = games_df.head(limit)
            log.info("  schedule: %d games from scoreboard", len(contest_ids))
            _log_schedule_extract_sample(games_df, contest_ids, source="scoreboard")
            return games_df, contest_ids

    teams = ncaa_team_list.load_team_list(season=season, division=division)
    if teams.empty or "team_id" not in teams.columns:
        log.warning("Cannot load games: no team list or team_id")
        return pd.DataFrame(), []

    org_ids = [
        str(x).strip()
        for x in teams["team_id"].dropna().unique().tolist()
        if str(x).strip() and str(x).strip().lower() != "nan"
    ]
    if not org_ids:
        log.warning(
            "No team_id values in team list — check inst_team_list parsing (need /teams/… hrefs)."
        )
    log.info(
        "  full-season schedule: walking %d team pages (academic_year=%s)",
        len(org_ids),
        academic_year,
    )
    if limit:
        org_ids = org_ids[: max(1, limit // 50)]
    seen: set[str] = set()
    logged_team_page_sample = False
    for i, org_id in enumerate(org_ids):
        html = team_season.get_team_schedule_page(
            str(org_id),
            sport_code=sport_code,
            academic_year=academic_year,
            division=division,
        )
        page_ids = team_season.parse_schedule_contest_ids(html)
        if not logged_team_page_sample and page_ids:
            log.info(
                "  team schedule page extract sample (team_id=%s, %d game links on page): %s",
                org_id,
                len(page_ids),
                page_ids[:_SAMPLE_N],
            )
            logged_team_page_sample = True
        for cid in page_ids:
            if cid not in seen:
                seen.add(cid)
                contest_ids.append(cid)
        if (i + 1) % 20 == 0:
            log.info(
                "  team schedules: %d/%d teams, %d games",
                i + 1,
                len(org_ids),
                len(contest_ids),
            )
    if limit:
        contest_ids = contest_ids[:limit]
    log.info("  schedule: %d games from team schedules", len(contest_ids))
    games_df = pd.DataFrame(
        {
            "contest_id": contest_ids,
            "season": season,
            "division": division,
            "sport_code": sport_code,
        }
    )
    _log_schedule_extract_sample(games_df, contest_ids, source="team_schedules")
    return games_df, contest_ids
