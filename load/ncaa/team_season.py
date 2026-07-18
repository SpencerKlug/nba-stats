"""NCAA team page: schedule / games for a season (full season, not one-day scoreboard)."""

from __future__ import annotations

import re

from load.ncaa.core import (
    DIVISION_I,
    SPORT_CODE_MBB,
    get,
    parse_contest_ids_from_html,
    soup,
)


def get_team_season_page(
    team_id: str,
    sport_code: str = SPORT_CODE_MBB,
    *,
    academic_year: str | None = None,
    division: str = DIVISION_I,
) -> str:
    """Fetch a single team's hub page for the sport (schedule, roster links, etc.)."""
    params: dict[str, str] = {"division": division, "sport_code": sport_code}
    if academic_year is not None:
        params["academic_year"] = str(academic_year)
    return get(f"/teams/{team_id}", params=params)


def get_team_schedule_page(
    team_id: str,
    sport_code: str = SPORT_CODE_MBB,
    *,
    academic_year: str,
    division: str = DIVISION_I,
) -> str:
    """Fetch a team's schedule for the given academic year (all games that season).

    Uses ``/teams/{team_id}`` with ``academic_year`` (same pattern as ncaa2). This is
    how you enumerate the full season: walk every team and collect unique contest IDs.
    """
    return get_team_season_page(
        team_id,
        sport_code,
        academic_year=academic_year,
        division=division,
    )


def parse_schedule_contest_ids(html: str) -> list[str]:
    """Extract contest IDs from a team schedule page.

    Prefer links to ``/contests/{id}/box_score`` (game rows) to avoid nav/footer noise.
    Falls back to any ``/contests/{id}`` link if none match.
    """
    s = soup(html)
    out: list[str] = []
    seen: set[str] = set()
    for a in s.find_all("a", href=True):
        href = a.get("href", "")
        m = re.search(r"/contests/(\d+)/box_score", href)
        if m:
            cid = m.group(1)
            if cid not in seen:
                seen.add(cid)
                out.append(cid)
    if out:
        return out
    return parse_contest_ids_from_html(html)
