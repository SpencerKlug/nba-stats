"""Fetch SportsDataverse release Parquet for NBA and men's college basketball.

These loaders read public GitHub release assets (no stats.nba.com / ESPN live
scrape from the runner), so they work from GitHub Actions and other cloud IPs.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any, Literal

import pandas as pd

from load.modules import utils

log = logging.getLogger(__name__)

League = Literal["nba", "mbb"]

# ESPN season_type codes used by many sportsdataverse frames.
ESPN_SEASON_TYPE_LABELS = {
    1: "Preseason",
    2: "Regular Season",
    3: "Postseason",
    4: "Off Season",
}


def _call_loader(fn: Callable[..., Any], seasons: list[int]) -> pd.DataFrame:
    """Call a sportsdataverse load_* function and return a pandas DataFrame."""
    try:
        frame = fn(seasons=seasons, return_as_pandas=True)
    except TypeError:
        # Older signatures may not accept return_as_pandas.
        frame = fn(seasons=seasons)
        if hasattr(frame, "to_pandas"):
            frame = frame.to_pandas()
    if frame is None:
        return pd.DataFrame()
    if hasattr(frame, "to_pandas") and not isinstance(frame, pd.DataFrame):
        frame = frame.to_pandas()
    return frame if isinstance(frame, pd.DataFrame) else pd.DataFrame(frame)


def _strip_timezone(df: pd.DataFrame) -> pd.DataFrame:
    """Convert tz-aware datetime columns to UTC-naive (Iceberg-safe).

    SportsDataverse often returns Arrow-backed ``timestamp[us, tz=…]`` dtypes.
    """
    out = df.copy()
    for col in out.columns:
        series = out[col]
        dtype = series.dtype
        dtype_str = str(dtype)
        is_tz = (
            isinstance(dtype, pd.DatetimeTZDtype)
            or getattr(dtype, "tz", None) is not None
            or ("timestamp" in dtype_str and "tz=" in dtype_str)
        )
        if is_tz:
            # ArrowDtype / DatetimeTZDtype → numpy UTC-naive
            converted = pd.to_datetime(series, utc=True)
            out[col] = converted.dt.tz_localize(None)
            continue
        if series.dtype == object:
            sample = next((v for v in series.head(20) if v is not None), None)
            if hasattr(sample, "tzinfo") and getattr(sample, "tzinfo", None) is not None:
                out[col] = pd.to_datetime(series, utc=True).dt.tz_localize(None)
    return out


def _prepare_df(df: pd.DataFrame, season: str) -> pd.DataFrame:
    """Normalize columns / types for Iceberg season upserts."""
    if df is None or df.empty:
        return pd.DataFrame()

    out = df.copy()
    out.columns = [utils.to_snake_case(str(c)) for c in out.columns]

    # Nested / list-like values → JSON text so Iceberg gets a simple schema.
    for col in list(out.columns):
        series = out[col]
        if series.dtype == object:
            sample = next((v for v in series.head(50) if v is not None), None)
            if isinstance(sample, (list, dict, set, tuple)):
                out[col] = series.map(
                    lambda v: json.dumps(v, default=str) if v is not None else None
                )

    # Iceberg/pyiceberg rejects tz-aware timestamps — strip to UTC-naive.
    out = _strip_timezone(out)

    out["season"] = str(season)
    if "season_type" in out.columns:
        # Keep a human label alongside ESPN numeric codes when present.
        st = out["season_type"]
        if pd.api.types.is_numeric_dtype(st):
            out["espn_season_type"] = st.astype("Int64")
            out["season_type"] = st.map(
                lambda x: ESPN_SEASON_TYPE_LABELS.get(int(x), str(x))
                if pd.notna(x)
                else None
            )
        else:
            out["season_type"] = st.astype("string")

    return utils.normalize_columns(out)


def _nba_loaders() -> dict[str, Callable[..., Any]]:
    from sportsdataverse import nba

    return {
        "schedule": nba.load_nba_schedule,
        "player_boxscore": nba.load_nba_player_boxscore,
        "team_boxscore": nba.load_nba_team_boxscore,
        "pbp": nba.load_nba_pbp,
        "shots": nba.load_nba_shots,
        "standings": nba.load_nba_standings,
        "rosters": nba.load_nba_rosters,
        # stats.nba.com mirrors published as Parquet (cloud-IP friendly)
        "stats_player_game_logs": nba.load_nba_stats_player_game_logs,
        "stats_team_boxscores": nba.load_nba_stats_team_boxscores,
        "stats_player_boxscores": nba.load_nba_stats_player_boxscores,
        "stats_schedules": nba.load_nba_stats_schedules,
    }


def _mbb_loaders() -> dict[str, Callable[..., Any]]:
    from sportsdataverse import mbb

    return {
        "schedule": mbb.load_mbb_schedule,
        "player_boxscore": mbb.load_mbb_player_boxscore,
        "team_boxscore": mbb.load_mbb_team_boxscore,
        "pbp": mbb.load_mbb_pbp,
        "shots": mbb.load_mbb_shots,
        "standings": mbb.load_mbb_standings,
        "rosters": mbb.load_mbb_rosters,
        # NCAA.org-derived extras when published
        "ncaa_schedule": mbb.load_ncaa_mbb_schedule,
        "ncaa_player_box": mbb.load_ncaa_mbb_player_box,
        "ncaa_team_box": mbb.load_ncaa_mbb_team_box,
        "ncaa_pbp": mbb.load_ncaa_mbb_pbp,
    }


DATASETS: dict[League, dict[str, Callable[..., Any]]] = {
    "nba": {},  # filled lazily so import stays light without sportsdataverse installed
    "mbb": {},
}

DEFAULT_DATASETS: dict[League, list[str]] = {
    "nba": [
        "schedule",
        "player_boxscore",
        "team_boxscore",
        "standings",
        "rosters",
        "shots",
        "pbp",
        "stats_player_game_logs",
        "stats_team_boxscores",
    ],
    "mbb": [
        "schedule",
        "player_boxscore",
        "team_boxscore",
        "standings",
        "rosters",
        "shots",
        "pbp",
    ],
}


def _ensure_registry() -> None:
    if not DATASETS["nba"]:
        DATASETS["nba"] = _nba_loaders()
    if not DATASETS["mbb"]:
        DATASETS["mbb"] = _mbb_loaders()


def load_league_tables(
    league: League,
    season: str,
    datasets: list[str] | None = None,
) -> dict[str, pd.DataFrame]:
    """Load one season of SportsDataverse tables for nba or mbb.

    Table keys are prefixed with ``sdv_`` so they do not collide with existing
    ``stats.nba.com`` / ``stats.ncaa.org`` bronze tables.
    """
    _ensure_registry()
    if league not in DATASETS:
        raise ValueError(f"league must be one of {list(DATASETS)}, got {league!r}")

    loaders = DATASETS[league]
    names = datasets or DEFAULT_DATASETS[league]
    unknown = [n for n in names if n not in loaders]
    if unknown:
        raise ValueError(
            f"Unknown {league} dataset(s) {unknown}. Valid: {sorted(loaders)}"
        )

    season_i = int(season)
    tables: dict[str, pd.DataFrame] = {}
    for name in names:
        log.info("SportsDataverse %s.%s season=%s", league, name, season)
        try:
            raw = _call_loader(loaders[name], [season_i])
        except Exception as exc:
            # Many loaders only publish recent seasons (e.g. NBA rosters >= 2025).
            err_name = type(exc).__name__
            if err_name == "SeasonNotFoundError" or "cannot be less than" in str(exc):
                log.warning("Skipping %s.%s season=%s (%s)", league, name, season, exc)
            else:
                log.exception("Failed loading %s.%s — skipping", league, name)
            continue
        prepared = _prepare_df(raw, season)
        key = f"sdv_{name}"
        tables[key] = prepared
        log.info("  %s: %d rows, %d cols", key, len(prepared), prepared.shape[1])
    return tables
