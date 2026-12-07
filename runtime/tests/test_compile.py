"""Compile tests against the minimal Ossie fixture model."""

from __future__ import annotations

from pathlib import Path

import pytest

from runtime.compile import compile_query
from runtime.model import load_model

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "minimal_model.yaml"


@pytest.fixture(scope="module")
def model():
    return load_model(FIXTURE)


def test_load_fixture_lists_metrics_and_dimensions(model):
    names = {m["name"] for m in model.list_metrics()}
    assert "total_points" in names
    assert "games_played" in names
    dims = {d["name"] for d in model.list_dimensions()}
    assert "player_games.player_name" in dims
    assert "player_games.season" in dims


@pytest.mark.parametrize("dialect", ["duckdb", "athena"])
def test_compile_total_points_contains_table_and_metric(model, dialect):
    result = compile_query(
        model,
        {
            "metrics": ["total_points"],
            "group_by": [{"field": "player_games.player_name"}],
            "filters": [{"field": "player_games.season", "op": "=", "value": "2026"}],
        },
        dialect=dialect,
    )
    sql = result["sql"]
    assert "gold_players.fact_player_per_game" in sql
    assert "total_points" in sql
    assert "SUM" in sql.upper()
    assert "player_name" in sql
    assert "season" in sql
    assert "2026" in sql
    assert result["dialect"] == dialect


def test_compile_fallback_without_dosi(model, monkeypatch):
    import runtime.compile as compile_mod

    monkeypatch.setattr(compile_mod, "_try_dosi_engine", lambda: None)
    result = compile_query(
        model,
        {
            "metrics": ["total_points"],
            "group_by": ["player_games.team_abbreviation"],
        },
        dialect="duckdb",
        prefer_dosi=True,
    )
    assert result["engine"] == "fallback"
    assert "gold_players.fact_player_per_game" in result["sql"]
    assert "total_points" in result["sql"]
    assert "team_abbreviation" in result["sql"]
