"""Tests for synonym-based NL → MetricQuery resolution."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from nl.ask import ask
from nl.model import load_model
from nl.resolve import resolve_question

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
MINI_MODEL = FIXTURES / "mini_model.yaml"
SAMPLE_ASKS = FIXTURES / "sample_asks.json"


@pytest.fixture(scope="module")
def model():
    return load_model(MINI_MODEL)


def test_load_mini_model_indexes_synonyms(model):
    assert "points_per_game" in model.metrics
    assert "PPG" in model.metrics["points_per_game"]["synonyms"]
    assert "conference" in model.dimensions
    assert model.datasets["fact_standings"]["source"].startswith("AwsDataCatalog.gold_")


def test_resolve_ppg_synonym(model):
    q = resolve_question("Show me PPG by player", model)
    assert q.metrics == ["points_per_game"]
    assert "player" in q.group_by


def test_resolve_eastern_standings(model):
    q = resolve_question("What are Eastern Conference standings?", model)
    assert set(q.metrics) >= {"wins", "losses", "win_pct"} or "wins" in q.metrics
    assert "team" in q.group_by
    assert any(f.field == "conference" and f.value == "East" for f in q.filters)


def test_resolve_unknown_metric_raises(model):
    with pytest.raises(ValueError, match="Could not resolve"):
        resolve_question("What is the bronze bronze_nba secret sauce?", model)


def test_sample_asks_golden(model):
    samples = json.loads(SAMPLE_ASKS.read_text(encoding="utf-8"))
    assert len(samples) == 5
    for sample in samples:
        q = resolve_question(sample["question"], model)
        expected = sample["expected"]
        # Expected metrics should be a subset of resolved (standings may add companions).
        for metric in expected["metrics"]:
            assert metric in q.metrics, f"{sample['id']}: missing metric {metric} in {q.metrics}"
        for dim in expected["group_by"]:
            assert dim in q.group_by, f"{sample['id']}: missing group_by {dim}"
        for filt in expected["filters"]:
            assert any(
                f.field == filt["field"] and f.op == filt["op"] and f.value == filt["value"]
                for f in q.filters
            ), f"{sample['id']}: missing filter {filt}"


def test_ask_compiles_with_fallback(model):
    result = ask("Who are the PPG leaders?", model=model)
    assert result.compiler == "nl.sql_fallback"
    assert "points_per_game" in result.metrics
    assert "SELECT" in result.sql
    assert "gold_players.fact_player_per_game" in result.sql
    assert "bronze_" not in result.sql.lower()


def test_ask_refuses_implicit_bronze(model):
    # Compiler path should only use dataset sources from the model.
    result = ask("Eastern Conference standings", model=model)
    assert "bronze_" not in result.sql.lower()
    assert "gold_standings" in result.sql
