"""Map natural-language questions to governed MetricQuery objects."""

from __future__ import annotations

import os
import re
from dataclasses import asdict, dataclass, field
from typing import Any

from nl.model import SemanticModel, load_model


@dataclass
class FilterClause:
    """Structured filter against a semantic dimension/field."""

    field: str
    op: str
    value: Any

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MetricQuery:
    """Governed metric selection — never free-form SQL against bronze."""

    metrics: list[str]
    group_by: list[str] = field(default_factory=list)
    filters: list[FilterClause] = field(default_factory=list)
    order_by: list[str] = field(default_factory=list)
    limit: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metrics": list(self.metrics),
            "group_by": list(self.group_by),
            "filters": [f.to_dict() for f in self.filters],
            "order_by": list(self.order_by),
            "limit": self.limit,
        }


# Dimension / filter heuristics keyed by common NL phrases.
_CONFERENCE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\beastern\b|\beast\s+conference\b|\bin\s+the\s+east\b", re.I), "East"),
    (re.compile(r"\bwestern\b|\bwest\s+conference\b|\bin\s+the\s+west\b", re.I), "West"),
]

_SEASON_TYPE_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bplayoffs?\b|\bpost[\s-]?season\b", re.I), "Playoffs"),
    (re.compile(r"\bregular\s+season\b", re.I), "Regular Season"),
]

_GROUP_BY_HINTS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bstandings?\b|\bby\s+team\b|\bper\s+team\b|\bteams?\b", re.I), "team"),
    (re.compile(r"\bby\s+player\b|\bper\s+player\b|\bplayers?\b|\bleaders?\b", re.I), "player"),
    (re.compile(r"\bby\s+conference\b|\bper\s+conference\b", re.I), "conference"),
    (re.compile(r"\bby\s+season\b|\bper\s+season\b", re.I), "season"),
]

# Metric phrase boosts when the question mentions these tokens.
_METRIC_PHRASE_BOOSTS: list[tuple[re.Pattern[str], list[str]]] = [
    (
        re.compile(r"\bstandings?\b|\bwins?\b|\blosses?\b|\bwin[\s_-]?pct\b|\bw[\s/-]?l\b", re.I),
        ["wins", "losses", "win_pct"],
    ),
    (re.compile(r"\bppg\b|\bpoints?\s+per\s+game\b|\bscoring\b|\bscorers?\b", re.I), ["points_per_game"]),
    (re.compile(r"\brpg\b|\brebounds?\s+per\s+game\b|\brebounding\b", re.I), ["rebounds_per_game"]),
    (re.compile(r"\bapg\b|\bassists?\s+per\s+game\b|\bplaymak", re.I), ["assists_per_game"]),
    (
        re.compile(r"\bfg[\s_-]?pct\b|\bfield[\s_-]?goal\s+(?:percentage|pct|%)\b", re.I),
        ["field_goal_pct"],
    ),
    (
        re.compile(
            r"\b(?:3p|three[\s_-]?point|3[\s_-]?pt)[\s_-]?(?:pct|percentage|%)?\b",
            re.I,
        ),
        ["three_point_pct"],
    ),
    (re.compile(r"\bshot\s+makes?\b|\bmakes?\b", re.I), ["shot_makes"]),
    (re.compile(r"\bshot\s+attempts?\b|\battempts?\b", re.I), ["shot_attempts"]),
]


def _normalize(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip().lower())


def _tokenize(text: str) -> set[str]:
    return set(re.findall(r"[a-z0-9%]+", _normalize(text)))


def _synonym_score(question_tokens: set[str], synonym: str) -> float:
    syn_tokens = _tokenize(synonym)
    if not syn_tokens:
        return 0.0
    if syn_tokens.issubset(question_tokens):
        return float(len(syn_tokens)) + (0.5 if len(syn_tokens) > 1 else 0.0)
    overlap = question_tokens & syn_tokens
    if not overlap:
        return 0.0
    return len(overlap) / len(syn_tokens)


def _phrase_contained(question: str, phrase: str) -> bool:
    """Whole-phrase match; reject 1-char synonyms (e.g. 'W' inside 'what')."""
    norm = _normalize(phrase)
    if not norm or len(norm) < 2:
        return False
    return re.search(rf"(?<!\w){re.escape(norm)}(?!\w)", _normalize(question)) is not None


def _score_metrics(question: str, model: SemanticModel) -> dict[str, float]:
    tokens = _tokenize(question)
    scores: dict[str, float] = {name: 0.0 for name in model.metrics}

    for name, meta in model.metrics.items():
        candidates = [name.replace("_", " "), name] + list(meta.get("synonyms", []))
        best = 0.0
        for cand in candidates:
            best = max(best, _synonym_score(tokens, cand))
            # Phrase containment for multi-character synonyms / names.
            if _phrase_contained(question, cand):
                best = max(best, 2.0 + 0.1 * len(_tokenize(cand)))
        scores[name] = best

    for pattern, metric_names in _METRIC_PHRASE_BOOSTS:
        if pattern.search(question):
            for metric_name in metric_names:
                if metric_name in scores:
                    scores[metric_name] = max(scores[metric_name], 3.0)

    return scores


def _resolve_filters(question: str, model: SemanticModel) -> list[FilterClause]:
    filters: list[FilterClause] = []
    dim_names = set(model.dimensions)

    for pattern, value in _CONFERENCE_PATTERNS:
        if pattern.search(question) and "conference" in dim_names:
            filters.append(FilterClause(field="conference", op="=", value=value))
            break

    for pattern, value in _SEASON_TYPE_PATTERNS:
        if pattern.search(question) and "season_type" in dim_names:
            filters.append(FilterClause(field="season_type", op="=", value=value))
            break

    # Explicit season like "2025-26" or "season 2026".
    season_match = re.search(
        r"\b(?:season\s+)?(20\d{2}(?:-\d{2})?)\b",
        question,
        re.I,
    )
    if season_match and "season" in dim_names:
        filters.append(FilterClause(field="season", op="=", value=season_match.group(1)))

    return filters


def _resolve_group_by(question: str, model: SemanticModel, metrics: list[str]) -> list[str]:
    dims = set(model.dimensions)
    chosen: list[str] = []

    for pattern, dim in _GROUP_BY_HINTS:
        if pattern.search(question) and dim in dims and dim not in chosen:
            chosen.append(dim)

    # Standings-style metrics default to team grain.
    standings_metrics = {"wins", "losses", "win_pct"}
    if not chosen and standings_metrics.intersection(metrics) and "team" in dims:
        chosen.append("team")

    # Per-game player metrics default to player.
    player_metrics = {
        "points_per_game",
        "rebounds_per_game",
        "assists_per_game",
        "field_goal_pct",
        "three_point_pct",
    }
    if not chosen and player_metrics.intersection(metrics) and "player" in dims:
        chosen.append("player")

    return chosen


def _optional_llm_resolve(question: str, model: SemanticModel) -> MetricQuery | None:
    """Optional LLM hook. Disabled unless NL_LLM_PROVIDER is set; never requires API keys in CI."""
    provider = os.environ.get("NL_LLM_PROVIDER", "").strip().lower()
    if not provider:
        return None
    # Hook point for future OpenAI/Anthropic providers. v1 returns None so
    # heuristic resolution remains the CI-safe default even when the env var is set
    # without credentials.
    _ = (question, model, provider)
    return None


def resolve_question(
    question: str,
    model: SemanticModel | str | None = None,
    *,
    model_path: str | None = None,
) -> MetricQuery:
    """Resolve NL text to a MetricQuery using synonyms + heuristics (optional LLM)."""
    if isinstance(model, SemanticModel):
        sem = model
    else:
        sem = load_model(model or model_path)

    llm_query = _optional_llm_resolve(question, sem)
    if llm_query is not None:
        return llm_query

    scores = _score_metrics(question, sem)
    ranked = sorted(scores.items(), key=lambda kv: kv[1], reverse=True)
    positive = [(name, score) for name, score in ranked if score > 0]

    if not positive:
        raise ValueError(
            "Could not resolve any governed metrics from the question. "
            f"Known metrics: {', '.join(sorted(sem.metrics))}"
        )

    top_score = positive[0][1]
    # Keep co-scoring standings metrics together when they share the top band.
    selected = [name for name, score in positive if score >= top_score - 0.25]
    # Cap to avoid over-selecting weak matches.
    if len(selected) > 3:
        selected = selected[:3]

    filters = _resolve_filters(question, sem)
    group_by = _resolve_group_by(question, sem, selected)

    limit = None
    if re.search(r"\bleaders?\b|\btop\b|\bbest\b", question, re.I):
        limit = 10

    order_by: list[str] = []
    if selected:
        order_by = [f"{selected[0]} DESC"]

    return MetricQuery(
        metrics=selected,
        group_by=group_by,
        filters=filters,
        order_by=order_by,
        limit=limit,
    )
