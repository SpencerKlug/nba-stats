"""Thin local SQL compiler used when Phase 2 `runtime.compile` is unavailable."""

from __future__ import annotations

import re
from typing import Any

from nl.model import SemanticModel
from nl.resolve import MetricQuery


_BRONZE_RE = re.compile(r"\bbronze_", re.I)


def _quote_ident(name: str) -> str:
    return ".".join(f'"{part}"' if not part.isidentifier() else part for part in name.split("."))


def _literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _metric_sql(model: SemanticModel, metric_name: str) -> str:
    meta = model.metrics.get(metric_name)
    if not meta:
        raise ValueError(f"Unknown metric: {metric_name}")
    expr = meta.get("expression")
    if not expr:
        raise ValueError(f"Metric {metric_name!r} has no expression.sql")
    return str(expr)


def _dimension_sql(model: SemanticModel, dim_name: str) -> str:
    meta = model.dimensions.get(dim_name)
    if meta and meta.get("expression"):
        return str(meta["expression"])
    return dim_name


def _pick_source(model: SemanticModel, query: MetricQuery) -> str:
    """Choose a dataset source from the semantic model (never bronze_*)."""
    candidate_datasets: list[str] = []

    for metric_name in query.metrics:
        meta = model.metrics[metric_name]
        ds = meta.get("dataset")
        if ds:
            candidate_datasets.append(str(ds))
        else:
            # Infer dataset from qualified expression like fact_standings.wins
            expr = str(meta.get("expression") or "")
            for ds_name in model.datasets:
                if ds_name in expr or f"{ds_name}." in expr:
                    candidate_datasets.append(ds_name)
                    break

    for dim in query.group_by:
        dmeta = model.dimensions.get(dim)
        if dmeta and dmeta.get("dataset"):
            candidate_datasets.append(str(dmeta["dataset"]))

    if not candidate_datasets:
        # Fall back to first dataset that is not bronze.
        for ds_name, ds in model.datasets.items():
            source = str(ds.get("source") or "")
            if not _BRONZE_RE.search(source):
                candidate_datasets.append(ds_name)
                break

    if not candidate_datasets:
        raise ValueError("No non-bronze dataset source available in the semantic model")

    ds_name = candidate_datasets[0]
    ds = model.datasets[ds_name]
    source = str(ds.get("source") or "")
    if not source:
        raise ValueError(f"Dataset {ds_name!r} has no source")
    if _BRONZE_RE.search(source):
        raise ValueError(f"Refusing to query bronze source: {source}")
    return source


def compile_query(
    query: MetricQuery,
    model: SemanticModel,
    *,
    dialect: str = "athena",
) -> str:
    """Build simple SELECT / AGG SQL from model field expressions.

    Limitations vs Phase 2 runtime: no join planning, single-dataset only,
    and metric expressions are used as-is from the Ossie YAML.
    """
    _ = dialect  # dialect reserved for future quoting differences
    source = _pick_source(model, query)

    select_parts: list[str] = []
    for dim in query.group_by:
        select_parts.append(f"{_dimension_sql(model, dim)} AS {dim}")
    for metric_name in query.metrics:
        select_parts.append(f"{_metric_sql(model, metric_name)} AS {metric_name}")

    if not select_parts:
        raise ValueError("MetricQuery has no metrics or group_by columns")

    sql = f"SELECT {', '.join(select_parts)}\nFROM {source}"

    where_parts: list[str] = []
    for filt in query.filters:
        col = _dimension_sql(model, filt.field)
        op = filt.op.upper()
        if op in {"IN", "NOT IN"} and isinstance(filt.value, (list, tuple)):
            vals = ", ".join(_literal(v) for v in filt.value)
            where_parts.append(f"{col} {op} ({vals})")
        else:
            where_parts.append(f"{col} {filt.op} {_literal(filt.value)}")
    if where_parts:
        sql += "\nWHERE " + " AND ".join(where_parts)

    if query.group_by:
        sql += "\nGROUP BY " + ", ".join(
            _dimension_sql(model, dim) for dim in query.group_by
        )

    if query.order_by:
        sql += "\nORDER BY " + ", ".join(query.order_by)
    elif query.metrics:
        sql += f"\nORDER BY {query.metrics[0]} DESC"

    if query.limit is not None:
        sql += f"\nLIMIT {int(query.limit)}"

    return sql + "\n"
