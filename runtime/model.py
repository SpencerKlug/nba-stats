"""Load and lightly validate Apache Ossie semantic model YAML."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_MODEL_PATH = Path("semantics/nba_core.yaml")


class ModelError(ValueError):
    """Raised when a semantic model cannot be loaded or is structurally invalid."""


@dataclass(frozen=True)
class FieldDef:
    name: str
    expression: str | None = None
    is_dimension: bool = False
    is_time: bool = False


@dataclass(frozen=True)
class DatasetDef:
    name: str
    source: str
    primary_key: tuple[str, ...] = ()
    fields: tuple[FieldDef, ...] = ()


@dataclass(frozen=True)
class MetricDef:
    name: str
    expression: str
    description: str | None = None


@dataclass(frozen=True)
class RelationshipDef:
    name: str
    from_dataset: str
    to_dataset: str
    from_columns: tuple[str, ...]
    to_columns: tuple[str, ...]


@dataclass
class SemanticModel:
    """In-memory Ossie model used by the thin compiler and for listing entities."""

    path: Path | None
    raw: dict[str, Any]
    name: str
    version: str | None = None
    description: str | None = None
    datasets: dict[str, DatasetDef] = field(default_factory=dict)
    metrics: dict[str, MetricDef] = field(default_factory=dict)
    relationships: tuple[RelationshipDef, ...] = ()

    def list_metrics(self) -> list[dict[str, Any]]:
        return [
            {
                "name": m.name,
                "description": m.description,
                "expression": m.expression,
            }
            for m in self.metrics.values()
        ]

    def list_dimensions(self) -> list[dict[str, Any]]:
        dims: list[dict[str, Any]] = []
        for ds in self.datasets.values():
            for f in ds.fields:
                if not f.is_dimension and not f.is_time:
                    continue
                dims.append(
                    {
                        "name": f"{ds.name}.{f.name}",
                        "dataset": ds.name,
                        "field": f.name,
                        "is_time": f.is_time,
                        "expression": f.expression,
                    }
                )
        return dims

    def list_datasets(self) -> list[dict[str, Any]]:
        return [
            {
                "name": d.name,
                "source": d.source,
                "primary_key": list(d.primary_key),
                "fields": [f.name for f in d.fields],
            }
            for d in self.datasets.values()
        ]


def _pick_expression(expr_node: Any) -> str | None:
    if expr_node is None:
        return None
    if isinstance(expr_node, str):
        return expr_node
    if not isinstance(expr_node, dict):
        return None
    sql = expr_node.get("sql")
    if isinstance(sql, str) and sql.strip():
        return sql.strip()
    dialects = expr_node.get("dialects") or []
    if not isinstance(dialects, list):
        return None
    # Prefer ANSI / OSSIE portable entries, else first dialect expression.
    preferred = ("ANSI_SQL", "OSSIE_SQL_2026", "ansi", "duckdb", "athena")
    by_name = {
        str(d.get("dialect")): str(d.get("expression")).strip()
        for d in dialects
        if isinstance(d, dict) and d.get("expression")
    }
    for name in preferred:
        if name in by_name and by_name[name]:
            return by_name[name]
    for value in by_name.values():
        if value:
            return value
    return None


def _parse_fields(raw_fields: Any) -> tuple[FieldDef, ...]:
    if not raw_fields:
        return ()
    if not isinstance(raw_fields, list):
        raise ModelError("dataset.fields must be a list")
    out: list[FieldDef] = []
    for item in raw_fields:
        if not isinstance(item, dict) or not item.get("name"):
            raise ModelError(f"invalid field entry: {item!r}")
        dim = item.get("dimension")
        is_dimension = dim is not None
        is_time = False
        if isinstance(dim, dict):
            is_time = bool(dim.get("is_time"))
            is_dimension = True
        out.append(
            FieldDef(
                name=str(item["name"]),
                expression=_pick_expression(item.get("expression")),
                is_dimension=is_dimension,
                is_time=is_time,
            )
        )
    return tuple(out)


def _parse_datasets(raw: Any) -> dict[str, DatasetDef]:
    if raw is None:
        return {}
    if not isinstance(raw, list):
        raise ModelError("datasets must be a list")
    datasets: dict[str, DatasetDef] = {}
    for item in raw:
        if not isinstance(item, dict):
            raise ModelError(f"invalid dataset entry: {item!r}")
        name = item.get("name")
        source = item.get("source")
        if not name or not source:
            raise ModelError(f"dataset requires name and source: {item!r}")
        pk = item.get("primary_key") or []
        if isinstance(pk, str):
            pk_tuple = (pk,)
        elif isinstance(pk, list):
            pk_tuple = tuple(str(x) for x in pk)
        else:
            raise ModelError(f"primary_key must be a string or list: {pk!r}")
        datasets[str(name)] = DatasetDef(
            name=str(name),
            source=str(source),
            primary_key=pk_tuple,
            fields=_parse_fields(item.get("fields")),
        )
    return datasets


def _parse_metrics(raw: Any) -> dict[str, MetricDef]:
    if raw is None:
        return {}
    if not isinstance(raw, list):
        raise ModelError("metrics must be a list")
    metrics: dict[str, MetricDef] = {}
    for item in raw:
        if not isinstance(item, dict):
            raise ModelError(f"invalid metric entry: {item!r}")
        name = item.get("name")
        expression = _pick_expression(item.get("expression"))
        if not name or not expression:
            raise ModelError(f"metric requires name and expression: {item!r}")
        desc = item.get("description")
        metrics[str(name)] = MetricDef(
            name=str(name),
            expression=expression,
            description=str(desc) if desc is not None else None,
        )
    return metrics


def _parse_relationships(raw: Any) -> tuple[RelationshipDef, ...]:
    if not raw:
        return ()
    if not isinstance(raw, list):
        raise ModelError("relationships must be a list")
    out: list[RelationshipDef] = []
    for item in raw:
        if not isinstance(item, dict):
            raise ModelError(f"invalid relationship entry: {item!r}")
        name = item.get("name") or f"{item.get('from')}_to_{item.get('to')}"
        from_ds = item.get("from")
        to_ds = item.get("to")
        from_cols = item.get("from_columns") or []
        to_cols = item.get("to_columns") or []
        if not from_ds or not to_ds:
            raise ModelError(f"relationship requires from/to: {item!r}")
        if not isinstance(from_cols, list) or not isinstance(to_cols, list):
            raise ModelError(f"relationship columns must be lists: {item!r}")
        if len(from_cols) != len(to_cols) or not from_cols:
            raise ModelError(f"relationship column lists must match and be non-empty: {item!r}")
        out.append(
            RelationshipDef(
                name=str(name),
                from_dataset=str(from_ds),
                to_dataset=str(to_ds),
                from_columns=tuple(str(c) for c in from_cols),
                to_columns=tuple(str(c) for c in to_cols),
            )
        )
    return tuple(out)


def parse_model(raw: dict[str, Any], *, path: Path | None = None) -> SemanticModel:
    """Validate required Ossie shape and return a SemanticModel."""
    if not isinstance(raw, dict):
        raise ModelError("model root must be a mapping")
    name = raw.get("name")
    if not name:
        raise ModelError("model requires a top-level name")
    datasets = _parse_datasets(raw.get("datasets"))
    metrics = _parse_metrics(raw.get("metrics"))
    if not datasets:
        raise ModelError("model requires at least one dataset")
    if not metrics:
        raise ModelError("model requires at least one metric")
    return SemanticModel(
        path=path,
        raw=raw,
        name=str(name),
        version=str(raw["version"]) if raw.get("version") is not None else None,
        description=str(raw["description"]) if raw.get("description") is not None else None,
        datasets=datasets,
        metrics=metrics,
        relationships=_parse_relationships(raw.get("relationships")),
    )


def load_model(path: str | Path | None = None) -> SemanticModel:
    """Load an Ossie YAML model from disk (default: semantics/nba_core.yaml)."""
    model_path = Path(path) if path is not None else DEFAULT_MODEL_PATH
    if not model_path.is_file():
        raise ModelError(
            f"model file not found: {model_path}. "
            "Pass --model PATH, or add Phase 1 semantics/nba_core.yaml."
        )
    try:
        with model_path.open(encoding="utf-8") as fh:
            raw = yaml.safe_load(fh)
    except yaml.YAMLError as exc:
        raise ModelError(f"invalid YAML in {model_path}: {exc}") from exc
    if raw is None:
        raise ModelError(f"empty model file: {model_path}")
    if not isinstance(raw, dict):
        raise ModelError(f"model root must be a mapping in {model_path}")
    return parse_model(raw, path=model_path)
