"""Load Ossie-shaped semantic model YAML for NL resolution."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_MODEL_PATH = Path("semantics/nba_core.yaml")


@dataclass
class SemanticModel:
    """Subset of Ossie model fields needed for NL → metric resolution."""

    name: str
    path: Path
    raw: dict[str, Any]
    metrics: dict[str, dict[str, Any]] = field(default_factory=dict)
    dimensions: dict[str, dict[str, Any]] = field(default_factory=dict)
    datasets: dict[str, dict[str, Any]] = field(default_factory=dict)

    def list_metric_names(self) -> list[str]:
        return sorted(self.metrics)

    def list_dimension_names(self) -> list[str]:
        return sorted(self.dimensions)


def _field_synonyms(field: dict[str, Any]) -> list[str]:
    ai = field.get("ai_context") or {}
    syns = ai.get("synonyms") or []
    return [str(s) for s in syns]


def _metric_entry(name: str, node: dict[str, Any]) -> dict[str, Any]:
    ai = node.get("ai_context") or {}
    return {
        "name": name,
        "description": node.get("description"),
        "expression": (node.get("expression") or {}).get("sql"),
        "datatype": node.get("datatype"),
        "synonyms": [str(s) for s in (ai.get("synonyms") or [])],
        "dataset": node.get("_dataset"),
    }


def load_model(path: str | Path | None = None) -> SemanticModel:
    """Load an Ossie YAML model and index metrics / dimensions / synonyms."""
    model_path = Path(path) if path else DEFAULT_MODEL_PATH
    if not model_path.exists():
        raise FileNotFoundError(
            f"Semantic model not found: {model_path}. "
            "Pass --model or create semantics/nba_core.yaml (Phase 1)."
        )

    with model_path.open(encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    if not isinstance(raw, dict):
        raise ValueError(f"Expected mapping at root of {model_path}")

    datasets: dict[str, dict[str, Any]] = {}
    dimensions: dict[str, dict[str, Any]] = {}
    metrics: dict[str, dict[str, Any]] = {}

    for ds in raw.get("datasets") or []:
        if not isinstance(ds, dict) or not ds.get("name"):
            continue
        ds_name = str(ds["name"])
        datasets[ds_name] = ds
        for fld in ds.get("fields") or []:
            if not isinstance(fld, dict) or not fld.get("name"):
                continue
            fname = str(fld["name"])
            if "dimension" in fld:
                dimensions[fname] = {
                    "name": fname,
                    "dataset": ds_name,
                    "expression": (fld.get("expression") or {}).get("sql") or fname,
                    "synonyms": _field_synonyms(fld),
                    "description": fld.get("description"),
                }
        for m in ds.get("metrics") or []:
            if not isinstance(m, dict) or not m.get("name"):
                continue
            entry = dict(m)
            entry["_dataset"] = ds_name
            metrics[str(m["name"])] = _metric_entry(str(m["name"]), entry)

    for m in raw.get("metrics") or []:
        if not isinstance(m, dict) or not m.get("name"):
            continue
        metrics[str(m["name"])] = _metric_entry(str(m["name"]), m)

    # Also treat metric names themselves as searchable synonyms.
    for name, meta in metrics.items():
        syns = list(meta.get("synonyms") or [])
        syns.append(name.replace("_", " "))
        meta["synonyms"] = syns

    return SemanticModel(
        name=str(raw.get("name") or model_path.stem),
        path=model_path,
        raw=raw,
        metrics=metrics,
        dimensions=dimensions,
        datasets=datasets,
    )
