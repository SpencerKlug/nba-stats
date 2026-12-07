#!/usr/bin/env python3
"""Validate an Ossie semantic model YAML (structural checks).

Usage:
  python semantics/validate_model.py [path/to/model.yaml]

Exit codes:
  0 — ok
  1 — validation failure
  2 — usage / I/O / dependency error

Set OSSIE_SCHEMA_PATH to a local ossie-schema.json to optionally run JSON Schema
validation. Network downloads are intentionally not performed.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

REQUIRED_ROOT_KEYS = ("version", "name", "datasets", "metrics")
REQUIRED_DATASET_KEYS = ("name", "source", "fields")


def _fail(msg: str, code: int = 1) -> int:
    print(f"ERROR: {msg}", file=sys.stderr)
    return code


def _load_yaml(path: Path) -> Any:
    try:
        import yaml  # type: ignore
    except ImportError:
        raise SystemExit(
            _fail("PyYAML is required. Install with: pip install pyyaml", 2)
        )
    with path.open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def _require_mapping(obj: Any, label: str, errors: list[str]) -> dict[str, Any] | None:
    if not isinstance(obj, dict):
        errors.append(f"{label} must be a mapping, got {type(obj).__name__}")
        return None
    return obj


def _check_expression(expr: Any, label: str, errors: list[str]) -> None:
    if not isinstance(expr, dict):
        errors.append(f"{label}.expression must be a mapping")
        return
    sql = expr.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        errors.append(f"{label}.expression.sql must be a non-empty string")


def validate_model(model: Any, path: Path) -> list[str]:
    errors: list[str] = []
    root = _require_mapping(model, "root", errors)
    if root is None:
        return errors

    for key in REQUIRED_ROOT_KEYS:
        if key not in root:
            errors.append(f"missing required root key: {key}")

    for key in ("version", "name"):
        if key in root and (not isinstance(root[key], str) or not root[key].strip()):
            errors.append(f"root.{key} must be a non-empty string")

    datasets = root.get("datasets")
    if "datasets" in root:
        if not isinstance(datasets, list) or not datasets:
            errors.append("root.datasets must be a non-empty list")
        else:
            dataset_names: set[str] = set()
            for i, ds in enumerate(datasets):
                label = f"datasets[{i}]"
                ds_map = _require_mapping(ds, label, errors)
                if ds_map is None:
                    continue
                for key in REQUIRED_DATASET_KEYS:
                    if key not in ds_map:
                        errors.append(f"{label}: missing required key: {key}")
                name = ds_map.get("name")
                if isinstance(name, str) and name:
                    if name in dataset_names:
                        errors.append(f"duplicate dataset name: {name}")
                    dataset_names.add(name)
                else:
                    errors.append(f"{label}.name must be a non-empty string")
                source = ds_map.get("source")
                if "source" in ds_map and (
                    not isinstance(source, str) or not source.strip()
                ):
                    errors.append(f"{label}.source must be a non-empty string")
                fields = ds_map.get("fields")
                if "fields" in ds_map:
                    if not isinstance(fields, list) or not fields:
                        errors.append(f"{label}.fields must be a non-empty list")
                    else:
                        for j, field in enumerate(fields):
                            flabel = f"{label}.fields[{j}]"
                            fmap = _require_mapping(field, flabel, errors)
                            if fmap is None:
                                continue
                            if not isinstance(fmap.get("name"), str) or not fmap["name"]:
                                errors.append(f"{flabel}.name must be a non-empty string")
                            if "expression" in fmap:
                                _check_expression(fmap["expression"], flabel, errors)
                            else:
                                errors.append(f"{flabel}: missing expression")
                metrics = ds_map.get("metrics")
                if metrics is not None:
                    if not isinstance(metrics, list):
                        errors.append(f"{label}.metrics must be a list")
                    else:
                        for j, metric in enumerate(metrics):
                            mlabel = f"{label}.metrics[{j}]"
                            mmap = _require_mapping(metric, mlabel, errors)
                            if mmap is None:
                                continue
                            if not isinstance(mmap.get("name"), str) or not mmap["name"]:
                                errors.append(f"{mlabel}.name must be a non-empty string")
                            if "expression" in mmap:
                                _check_expression(mmap["expression"], mlabel, errors)
                            else:
                                errors.append(f"{mlabel}: missing expression")

    metrics = root.get("metrics")
    if "metrics" in root:
        if not isinstance(metrics, list) or not metrics:
            errors.append("root.metrics must be a non-empty list")
        else:
            metric_names: set[str] = set()
            for i, metric in enumerate(metrics):
                label = f"metrics[{i}]"
                mmap = _require_mapping(metric, label, errors)
                if mmap is None:
                    continue
                name = mmap.get("name")
                if isinstance(name, str) and name:
                    if name in metric_names:
                        errors.append(f"duplicate metric name: {name}")
                    metric_names.add(name)
                else:
                    errors.append(f"{label}.name must be a non-empty string")
                if "expression" in mmap:
                    _check_expression(mmap["expression"], label, errors)
                else:
                    errors.append(f"{label}: missing expression")

    relationships = root.get("relationships")
    if relationships is not None:
        if not isinstance(relationships, list):
            errors.append("root.relationships must be a list when present")
        else:
            for i, rel in enumerate(relationships):
                label = f"relationships[{i}]"
                rmap = _require_mapping(rel, label, errors)
                if rmap is None:
                    continue
                for key in ("name", "from", "to", "from_columns", "to_columns"):
                    if key not in rmap:
                        errors.append(f"{label}: missing required key: {key}")
                for col_key in ("from_columns", "to_columns"):
                    cols = rmap.get(col_key)
                    if col_key in rmap and (
                        not isinstance(cols, list) or not cols
                    ):
                        errors.append(f"{label}.{col_key} must be a non-empty list")

    # Optional local JSON Schema (no network).
    schema_path = os.environ.get("OSSIE_SCHEMA_PATH", "").strip()
    if schema_path:
        schema_file = Path(schema_path)
        if not schema_file.is_file():
            errors.append(f"OSSIE_SCHEMA_PATH not found: {schema_file}")
        else:
            try:
                import jsonschema  # type: ignore
            except ImportError:
                errors.append(
                    "OSSIE_SCHEMA_PATH set but jsonschema is not installed "
                    "(pip install jsonschema)"
                )
            else:
                try:
                    schema = json.loads(schema_file.read_text(encoding="utf-8"))
                    jsonschema.validate(instance=model, schema=schema)
                except Exception as exc:  # noqa: BLE001 — report any schema failure
                    errors.append(f"JSON Schema validation failed for {path}: {exc}")

    return errors


def main(argv: list[str]) -> int:
    repo_root = Path(__file__).resolve().parent.parent
    default_model = Path(__file__).resolve().parent / "nba_core.yaml"
    model_path = Path(argv[1]) if len(argv) > 1 else default_model
    if not model_path.is_absolute():
        model_path = (Path.cwd() / model_path).resolve()
    if not model_path.is_file():
        # Also try relative to repo root when invoked from elsewhere.
        alt = repo_root / "semantics" / model_path.name
        if alt.is_file():
            model_path = alt
        else:
            return _fail(f"model file not found: {model_path}", 2)

    try:
        model = _load_yaml(model_path)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2
    except Exception as exc:  # noqa: BLE001
        return _fail(f"failed to load YAML {model_path}: {exc}", 2)

    errors = validate_model(model, model_path)
    if errors:
        print(f"Validation failed for {model_path} ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(f"OK: {model_path}")
    if isinstance(model, dict):
        print(
            f"  name={model.get('name')!r} version={model.get('version')!r} "
            f"datasets={len(model.get('datasets') or [])} "
            f"metrics={len(model.get('metrics') or [])}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
