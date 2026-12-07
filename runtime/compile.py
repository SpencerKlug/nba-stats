"""Compile Ossie metric queries to dialect SQL (Athena / DuckDB).

Primary path: ``dosi-engine`` when installed.
Fallback: a thin single-dataset compiler documented below.
"""

from __future__ import annotations

import re
from typing import Any

from runtime.model import SemanticModel

SUPPORTED_DIALECTS = ("athena", "duckdb")

# Identifiers referenced as dataset.field or bare field inside metric SQL.
_IDENT_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b")
_BARE_IDENT_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")

_SQL_KEYWORDS = {
    "sum",
    "avg",
    "count",
    "min",
    "max",
    "distinct",
    "case",
    "when",
    "then",
    "else",
    "end",
    "and",
    "or",
    "not",
    "null",
    "true",
    "false",
    "cast",
    "coalesce",
    "as",
    "over",
    "partition",
    "by",
    "order",
    "asc",
    "desc",
    "filter",
    "where",
}


class CompileError(ValueError):
    """Raised when a metric query cannot be compiled."""


def _try_dosi_engine():
    try:
        from dosi_engine import Engine  # type: ignore

        return Engine
    except Exception:
        return None


def _normalize_group_by(group_by: Any) -> list[dict[str, Any]]:
    if group_by is None:
        return []
    if not isinstance(group_by, list):
        raise CompileError("group_by must be a list")
    out: list[dict[str, Any]] = []
    for item in group_by:
        if isinstance(item, str):
            out.append({"field": item})
        elif isinstance(item, dict) and item.get("field"):
            entry = {"field": str(item["field"])}
            if item.get("grain"):
                entry["grain"] = item["grain"]
            out.append(entry)
        else:
            raise CompileError(f"invalid group_by entry: {item!r}")
    return out


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def _filter_to_sql(filt: dict[str, Any]) -> str:
    field = filt.get("field") or filt.get("member")
    if not field:
        raise CompileError(f"filter requires field: {filt!r}")
    op = (filt.get("op") or filt.get("operator") or "=").strip().lower()
    op_map = {
        "=": "=",
        "eq": "=",
        "equals": "=",
        "!=": "<>",
        "<>": "<>",
        "neq": "<>",
        "not_equals": "<>",
        ">": ">",
        "gt": ">",
        ">=": ">=",
        "gte": ">=",
        "<": "<",
        "lt": "<",
        "<=": "<=",
        "lte": "<=",
        "in": "IN",
        "not_in": "NOT IN",
        "like": "LIKE",
        "ilike": "ILIKE",
        "is_null": "IS NULL",
        "is_not_null": "IS NOT NULL",
    }
    if op not in op_map:
        raise CompileError(f"unsupported filter op: {op!r}")
    sql_op = op_map[op]
    if sql_op in ("IS NULL", "IS NOT NULL"):
        return f"{field} {sql_op}"
    if "values" in filt:
        values = filt["values"]
    elif "value" in filt:
        values = filt["value"]
    else:
        raise CompileError(f"filter requires value/values: {filt!r}")
    if sql_op in ("IN", "NOT IN"):
        if not isinstance(values, (list, tuple)) or not values:
            raise CompileError(f"{sql_op} filter needs a non-empty values list")
        joined = ", ".join(_sql_literal(v) for v in values)
        return f"{field} {sql_op} ({joined})"
    if isinstance(values, (list, tuple)):
        if len(values) != 1:
            raise CompileError(f"op {sql_op} expects a single value")
        values = values[0]
    return f"{field} {sql_op} {_sql_literal(values)}"


def normalize_query(query: dict[str, Any]) -> dict[str, Any]:
    """Normalize a pragmatic {metrics, group_by, filters} query for compilers."""
    if not isinstance(query, dict):
        raise CompileError("query must be a mapping")
    metrics = query.get("metrics")
    if not metrics or not isinstance(metrics, list):
        raise CompileError("query.metrics must be a non-empty list")
    out: dict[str, Any] = {
        "metrics": [str(m) for m in metrics],
        "group_by": _normalize_group_by(query.get("group_by")),
    }
    if query.get("where_sql"):
        out["where_sql"] = str(query["where_sql"])
    if query.get("context_filter"):
        out["context_filter"] = str(query["context_filter"])
    if query.get("order_by") is not None:
        out["order_by"] = query["order_by"]
    if query.get("limit") is not None:
        out["limit"] = query["limit"]
    if query.get("time_range") is not None:
        out["time_range"] = query["time_range"]

    filters = query.get("filters")
    if filters:
        if not isinstance(filters, list):
            raise CompileError("filters must be a list")
        parts = [_filter_to_sql(f) for f in filters]
        extra = " AND ".join(parts)
        if out.get("where_sql"):
            out["where_sql"] = f"({out['where_sql']}) AND ({extra})"
        else:
            out["where_sql"] = extra
    return out


def _datasets_in_expression(expression: str, known: set[str]) -> set[str]:
    found = {m.group(1) for m in _IDENT_RE.finditer(expression) if m.group(1) in known}
    return found


def _resolve_field_expr(model: SemanticModel, ref: str) -> tuple[str, str, str]:
    """Return (dataset_name, select_expr, alias) for a group_by field ref."""
    if "." not in ref:
        # Bare field: must be unique across datasets.
        matches = [
            (ds.name, f)
            for ds in model.datasets.values()
            for f in ds.fields
            if f.name == ref
        ]
        if len(matches) != 1:
            raise CompileError(
                f"ambiguous or unknown field {ref!r}; use dataset.field"
            )
        ds_name, field = matches[0]
    else:
        ds_name, field_name = ref.split(".", 1)
        if ds_name not in model.datasets:
            raise CompileError(f"unknown dataset in field ref: {ref!r}")
        fields = {f.name: f for f in model.datasets[ds_name].fields}
        if field_name not in fields:
            raise CompileError(f"unknown field: {ref!r}")
        field = fields[field_name]

    col = field.expression or field.name
    # Qualify physical column with dataset alias when it's a simple identifier.
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", col):
        select_expr = f"{ds_name}.{col}"
    else:
        select_expr = col
    return ds_name, select_expr, field.name


def _fallback_compile(
    model: SemanticModel,
    query: dict[str, Any],
    *,
    dialect: str,
    pretty: bool = False,
) -> dict[str, Any]:
    """Thin compiler for single-primary-dataset metric queries.

    Limitations (v1 fallback when dosi-engine is unavailable):
    - Metrics that span multiple datasets require declared relationships and
      only generate INNER JOINs along a simple path from the first metric's
      primary dataset; complex fan-out / many-to-many is not handled.
    - No window metrics, ratio/derived metrics beyond raw SQL expressions,
      time grains, or LOD fields.
    - ``filters`` become a single WHERE clause; metric predicates are not
      rewritten into HAVING.
    - Dialect differences are minimal (Athena and DuckDB share the SQL here).
    """
    # Athena and DuckDB share the same SQL shape in the thin path.
    metrics = query["metrics"]
    group_by = query.get("group_by") or []
    where_sql = query.get("where_sql")

    select_parts: list[str] = []
    group_exprs: list[str] = []
    needed_datasets: set[str] = set()

    for gb in group_by:
        ds_name, expr, alias = _resolve_field_expr(model, gb["field"])
        needed_datasets.add(ds_name)
        select_parts.append(f"{expr} AS {alias}")
        group_exprs.append(expr)

    for metric_name in metrics:
        if metric_name not in model.metrics:
            raise CompileError(
                f"unknown metric {metric_name!r}; known: {sorted(model.metrics)}"
            )
        metric = model.metrics[metric_name]
        needed_datasets |= _datasets_in_expression(
            metric.expression, set(model.datasets)
        )
        # Also catch unqualified field refs that match a single dataset's fields.
        if not needed_datasets:
            for ds in model.datasets.values():
                names = {f.name for f in ds.fields}
                tokens = {
                    t.group(1)
                    for t in _BARE_IDENT_RE.finditer(metric.expression)
                    if t.group(1).lower() not in _SQL_KEYWORDS
                }
                if tokens & names:
                    needed_datasets.add(ds.name)
        select_parts.append(f"{metric.expression} AS {metric_name}")

    if not needed_datasets:
        # Default to first dataset when metric SQL has no qualifiers.
        needed_datasets.add(next(iter(model.datasets)))

    primary = next(iter(needed_datasets))
    # Prefer a dataset that appears in the first metric expression.
    first_metric = model.metrics[metrics[0]]
    from_expr_ds = _datasets_in_expression(first_metric.expression, set(model.datasets))
    if from_expr_ds:
        primary = next(iter(from_expr_ds))

    from_sql = f"{model.datasets[primary].source} AS {primary}"
    joined = {primary}
    remaining = set(needed_datasets) - joined

    # Greedy join using declared relationships.
    while remaining:
        progress = False
        for rel in model.relationships:
            a, b = rel.from_dataset, rel.to_dataset
            if a in joined and b in remaining:
                on = " AND ".join(
                    f"{a}.{fc} = {b}.{tc}"
                    for fc, tc in zip(rel.from_columns, rel.to_columns, strict=True)
                )
                from_sql += f" INNER JOIN {model.datasets[b].source} AS {b} ON {on}"
                joined.add(b)
                remaining.remove(b)
                progress = True
                break
            if b in joined and a in remaining:
                on = " AND ".join(
                    f"{b}.{tc} = {a}.{fc}"
                    for fc, tc in zip(rel.from_columns, rel.to_columns, strict=True)
                )
                from_sql += f" INNER JOIN {model.datasets[a].source} AS {a} ON {on}"
                joined.add(a)
                remaining.remove(a)
                progress = True
                break
        if not progress:
            raise CompileError(
                f"cannot join datasets {sorted(remaining)} to {primary}; "
                "declare relationships or install dosi-engine"
            )

    if pretty:
        nl = ",\n  "
        lines = ["SELECT", f"  {nl.join(select_parts)}", f"FROM {from_sql}"]
        if where_sql:
            lines.append(f"WHERE\n  {where_sql}")
        if group_exprs:
            lines.extend(["GROUP BY", f"  {nl.join(group_exprs)}"])
        if query.get("limit") is not None:
            lines.append(f"LIMIT {int(query['limit'])}")
        sql = "\n".join(lines)
    else:
        sql = f"SELECT {', '.join(select_parts)} FROM {from_sql}"
        if where_sql:
            sql += f" WHERE {where_sql}"
        if group_exprs:
            sql += f" GROUP BY {', '.join(group_exprs)}"
        if query.get("limit") is not None:
            sql += f" LIMIT {int(query['limit'])}"

    return {
        "dialect": query.get("_dialect", dialect),
        "sql": sql,
        "engine": "fallback",
        "outputs": [{"column": m, "metric": m} for m in metrics],
        "warnings": [
            "compiled with thin fallback compiler; install dosi-engine for full Ossie planning"
        ],
    }


def _dosi_compile(
    model: SemanticModel,
    query: dict[str, Any],
    *,
    dialect: str,
    pretty: bool,
) -> dict[str, Any]:
    Engine = _try_dosi_engine()
    if Engine is None:
        raise CompileError("dosi-engine is not installed")
    if model.path is not None:
        engine = Engine(model_path=str(model.path), mode="basic")
    else:
        import yaml

        engine = Engine(model_text=yaml.safe_dump(model.raw), mode="basic")
    # Strip internal keys the runtime adds before handing the query to Dosi.
    dosi_query = {k: v for k, v in query.items() if not k.startswith("_")}
    result = engine.compile(dosi_query, dialect=dialect, pretty=pretty)
    if isinstance(result, dict):
        out = dict(result)
        out["engine"] = "dosi-engine"
        return out
    return {"dialect": dialect, "sql": str(result), "engine": "dosi-engine"}


def compile_query(
    model: SemanticModel,
    query: dict[str, Any],
    *,
    dialect: str = "duckdb",
    pretty: bool = False,
    prefer_dosi: bool = True,
) -> dict[str, Any]:
    """Compile a metric query to SQL for ``athena`` or ``duckdb``."""
    dialect = dialect.lower().strip()
    if dialect not in SUPPORTED_DIALECTS:
        raise CompileError(
            f"unsupported dialect {dialect!r}; expected one of {SUPPORTED_DIALECTS}"
        )
    normalized = normalize_query(query)
    normalized["_dialect"] = dialect

    if prefer_dosi and _try_dosi_engine() is not None:
        try:
            return _dosi_compile(model, normalized, dialect=dialect, pretty=pretty)
        except CompileError:
            raise
        except Exception as exc:
            # Fall through to thin compiler with a warning if dosi refuses
            # for reasons the fallback can still handle (e.g. env issues).
            # Genuine query errors should surface.
            from_dosi = type(exc).__name__
            if from_dosi in {"QueryError", "ModelError", "OsiError"}:
                raise CompileError(str(exc)) from exc
            fallback = _fallback_compile(
                model, normalized, dialect=dialect, pretty=pretty
            )
            fallback["warnings"] = list(fallback.get("warnings") or []) + [
                f"dosi-engine failed ({from_dosi}: {exc}); used fallback compiler"
            ]
            fallback["dialect"] = dialect
            return fallback

    result = _fallback_compile(model, normalized, dialect=dialect, pretty=pretty)
    result["dialect"] = dialect
    return result
