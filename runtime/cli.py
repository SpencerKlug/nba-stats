"""CLI: python -m runtime compile|metrics|execute --model PATH."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from runtime.compile import CompileError, compile_query
from runtime.execute import ExecuteError, execute_query
from runtime.model import DEFAULT_MODEL_PATH, ModelError, load_model


def _parse_query_json(raw: str) -> dict[str, Any]:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid --query JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise SystemExit("--query must be a JSON object")
    return data


def _build_query(args: argparse.Namespace) -> dict[str, Any]:
    if args.query:
        return _parse_query_json(args.query)
    if not args.metric:
        raise SystemExit("provide --query JSON or --metric NAME")
    query: dict[str, Any] = {"metrics": list(args.metric)}
    if args.group_by:
        query["group_by"] = [{"field": g} for g in args.group_by]
    if args.where:
        query["where_sql"] = args.where
    if args.filter:
        filters = []
        for item in args.filter:
            if "=" not in item:
                raise SystemExit(f"invalid --filter {item!r}; expected field=value")
            field, value = item.split("=", 1)
            filters.append({"field": field, "op": "=", "value": value})
        query["filters"] = filters
    return query


def _add_query_flags(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--query", help="metric query JSON object")
    parser.add_argument(
        "--metric",
        action="append",
        help="metric name (repeatable; used when --query is omitted)",
    )
    parser.add_argument(
        "--group-by",
        action="append",
        dest="group_by",
        help="dataset.field to group by (repeatable)",
    )
    parser.add_argument("--where", help="raw where_sql predicate")
    parser.add_argument(
        "--filter",
        action="append",
        help="equality filter as field=value (repeatable)",
    )


def cmd_metrics(args: argparse.Namespace) -> int:
    model = load_model(args.model)
    payload = {
        "model": model.name,
        "path": str(model.path) if model.path else None,
        "metrics": model.list_metrics(),
        "dimensions": model.list_dimensions(),
        "datasets": model.list_datasets(),
    }
    print(json.dumps(payload, indent=2))
    return 0


def cmd_compile(args: argparse.Namespace) -> int:
    model = load_model(args.model)
    query = _build_query(args)
    result = compile_query(
        model,
        query,
        dialect=args.dialect,
        pretty=args.pretty,
    )
    if args.sql_only:
        print(result["sql"])
    else:
        print(json.dumps(result, indent=2))
    return 0


def cmd_execute(args: argparse.Namespace) -> int:
    model = load_model(args.model)
    query = _build_query(args)
    result = execute_query(
        model,
        query,
        dialect=args.dialect,
        config_path=args.config,
        pretty=args.pretty,
    )
    print(json.dumps(result, indent=2, default=str))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m runtime",
        description="Ossie metric runtime: list metrics, compile SQL, optionally execute.",
    )
    model_parent = argparse.ArgumentParser(add_help=False)
    model_parent.add_argument(
        "--model",
        default=str(DEFAULT_MODEL_PATH),
        help=f"path to Ossie YAML (default: {DEFAULT_MODEL_PATH})",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_metrics = sub.add_parser(
        "metrics",
        parents=[model_parent],
        help="list metrics, dimensions, and datasets",
    )
    p_metrics.set_defaults(func=cmd_metrics)

    p_compile = sub.add_parser(
        "compile",
        parents=[model_parent],
        help="compile a metric query to SQL",
    )
    p_compile.add_argument(
        "--dialect",
        choices=("athena", "duckdb"),
        default="duckdb",
        help="SQL dialect (default: duckdb)",
    )
    _add_query_flags(p_compile)
    p_compile.add_argument("--pretty", action="store_true", help="pretty-print SQL")
    p_compile.add_argument(
        "--sql-only",
        action="store_true",
        help="print only the SQL string",
    )
    p_compile.set_defaults(func=cmd_compile)

    p_exec = sub.add_parser(
        "execute",
        parents=[model_parent],
        help="compile and run a metric query",
    )
    p_exec.add_argument(
        "--dialect",
        choices=("athena", "duckdb"),
        default="duckdb",
        help="execution engine / SQL dialect (default: duckdb)",
    )
    p_exec.add_argument(
        "--config",
        help="runtime YAML config (see runtime/config.example.yml)",
    )
    _add_query_flags(p_exec)
    p_exec.add_argument("--pretty", action="store_true", help="pretty-print compiled SQL")
    p_exec.set_defaults(func=cmd_execute)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (ModelError, CompileError, ExecuteError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
