"""CLI for natural-language metric asks."""

from __future__ import annotations

import argparse
import json
import sys

from nl.ask import ask
from nl.model import DEFAULT_MODEL_PATH, load_model


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nl",
        description="Ask governed Ossie metrics with natural language (no bronze SQL).",
    )
    parser.add_argument(
        "question_positional",
        nargs="?",
        help='Shorthand: python -m nl "What are Eastern Conference standings?"',
    )

    sub = parser.add_subparsers(dest="command")

    ask_p = sub.add_parser("ask", help="Resolve + compile a natural-language question")
    ask_p.add_argument("--question", "-q", required=True, help="Natural-language question")
    ask_p.add_argument(
        "--model",
        "-m",
        default=str(DEFAULT_MODEL_PATH),
        help=f"Path to Ossie YAML (default: {DEFAULT_MODEL_PATH})",
    )
    ask_p.add_argument(
        "--dialect",
        choices=("athena", "duckdb"),
        default="athena",
        help="SQL dialect for the compiler",
    )
    ask_p.add_argument(
        "--execute",
        action="store_true",
        help="Attempt execution via Phase 2 runtime.execute when available",
    )
    ask_p.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit AskResult as JSON",
    )

    metrics_p = sub.add_parser("list-metrics", help="List metrics from the semantic model")
    metrics_p.add_argument("--model", "-m", default=str(DEFAULT_MODEL_PATH))
    metrics_p.add_argument("--json", action="store_true", dest="as_json")

    return parser


def _print_ask(result, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(result.to_dict(), indent=2, default=str))
        return
    print(f"model:    {result.model_name} ({result.model_path})")
    print(f"compiler: {result.compiler}")
    print(f"metrics:  {', '.join(result.metrics)}")
    print(f"group_by: {', '.join(result.group_by) or '(none)'}")
    if result.filters:
        print("filters:")
        for f in result.filters:
            print(f"  - {f['field']} {f['op']} {f['value']!r}")
    else:
        print("filters:  (none)")
    print("--- SQL ---")
    print(result.sql.rstrip())
    if result.notes:
        print("--- notes ---")
        for note in result.notes:
            print(f"- {note}")
    if result.rows is not None:
        print("--- rows ---")
        print(json.dumps(result.rows, indent=2, default=str))


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()

    # Allow `python -m nl "question..."` without the ask subcommand.
    if argv and not argv[0].startswith("-") and argv[0] not in {"ask", "list-metrics"}:
        question = argv[0]
        rest = argv[1:]
        model = str(DEFAULT_MODEL_PATH)
        dialect = "athena"
        execute = False
        as_json = False
        i = 0
        while i < len(rest):
            if rest[i] in {"--model", "-m"} and i + 1 < len(rest):
                model = rest[i + 1]
                i += 2
            elif rest[i] == "--dialect" and i + 1 < len(rest):
                dialect = rest[i + 1]
                i += 2
            elif rest[i] == "--execute":
                execute = True
                i += 1
            elif rest[i] == "--json":
                as_json = True
                i += 1
            else:
                parser.error(f"unrecognized arguments: {rest[i]}")
        try:
            result = ask(
                question,
                model_path=model,
                dialect=dialect,
                execute=execute,
            )
        except Exception as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        _print_ask(result, as_json=as_json)
        return 0

    args = parser.parse_args(argv)

    if args.command == "list-metrics":
        try:
            model = load_model(args.model)
        except Exception as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        names = model.list_metric_names()
        if args.as_json:
            payload = [
                {
                    "name": n,
                    "description": model.metrics[n].get("description"),
                    "synonyms": model.metrics[n].get("synonyms"),
                }
                for n in names
            ]
            print(json.dumps(payload, indent=2))
        else:
            for n in names:
                print(n)
        return 0

    if args.command == "ask" or args.question_positional:
        question = getattr(args, "question", None) or args.question_positional
        if not question:
            parser.error("question is required")
        model_path = getattr(args, "model", str(DEFAULT_MODEL_PATH))
        try:
            result = ask(
                question,
                model_path=model_path,
                dialect=getattr(args, "dialect", "athena"),
                execute=getattr(args, "execute", False),
            )
        except Exception as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        _print_ask(result, as_json=getattr(args, "as_json", False))
        return 0

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
