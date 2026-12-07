"""Minimal MCP-style tool server over JSON-RPC stdio.

Exposes ``list_metrics`` and ``ask`` without requiring the official ``mcp``
Python package (optional). Wire into Cursor MCP with the config in README.md.

Protocol (newline-delimited JSON-RPC 2.0 on stdin/stdout):

Request:
  {"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}
  {"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ask","arguments":{...}}}

Response:
  {"jsonrpc":"2.0","id":1,"result":{"tools":[...]}}
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from nl.ask import ask
from nl.model import DEFAULT_MODEL_PATH, load_model

TOOLS = [
    {
        "name": "list_metrics",
        "description": "List governed Ossie metrics available for NL asks.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "model": {
                    "type": "string",
                    "description": f"Path to Ossie YAML (default: {DEFAULT_MODEL_PATH})",
                }
            },
        },
    },
    {
        "name": "ask",
        "description": (
            "Resolve a natural-language analytics question to governed metrics, "
            "group_by, filters, and compiled SQL. Never generates free-form bronze SQL."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "question": {"type": "string", "description": "Natural-language question"},
                "model": {
                    "type": "string",
                    "description": f"Path to Ossie YAML (default: {DEFAULT_MODEL_PATH})",
                },
                "dialect": {
                    "type": "string",
                    "enum": ["athena", "duckdb"],
                    "default": "athena",
                },
                "execute": {
                    "type": "boolean",
                    "default": False,
                    "description": "Attempt execution via Phase 2 runtime when available",
                },
            },
            "required": ["question"],
        },
    },
]


def _tool_list_metrics(arguments: dict[str, Any]) -> dict[str, Any]:
    model_path = arguments.get("model") or str(DEFAULT_MODEL_PATH)
    model = load_model(model_path)
    return {
        "metrics": [
            {
                "name": name,
                "description": model.metrics[name].get("description"),
                "synonyms": model.metrics[name].get("synonyms"),
            }
            for name in model.list_metric_names()
        ],
        "dimensions": model.list_dimension_names(),
        "model": model.name,
        "model_path": str(model.path),
    }


def _tool_ask(arguments: dict[str, Any]) -> dict[str, Any]:
    question = arguments.get("question")
    if not question:
        raise ValueError("'question' is required")
    result = ask(
        str(question),
        model_path=arguments.get("model") or str(DEFAULT_MODEL_PATH),
        dialect=str(arguments.get("dialect") or "athena"),
        execute=bool(arguments.get("execute") or False),
    )
    return result.to_dict()


def _dispatch(method: str, params: dict[str, Any] | None) -> Any:
    params = params or {}
    if method in {"initialize", "notifications/initialized"}:
        return {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "nba-stats-nl", "version": "0.1.0"},
        }
    if method == "tools/list":
        return {"tools": TOOLS}
    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if name == "list_metrics":
            return {"content": [{"type": "text", "text": json.dumps(_tool_list_metrics(arguments), indent=2)}]}
        if name == "ask":
            return {"content": [{"type": "text", "text": json.dumps(_tool_ask(arguments), indent=2)}]}
        raise ValueError(f"Unknown tool: {name}")
    if method == "ping":
        return {}
    raise ValueError(f"Unknown method: {method}")


def _handle_message(msg: dict[str, Any]) -> dict[str, Any] | None:
    if "method" not in msg:
        return {
            "jsonrpc": "2.0",
            "id": msg.get("id"),
            "error": {"code": -32600, "message": "Invalid Request"},
        }
    # Notifications have no id and expect no response.
    is_notification = "id" not in msg
    try:
        result = _dispatch(str(msg["method"]), msg.get("params"))
    except Exception as exc:
        if is_notification:
            return None
        return {
            "jsonrpc": "2.0",
            "id": msg.get("id"),
            "error": {"code": -32000, "message": str(exc)},
        }
    if is_notification:
        return None
    return {"jsonrpc": "2.0", "id": msg.get("id"), "result": result}


def serve_stdio() -> int:
    """Read newline-delimited JSON-RPC from stdin; write responses to stdout."""
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as exc:
            err = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"Parse error: {exc}"},
            }
            print(json.dumps(err), flush=True)
            continue
        response = _handle_message(msg)
        if response is not None:
            print(json.dumps(response), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NL analytics MCP-style stdio server")
    parser.add_argument(
        "--transport",
        choices=("stdio",),
        default="stdio",
        help="Only stdio JSON-RPC is implemented in this stub",
    )
    parser.parse_args(argv)
    return serve_stdio()


if __name__ == "__main__":
    raise SystemExit(main())
