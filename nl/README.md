# Natural-language analytics (`nl`)

Thin NL entrypoint that maps questions to **governed Ossie metrics only** — never free-form SQL against `bronze_*`.

```
question
   ↓
nl.resolve  →  MetricQuery {metrics, group_by, filters}
   ↓
runtime.compile  (Phase 2)  —or—  nl.sql_fallback
   ↓
optional runtime.execute  (Phase 2)
   ↓
AskResult {metrics, group_by, filters, sql, rows?}
```

## How this composes

| Phase | Owns | Role for NL |
|-------|------|-------------|
| **1** `semantics/nba_core.yaml` | Datasets, metrics, `ai_context.synonyms` | Synonym source for resolution |
| **2** `runtime/` | `compile_query` / `execute_sql` | Preferred compiler + optional execution |
| **3** dbt Charts | Fixed boards under `transform/charts/` | Downstream BI; not owned here |
| **4** `nl/` (this package) | Ask CLI + MCP tools | Selects metrics only; returns SQL + metadata |

Phase 4 does **not** ship a duplicate Ossie model or a second runtime. If `from runtime.compile import compile_query` fails, `nl.sql_fallback` builds demo SELECT/AGG SQL from metric `expression.sql` and dataset `source` values declared in the YAML (still gold-only).

## Install

```bash
pip install -r requirements.txt   # includes PyYAML
# optional for local tests
pip install pytest
```

## CLI

```bash
# Shorthand
python -m nl "What are Eastern Conference standings?" --model semantics/nba_core.yaml

# Explicit ask
python -m nl ask --question "Who are the PPG leaders?" --model semantics/nba_core.yaml

# List metrics
python -m nl list-metrics --model nl/fixtures/mini_model.yaml --json
```

During development / CI without Phase 1 merged, point `--model` at `nl/fixtures/mini_model.yaml`.

Optional LLM hook: set `NL_LLM_PROVIDER` (e.g. `openai`). v1 keeps heuristic matching as the default and does **not** require API keys in CI; the hook is a no-op until a provider is implemented.

## MCP-style tool server

`nl/mcp_server.py` is a **JSON-RPC 2.0 stdio stub** exposing:

- `list_metrics` — metrics + dimensions from the Ossie YAML
- `ask` — resolve + compile (same as CLI)

```bash
python -m nl.mcp_server
# then send newline-delimited JSON-RPC on stdin, e.g.:
# {"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}
```

### Cursor MCP wiring

Add to Cursor MCP settings (adjust the Python path):

```json
{
  "mcpServers": {
    "nba-stats-nl": {
      "command": "python",
      "args": ["-m", "nl.mcp_server"],
      "cwd": "/absolute/path/to/nba-stats"
    }
  }
}
```

If you later install the official [`mcp`](https://pypi.org/project/mcp/) SDK, wrap the same `list_metrics` / `ask` handlers; the tool contracts above stay stable.

## Fixtures & tests

```bash
pytest nl/tests -q
```

- `nl/fixtures/mini_model.yaml` — Ossie-like YAML for unit tests
- `nl/fixtures/sample_asks.json` — 5 golden questions aligned with Phase 1 themes (standings, PPG, win%, APG, 3P%)

## Generating / refreshing a dbt Charts board (note only)

After a successful ask, a follow-up (Phase 3 / future) can turn `AskResult.sql` or the resolved `MetricQuery` into a board YAML under `transform/charts/` (e.g. standings or PPG leaders). Keep KPI definitions in Ossie; boards should consume the compiled metric query or gold columns that already match those KPIs — do not redefine `win_pct` / `ppg` as ad-hoc SQL in the board.
