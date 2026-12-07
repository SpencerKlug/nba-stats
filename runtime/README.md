# Ossie metric runtime (Phase 2)

Loads an [Apache Ossie](https://github.com/apache/ossie) semantic model YAML, lists
metrics/dimensions, compiles metric queries to **Athena** or **DuckDB** SQL, and
optionally executes when credentials / engines are available.

Phase 1 owns the full NBA model at `semantics/nba_core.yaml`. This package does
not invent that model; point `--model` at it once it lands, or use the tiny
fixture under `runtime/fixtures/` for local tests.

## Setup

```bash
pip install -r requirements.txt
# dosi-engine requires Python 3.12+ and is the preferred compiler.
# PyYAML is required for model/config loading.
```

Default model path: `semantics/nba_core.yaml` (may be absent on branches that
only ship Phase 2). Always pass `--model` when using the fixture or another path.

## CLI

```bash
# List metrics / dimensions / datasets
python -m runtime metrics --model runtime/fixtures/minimal_model.yaml

# Compile (DuckDB dialect)
python -m runtime compile --model runtime/fixtures/minimal_model.yaml \
  --metric total_points \
  --group-by player_games.player_name \
  --filter player_games.season=2026 \
  --dialect duckdb --sql-only

# Compile (Athena dialect) with JSON query
python -m runtime compile --model runtime/fixtures/minimal_model.yaml \
  --dialect athena --pretty \
  --query '{"metrics":["total_points"],"group_by":[{"field":"player_games.team_abbreviation"}],"filters":[{"field":"player_games.season","op":"=","value":"2026"}]}'

# Execute (DuckDB + Glue Iceberg attach when AWS creds work)
python -m runtime execute --model runtime/fixtures/minimal_model.yaml \
  --metric total_points --group-by player_games.player_name \
  --dialect duckdb --config runtime/config.example.yml

# Execute (Athena — needs boto3 or awswrangler + filled config)
python -m runtime execute --model semantics/nba_core.yaml \
  --metric total_points --dialect athena --config runtime/config.yml
```

Query shape accepted by the runtime:

```json
{
  "metrics": ["total_points"],
  "group_by": [{"field": "player_games.player_name"}],
  "filters": [{"field": "player_games.season", "op": "=", "value": "2026"}],
  "where_sql": "player_games.season = '2026'"
}
```

`filters` are convenience equality / comparison predicates rewritten into
`where_sql` before compilation. Native Dosi keys (`where_sql`, `context_filter`,
`time_range`, `order_by`, `limit`) are passed through when using `dosi-engine`.

## Compiler

1. **Preferred:** [`dosi-engine`](https://pypi.org/project/dosi-engine/) —
   full Ossie planning for `athena` and `duckdb` dialects.
2. **Fallback:** thin hand-rolled compiler in `runtime/compile.py` when
   `dosi-engine` is not installed.

### Fallback limitations

- Best for single-dataset aggregate metrics (`SUM`, `COUNT`, …).
- Multi-dataset metrics need `relationships` and only get simple `INNER JOIN`s.
- No window / ratio / LOD planning beyond whatever SQL you embed in the metric.
- Structured `filters` become one `WHERE` clause (no automatic `HAVING`).
- Athena vs DuckDB SQL is largely identical in the fallback path.

## Golden compile examples (fixture)

Model: `runtime/fixtures/minimal_model.yaml`

**Query**

```json
{
  "metrics": ["total_points"],
  "group_by": [{"field": "player_games.player_name"}],
  "filters": [{"field": "player_games.season", "op": "=", "value": "2026"}]
}
```

**Expected SQL pieces (both dialects)**

- `FROM gold_players.fact_player_per_game AS player_games`
- `SUM(player_games.pts) AS total_points`
- `player_games.player_name`
- `player_games.season = '2026'`

Example (dosi-engine, duckdb/athena):

```sql
SELECT
  player_games.player_name AS player_name,
  SUM(player_games.pts) AS total_points
FROM gold_players.fact_player_per_game AS player_games
WHERE
  player_games.season = '2026'
GROUP BY
  player_games.player_name
```

## Execution notes

| Dialect | Behavior |
|---------|----------|
| **duckdb** | Uses `load.modules.iceberg.connect_duckdb()` when possible (Glue Iceberg). Without AWS access, returns a clear attach error rather than fake rows. Model `source` values like `gold_players.fact_player_per_game` match Athena; DuckDB Iceberg queries typically need a catalog alias (`glue_cat.gold_players.fact_player_per_game`) — Phase 1 models should declare dialect-appropriate sources, or rewrite sources for DuckDB. |
| **athena** | Prefers `awswrangler` if installed; else `boto3` start/get query APIs. Without either library or credentials, returns a **stub** payload documenting what is missing (see `runtime/config.example.yml`). |

Copy `runtime/config.example.yml` → `runtime/config.yml` and set `database`,
`output_location`, and AWS credentials before Athena execute.

## Tests

```bash
pytest runtime/tests/test_compile.py -q
```

## Layout

```
runtime/
  __init__.py
  __main__.py
  cli.py
  model.py          # load / validate Ossie YAML
  compile.py        # dosi-engine + fallback compiler
  execute.py        # DuckDB / Athena runners
  config.example.yml
  fixtures/minimal_model.yaml
  tests/test_compile.py
  README.md
```
