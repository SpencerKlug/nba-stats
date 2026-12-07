# dbt Charts (NBA warehouse)

Declarative boards over gold Iceberg models via the `nba_warehouse` dbt profile
(DuckDB in-memory + Glue Iceberg attach `glue_cat`).

## Install

DuckDB is built into dbt Charts. Athena is optional if you query through Athena
instead of the DuckDB profile:

```bash
# CLI (recommended)
uv tool install "dbt-charts"
# optional Athena extra
uv tool install "dbt-charts[athena]"

# or into a virtualenv
pip install "dbt-charts"
pip install "dbt-charts[athena]"
```

Confirm: `dct --version`

## Prerequisites

Boards use `{{ ref(...) }}`, so dbt Core 1.x must write a manifest under
`transform/target/` (dbt Fusion may reject the Iceberg plugin config keys):

```bash
cd transform
DBT_PROFILES_DIR=. dbt parse   # use dbt-duckdb / Core 1.x
```

AWS credentials (same chain as `profiles.yml`) are required for `dct serve` /
`--warehouse` validation against Glue Iceberg. Schema-only `dct validate` does
not need a live warehouse or a manifest (it warns if `ref()` cannot be checked).

## Validate

From `transform/`:

```bash
dct validate
dct validate charts/standings.yml charts/player_scoring.yml
# optional: DESCRIBE against DuckDB/Iceberg (needs AWS + data)
dct validate --warehouse
```

## Serve

```bash
cd transform
dct serve
```

Open the URL printed on startup. Boards:

| Board | Path |
| --- | --- |
| NBA Standings | `charts/standings.yml` |
| Player PPG Leaders | `charts/player_scoring.yml` |

## CI note

Run `dct validate` (no `--warehouse`) on PRs that touch `transform/charts/` or
`transform/dbt_charts.yml`. Keep `dbt parse` ahead of any warehouse-backed chart
job so `ref()` can resolve. Full Iceberg query checks are optional and need AWS
credentials plus built gold tables.
