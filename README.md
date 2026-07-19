# NBA Stats: API → DuckDB → dbt

Raw NBA data from the `stats.nba.com` API is loaded into a three-layer **DuckDB** warehouse (with optional **AWS S3**), then transformed in **dbt**. No pre-aggregated marts are stored in load; standings and per-game stats are built in dbt from raw game logs.

## Architecture

- **Load / bronze**: Python pulls 16 raw NBA datasets into `bronze.duckdb` under the `nba` schema, then uploads Parquet data and all three DuckDB files to S3.
- **Transform / silver**: dbt builds staging and intermediate models in `silver.duckdb`.
- **Marts / gold**: dbt builds standings, per-game stats, and dimensions in `gold.duckdb`.

## Setup

### 1. Python (API client + load)

```bash
pip install -r requirements.txt
```

### 2. Load raw data into DuckDB

From the project root:

```bash
# Default: season 2026 (2025-26), writes to bronze.duckdb
python -m load.nba --season 2026

# Load one dataset
python -m load.nba --season 2026 --dataset team_game_logs

# Custom directory containing bronze/silver/gold.duckdb
python -m load.nba --season 2026 --db path/to/data/

# S3 defaults to nba-talk-to-data in us-west-2. Override if needed:
export NBA_S3_BUCKET=another-bucket
export NBA_S3_REGION=us-east-1
python -m load.nba --season 2026
```

Backfill a season range (inclusive):

```bash
# Example: 1997 through 2026
python -m load.nba --start-season 1997 --end-season 2026 --season-type "Regular Season"
```

Backfill behavior is season-idempotent: rerunning the same season range overwrites that season's rows and keeps other seasons intact.

Load writes 16 raw tables under the `nba` schema, including team/player game logs,
rosters, schedules, box scores, play-by-play, shot charts, lineups, player info,
draft history, and playoff-series reference data. Use `python -m load.nba --help`
to list load options.

### 3. Transform (dbt)

Install dbt with the DuckDB adapter:

```bash
pip install dbt-duckdb
```

Run dbt from the project root with the profile in the `transform` folder:

```bash
cd /path/to/nba-stats
DBT_PROFILES_DIR=transform dbt deps
DBT_PROFILES_DIR=transform dbt build --project-dir transform
```

The profile connects to `gold.duckdb` and attaches `bronze.duckdb` and
`silver.duckdb`. Run commands from the project root so these relative paths
resolve consistently.

**Models:**

- **Staging**: `stg_games`, `stg_player_totals`, `stg_roster` – cleanup and column alignment from raw API tables.
- **Marts**:
  - **fact_standings** – conference standings (W, L, W/L%, GB) derived from `team_game_logs` only.
  - **fact_player_per_game** – per-game stats (PPG, RPG, APG, …) derived from `player_game_logs`.

### 4. Querying DuckDB

```bash
duckdb gold.duckdb
```

```sql
ATTACH 'bronze.duckdb' AS bronze (READ_ONLY);
ATTACH 'silver.duckdb' AS silver (READ_ONLY);

SELECT * FROM bronze.nba.team_game_logs LIMIT 5;
SELECT * FROM main_marts.fact_standings ORDER BY conference, conf_rank;
SELECT * FROM main_marts.fact_player_per_game
WHERE season = '2026'
ORDER BY pts DESC
LIMIT 10;
```

### 5. Talk to your data (ChatGPT + MCP)

An MCP server lets you query the warehouse from **ChatGPT** via natural language. See [docs/talk-to-your-data.md](docs/talk-to-your-data.md) for:

- Installing MCP deps (`requirements-mcp.txt`), running the server (`python -m mcp_server`), and optional `DUCKDB_PATH`.
- Exposing the server with ngrok and registering it as a ChatGPT Connector.

## Saving data in AWS

After each successful NBA load, the pipeline uses your AWS profile or EC2 IAM role
to overwrite:

- `s3://nba-talk-to-data/parquet/nba/*.parquet`
- `s3://nba-talk-to-data/parquet/ncaa/*.parquet` when NCAA tables exist
- `s3://nba-talk-to-data/duckdb/bronze.duckdb`
- `s3://nba-talk-to-data/duckdb/silver.duckdb`
- `s3://nba-talk-to-data/duckdb/gold.duckdb`

The AWS CLI must be installed because it uploads the DuckDB database files.
Override the defaults with `NBA_S3_BUCKET`, `NBA_S3_REGION`,
`NBA_S3_PREFIX`, and `NBA_S3_DUCKDB_PREFIX`, or their corresponding CLI flags.

## Project layout

```
nba-stats/
├── main.py                  # optional playground for API calls
├── load/
│   ├── nba/                 # NBA API client, fetchers, models, and CLI
│   ├── load_warehouse.py    # Backward-compatible alias for `python -m load.nba`
│   └── modules/
│       ├── aws.py           # S3 export (Parquet and DuckDB files)
│       ├── utils.py         # to_snake_case, normalize_columns, season_to_label, resolve_seasons
│       └── warehouse.py     # Bronze DuckDB initialization and season upserts
├── transform/
│   ├── dbt_project.yml
│   ├── profiles.yml        # DuckDB path; use DBT_PROFILES_DIR=transform
│   ├── packages.yml
│   └── models/
│       ├── sources.yml     # bronze.nba source tables
│       ├── staging/
│       ├── intermediate/
│       └── marts/
├── mcp_server/             # MCP server for ChatGPT (talk to your data)
├── docs/talk-to-your-data.md
├── bronze.duckdb           # Raw NBA and NCAA source data
├── silver.duckdb           # dbt staging and intermediate models
├── gold.duckdb             # dbt marts
├── requirements.txt
└── requirements-mcp.txt   # FastMCP for MCP server
```

## Notes

- Load uses conservative headers + backoff for API requests to `stats.nba.com`.
- Raw data only: standings and per-game views are built in dbt from raw logs.
- Close DuckDB clients (e.g., DBeaver) before load writes to the same `.duckdb` file, or write to a different `--db` path.
