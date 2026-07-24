# NBA Stats: API → DuckDB → dbt

Raw NBA data from the `stats.nba.com` API is loaded into a three-layer **DuckDB** warehouse (with optional **AWS S3**), then transformed in **dbt**. No pre-aggregated marts are stored in load; standings and per-game stats are built in dbt from raw game logs.

## Architecture

- **Load / bronze**: Python pulls 16 raw NBA datasets into `bronze.duckdb` under the `nba` schema, then uploads Parquet data and DuckDB files to S3, optionally publishing Iceberg tables to the AWS Glue catalog (`--iceberg`).
- **Transform (dbt)**: dbt builds `staging`, `intermediate`, and `marts` schemas in the same `bronze.duckdb` file.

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

The profile connects to `bronze.duckdb`. Run commands from the project root so
the relative path resolves consistently.

**Models:**

- **Staging**: `stg_games`, `stg_player_totals`, `stg_roster` – cleanup and column alignment from raw API tables.
- **Marts**:
  - **fact_standings** – conference standings (W, L, W/L%, GB) derived from `team_game_logs` only.
  - **fact_player_per_game** – per-game stats (PPG, RPG, APG, …) derived from `player_game_logs`.

### 4. Querying DuckDB

```bash
duckdb bronze.duckdb
```

```sql
SELECT * FROM nba.team_game_logs LIMIT 5;
SELECT * FROM main_marts.fact_standings ORDER BY conference, conf_rank;
SELECT * FROM main_marts.fact_playbyplay
WHERE game_id = '0022501198'
ORDER BY action_number
LIMIT 20;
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

## Apache Iceberg tables (S3 + Glue)

Pass `--iceberg` to also publish each loaded season as an Iceberg table in the
AWS Glue catalog. Unlike the flat Parquet export, which rewrites a whole file per
table, Iceberg gives per-season ACID overwrites, snapshot history (time travel),
and schema evolution, and it can be read by Athena, DuckDB, and Spark.

```bash
# Load a season and publish it to Iceberg
python -m load.nba --season 2026 --iceberg

# Or publish from the existing bronze DuckDB without re-fetching the API
python -c "
from load.modules import iceberg
iceberg.publish_bronze('bronze.duckdb', 'nba-talk-to-data', schemas=('nba',))
"
```

- **Catalog**: AWS Glue database `nba` (one Glue database per bronze schema)
- **Warehouse root**: `s3://nba-talk-to-data/iceberg/nba/<table>/`
- **Partitioning**: identity on `season`, plus `season_type` when the table has it,
  which matches the grain each load overwrites
- Override the prefix with `NBA_S3_ICEBERG_PREFIX` or `--s3-iceberg-prefix`

Writes mirror `warehouse.upsert_bronze_table`, so reloading a season replaces only
that season's rows and leaves other seasons intact.

IAM needs `s3:GetObject/PutObject/DeleteObject/ListBucket` on the warehouse prefix
plus Glue table read/write in database `nba`.

### Querying the Iceberg tables

#### DuckDB CLI

The init file attaches the Glue catalog, so tables are addressable as
`glue_cat.<schema>.<table>` with no local `.duckdb` file:

```bash
duckdb -init docs/iceberg_duckdb_init.sql
```

```sql
SELECT team_abbreviation, sum(pts) AS pts, sum(fg3m) AS threes
FROM glue_cat.nba.team_game_logs
WHERE season = '2026' AND season_type = 'Regular Season'
GROUP BY 1 ORDER BY pts DESC LIMIT 5;
```

#### DuckDB from Python

```python
from load.modules import iceberg

con = iceberg.connect_duckdb()
con.sql("""
    SELECT player_name, round(avg(pts), 1) AS ppg
    FROM glue_cat.nba.player_game_logs
    WHERE season = '2026' AND season_type = 'Regular Season'
    GROUP BY 1 HAVING count(*) >= 40
    ORDER BY ppg DESC LIMIT 10
""").show()
```

Use `iceberg.attach_duckdb(con)` to attach the catalog to a connection you already
have (for example one that also holds local `.duckdb` tables, letting you join
S3 Iceberg data against local dbt marts).

#### Athena

Iceberg tables need no `CREATE EXTERNAL TABLE`; the Glue entries are enough:

```sql
SELECT player_name, round(avg(pts), 1) AS ppg
FROM nba.player_game_logs
WHERE season = '2026' AND season_type = 'Regular Season'
GROUP BY 1 HAVING count(*) >= 40
ORDER BY ppg DESC LIMIT 10;
```

Athena needs a query results location once per workgroup:

```bash
aws athena update-work-group --work-group primary --region us-west-2 \
  --configuration-updates 'ResultConfigurationUpdates={OutputLocation=s3://nba-talk-to-data/athena-results/}'
```

#### Time travel and history

Every load adds snapshots, so you can read the table as of a past state. Filtering
on `season` (and `season_type`) prunes whole partitions and is the cheapest filter.

```sql
-- Athena
SELECT count(*) FROM nba.team_game_logs FOR TIMESTAMP AS OF (current_timestamp - interval '1' day);
SELECT count(*) FROM nba.team_game_logs FOR VERSION AS OF 9160566991615311605;
SELECT committed_at, snapshot_id, operation FROM "nba"."team_game_logs$snapshots" ORDER BY committed_at;
SELECT record_count, file_count FROM "nba"."team_game_logs$partitions";
```

```sql
-- DuckDB
SELECT count(*) FROM glue_cat.nba.team_game_logs AT (TIMESTAMP => now() - interval 1 day);
SELECT count(*) FROM glue_cat.nba.team_game_logs AT (VERSION => 9160566991615311605);
SELECT * FROM iceberg_snapshots('glue_cat.nba.team_game_logs');
```

## Project layout

```
nba-stats/
├── main.py                  # optional playground for API calls
├── load/
│   ├── nba/                 # NBA API client, fetchers, models, and CLI
│   ├── load_warehouse.py    # Backward-compatible alias for `python -m load.nba`
│   └── modules/
│       ├── aws.py           # S3 export (Parquet and DuckDB files)
│       ├── iceberg.py       # Iceberg tables on S3 via the AWS Glue catalog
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
├── docs/
│   ├── talk-to-your-data.md
│   └── iceberg_duckdb_init.sql  # duckdb -init: attach Glue Iceberg catalog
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
