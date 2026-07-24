# NBA Stats: API → Iceberg (S3 + Glue) → dbt

Raw NBA data from the `stats.nba.com` API is written as **Apache Iceberg** tables
on **AWS S3**, registered in the **AWS Glue** catalog, then transformed with
**dbt** (DuckDB as an in-memory compute engine). There is no local `.duckdb`
warehouse file.

## Architecture

- **Load / bronze**: Python pulls NBA (and optionally NCAA) datasets and upserts
  them into Iceberg tables under Glue databases `nba` / `ncaa`.
- **Transform (dbt)**: Staging and intermediate models are ephemeral in-memory
  DuckDB views over Iceberg sources. Marts are published back to Iceberg under
  Glue database `nba_marts`.

```
stats.nba.com  →  load.nba  →  s3://…/iceberg/nba/*   (Glue: nba)
                                      ↓
                              dbt (DuckDB :memory:)
                                      ↓
                              s3://…/iceberg/nba_marts/*  (Glue: nba_marts)
```

## Setup

### 1. Python

```bash
pip install -r requirements.txt
```

AWS credentials must be available via the standard chain (profile or instance role).
IAM needs S3 read/write on the warehouse prefix and Glue table read/write for
databases `nba`, `ncaa`, and `nba_marts`.

### 2. Load raw data into Iceberg

```bash
# Default: season 2026 (2025-26) → Glue database nba
python -m load.nba --season 2026

# Load one dataset
python -m load.nba --season 2026 --dataset team_game_logs

# Override bucket / region if needed
export NBA_S3_BUCKET=another-bucket
export NBA_S3_REGION=us-east-1
python -m load.nba --season 2026
```

Backfill a season range (inclusive):

```bash
python -m load.nba --start-season 1997 --end-season 2026 --season-type "Regular Season"
```

Backfill is season-idempotent: reloading the same season overwrites that season's
rows and keeps other seasons intact.

### 3. Transform (dbt)

```bash
pip install dbt-duckdb
cd /path/to/nba-stats
DBT_PROFILES_DIR=transform dbt deps
DBT_PROFILES_DIR=transform dbt build --project-dir transform
```

Run from the project root so `module_paths: ['.']` can import `load.modules.dbt_iceberg`.

**Models:**

- **Staging**: cleanup and column alignment from Iceberg sources.
- **Marts** (Iceberg tables in `nba_marts`):
  - **fact_standings** – conference standings from `team_game_logs`
  - **fact_player_per_game** – per-game averages from `player_game_logs`
  - **fact_playbyplay**, **fact_player_shots**, **dim_*** – other curated tables

### 4. Query Iceberg tables

#### DuckDB CLI

```bash
duckdb -init docs/iceberg_duckdb_init.sql
```

```sql
SELECT team_abbreviation, sum(pts) AS pts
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

#### Athena

```sql
SELECT team, conf_rank, wins, losses, gb
FROM nba_marts.fact_standings
WHERE conference = 'East'
ORDER BY conf_rank;
```

Athena needs a query results location on the workgroup (once):

```bash
aws athena update-work-group --work-group primary --region us-west-2 \
  --configuration-updates 'ResultConfigurationUpdates={OutputLocation=s3://nba-talk-to-data/athena-results/}'
```

#### Time travel

```sql
-- Athena
SELECT count(*) FROM nba.team_game_logs FOR TIMESTAMP AS OF (current_timestamp - interval '1' day);
SELECT committed_at, snapshot_id, operation FROM "nba"."team_game_logs$snapshots" ORDER BY committed_at;

-- DuckDB
SELECT count(*) FROM glue_cat.nba.team_game_logs AT (TIMESTAMP => now() - interval 1 day);
SELECT * FROM iceberg_snapshots('glue_cat.nba.team_game_logs');
```

Always filter on `season` (and `season_type` when present) so Iceberg can prune partitions.

## S3 layout

```
s3://nba-talk-to-data/
  iceberg/
    nba/<table>/…           # bronze raw tables (Glue database nba)
    ncaa/<table>/…          # NCAA bronze (Glue database ncaa)
    nba_marts/<table>/…     # dbt marts (Glue database nba_marts)
  _dbt_scratch/             # disposable Parquet from dbt external materialization
  athena-results/           # optional Athena query results
```

Override with `NBA_S3_BUCKET`, `NBA_S3_REGION`, `NBA_S3_ICEBERG_PREFIX`.

dbt writes scratch Parquet under `_dbt_scratch/` before the plugin publishes to
Iceberg; that prefix is disposable and safe to lifecycle-expire.

## Project layout

```
nba-stats/
├── main.py                  # optional playground for API calls
├── load/
│   ├── nba/                 # NBA API client, fetchers, models, and CLI
│   ├── ncaa/                # NCAA load CLI
│   ├── load_warehouse.py    # Backward-compatible alias for `python -m load.nba`
│   └── modules/
│       ├── iceberg.py       # Glue catalog, upserts, DuckDB attach helpers
│       ├── dbt_iceberg.py   # dbt-duckdb plugin: materialize models as Iceberg
│       ├── utils.py         # to_snake_case, normalize_columns, resolve_seasons
│       └── warehouse.py     # Iceberg warehouse open + season upserts
├── transform/
│   ├── dbt_project.yml
│   ├── profiles.yml         # in-memory DuckDB + Glue Iceberg attach
│   ├── packages.yml
│   └── models/
│       ├── sources.yml      # glue_cat.nba source tables
│       ├── staging/
│       ├── intermediate/
│       └── marts/
├── docs/
│   └── iceberg_duckdb_init.sql
└── requirements.txt
```

## Notes

- Load uses conservative headers + backoff for API requests to `stats.nba.com`.
- Raw data only at load time: standings and per-game views are built in dbt.
- DuckDB remains a dependency for dbt compute and ad-hoc SQL; it never persists a warehouse file.
