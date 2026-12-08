# NBA Stats: API → Iceberg (S3 + Glue) → dbt

Raw NBA data from the `stats.nba.com` API is written as **Apache Iceberg** tables
on **AWS S3**, registered in the **AWS Glue** catalog, then transformed with
**dbt** (DuckDB as an in-memory compute engine). There is no local `.duckdb`
warehouse file.

## Architecture

![NBA Stats architecture](docs/images/architecture.jpg)

SportsDataverse (NBA + MBB) → GitHub Actions → Iceberg bronze (`sdv_*`) → dbt silver/gold → Ossie / Athena / NL ask / dbt Charts.

Medallion layers with schemas (sources in bronze, domains in silver/gold).

AWS Glue only supports **single-level** namespaces, so each layer+schema pair is one
Glue database named `{layer}_{schema}`:

| Layer | Schema meaning | Glue databases (examples) |
|-------|----------------|---------------------------|
| **bronze** | source system | `bronze_nba`, `bronze_ncaa` |
| **silver** | domain | `silver_games`, `silver_players`, `silver_playbyplay` |
| **gold** | domain | `gold_games`, `gold_players`, `gold_playbyplay`, `gold_standings` |

S3 stays hierarchical even though Glue databases are flat:

```
s3://nba-talk-to-data/iceberg/
  bronze/nba/<table>/
  bronze/ncaa/<table>/
  silver/games/<table>/
  gold/standings/<table>/
```

```
stats.nba.com  →  load.nba  →  bronze_nba.*
                                      ↓
                              dbt (DuckDB :memory:)
                                      ↓
                              silver_{domain}.*  →  gold_{domain}.*
```

### Automatic loads (cheap)

Daily **GitHub Actions** crons:
1. SportsDataverse NBA + MBB → Iceberg bronze (`sdv_*`) at ~7am PT
2. dbt silver/gold build at ~9am PT (excludes play-by-play)

No always-on servers. See [docs/auto_load.md](docs/auto_load.md). Historical backfill:
`./scripts/backfill_sportsdataverse.sh`.

### SportsDataverse (NBA + men's college)

Parquet releases that work from cloud IPs (unlike live `stats.nba.com`):

```bash
pip install --pre sportsdataverse
python -m load.sportsdataverse --league both --season 2026
```

See [docs/sportsdataverse.md](docs/sportsdataverse.md).

## Setup

### 1. Python

```bash
pip install -r requirements.txt
```

AWS credentials must be available via the standard chain (profile or instance role).
IAM needs S3 read/write on the warehouse prefix and Glue table read/write for the
`bronze_*`, `silver_*`, and `gold_*` databases.

### 2. Load raw data into Iceberg (bronze)

```bash
# Default: season 2026 (2025-26) → Glue database bronze_nba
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

### 3. Transform (dbt → silver + gold)

```bash
pip install dbt-duckdb
cd /path/to/nba-stats
DBT_PROFILES_DIR=transform dbt deps
DBT_PROFILES_DIR=transform dbt build --project-dir transform
```

Run from the project root so `module_paths: ['.']` can import `load.modules.dbt_iceberg`.

**Models:**

- **silver** (domains `games`, `players`, `playbyplay`): staging + intermediate cleanup
- **gold** (domains `games`, `players`, `playbyplay`, `standings`): curated marts
  - `gold_standings.fact_standings`
  - `gold_players.fact_player_per_game`
  - `gold_playbyplay.fact_playbyplay`, …

### 4. Query Iceberg tables

#### DuckDB CLI

```bash
duckdb -init docs/iceberg_duckdb_init.sql
```

```sql
SELECT team_abbreviation, sum(pts) AS pts
FROM glue_cat.bronze_nba.team_game_logs
WHERE season = '2026' AND season_type = 'Regular Season'
GROUP BY 1 ORDER BY pts DESC LIMIT 5;

SELECT * FROM glue_cat.gold_standings.fact_standings
WHERE conference = 'East' ORDER BY conf_rank;
```

#### DuckDB from Python

```python
from load.modules import iceberg

con = iceberg.connect_duckdb()
con.sql("""
    SELECT player_name, round(avg(pts), 1) AS ppg
    FROM glue_cat.bronze_nba.player_game_logs
    WHERE season = '2026' AND season_type = 'Regular Season'
    GROUP BY 1 HAVING count(*) >= 40
    ORDER BY ppg DESC LIMIT 10
""").show()
```

#### Athena

```sql
SELECT team, conf_rank, wins, losses, gb
FROM gold_standings.fact_standings
WHERE conference = 'East'
ORDER BY conf_rank;
```

Athena needs a query results location on the workgroup (once):

```bash
aws athena update-work-group --work-group primary --region us-west-2 \
  --configuration-updates 'ResultConfigurationUpdates={OutputLocation=s3://nba-talk-to-data/athena-results/}'
```

Always filter on `season` (and `season_type` when present) so Iceberg can prune partitions.

## Migrating from the old layout

If you still have Glue databases `nba` / `ncaa` / `nba_marts`:

```bash
python -m load.modules.migrate_medallion --drop-old
DBT_PROFILES_DIR=transform dbt build --project-dir transform
```

## S3 layout

```
s3://nba-talk-to-data/
  iceberg/
    bronze/{source}/{table}/
    silver/{domain}/{table}/
    gold/{domain}/{table}/
  _dbt_scratch/             # disposable Parquet from dbt external materialization
  athena-results/           # optional Athena query results
```

Override with `NBA_S3_BUCKET`, `NBA_S3_REGION`, `NBA_S3_ICEBERG_PREFIX`.

## Project layout

```
nba-stats/
├── load/
│   ├── nba/                 # NBA API client and CLI → bronze_nba
│   ├── ncaa/                # NCAA load CLI → bronze_ncaa
│   └── modules/
│       ├── iceberg.py       # Glue naming, upserts, DuckDB attach
│       ├── dbt_iceberg.py   # dbt plugin → silver_* / gold_*
│       ├── migrate_medallion.py
│       ├── utils.py
│       └── warehouse.py
├── transform/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── sources.yml      # glue_cat.bronze_nba
│       ├── silver/{games,players,playbyplay}/
│       └── gold/{games,players,playbyplay,standings}/
├── docs/iceberg_duckdb_init.sql
└── requirements.txt
```

## Notes

- Load uses conservative headers + backoff for API requests to `stats.nba.com`.
- DuckDB remains a dependency for dbt compute and ad-hoc SQL; it never persists a warehouse file.
