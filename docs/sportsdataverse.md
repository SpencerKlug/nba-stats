# SportsDataverse → Iceberg

Load **NBA** and **men's college basketball (MBB)** from SportsDataverse
Parquet releases into Glue Iceberg bronze tables. No live `stats.nba.com`
calls — works from GitHub Actions and other cloud IPs.

## Install

```bash
pip install --pre "sportsdataverse"
# or: uv pip install --pre sportsdataverse
```

## Load

```bash
# Both leagues, current season
python -m load.sportsdataverse --league both

# One league / season
python -m load.sportsdataverse --league nba --season 2026
python -m load.sportsdataverse --league mbb --season 2026

# Subset of datasets
python -m load.sportsdataverse --league nba --dataset schedule --dataset player_boxscore

# List names
python -m load.sportsdataverse --list-datasets

# Fetch only (no Iceberg write)
python -m load.sportsdataverse --league nba --season 2026 --dataset schedule --dry-run
```

## Where data lands

| League | Glue database | Table prefix |
|--------|---------------|--------------|
| NBA (`--league nba`) | `bronze_nba` | `sdv_*` |
| MBB (`--league mbb`) | `bronze_ncaa` | `sdv_*` |

Examples: `bronze_nba.sdv_player_boxscore`, `bronze_ncaa.sdv_schedule`.

The `sdv_` prefix keeps these separate from existing `stats.nba.com` /
`stats.ncaa.org` bronze tables.

## Default datasets

**NBA:** schedule, player/team boxscore, standings, rosters, shots, pbp,
plus Parquet mirrors of stats.nba.com game logs / team boxscores.

**MBB:** schedule, player/team boxscore, standings, rosters, shots, pbp.

PBP/shots are large — start with schedule + boxscores if you want a quick smoke test.

## GitHub Actions (daily)

The workflow **Load SportsDataverse → Iceberg** runs this loader on a cron for NBA + MBB.
See [auto_load.md](auto_load.md). After merge to `main`, check **Actions** for green runs.

## Upstream docs

- Python: https://py.sportsdataverse.org/
- Releases: https://github.com/sportsdataverse/sportsdataverse-data
