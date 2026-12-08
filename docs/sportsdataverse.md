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

- **Load SportsDataverse → Iceberg** — bronze `sdv_*` for NBA + MBB (`0 15 * * *`)
- **dbt silver/gold** — rebuilds marts from `sdv_*` (`0 17 * * *`), excluding play-by-play

See [auto_load.md](auto_load.md).

## Historical backfill

```bash
./scripts/backfill_sportsdataverse.sh
```

Covers ESPN core tables from ~2002 and NBA stats game-log Parquet from ~1997 through the current season.

## Upstream docs

- Python: https://py.sportsdataverse.org/
- Releases: https://github.com/sportsdataverse/sportsdataverse-data
