# NBA Ossie semantic model (Phase 1)

Apache [Ossie](https://github.com/apache/ossie) (formerly OSI) YAML for NBA **gold**
Iceberg tables in AWS Glue (`AwsDataCatalog`). This folder defines datasets,
relationships, and metrics only — no runtime engine, dbt Charts, or NL agent.

| File | Purpose |
|------|---------|
| [`nba_core.yaml`](nba_core.yaml) | Ossie semantic model (`version: 0.3.0.dev0`) |
| [`golden_questions.yaml`](golden_questions.yaml) | NL fixtures (metrics / dims / filters) |
| [`validate_model.py`](validate_model.py) | Structural YAML checks |

## Covered gold tables

| Dataset | Glue source |
|---------|-------------|
| `fact_standings` | `AwsDataCatalog.gold_standings.fact_standings` |
| `fact_player_per_game` | `AwsDataCatalog.gold_players.fact_player_per_game` |
| `dim_players` | `AwsDataCatalog.gold_players.dim_players` |
| `dim_teams` | `AwsDataCatalog.gold_games.dim_teams` |
| `fact_player_shots` | `AwsDataCatalog.gold_players.fact_player_shots` |

Team joins use **abbreviation**: `fact_standings.team` /
`fact_player_per_game.team` / `fact_player_shots.team` →
`dim_teams.team_abbreviation`. Player joins use `player_id` (and `season` where
the grain is player-season).

## Validate

Requires PyYAML (`pip install pyyaml`).

```bash
# From repo root
python semantics/validate_model.py

# Or pass an explicit model path
python semantics/validate_model.py semantics/nba_core.yaml
```

The script exits `0` on success and non-zero on failure. It checks required root
keys (`version`, `name`, `datasets`, `metrics`), dataset shape (`name`, `source`,
`fields`), and metric `expression.sql`. Optionally, if
`OSSIE_SCHEMA_PATH` points at a local Ossie JSON Schema file, it validates
against that schema (no network download by default).

```bash
# Optional local schema check (download once yourself from apache/ossie)
export OSSIE_SCHEMA_PATH=/path/to/ossie-schema.json
python semantics/validate_model.py
```

## Root metrics

| Metric | Intent |
|--------|--------|
| `wins` / `losses` / `win_pct` | Team standings |
| `points_per_game` / `rebounds_per_game` / `assists_per_game` | Player averages |
| `field_goal_pct` / `three_point_pct` | Shooting percentages |
| `shot_makes` / `shot_attempts` | Play-by-play shot events |

## Golden questions (NL → intended metrics/dims)

1. **Eastern Conference standings** → `wins`, `losses`, `win_pct`; group by team /
   conference / `conf_rank` / `team_name`; filter `conference = East`.
2. **Top scorers this season** → `points_per_game`; group by player / team /
   season; filter `season = 2026`.
3. **Lakers record** → `wins`, `losses`, `win_pct`; group by team / `team_name`;
   filter `team_abbreviation = LAL`.
4. **Guards APG / RPG** → `assists_per_game`, `rebounds_per_game`; group by
   position / season; filter position contains `G`, `season = 2026`.
5. **Best team FG%** → `field_goal_pct`; group by team / `team_name`.
6. **Three-point leaders** → `three_point_pct`; group by player / team / season;
   filter `g >= 20`.
7. **Made shots and attempts** → `shot_makes`, `shot_attempts`; group by player /
   team / season; filter `season_type = Regular Season`.

See [`golden_questions.yaml`](golden_questions.yaml) for structured fixtures.

## Spec reference

- Ossie repo: https://github.com/apache/ossie
- Example model: `examples/tpcds_semantic_model.yaml` in that repo
