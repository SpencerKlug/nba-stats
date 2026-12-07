#!/usr/bin/env bash
# Backfill SportsDataverse NBA + MBB core tables into Iceberg as far as releases go.
# ESPN loaders: ~2002-present. stats.nba.com Parquet mirrors: ~1997-present (NBA only).
set -euo pipefail
cd "$(dirname "$0")/.."

NBA_START="${NBA_START:-2002}"
NBA_STATS_START="${NBA_STATS_START:-1997}"
MBB_START="${MBB_START:-2002}"

PY=python3
if [ -x venv/bin/python ]; then PY=venv/bin/python; fi

END="${END_OVERRIDE:-}"
if [ -z "$END" ]; then
  END="$($PY -c 'from load.modules.utils import current_nba_season; print(current_nba_season())')"
fi

echo "Backfill end season: $END"
echo "NBA ESPN core: ${NBA_START}-${END}"
echo "NBA stats logs: ${NBA_STATS_START}-${END}"
echo "MBB ESPN core: ${MBB_START}-${END}"

run_load() {
  local league="$1"
  local start="$2"
  shift 2
  local args=(--league "$league" --start-season "$start" --end-season "$END")
  for d in "$@"; do
    args+=(--dataset "$d")
  done
  echo "=== ${args[*]} ==="
  "$PY" -m load.sportsdataverse "${args[@]}"
}

run_load nba "$NBA_START" \
  schedule player_boxscore team_boxscore standings rosters

run_load nba "$NBA_STATS_START" \
  stats_player_game_logs stats_team_boxscores

run_load mbb "$MBB_START" \
  schedule player_boxscore team_boxscore standings rosters

echo "Backfill complete."
