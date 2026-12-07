#!/usr/bin/env bash
# Backfill SportsDataverse NBA + MBB core tables into Iceberg as far as releases go.
# Runs one season at a time so a single failure does not abort the whole history.
# ESPN loaders: ~2002-present. stats.nba.com Parquet mirrors: ~1997-present (NBA only).
set -uo pipefail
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

failures=0

run_season() {
  local league="$1"
  local season="$2"
  shift 2
  local args=(--league "$league" --season "$season")
  for d in "$@"; do
    args+=(--dataset "$d")
  done
  echo "=== ${args[*]} ==="
  if ! PYTHONUNBUFFERED=1 "$PY" -m load.sportsdataverse "${args[@]}"; then
    echo "WARN: failed ${league} season=${season}" >&2
    failures=$((failures + 1))
  fi
}

for season in $(seq "$NBA_START" "$END"); do
  run_season nba "$season" \
    schedule player_boxscore team_boxscore standings rosters
done

for season in $(seq "$NBA_STATS_START" "$END"); do
  run_season nba "$season" \
    stats_player_game_logs stats_team_boxscores
done

for season in $(seq "$MBB_START" "$END"); do
  run_season mbb "$season" \
    schedule player_boxscore team_boxscore standings rosters
done

echo "Backfill complete (season failures=${failures})."
exit 0
