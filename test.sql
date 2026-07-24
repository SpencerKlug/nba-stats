-- Standings
SELECT *
FROM main_marts.fact_standings
ORDER BY conference, conf_rank;

-- Scoring leaders
SELECT player, team, g, pts, trb, ast
FROM main_marts.fact_player_per_game
WHERE season = '2026' AND g >= 50
ORDER BY pts DESC
LIMIT 20;

-- Raw team game logs
SELECT *
FROM bronze.nba.team_game_logs
LIMIT 20;

-- Raw player game logs
SELECT *
FROM bronze.nba.player_game_logs
WHERE player_name = 'Luka Dončić'
ORDER BY game_date;
