"""NBA stats.nba.com API client: session, retries, and response parsing."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any
from urllib.parse import urlencode

import aiohttp
import pandas as pd
import requests
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout as RequestsTimeout

log = logging.getLogger(__name__)

STATS_BASE_URL = "https://stats.nba.com/stats"
STATS_HEADERS = {
    "accept": "*/*",
    "Accept-Encoding": "gzip, deflate, br",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:147.0) Gecko/20100101 Firefox/147.0",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nba.com/",
    "Origin": "https://www.nba.com",
    "Connection": "keep-alive",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-site",
    "Priority": "u=4",
}

RETRY_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = int(os.getenv("NBA_API_MAX_RETRIES", "7"))
CONCURRENT_REQUESTS = int(os.getenv("NBA_API_CONCURRENT_REQUESTS", "3"))
REQUEST_DELAY_SECONDS = float(os.getenv("NBA_API_REQUEST_DELAY_SECONDS", "1.5"))
REQUEST_TIMEOUT_SECONDS = float(os.getenv("NBA_API_TIMEOUT_SECONDS", "60"))
BACKOFF_INITIAL_SECONDS = float(os.getenv("NBA_API_BACKOFF_INITIAL_SECONDS", "30.0"))
BACKOFF_MAX_SECONDS = float(os.getenv("NBA_API_BACKOFF_MAX_SECONDS", "300.0"))

_SESSION = requests.Session()
_SESSION.headers.update(STATS_HEADERS)


def _retry_wait_seconds(attempt: int, resp: requests.Response | Any = None) -> float:
    """Compute retry wait time (exponential backoff, optional Retry-After header).

    Args:
        attempt (int): Current attempt index (0-based).
        resp (requests.Response | None, optional): Response from failed request (for Retry-After). Defaults to None.

    Returns:
        float: Seconds to wait before retry.
    """
    backoff = min(BACKOFF_INITIAL_SECONDS * (2**attempt), BACKOFF_MAX_SECONDS)
    if resp is not None:
        retry_after = resp.headers.get("Retry-After")
        if retry_after:
            try:
                return min(max(float(retry_after), backoff), BACKOFF_MAX_SECONDS)
            except ValueError:
                pass
    return backoff


def call_stats_api(endpoint: str, params: dict[str, str]) -> dict:
    """Call a stats.nba.com endpoint with retries and exponential backoff.

    Args:
        endpoint (str): API endpoint path (e.g. leaguegamelog).
        params (dict[str, str]): Query parameters for the request.

    Returns:
        dict: JSON response body.
    """
    url = f"{STATS_BASE_URL}/{endpoint}"
    time.sleep(REQUEST_DELAY_SECONDS)
    for attempt in range(MAX_RETRIES + 1):
        log.info("GET %s attempt=%d/%d", endpoint, attempt + 1, MAX_RETRIES + 1)
        try:
            resp = _SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        except (RequestsTimeout, RequestsConnectionError) as e:
            if attempt < MAX_RETRIES:
                wait = _retry_wait_seconds(attempt)
                kind = "timeout" if isinstance(e, RequestsTimeout) else "connection reset"
                full_url = f"{url}?{urlencode(params)}" if params else url
                log.warning(
                    "%s endpoint=%s retrying in %.1fs url=%s",
                    kind,
                    endpoint,
                    wait,
                    full_url,
                )
                time.sleep(wait)
                continue
            raise
        if resp.status_code in RETRY_STATUS_CODES:
            if attempt < MAX_RETRIES:
                wait = _retry_wait_seconds(attempt, resp)
                log.warning(
                    "status=%s endpoint=%s retrying in %.1fs",
                    resp.status_code,
                    endpoint,
                    wait,
                )
                time.sleep(wait)
                continue
            resp.raise_for_status()
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"Failed to fetch endpoint={endpoint}")


async def call_stats_api_async(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    endpoint: str,
    params: dict[str, str],
) -> dict:
    """Call a stats.nba.com endpoint asynchronously with retries and concurrency limit.

    Args:
        session: aiohttp ClientSession.
        semaphore: Semaphore limiting concurrent requests (e.g. 3).
        endpoint: API endpoint path (e.g. leaguegamelog).
        params: Query parameters for the request.

    Returns:
        dict: JSON response body.
    """
    url = f"{STATS_BASE_URL}/{endpoint}"
    timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS)

    async with semaphore:
        await asyncio.sleep(REQUEST_DELAY_SECONDS)
        for attempt in range(MAX_RETRIES + 1):
            log.info("GET %s attempt=%d/%d", endpoint, attempt + 1, MAX_RETRIES + 1)
            try:
                async with session.get(url, params=params, timeout=timeout) as resp:
                    if resp.status in RETRY_STATUS_CODES:
                        if attempt < MAX_RETRIES:
                            wait = _retry_wait_seconds(attempt, resp)
                            log.warning(
                                "status=%s endpoint=%s retrying in %.1fs",
                                resp.status,
                                endpoint,
                                wait,
                            )
                            await asyncio.sleep(wait)
                            continue
                        resp.raise_for_status()
                    resp.raise_for_status()
                    return await resp.json()
            except (asyncio.TimeoutError, aiohttp.ClientError) as e:
                if attempt < MAX_RETRIES:
                    wait = _retry_wait_seconds(attempt)
                    kind = "timeout" if isinstance(e, asyncio.TimeoutError) else "connection reset"
                    full_url = f"{url}?{urlencode(params)}" if params else url
                    log.warning(
                        "%s endpoint=%s retrying in %.1fs url=%s",
                        kind,
                        endpoint,
                        wait,
                        full_url,
                    )
                    await asyncio.sleep(wait)
                    continue
                raise
    raise RuntimeError(f"Failed to fetch endpoint={endpoint}")


def resultset_to_df(payload: dict, name: str | None = None, index: int = 0) -> pd.DataFrame:
    """Parse NBA stats API resultSet(s) JSON into a DataFrame.

    Args:
        payload (dict): API response JSON.
        name (str | None, optional): Result set name to select. Defaults to None.
        index (int, optional): Index of result set when name not used. Defaults to 0.

    Returns:
        pd.DataFrame: Parsed table; empty if no matching result set.
    """
    if "resultSets" in payload:
        sets = payload["resultSets"]
        if isinstance(sets, dict):
            headers = sets.get("headers", [])
            rows = sets.get("rowSet", [])
            return pd.DataFrame(rows, columns=headers)
        if name is not None:
            for rs in sets:
                if rs.get("name") == name:
                    return pd.DataFrame(rs.get("rowSet", []), columns=rs.get("headers", []))
        rs = sets[index]
        return pd.DataFrame(rs.get("rowSet", []), columns=rs.get("headers", []))

    if "resultSet" in payload:
        rs = payload["resultSet"]
        return pd.DataFrame(rs.get("rowSet", []), columns=rs.get("headers", []))

    game = payload.get("game")
    if isinstance(game, dict) and isinstance(game.get("actions"), list):
        return pd.DataFrame(game["actions"])

    box_key = next((key for key in payload if str(key).startswith("boxScore")), None)
    if box_key is not None:
        return boxscore_v3_players_to_df(payload[box_key])

    return pd.DataFrame()


def boxscore_v3_players_to_df(box: dict[str, Any]) -> pd.DataFrame:
    """Flatten boxscore*v3 home/away player arrays into one row per player."""
    if not isinstance(box, dict):
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for side, is_home in (("homeTeam", True), ("awayTeam", False)):
        team = box.get(side) or {}
        if not isinstance(team, dict):
            continue
        team_meta = {
            "game_id": box.get("gameId"),
            "team_id": team.get("teamId"),
            "team_city": team.get("teamCity"),
            "team_name": team.get("teamName"),
            "team_tricode": team.get("teamTricode"),
            "is_home": is_home,
        }
        for player in team.get("players") or []:
            if not isinstance(player, dict):
                continue
            row = dict(team_meta)
            for key, value in player.items():
                if key == "statistics" and isinstance(value, dict):
                    row.update(value)
                else:
                    row[key] = value
            rows.append(row)
    return pd.DataFrame(rows)
