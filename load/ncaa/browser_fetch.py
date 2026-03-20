"""Playwright-based fetch for stats.ncaa.org (bypasses Akamai bot blocks on plain HTTP).

Same approach as load/ncaa2/fetch.py; used when load_ncaa_mbb_season runs with use_playwright=True.
"""

from __future__ import annotations

from contextlib import contextmanager
from urllib.parse import urlencode

from playwright.sync_api import sync_playwright
from playwright_stealth import Stealth  # type: ignore[import-untyped]

from load.ncaa.core import NCAA_BASE, NCAA_HEADERS


def _launch_browser(p, *, headless: bool = True):
    try:
        return p.chromium.launch(channel="chrome", headless=headless)
    except Exception:
        return p.chromium.launch(headless=headless)


@contextmanager
def browser_session(*, headless: bool = True):
    """Yield get_html(url: str, params: dict | None = None) -> page HTML."""
    with Stealth().use_sync(sync_playwright()) as p:
        browser = _launch_browser(p, headless=headless)
        context = browser.new_context(
            user_agent=NCAA_HEADERS["User-Agent"],
            viewport={"width": 1920, "height": 1080},
            extra_http_headers={
                "Accept": NCAA_HEADERS["Accept"],
                "Accept-Language": NCAA_HEADERS["Accept-Language"],
                "Referer": NCAA_HEADERS["Referer"],
            },
        )
        page = context.new_page()
        page.goto(f"{NCAA_BASE}/", wait_until="networkidle", timeout=30000)

        def get_html(url: str, params: dict | None = None) -> str:
            full_url = url
            if params:
                full_url = f"{url}?{urlencode(params)}"
            page.goto(full_url, wait_until="networkidle", timeout=30000)
            return page.content()

        try:
            yield get_html
        finally:
            browser.close()
