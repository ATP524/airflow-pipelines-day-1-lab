"""Massive ticker feed shared by both Day 2 WAP DAGs."""
import os
from urllib.parse import urlsplit

import requests

API = "https://api.massive.com/v3/reference/tickers"
FIELDS = (
    "active", "cik", "composite_figi", "currency_name", "last_updated_utc",
    "locale", "market", "name", "primary_exchange", "share_class_figi",
    "ticker", "type", "date",
)


def fetch_tickers(day):
    api_key = os.environ.get("MASSIVE_API_KEY") or os.environ.get("POLYGON_API_KEY")
    if not api_key:
        raise ValueError("Set MASSIVE_API_KEY in the Airflow worker environment")

    url = API
    params = {"date": day.isoformat(), "limit": 1000}
    rows, visited = [], set()
    with requests.Session() as session:
        while url:
            parsed = urlsplit(url)
            if (
                parsed.scheme != "https" or parsed.netloc != "api.massive.com"
                or parsed.path != "/v3/reference/tickers" or url in visited
            ):
                raise RuntimeError("Invalid or repeated Massive pagination link")
            visited.add(url)
            response = session.get(
                url, params=params, headers={"Authorization": f"Bearer {api_key}"},
                timeout=30, allow_redirects=False,
            )
            if response.status_code != 200:
                raise RuntimeError(f"Massive ticker request returned HTTP {response.status_code}")
            payload = response.json()
            results = payload.get("results", [])
            if payload.get("status") != "OK" or not isinstance(results, list):
                raise RuntimeError("Massive returned an invalid ticker page")
            rows.extend(results)
            url = payload.get("next_url")
            params = None
    return rows


def dedupe_and_clean(tickers):
    found_tickers = {}
    deduped_tickers = []
    for ticker in tickers:
        if ticker['ticker'] not in found_tickers:
            deduped_tickers.append(ticker)
            if ticker.get('market') == 'otc' and 'primary_exchange' not in ticker:
                ticker['primary_exchange'] = 'OTC Link'
            if 'currency_name' in ticker:
                ticker['currency_name'] = ticker['currency_name'].upper()
            found_tickers[ticker['ticker']] = True
    return deduped_tickers
