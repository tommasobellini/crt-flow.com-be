"""S&P 500 / Nasdaq-100 membership, with a dated, validated fallback snapshot."""
from __future__ import annotations

import io
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

logger = logging.getLogger(__name__)
SNAPSHOT = Path(__file__).with_name("us_index_universe.json")
SOURCES = {
    "sp500": ["https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", "https://stockanalysis.com/list/sp-500-stocks/"],
    "nasdaq": ["https://stockanalysis.com/list/nasdaq-100-stocks/", "https://en.wikipedia.org/wiki/Nasdaq-100"],
}
BOUNDS = {"sp500": (450, 550), "nasdaq": (90, 120)}


def normalize(raw) -> list[str]:
    result = set()
    for value in raw:
        if not isinstance(value, str):
            continue
        symbol = value.strip().upper().replace(".", "-")
        if re.fullmatch(r"[A-Z][A-Z0-9-]{0,9}", symbol):
            result.add(symbol)
    return sorted(result)


def validate(index: str, symbols: list[str]) -> list[str]:
    symbols = normalize(symbols)
    low, high = BOUNDS[index]
    if not low <= len(symbols) <= high:
        raise ValueError(f"Incomplete {index} universe: {len(symbols)} symbols; expected {low}–{high}")
    return symbols


def parse_membership(html: str, index: str) -> list[str]:
    for table in pd.read_html(io.StringIO(html)):
        for column in table.columns:
            name = str(column).strip().lower()
            if name not in ("symbol", "ticker"):
                continue
            try:
                return validate(index, table[column].tolist())
            except ValueError:
                continue
    raise ValueError(f"No complete membership table for {index}")


def fetch_membership(index: str) -> tuple[list[str], str]:
    failures = []
    for url in SOURCES[index]:
        try:
            response = requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"})
            response.raise_for_status()
            return parse_membership(response.text, index), url
        except Exception as error:
            failures.append(f"{url}: {type(error).__name__}")
    raise RuntimeError(f"Cannot fetch {index}: {'; '.join(failures)}")


def load_index(index: str, *, snapshot: Path = SNAPSHOT, now: datetime | None = None) -> list[str]:
    try:
        symbols, url = fetch_membership(index)
        logger.info("Universe %s: %d symbols (%s)", index, len(symbols), url)
        return symbols
    except RuntimeError as error:
        if not snapshot.is_file():
            raise
        saved = json.loads(snapshot.read_text(encoding="utf-8"))
        dated = datetime.fromisoformat(saved["as_of"])
        current = now or datetime.now(timezone.utc)
        age = (current - dated).total_seconds() / 86400
        if not 0 <= age <= 30:
            raise RuntimeError(f"{error}; fallback snapshot is not fresh (age={age:.1f} days)") from error
        symbols = validate(index, saved["indexes"][index]["symbols"])
        logger.warning("%s. Using dated %s snapshot (%s, %d symbols)", error, index, saved["as_of"], len(symbols))
        return symbols


def refresh_snapshot(destination: Path = SNAPSHOT) -> dict:
    indexes = {}
    for index in SOURCES:
        symbols, source = fetch_membership(index)
        indexes[index] = {"symbols": symbols, "source": source}
    result = {"as_of": datetime.now(timezone.utc).isoformat(), "indexes": indexes}
    destination.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result
