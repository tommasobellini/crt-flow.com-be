"""Conservative, observed-forward limit fills for the CISD radar (paper only)."""
from __future__ import annotations

import math
import pandas as pd
from strategy.gap_fill import exit_on_bar
from us_sessions import expected_five_minute_bars, next_paper_review_due


def utc(value) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def resolve_execution(signal: dict, bars: pd.DataFrame, *, expires_at=None, as_of=None) -> dict | None:
    levels = dict(signal["pattern_levels"])
    observed = utc(levels["observed_at"])
    eligible = observed.ceil("5min")
    if levels.get("execution_checked_at"):
        eligible = max(eligible, utc(levels["execution_checked_at"]) + pd.Timedelta(minutes=5))
    index = pd.DatetimeIndex(bars.index)
    index = index.tz_localize("UTC") if index.tz is None else index.tz_convert("UTC")
    if not index.is_unique or not index.is_monotonic_increasing:
        raise ValueError("Execution bars must have unique, increasing timestamps")
    if as_of is None and index.empty:
        return None
    until = utc(as_of) if as_of is not None else index[-1] + pd.Timedelta(minutes=5)
    if until < eligible:
        return None
    entry, stop, target = map(float, (signal["entry_price"], signal["stop_loss"], signal["take_profit"]))
    long = signal["type"] == "bullish_ic_cisd"
    filled = bool(levels.get("entry_filled_at"))
    expected = expected_five_minute_bars(eligible, until)
    deadline = None if expires_at is None else utc(expires_at)
    changed = False
    for at in expected:
        if not filled and deadline is not None and at >= deadline:
            levels.pop("execution_missing_at", None)
            return _closed("MISSED", "LIMIT_EXPIRED", deadline, levels)
        if at not in index:
            levels["execution_missing_at"] = at.isoformat()
            return {"pattern_levels": levels, "status": "active" if filled else "pending"}
        bar = bars.iloc[index.get_loc(at)]
        o, h, l = map(float, (bar["Open"], bar["High"], bar["Low"]))
        if not 0 < l <= o <= h or not all(map(math.isfinite, (o, h, l))):
            raise ValueError(f"Invalid execution prices at {at}")
        changed = True
        levels.pop("execution_missing_at", None)
        levels["execution_checked_at"] = at.isoformat()
        if not filled:
            if (o <= stop if long else o >= stop):
                return _closed("CANCELLED", "PROTECTED_LEVEL_LOST_BEFORE_ENTRY", at, levels)
            if (o >= target if long else o <= target):
                return _closed("MISSED", "TARGET_BEFORE_ENTRY", at, levels)
            touched = l <= entry if long else h >= entry
            if not touched:
                if (h >= target if long else l <= target):
                    return _closed("MISSED", "TARGET_BEFORE_ENTRY", at, levels)
                continue
            filled = True
            levels["entry_filled_at"] = at.isoformat()
            levels["setup_status"] = "OPEN"
            # A target on the fill bar could precede the retest. Never count it as a win.
            if not (l <= stop if long else h >= stop):
                continue
        outcome = exit_on_bar(o, h, l, long=long, entry=entry, stop=stop, target=target)
        if outcome:
            result, realized_r, price, gap = outcome
            levels.update(realized_r=realized_r, exit_price=price, exit_gap=gap,
                          execution_model="5m_closed_bars_stop_first", costs_included=False)
            return _closed("WIN" if result == "CLOSED_WIN" else "LOSS", "TP_HIT" if result == "CLOSED_WIN" else "SL_HIT", at + pd.Timedelta(minutes=5), levels)
    if not filled and deadline is not None and deadline <= until:
        return _closed("MISSED", "LIMIT_EXPIRED", deadline, levels)
    if not changed:
        return None
    levels["paper_review_due_at"] = next_paper_review_due(at + pd.Timedelta(minutes=5))
    return {"pattern_levels": levels, "status": "active" if filled else "pending"}


def _closed(result, reason, at, levels):
    return {"result": result, "exit_reason": reason, "closed_at": utc(at).isoformat(),
            "is_active": False, "status": "closed" if result in ("WIN", "LOSS") else "missed",
            "pattern_levels": levels}
