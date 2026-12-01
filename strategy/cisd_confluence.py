"""Closed-bar CISD: 4H trigger, confirmed weekly direction, optional monthly filter."""
from __future__ import annotations

from dataclasses import dataclass, asdict
import math
import pandas as pd

from market_data import NY_TZ, _index_to_ny, _ny_dates
from us_sessions import next_paper_review_due, session_closes
from strategy.config import SL_BUFFER_PCT, SL_BUFFER_TICKS, RR_RATIO

STRATEGY = "cisd_4h_1w_v1"
PRICE_BASIS = "yahoo_split_adjusted_no_dividend"


def close_times(frame: pd.DataFrame, timeframe: str) -> pd.DatetimeIndex:
    if timeframe == "4H":
        starts = _index_to_ny(frame.index)
        days = starts.normalize()
        ends = (days + pd.Timedelta(hours=13, minutes=30)).where(
            starts.hour < 13, days + pd.Timedelta(hours=16)
        )
        closes = session_closes(days).tz_convert(NY_TZ)
        ends = ends.where(ends <= closes, closes)
    else:
        ends = session_closes(_ny_dates(frame.index))
    return ends.tz_convert("UTC")


@dataclass(frozen=True)
class Cisd:
    direction: str
    level: float
    protected: float
    at: str
    confirmed_at: str
    position: int


def _trigger_evidence(frame: pd.DataFrame, event: Cisd) -> list[dict]:
    # Include the opposite run that set the level and the entire recovery.
    before = frame.iloc[:event.position]
    opposite = (before.Close < before.Open if event.direction == "BULLISH"
                else before.Close > before.Open).to_numpy().nonzero()[0]
    start = int(opposite[-1])
    for previous in reversed(opposite[:-1]):
        if previous != start - 1:
            break
        start = int(previous)
    return [
        {"at": pd.to_datetime(at, utc=True).isoformat(), **{name.lower(): float(row[name])
         for name in ("Open", "High", "Low", "Close")}}
        for at, row in frame.iloc[start:event.position + 1].iterrows()
    ]


def cisd_events(frame: pd.DataFrame, timeframe: str) -> list[Cisd]:
    """A close through the opens of the preceding opposite candle run.

    The level stays frozen during recovery candles until crossed, or until a new
    opposite run replaces it. Wicks and equality alone never confirm a CISD.
    """
    ends = close_times(frame, timeframe)
    events: list[Cisd] = []
    bull = bear = None
    previous_side = 0
    for i, (o, h, l, c) in enumerate(frame[["Open", "High", "Low", "Close"]].itertuples(index=False, name=None)):
        o, h, l, c = map(float, (o, h, l, c))
        if not all(math.isfinite(v) and v > 0 for v in (o, h, l, c)) or not l <= min(o, c) <= max(o, c) <= h:
            raise ValueError("Invalid OHLC in CISD source")
        side = 1 if c > o else -1 if c < o else 0
        if bull is not None:
            bull[1] = min(bull[1], l)
        if bear is not None:
            bear[1] = max(bear[1], h)
        if side > 0 and bull is not None and c > bull[0]:
            events.append(Cisd("BULLISH", bull[0], bull[1], pd.Timestamp(frame.index[i]).isoformat(), ends[i].isoformat(), i))
            bull = None
        if side < 0 and bear is not None and c < bear[0]:
            events.append(Cisd("BEARISH", bear[0], bear[1], pd.Timestamp(frame.index[i]).isoformat(), ends[i].isoformat(), i))
            bear = None
        if side < 0:
            bull = [max(bull[0], o), min(bull[1], l)] if previous_side == -1 and bull else [o, l]
        elif side > 0:
            bear = [min(bear[0], o), max(bear[1], h)] if previous_side == 1 and bear else [o, h]
        previous_side = side
    return events


def confirmed_state(frame: pd.DataFrame, timeframe: str, at: pd.Timestamp) -> Cisd | None:
    closed = frame.loc[close_times(frame, timeframe) <= at]
    events = cisd_events(closed, timeframe)
    if not events:
        return None
    event = events[-1]
    later = closed.iloc[event.position + 1:]
    if event.direction == "BULLISH" and (later["Low"] < event.protected).any():
        return None
    if event.direction == "BEARISH" and (later["High"] > event.protected).any():
        return None
    return event


def detect_signals(frames: dict[str, pd.DataFrame], *, now: pd.Timestamp | None = None) -> list[dict]:
    now = pd.Timestamp.now(tz="UTC") if now is None else pd.Timestamp(now)
    now = now.tz_localize("UTC") if now.tzinfo is None else now.tz_convert("UTC")
    h4 = frames["4H"]
    h4 = h4.loc[close_times(h4, "4H") <= now]
    if len(h4) < 3 or now - close_times(h4, "4H")[-1] > pd.Timedelta(days=7):
        return []
    current_week = confirmed_state(frames["1W"], "1W", now)
    signals = []
    for event in reversed(cisd_events(h4, "4H")):
        if event.position < len(h4) - 3:
            break
        confirmed_at = pd.Timestamp(event.confirmed_at)
        week = confirmed_state(frames["1W"], "1W", confirmed_at)
        if week is None or week.direction != event.direction or current_week is None or current_week.direction != event.direction:
            continue
        month = confirmed_state(frames["1M"], "1M", confirmed_at)
        monthly_aligned = month is not None and month.direction == event.direction
        long = event.direction == "BULLISH"
        buffer = max(event.protected * SL_BUFFER_PCT, SL_BUFFER_TICKS)
        stop = round(event.protected - buffer if long else event.protected + buffer, 2)
        entry = round(event.level, 2)
        risk = (entry - stop) if long else (stop - entry)
        if risk <= 0:
            continue
        target = round(entry + risk * RR_RATIO if long else entry - risk * RR_RATIO, 2)
        later = h4.iloc[event.position + 1:]
        # Never revive a setup whose protected level or target has already gone.
        invalid = ((later["Low"] <= stop) | (later["High"] >= target)) if long else ((later["High"] >= stop) | (later["Low"] <= target))
        if invalid.any():
            continue
        levels = {
            "paper_review_due_at": next_paper_review_due(now),
            "trigger_candles_4h": _trigger_evidence(h4, event),
            "weekly_candles": _trigger_evidence(frames["1W"], week),
            "monthly_candles": _trigger_evidence(frames["1M"], month) if month else [],
            "target_touched_on_trigger": bool(h4.High.iloc[event.position] >= target if long
                                              else h4.Low.iloc[event.position] <= target),
            "strategy": STRATEGY, "setup": "CISD_CONFLUENCE", "price_basis": PRICE_BASIS,
            "htf_context": "4H + 1W" + (" + 1M" if monthly_aligned else ""),
            "htf_timeframe": "1W", "cisd_level": entry, "protected_level": event.protected,
            "weekly": asdict(week), "monthly": asdict(month) if month else None,
            "monthly_aligned": monthly_aligned, "confirmed_at": event.confirmed_at,
            "observed_at": now.isoformat(), "entry_model": "limit_retest_after_observation",
            "setup_status": "ENTRY_READY", "rr": RR_RATIO,
        }
        signals.append({
            "direction": event.direction, "timeframe": "4H", "timestamp": event.at,
            "entry_price": entry, "stop_loss": stop, "take_profit": target,
            "pattern_candles": [{"time": int(pd.Timestamp(event.at).tz_localize("UTC").timestamp()) if pd.Timestamp(event.at).tzinfo is None else int(pd.Timestamp(event.at).timestamp()), "index": "CISD"}],
            "pattern_levels": levels,
        })
    return signals
