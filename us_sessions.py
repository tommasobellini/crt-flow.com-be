"""Regular US equity sessions, including holidays and early closes."""
from functools import lru_cache

import exchange_calendars as xcals
import pandas as pd


@lru_cache(maxsize=4)
def _schedule(start_year, end_year):
    return xcals.get_calendar("XNYS", start=f"{start_year}-01-01",
                              end=f"{end_year}-12-31").schedule


def schedule_for(first, last):
    # Share a calendar across symbols and lookbacks in the same decades.
    return _schedule(first.year // 10 * 10 - 1, last.year // 10 * 10 + 10)


def session_closes(ny_dates):
    """UTC close on or before each NY period label (week/month can end on holidays)."""
    days = pd.DatetimeIndex(ny_dates).tz_localize(None).normalize()
    if days.empty:
        return pd.DatetimeIndex([], tz="UTC")
    schedule = schedule_for(days.min(), days.max())
    return pd.DatetimeIndex(schedule.close.iloc[schedule.index.get_indexer(days, method="pad")])


def expected_five_minute_bars(start, until):
    """Starts of completely closed regular-session bars in [start, until)."""
    schedule = schedule_for(start, until)
    sessions = schedule.loc[str(start.date()):str(until.date())]
    for row in sessions.itertuples():
        begin = max(start.ceil("5min"), row.open)
        end = min(until.floor("5min"), row.close)
        if begin < end:
            yield from pd.date_range(begin, end, freq="5min", inclusive="left")


def next_paper_review_due(at):
    """Allow one hour after the next 4H close for scheduling and processing."""
    at = pd.to_datetime(at, utc=True)
    schedule = schedule_for(at, at + pd.Timedelta(days=14))
    for session in schedule.loc[str(at.date()):].head(3).itertuples():
        for close in (min(session.open + pd.Timedelta(hours=4), session.close), session.close):
            if close > at:
                return (close + pd.Timedelta(hours=1)).isoformat()
    raise ValueError(f"No upcoming US session for {at}")
