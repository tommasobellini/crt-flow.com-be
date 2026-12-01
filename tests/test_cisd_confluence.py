import pandas as pd
import pytest

from strategy.cisd_confluence import STRATEGY, cisd_events, detect_signals
from signal_adapter import signal_to_crt_row


def frame(rows, dates):
    return pd.DataFrame(rows, columns=["Open", "High", "Low", "Close"], index=pd.DatetimeIndex(dates))


def source():
    return {
        "4H": frame([(12, 13, 9, 10), (10, 11.5, 9.5, 11), (11, 14, 10, 13.5)],
                    pd.DatetimeIndex(["2026-11-02 09:30", "2026-11-02 13:30", "2026-11-03 09:30"], tz="America/New_York")),
        "1W": frame([(12, 13, 9, 10), (10, 14, 9.5, 13), (13, 14, 12.5, 13)],
                    pd.DatetimeIndex(["2026-10-16", "2026-10-23", "2026-10-30"], tz="America/New_York")),
        "1M": frame([(12, 13, 9, 10), (10, 14, 9.5, 13)],
                    pd.DatetimeIndex(["2026-09-30", "2026-10-31"], tz="America/New_York")),
    }


NOW = pd.Timestamp("2026-11-03 19:00Z")


def test_delayed_close_cross_and_frozen_level():
    events = cisd_events(source()["4H"], "4H")
    assert len(events) == 1
    assert events[0].direction == "BULLISH"
    assert events[0].level == 12
    assert events[0].protected == 9


def test_weekly_mandatory_monthly_optional_and_adapter_contract():
    frames = source()
    signal, = detect_signals(frames, now=NOW)
    assert signal["timeframe"] == "4H"
    assert signal["pattern_levels"]["strategy"] == STRATEGY
    assert signal["pattern_levels"]["monthly_aligned"] is True
    assert signal["stop_loss"] < signal["entry_price"] < signal["take_profit"]
    row = signal_to_crt_row(signal, "AAPL")
    assert row["type"] == "bullish_ic_cisd"
    assert row["status"] == "pending"
    assert row["pattern_levels"]["weekly"]["confirmed_at"] <= signal["pattern_levels"]["confirmed_at"]
    frames["1M"] = frames["1M"].iloc[:1]
    assert detect_signals(frames, now=NOW)[0]["pattern_levels"]["monthly_aligned"] is False
    frames["1W"] = frames["1W"].iloc[:1]
    assert detect_signals(frames, now=NOW) == []


@pytest.mark.parametrize("close", [11.9, 12])
def test_wick_and_equal_close_do_not_confirm(close):
    frames = source()
    frames["4H"].iloc[-1, frames["4H"].columns.get_loc("Close")] = close
    assert detect_signals(frames, now=NOW) == []


def test_forming_4h_does_not_confirm():
    assert detect_signals(source(), now=pd.Timestamp("2026-11-03 18:00Z")) == []


def test_future_weekly_confirmation_is_not_used_at_4h_trigger():
    frames = source()
    frames["1W"].index = pd.DatetimeIndex(["2026-10-23", "2026-11-06", "2026-11-13"], tz="America/New_York")
    assert detect_signals(frames, now=NOW) == []


def test_monthly_still_forming_at_trigger_is_not_confirmation():
    frames = source()
    frames["1M"].index = pd.DatetimeIndex(["2026-10-31", "2026-11-30"], tz="America/New_York")
    assert detect_signals(frames, now=NOW)[0]["pattern_levels"]["monthly_aligned"] is False


def test_broken_weekly_protected_level_invalidates_context():
    frames = source()
    frames["1W"].iloc[-1, frames["1W"].columns.get_loc("Low")] = 8
    assert detect_signals(frames, now=NOW) == []


def test_stale_feed_does_not_create_recent_detection():
    assert detect_signals(source(), now=NOW + pd.Timedelta(days=8)) == []


def test_bearish_symmetry():
    frames = source()
    for key, df in frames.items():
        frames[key] = pd.DataFrame({"Open": 30-df.Open, "High": 30-df.Low, "Low": 30-df.High, "Close": 30-df.Close}, index=df.index)
    signal, = detect_signals(frames, now=NOW)
    assert signal["direction"] == "BEARISH"
    assert signal["take_profit"] < signal["entry_price"] < signal["stop_loss"]


def test_store_original_trigger_and_flag_consumed_target_without_rejecting_signal():
    frames = source()
    frames["4H"].iloc[-1, frames["4H"].columns.get_loc("High")] = 25
    (signal,) = detect_signals(frames, now=NOW)
    levels = signal_to_crt_row(signal, "TEST")["pattern_levels"]
    assert levels["target_touched_on_trigger"] is True
    assert [row["open"] for row in levels["trigger_candles_4h"]] == [12, 10, 11]
    assert levels["trigger_candles_4h"][-1]["high"] == 25


def test_causal_prefix_is_unchanged_by_future_context():
    frames = source()
    expected = detect_signals(frames, now=NOW)
    frames["1W"].loc[pd.Timestamp("2026-11-06", tz="America/New_York")] = [13, 15, 7, 8]
    frames["1M"].loc[pd.Timestamp("2026-11-30", tz="America/New_York")] = [13, 15, 7, 8]
    assert detect_signals(frames, now=NOW) == expected


def test_forming_4h_mutation_cannot_change_the_trigger():
    frames = source()
    expected = detect_signals(frames, now=NOW)
    frames["4H"].loc[pd.Timestamp("2026-11-03 13:30", tz="America/New_York")] = [14, 50, 1, 2]
    assert detect_signals(frames, now=NOW) == expected


def test_older_than_three_closed_bars_is_not_revived():
    frames = source()
    for at in ["2026-11-03 13:30", "2026-11-04 09:30", "2026-11-04 13:30", "2026-11-05 09:30"]:
        frames["4H"].loc[pd.Timestamp(at, tz="America/New_York")] = [13.5, 14, 13, 13.5]
    assert detect_signals(frames, now=pd.Timestamp("2026-11-05 20:00Z")) == []


def test_opposite_weekly_rejects_but_opposite_monthly_is_optional():
    frames = source()
    def reverse(df):
        return pd.DataFrame({"Open": 30-df.Open, "High": 30-df.Low, "Low": 30-df.High, "Close": 30-df.Close}, index=df.index)
    frames["1M"] = reverse(frames["1M"])
    assert detect_signals(frames, now=NOW)[0]["pattern_levels"]["monthly_aligned"] is False
    frames["1W"] = reverse(frames["1W"])
    assert detect_signals(frames, now=NOW) == []
