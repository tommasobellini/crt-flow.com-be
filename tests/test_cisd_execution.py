import pandas as pd
import pytest
from cisd_execution import resolve_execution


def signal():
    return {"type": "bullish_ic_cisd", "entry_price": 100, "stop_loss": 95, "take_profit": 110,
            "pattern_levels": {"observed_at": "2026-11-03T18:42:00Z"}}


def bars(rows, start="2026-11-03 18:40Z"):
    return pd.DataFrame(rows, columns=["Open", "High", "Low"], index=pd.date_range(start, periods=len(rows), freq="5min"))


def test_does_not_trade_bar_already_open_when_observed():
    assert resolve_execution(signal(), bars([(101, 111, 90)])) is None


def test_target_before_fill_is_missed_not_win():
    out = resolve_execution(signal(), bars([(102, 111, 101)], "2026-11-03 18:45Z"))
    assert out["result"] == "MISSED"


def test_target_at_open_before_later_retest_is_missed():
    out = resolve_execution(signal(), bars([(111, 112, 94)], "2026-11-03 18:45Z"))
    assert out["result"] == "MISSED"


def test_fill_bar_target_is_ambiguous_and_not_a_win():
    out = resolve_execution(signal(), bars([(102, 111, 99)], "2026-11-03 18:45Z"))
    assert "result" not in out
    assert out["status"] == "active"


def test_fill_then_target_and_incremental_resume():
    first = resolve_execution(signal(), bars([(102, 104, 99)], "2026-11-03 18:45Z"))
    saved = signal() | first
    out = resolve_execution(saved, bars([(102, 104, 99), (103, 111, 101)], "2026-11-03 18:45Z"))
    assert out["result"] == "WIN"
    assert out["pattern_levels"]["realized_r"] == 2


def test_stop_first_on_fill_bar():
    out = resolve_execution(signal(), bars([(102, 111, 94)], "2026-11-03 18:45Z"))
    assert out["result"] == "LOSS"


def test_gap_loss_uses_open_price():
    saved = signal()
    saved["pattern_levels"]["entry_filled_at"] = "2026-11-03T18:45:00Z"
    saved["pattern_levels"]["execution_checked_at"] = "2026-11-03T18:45:00Z"
    out = resolve_execution(saved, bars([(90, 92, 89)], "2026-11-03 18:50Z"))
    assert out["result"] == "LOSS"
    assert out["pattern_levels"]["realized_r"] == -2


def test_expiry_cannot_be_filled_later():
    out = resolve_execution(signal(), bars([(101, 104, 99)], "2026-11-03 18:45Z"), expires_at="2026-11-03 18:45Z")
    assert out["exit_reason"] == "LIMIT_EXPIRED"


def test_missing_history_blocks_fills_and_keeps_cursor_recoverable():
    out = resolve_execution(signal(), bars([(101, 104, 99)], "2026-11-04 18:45Z"))
    assert out["status"] == "pending"
    assert out["pattern_levels"]["execution_missing_at"] == "2026-11-03T18:45:00+00:00"
    assert "entry_filled_at" not in out["pattern_levels"]


def test_gap_recovery_after_fill_processes_missing_stop_before_later_target():
    data = bars([(101, 104, 99), (98, 99, 94), (106, 112, 103)], "2026-11-03 18:45Z")
    partial = resolve_execution(signal(), data.drop(data.index[1]))
    assert partial["status"] == "active"
    assert partial["pattern_levels"]["execution_checked_at"] == data.index[0].isoformat()
    assert partial["pattern_levels"]["execution_missing_at"] == data.index[1].isoformat()
    final = resolve_execution(signal() | partial, data)
    assert final["result"] == "LOSS"
    assert "execution_missing_at" not in final["pattern_levels"]


def test_holiday_weekend_is_not_a_gap_and_expiry_uses_actual_close():
    saved = signal()
    saved["pattern_levels"]["observed_at"] = "2026-11-25T21:00:00Z"
    data = bars([(105, 106, 104)] * 42, "2026-11-27 14:30Z")
    out = resolve_execution(saved, data, expires_at="2026-11-27 18:00Z", as_of="2026-11-29 12:00Z")
    assert out["exit_reason"] == "LIMIT_EXPIRED"
    assert out["closed_at"] == "2026-11-27T18:00:00+00:00"
