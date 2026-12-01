import scanner
import pytest


class Database:
    def __init__(self, error=None):
        self.inserted = []
        self.error = error
    def table(self, name):
        assert name == "crt_signals"
        return self
    def insert(self, row):
        self.inserted.append(row)
        return self
    def execute(self):
        if self.error:
            raise self.error
        return self


def test_scan_reports_new_insert_separately_from_existing_signal(monkeypatch):
    database = Database()
    monkeypatch.setattr(scanner, "supabase", database)
    monkeypatch.setattr(scanner, "_signal_already_exists", lambda row: False)
    assert scanner._persist_signal_row({"symbol": "MSFT"}) is True
    monkeypatch.setattr(scanner, "_signal_already_exists", lambda row: True)
    assert scanner._persist_signal_row({"symbol": "MSFT"}) is False
    assert len(database.inserted) == 1


def test_unique_constraint_race_is_not_reported_as_new_signal(monkeypatch):
    error = RuntimeError("duplicate key")
    monkeypatch.setattr(scanner, "supabase", Database(error))
    monkeypatch.setattr(scanner, "_signal_already_exists", lambda row: False)
    assert scanner._persist_signal_row({"symbol": "MSFT"}) is False


def test_transport_retry_deduplicates_a_committed_insert_with_lost_response(monkeypatch):
    import httpx
    database = Database(httpx.RemoteProtocolError('Server disconnected'))
    monkeypatch.setattr(scanner,'supabase',database)
    monkeypatch.setattr(scanner,'_signal_already_exists',lambda row: bool(database.inserted))
    monkeypatch.setattr(scanner.time,'sleep',lambda delay: None)
    assert scanner._persist_signal_row({'symbol':'MSFT'}) is False
    assert len(database.inserted) == 1


def test_transport_retry_is_bounded_and_keeps_persistent_failure_fatal(monkeypatch):
    import httpx
    attempts = []
    def unavailable(row):
        attempts.append(row)
        raise httpx.RemoteProtocolError('Server disconnected')
    monkeypatch.setattr(scanner,'_persist_signal_once',unavailable)
    monkeypatch.setattr(scanner.time,'sleep',lambda delay: None)
    with pytest.raises(httpx.TransportError):
        scanner._persist_signal_row({'symbol':'MSFT'})
    assert len(attempts) == 3


def test_provider_absence_is_distinct_from_a_strategy_or_database_failure(monkeypatch):
    from market_data import MarketDataUnavailable
    def missing(symbol): raise MarketDataUnavailable("No usable history")
    monkeypatch.setattr(scanner, "fetch_cisd_frames", missing)
    assert scanner.scan_ticker("IPO", persist=False) == ([], "no_data", 0)
    def broken(symbol): raise RuntimeError("Unexpected strategy failure")
    monkeypatch.setattr(scanner, "fetch_cisd_frames", broken)
    with pytest.raises(RuntimeError):
        scanner.scan_ticker("IPO", persist=False)


def test_usable_history_without_signals_is_reported_as_no_pattern(monkeypatch):
    monkeypatch.setattr(scanner, 'fetch_cisd_frames', lambda symbol: {})
    monkeypatch.setattr(scanner, 'detect_signals', lambda source: [])
    assert scanner.scan_ticker('MSFT', persist=False) == ([], 'no_pattern', 0)


def test_history_containing_only_future_bars_is_unavailable(monkeypatch):
    import market_data
    import pandas as pd
    bars = pd.DataFrame({'Open':[100.], 'High':[101.], 'Low':[99.], 'Close':[100.]},
                        index=pd.DatetimeIndex(['2026-11-30 09:30'], tz='America/New_York'))
    monkeypatch.setattr(market_data, '_history_with_retry', lambda *a,**kw: bars.copy())
    with pytest.raises(market_data.MarketDataUnavailable, match='No closed regular-session'):
        market_data.fetch_cisd_frames('MSFT', now=pd.Timestamp('2026-11-29T12:00Z'))


def test_outcome_resolver_reads_beyond_first_500_open_signals():
    from outcome_resolver import load_open_signals
    class Paged:
        def __init__(self):
            self.data = []
            self.ranges = []
        def table(self, name): return self
        def select(self, columns): return self
        def in_(self, *args): return self
        def eq(self, *args): return self
        def order(self, *args, **kwargs): return self
        def range(self, start, end):
            self.ranges.append((start, end))
            self.data = [{"id": i, "result": None} for i in range(start, min(end+1, 503))]
            return self
        def execute(self): return self
    database = Paged()
    assert len(load_open_signals(database)) == 503
    assert database.ranges == [(0, 499), (500, 999)]


def test_outcome_resolver_leaves_positions_unchanged_when_context_is_unavailable(monkeypatch):
    import outcome_resolver
    import pandas as pd
    from market_data import MarketDataUnavailable
    monkeypatch.setattr(outcome_resolver,'load_open_signals',lambda db: [{'id':1,'symbol':'IPO','timeframe':'4H'}])
    monkeypatch.setattr(outcome_resolver,'fetch_bars',lambda *args: pd.DataFrame({'Close':[100.]}))
    def missing(symbol): raise MarketDataUnavailable('Temporary provider outage')
    monkeypatch.setattr(outcome_resolver,'fetch_cisd_frames',missing)
    with pytest.raises(RuntimeError, match="incomplete for 1/1"):
        outcome_resolver.resolve_all(object())


def test_one_missing_feed_does_not_block_another_filled_order(monkeypatch):
    import pandas as pd
    import outcome_resolver as resolver
    from unittest.mock import MagicMock

    levels = {"observed_at": "2026-11-03T18:40:00Z", "entry_filled_at": "2026-11-03T18:45:00Z",
              "execution_checked_at": "2026-11-03T18:45:00Z"}
    good = {"id": 2, "symbol": "B", "type": "bullish_ic_cisd", "pattern_levels": levels,
            "entry_price": 100, "stop_loss": 95, "take_profit": 110}
    monkeypatch.setattr(resolver, "load_open_signals", lambda _: [dict(good, id=1, symbol="A"), good])
    bar = pd.DataFrame([{"Open": 100, "High": 112, "Low": 99}],
                       index=pd.DatetimeIndex(["2026-11-03T18:50:00Z"]))
    monkeypatch.setattr(resolver, "fetch_bars", lambda symbol, _: bar if symbol == "B" else None)
    db = MagicMock()
    with pytest.raises(RuntimeError, match="incomplete for 1/2"):
        resolver.resolve_all(db)
    update = db.table.return_value.update
    assert update.call_count == 1
    assert update.call_args.args[0]["result"] == "WIN"
    update.return_value.eq.assert_called_once_with("id", 2)
