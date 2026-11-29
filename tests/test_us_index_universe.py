from datetime import datetime, timedelta, timezone
import json
import pytest
import us_index_universe as universe


def test_membership_normalizes_share_classes_and_deduplicates():
    assert universe.normalize(["BRK.B", "BRK-B", " msft ", "bad ticker", None]) == ["BRK-B", "MSFT"]


def test_partial_index_cannot_masquerade_as_full_scan():
    with pytest.raises(ValueError, match="Incomplete"):
        universe.validate("sp500", ["AAPL", "MSFT"])
    with pytest.raises(ValueError, match="membership"):
        universe.parse_membership('<table><tr><th>Symbol</th></tr><tr><td>AAPL</td></tr></table>', "nasdaq")


def test_fallback_is_complete_dated_and_not_silent(monkeypatch, tmp_path, caplog):
    now = datetime(2026, 11, 29, tzinfo=timezone.utc)
    symbols = [f"T{i}" for i in range(100)]
    snapshot = tmp_path / "universe.json"
    snapshot.write_text(json.dumps({"as_of": now.isoformat(), "indexes": {"nasdaq": {"symbols": symbols}}}))
    def unavailable(index):
        raise RuntimeError("Provider unavailable")
    monkeypatch.setattr(universe, "fetch_membership", unavailable)
    assert len(universe.load_index("nasdaq", snapshot=snapshot, now=now)) == 100
    assert "dated nasdaq snapshot" in caplog.text
    with pytest.raises(RuntimeError, match="not fresh"):
        universe.load_index("nasdaq", snapshot=snapshot, now=now + timedelta(days=31))


def test_snapshot_requires_full_unique_membership():
    with pytest.raises(ValueError):
        universe.validate("sp500", ["AAPL"] * 500)
