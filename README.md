# CRT Flow — CISD 4H + 1W

The only scheduled strategy is `cisd_4h_1w_v1`. The default scanner universe is the deduplicated union of S&P 500 and Nasdaq-100 constituents. Membership is loaded at each run, with a validated snapshot (at most 30 days old) as an explicit fallback. A partial constituent list aborts the scan. `--index watchlist` retains the original 36-stock universe for isolated research; `--index us` scans both indexes without the legacy $10B market-cap gate. Devil’s Markers, its optimizers, experimental paper accounts and Swing 4H have been retired. Database migrations remain as historical schema records; archived reports are not input to this strategy.

## Rules

- Trigger: a closed bullish 4H candle above the opens of the preceding bearish run, or the reverse for shorts. A wick/equal close is insufficient. The level stays frozen through recovery candles until crossed or replaced by a new opposite run.
- Mandatory confluence: the latest confirmed weekly CISD has the same direction and its protected extreme has not subsequently been broken on a closed weekly candle.
- Monthly: same definition, optional dashboard filter. Missing/opposite monthly confirmation does not exclude the basic 4H + 1W radar.
- Higher-timeframe context is evaluated as it existed at the 4H confirmation, never using later weekly/monthly candles. Metadata records the actual confirmations.
- New setups are limited to the last three closed 4H bars; feeds older than seven calendar days are rejected.
- Entry reference: limit retest at the CISD level, after the setup is first observed. SL beyond the protected extreme with the existing max(0.05%, $0.01) buffer. Target is the existing configured 2R. Levels are frozen when detected.
- Paper execution only: closed 5-minute bars beginning after first observation; no broker orders. Pending setups expire after three further closed 4H bars. A target before entry is MISSED, not WIN. A stop and target in one bar resolves stop first; target touches on the fill bar are not assumed to follow the entry. Gaps use opening prices. Missing execution history fails explicitly. Results are gross of fees/slippage and are not actual account returns.

## Data and operations

Yahoo split-adjusted OHLC without dividend adjustment, regular US session, New York timezone/DST. On full sessions the 4H bars span 09:30–13:30 and 13:30–16:00 ET. The XNYS calendar determines early closes and the last session of each week and month. New setups retain their original CISD candles and a flag when the trigger itself touched the planned target.

`python scanner.py --dry-run` performs no database writes. `python scanner.py` persists versioned setups in `crt_signals`. `python outcome_resolver.py` updates only the current strategy. `--dry-run` is also supported by the resolver.

The GitHub workflow schedules scans after the two 4H closes, including both UTC DST candidates, and on production pushes. The paper resolver has a separate job and a weekday recovery run at 12:27 UTC. A missing regular-session 5-minute bar pauses that signal at the last verified bar. The resolver can still update the other signals and reports an incomplete run until the history becomes available.

Run validation: `python -m pytest tests/test_cisd_confluence.py tests/test_cisd_execution.py tests/test_market_data_session.py -q`.

The dashboard lists actual current-version signals across the full universe; it does not synthesize no-setup rows for the old watchlist. `--report PATH` writes scan coverage, candidates and acknowledged new inserts. Transport failures are retried with deduplication: a committed insert with a lost response may be recovered as existing, so database totals are authoritative. Missing provider history produces an explicit partial-coverage warning and a list of unavailable symbols. Unexpected strategy/database errors, or no usable symbols at all, fail the scan; the workflow still runs the outcome resolver. The research-only context variant is not scheduled or used by this radar.
