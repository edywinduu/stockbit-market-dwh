import asyncio
from datetime import date

import pytest

from capture.client import FetchResult, Outcome, MockClient
from capture.worker_pool import UnitResult, WorkUnit, run_pool


@pytest.mark.asyncio
async def test_worker_pool_402_stops_and_flushes_buffer():
    flushed: list[UnitResult] = []
    units = [WorkUnit(ticker=f"T{i:02d}", trade_date=date(2026, 11, 24)) for i in range(10)]

    async def fetch_fn(u: WorkUnit) -> FetchResult:
        if u.ticker == "T03":
            return FetchResult(Outcome.PAYWALLED, status_code=402, error="paywall")
        await asyncio.sleep(0.01)
        return FetchResult(Outcome.OK, data={"ok": True}, status_code=200)

    async def flush_fn(batch: list[UnitResult]) -> None:
        flushed.extend(batch)

    summary = await run_pool(
        units,
        fetch_fn=fetch_fn,
        parse_fn=lambda u, raw: [{"ticker": u.ticker}],
        flush_fn=flush_fn,
        workers=2,
        rate_limit_rps=50.0,
        jitter_min_ms=0,
        jitter_max_ms=0,
        batch_size=4,
    )

    assert summary["stopped_reason"] == "PAYWALLED"
    assert summary["PAYWALLED"] == 1
    assert any(r.ticker == "T03" and r.status == "PAYWALLED" for r in flushed)
    assert len(flushed) < 10


@pytest.mark.asyncio
async def test_worker_pool_404_marks_deactivate_ticker():
    flushed: list[UnitResult] = []
    client = MockClient(scenario="404", latency_ms=(0, 0))
    units = [WorkUnit(ticker="DEAD", trade_date=date(2026, 11, 24))]

    async def flush_fn(batch: list[UnitResult]) -> None:
        flushed.extend(batch)

    summary = await run_pool(
        units,
        fetch_fn=lambda u: client.fetch_broksum(u.ticker, u.trade_date, u.board),
        parse_fn=lambda u, raw: [],
        flush_fn=flush_fn,
        workers=1,
        rate_limit_rps=50.0,
        jitter_min_ms=0,
        jitter_max_ms=0,
    )

    assert summary["NOT_FOUND"] == 1
    assert len(flushed) == 1
    assert flushed[0].status == "NOT_FOUND"
    assert flushed[0].deactivate_ticker is True


@pytest.mark.asyncio
async def test_worker_pool_401_pauses_and_resumes_after_token_refresh():
    flushed: list[UnitResult] = []
    client = MockClient(auth_header="Bearer stale", scenario="401", latency_ms=(0, 0))
    units = [WorkUnit(ticker="BBCA", trade_date=date(2026, 11, 24)), WorkUnit(ticker="BBRI", trade_date=date(2026, 11, 24))]
    refresh_calls = 0

    async def refresh_fn(failed_token: str) -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "Bearer refreshed-token"

    async def flush_fn(batch: list[UnitResult]) -> None:
        flushed.extend(batch)

    summary = await run_pool(
        units,
        fetch_fn=lambda u: client.fetch_broksum(u.ticker, u.trade_date, u.board),
        parse_fn=lambda u, raw: [{"ticker": u.ticker}],
        flush_fn=flush_fn,
        refresh_auth_fn=refresh_fn,
        get_auth_token_fn=lambda: client.auth_header,
        set_auth_token_fn=client.set_auth_header,
        workers=2,
        rate_limit_rps=50.0,
        jitter_min_ms=0,
        jitter_max_ms=0,
    )

    assert refresh_calls == 1
    assert summary["SUCCESS"] == 2
    assert summary["FAILED"] == 0
    assert {r.ticker for r in flushed} == {"BBCA", "BBRI"}


@pytest.mark.asyncio
async def test_worker_pool_soft_throttle_streak_triggers_cooldown():
    flushed: list[UnitResult] = []
    client = MockClient(scenario="empty", latency_ms=(0, 0))
    units = [WorkUnit(ticker=f"E{i}", trade_date=date(2026, 11, 24)) for i in range(4)]

    async def flush_fn(batch: list[UnitResult]) -> None:
        flushed.extend(batch)

    summary = await run_pool(
        units,
        fetch_fn=lambda u: client.fetch_broksum(u.ticker, u.trade_date, u.board),
        parse_fn=lambda u, raw: [],
        flush_fn=flush_fn,
        workers=2,
        rate_limit_rps=100.0,
        jitter_min_ms=0,
        jitter_max_ms=0,
        soft_throttle_cooldown_sec=0.15,
        soft_throttle_streak=3,
        empty_max_attempts=2,
    )

    assert summary["ZERO"] == 4
    assert all(r.status == "ZERO" for r in flushed)
