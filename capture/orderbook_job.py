import asyncio
from datetime import datetime, timezone
from typing import Any

from capture import config
from capture.client import MockClient, StockbitClient, normalize_bearer
from capture.db_async import (
    create_pool,
    flush_orderbook_batch,
    get_active_tickers_async,
    get_auth_header_async,
    get_holidays_async,
    get_watchlist_tickers_async,
)
from capture.market_hours import WIB_TZ, is_market_open, seconds_until_next_session
from capture.worker_pool import WorkUnit, run_pool


def _to_int(val: Any) -> int:
    if val is None or val == "":
        return 0
    try:
        return int(float(str(val).replace(",", "").strip()))
    except ValueError:
        return 0


def _to_optional_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(float(str(val).replace(",", "").strip()))
    except ValueError:
        return None


def parse_orderbook(
    raw_json: dict[str, Any],
    ticker: str,
    captured_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Parse Stockbit orderbook JSON into 1 snapshot dict containing top-10 bid/offer levels.
    Raw Stockbit `volume` is in shares (lembar); converted to lots via `volume // 100`.
    """
    data = (raw_json or {}).get("data") or {}
    bids = (data.get("bid") or [])[:10]
    offers = (data.get("offer") or [])[:10]

    if not bids and not offers:
        return []

    ts = captured_at or datetime.now(timezone.utc)
    levels: list[dict[str, Any]] = []
    total_bid_lot = 0
    total_ask_lot = 0

    for idx, item in enumerate(bids, start=1):
        lot = _to_int(item.get("volume")) // 100
        total_bid_lot += lot
        levels.append(
            {
                "side": "B",
                "level": idx,
                "price": _to_int(item.get("price")),
                "lot": lot,
                "freq": _to_int(item.get("que_num")),
            }
        )

    for idx, item in enumerate(offers, start=1):
        lot = _to_int(item.get("volume")) // 100
        total_ask_lot += lot
        levels.append(
            {
                "side": "O",
                "level": idx,
                "price": _to_int(item.get("price")),
                "lot": lot,
                "freq": _to_int(item.get("que_num")),
            }
        )

    last_price = _to_optional_int(data.get("lastprice") or data.get("last") or data.get("close"))
    prev_close = _to_optional_int(data.get("previous") or data.get("prev") or data.get("prev_close"))

    return [
        {
            "ticker": ticker.strip().upper(),
            "captured_at": ts,
            "last_price": last_price,
            "prev_close": prev_close,
            "total_bid_lot": total_bid_lot,
            "total_ask_lot": total_ask_lot,
            "levels": levels,
        }
    ]


async def run_orderbook(
    *,
    scope: str = "watchlist",
    once: bool = False,
    ignore_market_hours: bool = False,
    mock: bool = False,
    mock_scenario: str = "ok",
    limit: int | None = None,
    workers: int | None = None,
    ticker: str | None = None,
    trigger: str = "MANUAL",
    stop_event: asyncio.Event | None = None,
) -> dict[str, Any]:
    pool = await create_pool()
    try:
        holidays = await get_holidays_async(pool)
        interval_sec = (
            config.ORDERBOOK_ALL_INTERVAL_SEC if scope == "all" else config.ORDERBOOK_WATCHLIST_INTERVAL_SEC
        )

        if ticker:
            target_tickers = [ticker.strip().upper()]
        elif scope == "all":
            target_tickers = await get_active_tickers_async(pool, limit=limit)
            if not mock:
                sweeps_per_day = max(1, (5 * 3600) // max(1, interval_sec))
                print(
                    f"[WARNING] Order Book --scope all akan menembak {len(target_tickers)} ticker "
                    f"tiap {interval_sec}s (~{len(target_tickers) * sweeps_per_day:,} req/hari)."
                )
        else:
            target_tickers = await get_watchlist_tickers_async(pool, limit=limit)

        if not target_tickers:
            print("[INFO] Tidak ada ticker target untuk Order Book.")
            return {"SUCCESS": 0, "ZERO": 0, "NOT_FOUND": 0, "PAYWALLED": 0, "FAILED": 0, "SKIPPED": 0}

        last_summary: dict[str, Any] = {
            "SUCCESS": 0,
            "ZERO": 0,
            "NOT_FOUND": 0,
            "PAYWALLED": 0,
            "FAILED": 0,
            "SKIPPED": 0,
        }

        while True:
            if stop_event and stop_event.is_set():
                break

            now_wib = datetime.now(WIB_TZ)
            if not ignore_market_hours and not is_market_open(now_wib, holidays):
                wait_sec = seconds_until_next_session(now_wib, holidays)
                print(
                    f"[MARKET CLOSED] Bursa BEI tutup pada {now_wib.strftime('%Y-%m-%d %H:%M:%S WIB')}. "
                    f"Sesi berikutnya dalam {wait_sec}s (~{wait_sec / 60:.1f} menit)."
                )
                if once:
                    return {
                        "SUCCESS": 0,
                        "ZERO": 0,
                        "NOT_FOUND": 0,
                        "PAYWALLED": 0,
                        "FAILED": 0,
                        "SKIPPED": len(target_tickers),
                        "stopped_reason": "MARKET_CLOSED",
                        "sleep_seconds": wait_sec,
                    }
                await asyncio.sleep(min(wait_sec, 300))
                continue

            auth_header = "Bearer mock-initial-token" if mock else await get_auth_header_async(pool)
            client = (
                MockClient(auth_header=auth_header, scenario=mock_scenario)
                if mock
                else StockbitClient(auth_header=auth_header, workers=workers)
            )

            async def _refresh_auth(failed_token: str) -> str | None:
                if mock:
                    return None
                print("[AUTH] Token kedaluwarsa — jalankan: .\\.venv\\Scripts\\python -m capture.sync_session")
                elapsed = 0.0
                poll_sec = max(1.0, config.AUTH_POLL_SEC)
                max_wait = max(poll_sec, config.AUTH_MAX_WAIT_SEC)
                norm_failed = normalize_bearer(failed_token)
                while elapsed < max_wait:
                    await asyncio.sleep(poll_sec)
                    elapsed += poll_sec
                    latest = await get_auth_header_async(pool)
                    if latest and latest != norm_failed:
                        return latest
                return None

            sweep_ts = datetime.now(timezone.utc)
            trade_day = now_wib.date()
            units = [WorkUnit(ticker=t, trade_date=trade_day) for t in target_tickers]

            async with client:
                last_summary = await run_pool(
                    units,
                    fetch_fn=lambda u: client.fetch_orderbook(u.ticker),
                    parse_fn=lambda u, raw: parse_orderbook(raw, u.ticker, captured_at=sweep_ts),
                    flush_fn=lambda batch: flush_orderbook_batch(pool, batch),
                    refresh_auth_fn=_refresh_auth,
                    get_auth_token_fn=lambda: client.auth_header,
                    set_auth_token_fn=client.set_auth_header,
                    job_type="orderbook",
                    trigger=trigger,
                    workers=workers,
                )

            print(
                f"[SUMMARY] Orderbook sweep ({scope}, {len(target_tickers)} tickers): "
                f"SUCCESS={last_summary['SUCCESS']}, ZERO={last_summary['ZERO']}, "
                f"FAILED={last_summary['FAILED']}"
            )

            if once or last_summary.get("stopped_reason") == "PAYWALLED":
                break

            await asyncio.sleep(interval_sec)

        return last_summary
    finally:
        await pool.close()
