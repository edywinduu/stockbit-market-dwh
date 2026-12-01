import argparse
import asyncio
from datetime import date, datetime, timedelta
from typing import Callable

from capture import config
from capture.broksum_job import run_broksum
from capture.client import normalize_bearer
from capture.market_hours import WIB_TZ, is_trading_day
from capture.orderbook_job import run_orderbook


def today_wib() -> date:
    return datetime.now(WIB_TZ).date()


def get_holidays() -> set[date]:
    conn = config.get_sync_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT holiday_date FROM staging.ref_holiday;")
        holidays = {row[0] for row in cur.fetchall()}
        for d_str in config.MARKET_HOLIDAYS:
            try:
                holidays.add(date.fromisoformat(d_str))
            except ValueError:
                pass
        return holidays
    finally:
        cur.close()
        conn.close()


def get_active_tickers() -> list[str]:
    conn = config.get_sync_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT ticker FROM staging.ref_ticker WHERE is_active = TRUE ORDER BY ticker ASC;")
        return [row[0] for row in cur.fetchall()]
    finally:
        cur.close()
        conn.close()


def get_auth_header() -> str:
    conn = config.get_sync_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT auth_header FROM staging.cfg_auth WHERE provider = 'stockbit';")
        row = cur.fetchone()
        if row and row[0] and row[0].strip():
            return normalize_bearer(row[0])
        return normalize_bearer(config.STOCKBIT_TOKEN)
    finally:
        cur.close()
        conn.close()


def get_backfill_trading_dates(
    days: int | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    holidays: set[date] | None = None,
) -> list[date]:
    holiday_set = holidays if holidays is not None else get_holidays()

    if start_date or end_date:
        end = end_date or today_wib()
        start = start_date or end
        if start > end:
            raise ValueError("start_date cannot be after end_date.")
        dates: list[date] = []
        cursor = start
        while cursor <= end:
            if is_trading_day(cursor, holiday_set):
                dates.append(cursor)
            cursor += timedelta(days=1)
        return dates

    target_days = days if days and days > 0 else 1
    collected: list[date] = []
    cursor = today_wib()
    while len(collected) < target_days:
        if is_trading_day(cursor, holiday_set):
            collected.append(cursor)
        cursor -= timedelta(days=1)
    collected.reverse()
    return collected


def run_broksum_backfill(
    days: int | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    ticker: str | None = None,
    force: bool = False,
    trigger: str = "MANUAL",
    progress_callback: Callable[..., None] | None = None,
    *,
    limit: int | None = None,
    mock: bool = False,
    mock_scenario: str = "ok",
    workers: int | None = None,
) -> dict:
    trading_dates = get_backfill_trading_dates(days=days, start_date=start_date, end_date=end_date)
    tickers = [ticker.strip().upper()] if ticker else None
    return asyncio.run(
        run_broksum(
            trading_dates,
            tickers,
            force=force,
            trigger=trigger,
            limit=limit,
            mock=mock,
            mock_scenario=mock_scenario,
            workers=workers,
            progress_callback=progress_callback,
        )
    )


def run_broksum_daily(
    ticker: str | None = None,
    force: bool = False,
    trigger: str = "SCHEDULER",
    progress_callback: Callable[..., None] | None = None,
    *,
    limit: int | None = None,
    mock: bool = False,
    mock_scenario: str = "ok",
    workers: int | None = None,
) -> dict:
    target_date = today_wib()
    holidays = get_holidays()

    if not force and not is_trading_day(target_date, holidays):
        reason = "Weekend" if target_date.weekday() >= 5 else "Market Holiday"
        print(f"[SKIP] {target_date} is non-trading day ({reason}). Exiting daily broksum cleanly.")
        if progress_callback:
            try:
                progress_callback(processed=1, total=1, success=0, skipped=1, failed=0)
            except Exception:
                pass
        return {"SUCCESS": 0, "ZERO": 0, "NOT_FOUND": 0, "PAYWALLED": 0, "SKIPPED": 1, "FAILED": 0}

    tickers = [ticker.strip().upper()] if ticker else None
    return asyncio.run(
        run_broksum(
            [target_date],
            tickers,
            force=force,
            trigger=trigger,
            limit=limit,
            mock=mock,
            mock_scenario=mock_scenario,
            workers=workers,
            progress_callback=progress_callback,
        )
    )


def _parse_iso_date(val: str | None) -> date | None:
    if not val:
        return None
    return datetime.strptime(val, "%Y-%m-%d").date()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stockbit Direct Capture CLI (Async Worker Pool)")
    parser.add_argument("job", choices=["broksum", "orderbook"])
    parser.add_argument("--mode", default="daily", choices=["daily", "backfill"], help="Broksum execution mode")
    parser.add_argument("--days", type=int, default=None, help="Number of past IDX trading days for backfill")
    parser.add_argument("--start-date", default=None, help="Backfill start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", default=None, help="Backfill end date (YYYY-MM-DD)")
    parser.add_argument("--ticker", default=None, help="Optional single ticker override")
    parser.add_argument("--force", action="store_true", help="Force re-fetch ignoring checkpoints & holidays")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of active/watchlist tickers")
    parser.add_argument("--workers", type=int, default=None, help="Override async worker count")
    parser.add_argument("--mock", action="store_true", help="Use local MockClient without hitting Stockbit API")
    parser.add_argument(
        "--mock-scenario",
        default="ok",
        choices=["ok", "empty", "401", "402", "404", "429", "mixed"],
        help="MockClient scenario behavior",
    )
    parser.add_argument("--scope", default="watchlist", choices=["watchlist", "all"], help="Orderbook scope")
    parser.add_argument("--once", action="store_true", help="Run a single orderbook sweep then exit")
    parser.add_argument("--ignore-market-hours", action="store_true", help="Run orderbook outside IDX market hours")
    parser.add_argument("--trigger", default="MANUAL", choices=["MANUAL", "SCHEDULER", "WEB_MANUAL"])
    args = parser.parse_args()

    if args.job == "broksum":
        if args.mode == "backfill":
            if not args.days and not args.start_date and not args.end_date:
                parser.error("--mode backfill requires --days <X> or --start-date/--end-date.")
            run_broksum_backfill(
                days=args.days,
                start_date=_parse_iso_date(args.start_date),
                end_date=_parse_iso_date(args.end_date),
                ticker=args.ticker,
                force=args.force,
                trigger=args.trigger,
                limit=args.limit,
                mock=args.mock,
                mock_scenario=args.mock_scenario,
                workers=args.workers,
            )
        else:
            run_broksum_daily(
                ticker=args.ticker,
                force=args.force,
                trigger=args.trigger,
                limit=args.limit,
                mock=args.mock,
                mock_scenario=args.mock_scenario,
                workers=args.workers,
            )
    elif args.job == "orderbook":
        asyncio.run(
            run_orderbook(
                scope=args.scope,
                once=args.once,
                ignore_market_hours=args.ignore_market_hours,
                mock=args.mock,
                mock_scenario=args.mock_scenario,
                limit=args.limit,
                workers=args.workers,
                ticker=args.ticker,
                trigger=args.trigger,
            )
        )
