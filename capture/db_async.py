from datetime import date
import os
from typing import Any

import asyncpg

from capture import config
from capture.client import normalize_bearer


def _resolve_db_host() -> str:
    db_host = config.DB_HOST
    if not os.path.exists("/.dockerenv") and db_host == "db":
        return "127.0.0.1"
    return db_host


async def create_pool(min_size: int = 1, max_size: int = 8) -> asyncpg.Pool:
    return await asyncpg.create_pool(
        host=_resolve_db_host(),
        port=config.DB_PORT,
        database=config.DB_NAME,
        user=config.DB_USER,
        password=config.DB_PASS,
        min_size=min_size,
        max_size=max_size,
    )


async def get_auth_header_async(pool: asyncpg.Pool) -> str:
    row = await pool.fetchrow("SELECT auth_header FROM staging.cfg_auth WHERE provider = 'stockbit';")
    if row and row["auth_header"] and row["auth_header"].strip():
        return normalize_bearer(row["auth_header"])
    return normalize_bearer(config.STOCKBIT_TOKEN)


async def get_active_tickers_async(pool: asyncpg.Pool, limit: int | None = None) -> list[str]:
    if limit and limit > 0:
        rows = await pool.fetch(
            "SELECT ticker FROM staging.ref_ticker WHERE is_active = TRUE ORDER BY ticker ASC LIMIT $1;",
            limit,
        )
    else:
        rows = await pool.fetch(
            "SELECT ticker FROM staging.ref_ticker WHERE is_active = TRUE ORDER BY ticker ASC;"
        )
    return [r["ticker"] for r in rows]


async def get_watchlist_tickers_async(pool: asyncpg.Pool, limit: int | None = None) -> list[str]:
    if config.ORDERBOOK_WATCHLIST:
        tickers = list(dict.fromkeys(config.ORDERBOOK_WATCHLIST))
    else:
        rows = await pool.fetch(
            "SELECT ticker FROM staging.cfg_stock WHERE is_active = TRUE ORDER BY ticker ASC;"
        )
        tickers = [r["ticker"] for r in rows]
    return tickers[:limit] if (limit and limit > 0) else tickers


async def get_holidays_async(pool: asyncpg.Pool) -> set[date]:
    rows = await pool.fetch("SELECT holiday_date FROM staging.ref_holiday;")
    holidays = {r["holiday_date"] for r in rows}
    for d_str in config.MARKET_HOLIDAYS:
        try:
            holidays.add(date.fromisoformat(d_str))
        except ValueError:
            pass
    return holidays


async def get_broker_type_map_async(pool: asyncpg.Pool) -> dict[str, str]:
    rows = await pool.fetch("SELECT broker_code, broker_type FROM dwh.dim_broker WHERE broker_type IS NOT NULL;")
    mapping = {
        "FOREIGN": "Asing",
        "DOMESTIC": "Lokal",
        "STATE_OWNED": "Pemerintah",
    }
    return {r["broker_code"]: mapping.get(r["broker_type"].upper(), r["broker_type"]) for r in rows}


async def get_completed_tickers_async(
    pool: asyncpg.Pool,
    job_type: str,
    trade_date: date,
) -> set[str]:
    rows = await pool.fetch(
        """
        SELECT ticker
        FROM staging.capture_log
        WHERE job_type = $1
          AND trade_date = $2
          AND status IN ('SUCCESS', 'ZERO', 'NOT_FOUND');
        """,
        job_type,
        trade_date,
    )
    return {r["ticker"] for r in rows}


async def flush_broksum_batch(pool: asyncpg.Pool, results: list[Any]) -> None:
    """
    Atomically persist a batch of broksum unit results, checkpoint logs,
    and 404 ticker deactivations inside one PostgreSQL transaction.
    """
    if not results:
        return

    broksum_records: list[tuple] = []
    log_records: list[tuple] = []
    deactivate_tickers: list[str] = []

    for res in results:
        for row in res.rows:
            broksum_records.append(
                (
                    row["trade_date"],
                    row["ticker"],
                    row["broker_code"],
                    row["broker_type"],
                    row["market_board"],
                    row["buy_lot"],
                    row["buy_val"],
                    row["buy_avg"],
                    row["sell_lot"],
                    row["sell_val"],
                    row["sell_avg"],
                    row["net_lot"],
                    row["net_val"],
                    row["freq"],
                    row["captured_at"],
                )
            )

        log_records.append(
            (
                res.job_type,
                res.job_type,
                res.ticker,
                res.trade_date,
                res.started_at,
                res.finished_at,
                res.status,
                res.row_count,
                res.error_message,
                res.trigger,
                res.duration_ms,
            )
        )

        if res.deactivate_ticker:
            deactivate_tickers.append(res.ticker)

    async with pool.acquire() as conn:
        async with conn.transaction():
            if broksum_records:
                await conn.executemany(
                    """
                    INSERT INTO public.broksum (
                      trade_date, ticker, broker_code, broker_type, market_board,
                      buy_lot, buy_val, buy_avg, sell_lot, sell_val, sell_avg,
                      net_lot, net_val, freq, captured_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
                    ON CONFLICT (trade_date, ticker, broker_code, market_board) DO UPDATE
                      SET broker_type = COALESCE(EXCLUDED.broker_type, public.broksum.broker_type),
                          buy_lot = EXCLUDED.buy_lot,
                          buy_val = EXCLUDED.buy_val,
                          buy_avg = EXCLUDED.buy_avg,
                          sell_lot = EXCLUDED.sell_lot,
                          sell_val = EXCLUDED.sell_val,
                          sell_avg = EXCLUDED.sell_avg,
                          net_lot = EXCLUDED.net_lot,
                          net_val = EXCLUDED.net_val,
                          freq = EXCLUDED.freq,
                          captured_at = EXCLUDED.captured_at;
                    """,
                    broksum_records,
                )

            if deactivate_tickers:
                await conn.executemany(
                    """
                    UPDATE staging.ref_ticker
                    SET is_active = FALSE,
                        deactivated_at = NOW(),
                        deactivated_reason = 'HTTP_404',
                        updated_at = NOW()
                    WHERE ticker = $1;
                    """,
                    [(t,) for t in sorted(set(deactivate_tickers))],
                )

            await conn.executemany(
                """
                INSERT INTO staging.capture_log (
                  capture_type, job_type, ticker, trade_date,
                  started_at, finished_at, status, row_count,
                  error_message, triggered_by, duration_ms, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
                ON CONFLICT (job_type, ticker, trade_date) DO UPDATE
                  SET started_at = EXCLUDED.started_at,
                      finished_at = EXCLUDED.finished_at,
                      status = EXCLUDED.status,
                      row_count = EXCLUDED.row_count,
                      error_message = EXCLUDED.error_message,
                      triggered_by = EXCLUDED.triggered_by,
                      duration_ms = EXCLUDED.duration_ms,
                      updated_at = NOW();
                """,
                log_records,
            )


async def flush_orderbook_batch(pool: asyncpg.Pool, results: list[Any]) -> None:
    """
    Atomically persist a batch of orderbook snapshots, levels, and checkpoint logs.
    """
    if not results:
        return

    log_records: list[tuple] = []
    deactivate_tickers: list[str] = []

    async with pool.acquire() as conn:
        async with conn.transaction():
            for res in results:
                for snap in res.rows:
                    snap_row = await conn.fetchrow(
                        """
                        INSERT INTO public.orderbook_snapshots (
                          ticker, captured_at, last_price, prev_close, total_bid_lot, total_ask_lot
                        )
                        VALUES ($1, $2, $3, $4, $5, $6)
                        ON CONFLICT (ticker, captured_at) DO UPDATE
                          SET last_price = EXCLUDED.last_price,
                              prev_close = EXCLUDED.prev_close,
                              total_bid_lot = EXCLUDED.total_bid_lot,
                              total_ask_lot = EXCLUDED.total_ask_lot
                        RETURNING id;
                        """,
                        snap["ticker"],
                        snap["captured_at"],
                        snap["last_price"],
                        snap["prev_close"],
                        snap["total_bid_lot"],
                        snap["total_ask_lot"],
                    )
                    snapshot_id = snap_row["id"]
                    levels = snap.get("levels") or []
                    if levels:
                        await conn.executemany(
                            """
                            INSERT INTO public.orderbook_levels (snapshot_id, side, level, price, lot, freq)
                            VALUES ($1, $2, $3, $4, $5, $6)
                            ON CONFLICT (snapshot_id, side, level) DO UPDATE
                              SET price = EXCLUDED.price,
                                  lot = EXCLUDED.lot,
                                  freq = EXCLUDED.freq;
                            """,
                            [
                                (snapshot_id, lv["side"], lv["level"], lv["price"], lv["lot"], lv["freq"])
                                for lv in levels
                            ],
                        )

                log_records.append(
                    (
                        res.job_type,
                        res.job_type,
                        res.ticker,
                        res.trade_date,
                        res.started_at,
                        res.finished_at,
                        res.status,
                        res.row_count,
                        res.error_message,
                        res.trigger,
                        res.duration_ms,
                    )
                )
                if res.deactivate_ticker:
                    deactivate_tickers.append(res.ticker)

            if deactivate_tickers:
                await conn.executemany(
                    """
                    UPDATE staging.ref_ticker
                    SET is_active = FALSE,
                        deactivated_at = NOW(),
                        deactivated_reason = 'HTTP_404',
                        updated_at = NOW()
                    WHERE ticker = $1;
                    """,
                    [(t,) for t in sorted(set(deactivate_tickers))],
                )

            await conn.executemany(
                """
                INSERT INTO staging.capture_log (
                  capture_type, job_type, ticker, trade_date,
                  started_at, finished_at, status, row_count,
                  error_message, triggered_by, duration_ms, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
                ON CONFLICT (job_type, ticker, trade_date) DO UPDATE
                  SET started_at = EXCLUDED.started_at,
                      finished_at = EXCLUDED.finished_at,
                      status = EXCLUDED.status,
                      row_count = EXCLUDED.row_count,
                      error_message = EXCLUDED.error_message,
                      triggered_by = EXCLUDED.triggered_by,
                      duration_ms = EXCLUDED.duration_ms,
                      updated_at = NOW();
                """,
                log_records,
            )
