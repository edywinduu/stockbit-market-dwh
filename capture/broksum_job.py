import asyncio
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Callable

from capture import config
from capture.client import MockClient, StockbitClient, normalize_bearer
from capture.db_async import (
    create_pool,
    flush_broksum_batch,
    get_active_tickers_async,
    get_auth_header_async,
    get_broker_type_map_async,
    get_completed_tickers_async,
)
from capture.worker_pool import WorkUnit, run_pool


def normalize_market_board(board_param: str) -> str:
    mapping = {
        "MARKET_BOARD_REGULER": "REGULER",
        "MARKET_BOARD_NEGO": "NEGO",
        "MARKET_BOARD_TUNAI": "TUNAI",
        "MARKET_BOARD_ALL": "ALL",
    }
    key = (board_param or "").strip().upper()
    return mapping.get(key, key.replace("MARKET_BOARD_", "") or "REGULER")


def normalize_broker_type(raw_type: str | None, broker_code: str, fallback_map: dict[str, str] | None = None) -> str | None:
    val = (raw_type or "").strip().upper()
    if val in ("ASING", "FOREIGN"):
        return "Asing"
    if val in ("LOKAL", "DOMESTIC"):
        return "Lokal"
    if val in ("PEMERINTAH", "BUMN", "STATE", "STATE_OWNED"):
        return "Pemerintah"
    if fallback_map and broker_code in fallback_map:
        return fallback_map[broker_code]
    return None


def _to_abs_int(val: Any) -> int:
    if val is None or val == "":
        return 0
    try:
        return int(abs(Decimal(str(val).replace(",", "").strip())))
    except (InvalidOperation, ValueError):
        return 0


def _to_decimal_2(val: Any) -> Decimal:
    if val is None or val == "":
        return Decimal("0.00")
    try:
        d = Decimal(str(val).replace(",", "").strip())
        return d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return Decimal("0.00")


def _extract_freq(entry: dict[str, Any], side: str) -> int:
    candidates = ("freq", "bfreq", "netbs_freq") if side == "buy" else ("freq", "sfreq", "netbs_freq")
    for key in candidates:
        if key in entry and entry[key] not in (None, ""):
            return _to_abs_int(entry[key])
    return 0


def parse_broksum(
    raw_json: dict[str, Any],
    ticker: str,
    trade_date: date,
    board: str = "MARKET_BOARD_REGULER",
    broker_type_map: dict[str, str] | None = None,
    captured_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Pure parser converting Stockbit marketdetector JSON into normalized public.broksum rows.
    Merges brokers_buy & brokers_sell per broker_code and computes net_lot/net_val.
    """
    data_obj = (raw_json or {}).get("data") or {}
    bs_data = data_obj.get("broker_summary") or {}
    brokers_buy = bs_data.get("brokers_buy") or []
    brokers_sell = bs_data.get("brokers_sell") or []

    if not brokers_buy and not brokers_sell:
        return []

    board_label = normalize_market_board(board)
    ts = captured_at or datetime.now(timezone.utc)
    merged: dict[str, dict[str, Any]] = {}

    for b in brokers_buy:
        code = (b.get("netbs_broker_code") or "").strip().upper()
        if not code:
            continue
        merged[code] = {
            "broker_code": code,
            "raw_type": b.get("type"),
            "buy_lot": _to_abs_int(b.get("blot")),
            "buy_val": _to_abs_int(b.get("bval")),
            "buy_avg": _to_decimal_2(b.get("netbs_buy_avg_price")),
            "sell_lot": 0,
            "sell_val": 0,
            "sell_avg": Decimal("0.00"),
            "freq": _extract_freq(b, "buy"),
        }

    for s in brokers_sell:
        code = (s.get("netbs_broker_code") or "").strip().upper()
        if not code:
            continue
        sell_lot = _to_abs_int(s.get("slot"))
        sell_val = _to_abs_int(s.get("sval"))
        sell_avg = _to_decimal_2(s.get("netbs_sell_avg_price"))
        sell_freq = _extract_freq(s, "sell")

        if code not in merged:
            merged[code] = {
                "broker_code": code,
                "raw_type": s.get("type"),
                "buy_lot": 0,
                "buy_val": 0,
                "buy_avg": Decimal("0.00"),
                "sell_lot": sell_lot,
                "sell_val": sell_val,
                "sell_avg": sell_avg,
                "freq": sell_freq,
            }
        else:
            merged[code]["sell_lot"] = sell_lot
            merged[code]["sell_val"] = sell_val
            merged[code]["sell_avg"] = sell_avg
            merged[code]["freq"] += sell_freq
            if not merged[code].get("raw_type") and s.get("type"):
                merged[code]["raw_type"] = s.get("type")

    rows: list[dict[str, Any]] = []
    clean_ticker = ticker.strip().upper()
    for code, item in merged.items():
        buy_lot = item["buy_lot"]
        buy_val = item["buy_val"]
        sell_lot = item["sell_lot"]
        sell_val = item["sell_val"]
        rows.append(
            {
                "trade_date": trade_date,
                "ticker": clean_ticker,
                "broker_code": code,
                "broker_type": normalize_broker_type(item.get("raw_type"), code, broker_type_map),
                "market_board": board_label,
                "buy_lot": buy_lot,
                "buy_val": buy_val,
                "buy_avg": item["buy_avg"],
                "sell_lot": sell_lot,
                "sell_val": sell_val,
                "sell_avg": item["sell_avg"],
                "net_lot": buy_lot - sell_lot,
                "net_val": buy_val - sell_val,
                "freq": item["freq"],
                "captured_at": ts,
            }
        )
    return rows


async def run_broksum(
    trade_dates: list[date],
    tickers: list[str] | None = None,
    *,
    force: bool = False,
    trigger: str = "MANUAL",
    limit: int | None = None,
    mock: bool = False,
    mock_scenario: str = "ok",
    workers: int | None = None,
    boards: list[str] | None = None,
    progress_callback: Callable[..., None] | None = None,
) -> dict[str, Any]:
    target_boards = boards or config.BROKSUM_BOARDS or ["MARKET_BOARD_REGULER"]
    pool = await create_pool()

    try:
        auth_header = "Bearer mock-initial-token" if mock else await get_auth_header_async(pool)
        broker_type_map = await get_broker_type_map_async(pool)

        if tickers is not None:
            active_tickers = [t.strip().upper() for t in tickers if t.strip()]
            if limit and limit > 0:
                active_tickers = active_tickers[:limit]
        else:
            active_tickers = await get_active_tickers_async(pool, limit=limit)

        units: list[WorkUnit] = []
        skipped_count = 0
        total_units = len(trade_dates) * len(active_tickers) * len(target_boards)

        for td in trade_dates:
            completed = set() if force else await get_completed_tickers_async(pool, "broksum", td)
            for ticker in active_tickers:
                if not force and ticker in completed:
                    skipped_count += len(target_boards)
                    continue
                for board in target_boards:
                    units.append(WorkUnit(ticker=ticker, trade_date=td, board=board))

        if not mock:
            rps = config.RATE_LIMIT_RPS or 6.0
            est_sec = len(units) / rps if rps > 0 else 0.0
            print(
                f"[ESTIMATE] Broksum live run: {len(trade_dates)} date(s) x {len(active_tickers)} ticker(s) "
                f"x {len(target_boards)} board(s) = {total_units} total | pending={len(units)}, "
                f"skipped={skipped_count} | est. duration ~{est_sec:.1f}s at {rps:.1f} RPS"
            )
        else:
            print(
                f"[MOCK] Broksum ({mock_scenario}): pending={len(units)}, skipped={skipped_count}, "
                f"workers={workers or config.WORKERS}"
            )

        if mock:
            client = MockClient(auth_header=auth_header, scenario=mock_scenario)
        else:
            client = StockbitClient(auth_header=auth_header, workers=workers)

        async def _refresh_auth(failed_token: str) -> str | None:
            if mock:
                return None
            print("[AUTH] Token kedaluwarsa — jalankan: .\\.venv\\Scripts\\python -m capture.sync_session")
            deadline_elapsed = 0.0
            poll_sec = max(1.0, config.AUTH_POLL_SEC)
            max_wait = max(poll_sec, config.AUTH_MAX_WAIT_SEC)
            norm_failed = normalize_bearer(failed_token)

            while deadline_elapsed < max_wait:
                await asyncio.sleep(poll_sec)
                deadline_elapsed += poll_sec
                latest = await get_auth_header_async(pool)
                if latest and latest != norm_failed:
                    print("[AUTH] Token baru terdeteksi dari staging.cfg_auth! Melanjutkan pool...")
                    return latest
            return None

        async with client:
            summary = await run_pool(
                units,
                fetch_fn=lambda u: client.fetch_broksum(u.ticker, u.trade_date, u.board),
                parse_fn=lambda u, raw: parse_broksum(
                    raw,
                    u.ticker,
                    u.trade_date,
                    u.board,
                    broker_type_map=broker_type_map,
                ),
                flush_fn=lambda batch: flush_broksum_batch(pool, batch),
                refresh_auth_fn=_refresh_auth,
                get_auth_token_fn=lambda: client.auth_header,
                set_auth_token_fn=client.set_auth_header,
                job_type="broksum",
                trigger=trigger,
                workers=workers,
                initial_skipped=skipped_count,
                total_units=total_units,
                progress_callback=progress_callback,
            )

        print(
            f"[SUMMARY] Broksum selesai: SUCCESS={summary['SUCCESS']}, ZERO={summary['ZERO']}, "
            f"NOT_FOUND={summary['NOT_FOUND']}, PAYWALLED={summary['PAYWALLED']}, "
            f"FAILED={summary['FAILED']}, SKIPPED={summary['SKIPPED']}"
            + (f" | stopped_reason={summary['stopped_reason']}" if summary.get("stopped_reason") else "")
        )
        return summary
    finally:
        await pool.close()
