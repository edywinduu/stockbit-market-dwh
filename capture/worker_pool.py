import asyncio
from dataclasses import dataclass, field
from datetime import date, datetime
import random
import time
from typing import Any, Awaitable, Callable

from capture import config
from capture.client import FetchResult, Outcome
from capture.rate_limiter import AsyncTokenBucket, AuthGate, SharedCooldown


@dataclass
class WorkUnit:
    ticker: str
    trade_date: date
    board: str = "MARKET_BOARD_REGULER"
    attempt: int = 0
    empty_attempts: int = 0


@dataclass
class UnitResult:
    job_type: str
    ticker: str
    trade_date: date
    started_at: datetime
    finished_at: datetime
    status: str
    row_count: int = 0
    error_message: str | None = None
    trigger: str = "MANUAL"
    duration_ms: int = 0
    rows: list[Any] = field(default_factory=list)
    deactivate_ticker: bool = False


async def run_pool(
    units: list[WorkUnit],
    *,
    fetch_fn: Callable[[WorkUnit], Awaitable[FetchResult]],
    parse_fn: Callable[[WorkUnit, dict[str, Any]], list[Any]],
    flush_fn: Callable[[list[UnitResult]], Awaitable[None]],
    refresh_auth_fn: Callable[[str], Awaitable[str | None]] | None = None,
    get_auth_token_fn: Callable[[], str] | None = None,
    set_auth_token_fn: Callable[[str], None] | None = None,
    job_type: str = "broksum",
    trigger: str = "MANUAL",
    workers: int | None = None,
    rate_limit_rps: float | None = None,
    jitter_min_ms: int | None = None,
    jitter_max_ms: int | None = None,
    batch_size: int | None = None,
    max_retries: int | None = None,
    backoff_base_sec: float | None = None,
    soft_throttle_cooldown_sec: float | None = None,
    soft_throttle_streak: int | None = None,
    empty_max_attempts: int | None = None,
    not_found_circuit_pct: float | None = None,
    initial_skipped: int = 0,
    total_units: int | None = None,
    progress_callback: Callable[..., None] | None = None,
) -> dict[str, Any]:
    """
    Execute WorkUnits concurrently with N async workers and a single BatchWriter task.
    Guarantees atomic flush per batch and resilient HTTP status handling.
    """
    worker_count = max(1, workers or config.WORKERS)
    rps = rate_limit_rps if rate_limit_rps is not None else config.RATE_LIMIT_RPS
    j_min = jitter_min_ms if jitter_min_ms is not None else config.JITTER_MIN_MS
    j_max = jitter_max_ms if jitter_max_ms is not None else config.JITTER_MAX_MS
    b_size = max(1, batch_size or config.BATCH_SIZE)
    retries_limit = max_retries if max_retries is not None else config.MAX_RETRIES
    base_sec = backoff_base_sec if backoff_base_sec is not None else config.BACKOFF_BASE_SEC
    st_cooldown_sec = (
        soft_throttle_cooldown_sec
        if soft_throttle_cooldown_sec is not None
        else config.SOFT_THROTTLE_COOLDOWN_SEC
    )
    st_streak = soft_throttle_streak if soft_throttle_streak is not None else config.SOFT_THROTTLE_STREAK
    empty_limit = empty_max_attempts if empty_max_attempts is not None else config.EMPTY_MAX_ATTEMPTS
    nf_circuit_pct = (
        not_found_circuit_pct if not_found_circuit_pct is not None else config.NOT_FOUND_CIRCUIT_PCT
    )

    summary: dict[str, Any] = {
        "SUCCESS": 0,
        "ZERO": 0,
        "NOT_FOUND": 0,
        "PAYWALLED": 0,
        "FAILED": 0,
        "SKIPPED": initial_skipped,
        "stopped_reason": None,
    }

    if not units:
        if progress_callback and total_units:
            try:
                progress_callback(
                    processed=initial_skipped,
                    total=total_units,
                    success=0,
                    skipped=initial_skipped,
                    failed=0,
                )
            except Exception:
                pass
        return summary

    total_expected = total_units if total_units is not None else (len(units) + initial_skipped)
    bucket = AsyncTokenBucket(rate=rps, capacity=max(1.0, rps), jitter_min_ms=j_min, jitter_max_ms=j_max)
    cooldown = SharedCooldown()
    auth_gate = AuthGate()

    work_q: asyncio.Queue[WorkUnit] = asyncio.Queue()
    for u in units:
        work_q.put_nowait(u)

    results_q: asyncio.Queue[UnitResult | None] = asyncio.Queue()
    stop_event = asyncio.Event()

    state = {
        "empty_streak": 0,
        "completed_requests": 0,
        "not_found_requests": 0,
        "nf_tripped": False,
        "processed": initial_skipped,
        "cb_success": 0,
        "cb_skipped": initial_skipped,
        "cb_failed": 0,
    }
    state_lock = asyncio.Lock()

    async def _flush_buffer(buf: list[UnitResult]) -> None:
        if not buf:
            return
        await flush_fn(buf)
        for item in buf:
            summary[item.status] = summary.get(item.status, 0) + 1
            state["processed"] += 1
            if item.status in ("SUCCESS", "ZERO"):
                state["cb_success"] += 1
            elif item.status == "NOT_FOUND":
                state["cb_skipped"] += 1
            else:
                state["cb_failed"] += 1
        buf.clear()

        if progress_callback:
            try:
                progress_callback(
                    processed=state["processed"],
                    total=total_expected,
                    success=state["cb_success"],
                    skipped=state["cb_skipped"],
                    failed=state["cb_failed"],
                )
            except Exception as cb_err:
                print(f"[WARN] Progress callback error: {cb_err}")

    async def batch_writer() -> None:
        buffer: list[UnitResult] = []
        while True:
            item = await results_q.get()
            if item is None:
                results_q.task_done()
                break
            buffer.append(item)
            results_q.task_done()
            if len(buffer) >= b_size:
                await _flush_buffer(buffer)
        await _flush_buffer(buffer)

    def _drain_work_queue() -> None:
        while not work_q.empty():
            try:
                work_q.get_nowait()
                work_q.task_done()
            except asyncio.QueueEmpty:
                break

    async def worker_loop(worker_id: int) -> None:
        while not stop_event.is_set():
            try:
                unit = await asyncio.wait_for(work_q.get(), timeout=0.05)
            except asyncio.TimeoutError:
                if work_q.empty() and results_q.empty():
                    # Check if any active tasks remain via join semantics handled outside;
                    # wait_for avoids hanging on stop_event.
                    continue
                continue

            if stop_event.is_set():
                work_q.task_done()
                continue

            started_at = datetime.now()
            t0 = time.monotonic()
            requeued = False
            try:
                await auth_gate.wait()
                await cooldown.wait()
                if stop_event.is_set():
                    continue

                await bucket.acquire()
                if stop_event.is_set():
                    continue

                res = await fetch_fn(unit)
                elapsed_ms = res.duration_ms or int((time.monotonic() - t0) * 1000)
                finished_at = datetime.now()

                if res.outcome == Outcome.UNAUTHORIZED:
                    failed_tok = get_auth_token_fn() if get_auth_token_fn else ""
                    if refresh_auth_fn is None:
                        stop_event.set()
                        summary["stopped_reason"] = "UNAUTHORIZED"
                        _drain_work_queue()
                        continue

                    new_tok = await auth_gate.pause_and_refresh(refresh_auth_fn, failed_tok)
                    if new_tok:
                        if set_auth_token_fn:
                            set_auth_token_fn(new_tok)
                        # Requeue without incrementing attempt and without logging FAILED
                        work_q.put_nowait(
                            WorkUnit(
                                ticker=unit.ticker,
                                trade_date=unit.trade_date,
                                board=unit.board,
                                attempt=unit.attempt,
                                empty_attempts=unit.empty_attempts,
                            )
                        )
                        requeued = True
                    else:
                        print("[AUTH] Token refresh timed out — menghentikan run agar dapat di-resume.")
                        stop_event.set()
                        summary["stopped_reason"] = "AUTH_TIMEOUT"
                        _drain_work_queue()
                    continue

                if res.outcome == Outcome.PAYWALLED:
                    print(f"[PAYWALL] HTTP 402 pada {unit.ticker} ({unit.trade_date}) — menghentikan run & flush buffer.")
                    summary["stopped_reason"] = "PAYWALLED"
                    stop_event.set()
                    await results_q.put(
                        UnitResult(
                            job_type=job_type,
                            ticker=unit.ticker,
                            trade_date=unit.trade_date,
                            started_at=started_at,
                            finished_at=finished_at,
                            status="PAYWALLED",
                            row_count=0,
                            error_message=res.error or "HTTP 402 Payment Required (Paywall)",
                            trigger=trigger,
                            duration_ms=elapsed_ms,
                        )
                    )
                    _drain_work_queue()
                    continue

                if res.outcome == Outcome.NOT_FOUND:
                    async with state_lock:
                        state["empty_streak"] = 0
                        state["completed_requests"] += 1
                        state["not_found_requests"] += 1
                        pct = (state["not_found_requests"] / state["completed_requests"]) * 100.0
                        if state["completed_requests"] >= 20 and pct > nf_circuit_pct:
                            state["nf_tripped"] = True
                            summary["stopped_reason"] = "NOT_FOUND_CIRCUIT_BREAKER"
                            stop_event.set()
                            print(
                                f"[CIRCUIT BREAKER] {state['not_found_requests']}/{state['completed_requests']} "
                                f"({pct:.1f}% > {nf_circuit_pct}%) berstatus 404 — run dihentikan tanpa menonaktifkan batch!"
                            )
                            _drain_work_queue()
                            continue

                    await results_q.put(
                        UnitResult(
                            job_type=job_type,
                            ticker=unit.ticker,
                            trade_date=unit.trade_date,
                            started_at=started_at,
                            finished_at=finished_at,
                            status="NOT_FOUND",
                            row_count=0,
                            error_message=res.error or "HTTP 404 Not Found",
                            trigger=trigger,
                            duration_ms=elapsed_ms,
                            deactivate_ticker=True,
                        )
                    )
                    continue

                if res.outcome == Outcome.RETRYABLE:
                    if unit.attempt < retries_limit:
                        exp_delay = base_sec * (2 ** unit.attempt) + random.uniform(0.05, 0.25)
                        wait_delay = max(res.retry_after or 0.0, exp_delay)
                        if res.status_code == 429:
                            cooldown.trigger(wait_delay, f"HTTP 429 on {unit.ticker}")
                        else:
                            await asyncio.sleep(wait_delay)
                        work_q.put_nowait(
                            WorkUnit(
                                ticker=unit.ticker,
                                trade_date=unit.trade_date,
                                board=unit.board,
                                attempt=unit.attempt + 1,
                                empty_attempts=unit.empty_attempts,
                            )
                        )
                        requeued = True
                        continue

                    async with state_lock:
                        state["completed_requests"] += 1
                    await results_q.put(
                        UnitResult(
                            job_type=job_type,
                            ticker=unit.ticker,
                            trade_date=unit.trade_date,
                            started_at=started_at,
                            finished_at=finished_at,
                            status="FAILED",
                            row_count=0,
                            error_message=res.error or f"Exhausted {retries_limit} retries",
                            trigger=trigger,
                            duration_ms=elapsed_ms,
                        )
                    )
                    continue

                if res.outcome == Outcome.EMPTY:
                    next_empty = unit.empty_attempts + 1
                    async with state_lock:
                        state["empty_streak"] += 1
                        if state["empty_streak"] >= st_streak:
                            cooldown.trigger(
                                st_cooldown_sec,
                                f"Soft-throttle ({state['empty_streak']} consecutive empty 200 responses)",
                            )
                            state["empty_streak"] = 0

                    if next_empty < empty_limit:
                        work_q.put_nowait(
                            WorkUnit(
                                ticker=unit.ticker,
                                trade_date=unit.trade_date,
                                board=unit.board,
                                attempt=unit.attempt,
                                empty_attempts=next_empty,
                            )
                        )
                        requeued = True
                        continue

                    async with state_lock:
                        state["completed_requests"] += 1
                    await results_q.put(
                        UnitResult(
                            job_type=job_type,
                            ticker=unit.ticker,
                            trade_date=unit.trade_date,
                            started_at=started_at,
                            finished_at=finished_at,
                            status="ZERO",
                            row_count=0,
                            error_message=None,
                            trigger=trigger,
                            duration_ms=elapsed_ms,
                        )
                    )
                    continue

                if res.outcome == Outcome.OK:
                    async with state_lock:
                        state["empty_streak"] = 0
                        state["completed_requests"] += 1
                    parsed_rows = parse_fn(unit, res.data or {})
                    status = "SUCCESS" if parsed_rows else "ZERO"
                    await results_q.put(
                        UnitResult(
                            job_type=job_type,
                            ticker=unit.ticker,
                            trade_date=unit.trade_date,
                            started_at=started_at,
                            finished_at=finished_at,
                            status=status,
                            row_count=len(parsed_rows),
                            error_message=None,
                            trigger=trigger,
                            duration_ms=elapsed_ms,
                            rows=parsed_rows,
                        )
                    )
                    continue

                # Outcome.FATAL
                async with state_lock:
                    state["completed_requests"] += 1
                await results_q.put(
                    UnitResult(
                        job_type=job_type,
                        ticker=unit.ticker,
                        trade_date=unit.trade_date,
                        started_at=started_at,
                        finished_at=finished_at,
                        status="FAILED",
                        row_count=0,
                        error_message=res.error or f"Fatal HTTP {res.status_code}",
                        trigger=trigger,
                        duration_ms=elapsed_ms,
                    )
                )

            except Exception as exc:
                await results_q.put(
                    UnitResult(
                        job_type=job_type,
                        ticker=unit.ticker,
                        trade_date=unit.trade_date,
                        started_at=started_at,
                        finished_at=datetime.now(),
                        status="FAILED",
                        row_count=0,
                        error_message=str(exc),
                        trigger=trigger,
                        duration_ms=int((time.monotonic() - t0) * 1000),
                    )
                )
            finally:
                work_q.task_done()

    writer_task = asyncio.create_task(batch_writer())
    worker_tasks = [asyncio.create_task(worker_loop(i)) for i in range(worker_count)]

    await work_q.join()
    stop_event.set()
    cooldown.cancel()

    for t in worker_tasks:
        t.cancel()
    await asyncio.gather(*worker_tasks, return_exceptions=True)

    await results_q.put(None)
    await writer_task
    return summary
