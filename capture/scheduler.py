import asyncio
from datetime import datetime
import os
import sys
import threading
import time
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
import schedule

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from capture import config
from capture.main import get_active_tickers, get_auth_header, run_broksum_daily
from capture.orderbook_job import run_orderbook
from capture.queue_worker import start_queue_worker_loop

load_dotenv()

WIB_TZ = ZoneInfo("Asia/Jakarta")


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("true", "1", "yes", "on")


SCHEDULER_ENABLED = _env_bool("SCHEDULER_ENABLED", config.SCHEDULER_ENABLED)
ORDERBOOK_SCHEDULER_ENABLED = _env_bool("ORDERBOOK_SCHEDULER_ENABLED", config.ORDERBOOK_SCHEDULER_ENABLED)


def job_broksum_daily():
    now_wib = datetime.now(WIB_TZ)
    if now_wib.weekday() < 5:
        print(f"[{now_wib}] Starting scheduled Daily EOD Broker Summary capture...")
        run_broksum_daily(trigger="SCHEDULER")


def start_orderbook_loop_thread():
    """Run watchlist Order Book polling in a background daemon thread."""
    def _runner():
        asyncio.run(run_orderbook(scope="watchlist", once=False, ignore_market_hours=False, trigger="SCHEDULER"))

    t = threading.Thread(target=_runner, daemon=True, name="OrderbookPollingWorker")
    t.start()
    return t


def configure_schedules(
    scheduler_enabled: bool | None = None,
    orderbook_enabled: bool | None = None,
) -> int:
    """Register scheduled jobs only when explicitly enabled via environment flags."""
    broksum_on = _env_bool("SCHEDULER_ENABLED", False) if scheduler_enabled is None else scheduler_enabled
    orderbook_on = (
        _env_bool("ORDERBOOK_SCHEDULER_ENABLED", False) if orderbook_enabled is None else orderbook_enabled
    )

    schedule.clear()

    if broksum_on:
        schedule.every().monday.at("16:15").do(job_broksum_daily)
        schedule.every().tuesday.at("16:15").do(job_broksum_daily)
        schedule.every().wednesday.at("16:15").do(job_broksum_daily)
        schedule.every().thursday.at("16:15").do(job_broksum_daily)
        schedule.every().friday.at("16:15").do(job_broksum_daily)
    else:
        print(
            "[WARN] SCHEDULER_ENABLED=false — Semua job terjadwal "
            "(Broksum harian 16:15 WIB) DINONAKTIFKAN untuk mengamankan kuota."
        )

    if orderbook_on:
        print("[INFO] ORDERBOOK_SCHEDULER_ENABLED=true — Watchlist Order Book polling aktif.")
    else:
        print("[WARN] ORDERBOOK_SCHEDULER_ENABLED=false — Scheduler otomatis Order Book DINONAKTIFKAN.")

    return len(schedule.get_jobs())


if __name__ == "__main__":
    now_wib = datetime.now(WIB_TZ)
    job_count = configure_schedules()
    token = get_auth_header()
    try:
        active_count = len(get_active_tickers())
    except Exception as e:
        active_count = 0
        print(f"[{now_wib}] Warning: failed reading staging.ref_ticker ({e})")

    print(
        f"[{now_wib}] Scheduler started (Asia/Jakarta) | "
        f"SCHEDULER_ENABLED={_env_bool('SCHEDULER_ENABLED', False)} | "
        f"ORDERBOOK_SCHEDULER_ENABLED={_env_bool('ORDERBOOK_SCHEDULER_ENABLED', False)} | "
        f"Scheduled jobs: {job_count} | "
        f"Active tickers: {active_count} | Auth: {'OK' if token else 'MISSING'}"
    )

    if _env_bool("ORDERBOOK_SCHEDULER_ENABLED", False):
        start_orderbook_loop_thread()

    # Start asynchronous queue listener for web manual triggers and on-demand jobs
    worker_thread = threading.Thread(
        target=start_queue_worker_loop,
        kwargs={"poll_interval": 2.0},
        daemon=True,
        name="CaptureQueueWorker",
    )
    worker_thread.start()
    print(f"[{now_wib}] CaptureQueueWorker thread started. Listening for staging.job_queue triggers...")

    while True:
        schedule.run_pending()
        time.sleep(1)
