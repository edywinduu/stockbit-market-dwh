from datetime import datetime
import json
import os
import sys
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from capture.config import get_sync_db_connection
from capture.main import get_active_tickers, run_broksum_backfill, run_broksum_daily


def fetch_and_claim_job():
    """Atomically fetch the oldest PENDING job from staging.job_queue using FOR UPDATE SKIP LOCKED."""
    conn = get_sync_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT job_id, job_type, ticker, force_run, target_date, params, triggered_by
            FROM staging.job_queue
            WHERE status = 'PENDING'
            ORDER BY created_at ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED;
            """
        )
        row = cur.fetchone()
        if not row:
            conn.commit()
            return None

        job_id, job_type, ticker, force_run, target_date, params, triggered_by = row

        # Determine total tickers for progress tracking
        if ticker:
            total_tickers = 1
        else:
            try:
                total_tickers = len(get_active_tickers())
            except Exception:
                total_tickers = 0

        cur.execute(
            """
            UPDATE staging.job_queue
            SET status = 'RUNNING',
                started_at = NOW(),
                total_tickers = %s,
                processed = 0,
                success_count = 0,
                skipped_count = 0,
                failed_count = 0
            WHERE job_id = %s;
            """,
            (total_tickers, job_id),
        )
        conn.commit()

        return {
            "job_id": job_id,
            "job_type": job_type,
            "ticker": ticker,
            "force_run": force_run,
            "target_date": target_date,
            "params": params if isinstance(params, dict) else {},
            "triggered_by": triggered_by or "WEB_MANUAL",
            "total_tickers": total_tickers,
        }
    except Exception as e:
        conn.rollback()
        print(f"[QUEUE] Error claiming job: {e}")
        return None
    finally:
        cur.close()
        conn.close()


def update_job_progress(job_id: int, processed: int, total: int, success: int, skipped: int, failed: int):
    """Update progress metrics in staging.job_queue."""
    conn = get_sync_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            """
            UPDATE staging.job_queue
            SET processed = %s,
                total_tickers = %s,
                success_count = %s,
                skipped_count = %s,
                failed_count = %s
            WHERE job_id = %s;
            """,
            (processed, total, success, skipped, failed, job_id),
        )
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"[QUEUE] Failed to update progress for job #{job_id}: {e}")
    finally:
        cur.close()
        conn.close()


def finalize_job(job_id: int, status: str, summary: dict = None, error_message: str = None):
    """Mark the job as COMPLETED or FAILED."""
    conn = get_sync_db_connection()
    cur = conn.cursor()
    try:
        summary = summary or {}
        cur.execute(
            """
            UPDATE staging.job_queue
            SET status = %s,
                finished_at = NOW(),
                success_count = COALESCE(%s, success_count),
                skipped_count = COALESCE(%s, skipped_count),
                failed_count = COALESCE(%s, failed_count),
                error_message = %s
            WHERE job_id = %s;
            """,
            (
                status,
                summary.get("SUCCESS"),
                summary.get("SKIPPED"),
                summary.get("FAILED"),
                error_message,
                job_id,
            ),
        )
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"[QUEUE] Failed to finalize job #{job_id}: {e}")
    finally:
        cur.close()
        conn.close()


def process_single_job(job: dict) -> bool:
    job_id = job["job_id"]
    job_type = job["job_type"]
    ticker = job["ticker"]
    force_run = bool(job["force_run"])
    triggered_by = job["triggered_by"]

    print(
        f"[QUEUE] Executing job #{job_id} | Type: {job_type} | Ticker: {ticker or 'ALL'} | "
        f"Force: {force_run} | Triggered By: {triggered_by}"
    )

    last_update_time = [0.0]

    def on_progress(processed: int, total: int, success: int, skipped: int, failed: int):
        # Throttle DB writes: update every 3 items or on final item
        now = time.time()
        if (processed % 3 == 0) or (processed >= total) or (now - last_update_time[0] >= 5.0):
            update_job_progress(job_id, processed, total, success, skipped, failed)
            last_update_time[0] = now

    try:
        if job_type in ("BROKSUM_DAILY", "DAILY_EOD", "broksum_daily"):
            summary = run_broksum_daily(
                ticker=ticker,
                force=force_run,
                trigger=triggered_by,
                progress_callback=on_progress,
            )
        elif job_type in ("BROKSUM_BACKFILL", "backfill"):
            days = job["params"].get("days", 5)
            summary = run_broksum_backfill(
                days=days,
                ticker=ticker,
                force=force_run,
                trigger=triggered_by,
                progress_callback=on_progress,
            )
        else:
            raise ValueError(f"Unknown job_type '{job_type}'")

        finalize_job(job_id, status="COMPLETED", summary=summary)
        print(f"[QUEUE] Job #{job_id} completed successfully: {summary}")
        return True
    except Exception as e:
        err_msg = str(e)
        print(f"[QUEUE] Job #{job_id} failed with error: {err_msg}")
        finalize_job(job_id, status="FAILED", error_message=err_msg)
        return False


def start_queue_worker_loop(poll_interval: float = 2.0):
    """Continuous worker loop to poll and process pending jobs."""
    print(f"[QUEUE WORKER] Started listening for pending jobs in staging.job_queue...")
    while True:
        try:
            job = fetch_and_claim_job()
            if job:
                process_single_job(job)
            else:
                time.sleep(poll_interval)
        except Exception as e:
            print(f"[QUEUE WORKER UNCAUGHT] {e}")
            time.sleep(poll_interval * 2)
