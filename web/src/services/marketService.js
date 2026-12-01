const pool = require('../config/db');

async function getDashboardStats() {
  const [lastCapture, broksumToday, orderbookToday, inactiveTickers, errors7d] = await Promise.all([
    pool.query(`
      SELECT capture_id,
             COALESCE(job_type, capture_type) AS jenis,
             ticker,
             TO_CHAR(trade_date, 'YYYY-MM-DD') AS trade_date,
             started_at AS waktu_mulai,
             finished_at AS waktu_selesai,
             status,
             row_count AS jumlah_baris,
             duration_ms
      FROM staging.capture_log
      ORDER BY COALESCE(finished_at, started_at) DESC
      LIMIT 1
    `),
    pool.query(`
      SELECT COUNT(*)::INT AS total
      FROM public.broksum
      WHERE trade_date = (NOW() AT TIME ZONE 'Asia/Jakarta')::DATE
    `),
    pool.query(`
      SELECT COUNT(*)::INT AS total
      FROM public.orderbook_snapshots
      WHERE (captured_at AT TIME ZONE 'Asia/Jakarta')::DATE = (NOW() AT TIME ZONE 'Asia/Jakarta')::DATE
    `),
    pool.query(`SELECT COUNT(*)::INT AS total FROM staging.ref_ticker WHERE is_active = FALSE`),
    pool.query(`
      SELECT COUNT(*)::INT AS total
      FROM staging.capture_log
      WHERE status IN ('FAILED', 'GAGAL', 'PAYWALLED')
        AND started_at >= NOW() - INTERVAL '7 days'
    `),
  ]);

  return {
    lastCapture: lastCapture.rows[0] || null,
    broksumToday: broksumToday.rows[0].total,
    orderbookSnapshotsToday: orderbookToday.rows[0].total,
    inactiveTickers: inactiveTickers.rows[0].total,
    errors7d: errors7d.rows[0].total,
  };
}

async function getOrderbook({ ticker, date }) {
  const params = [];
  const where = [];

  if (ticker && ticker.trim()) {
    params.push(ticker.trim().toUpperCase());
    where.push(`s.ticker = $${params.length}`);
  }
  if (date && date.trim()) {
    params.push(date.trim());
    where.push(`(s.captured_at AT TIME ZONE 'Asia/Jakarta')::DATE = $${params.length}::DATE`);
  }

  const whereSql = where.length ? 'WHERE ' + where.join(' AND ') : '';

  const rowsSql = `
    SELECT l.id,
           s.ticker,
           TO_CHAR(s.captured_at AT TIME ZONE 'Asia/Jakarta', 'DD/MM/YYYY HH24:MI:SS') AS captured_at,
           TO_CHAR(s.captured_at AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS') AS captured_at_sort,
           l.side,
           l.level,
           l.price,
           l.lot,
           (l.price * l.lot * 100) AS est_value,
           l.freq
    FROM public.orderbook_levels l
    JOIN public.orderbook_snapshots s ON s.id = l.snapshot_id
    ${whereSql}
    ORDER BY s.captured_at DESC, s.ticker ASC, l.side ASC, l.level ASC
    LIMIT 300
  `;

  const summarySql = `
    WITH latest_snap AS (
      SELECT DISTINCT ON (s.ticker)
             s.ticker, s.total_bid_lot, s.total_ask_lot
      FROM public.orderbook_snapshots s
      ${whereSql}
      ORDER BY s.ticker, s.captured_at DESC
    )
    SELECT
      COUNT(l.id)::INT AS total_rows,
      COUNT(DISTINCT s.ticker)::INT AS unique_tickers,
      TO_CHAR(MIN(s.captured_at) AT TIME ZONE 'Asia/Jakarta', 'DD/MM/YYYY HH24:MI') AS min_time,
      TO_CHAR(MAX(s.captured_at) AT TIME ZONE 'Asia/Jakarta', 'DD/MM/YYYY HH24:MI') AS max_time,
      COALESCE((SELECT SUM(total_bid_lot) FROM latest_snap), 0) AS latest_bid_lot,
      COALESCE((SELECT SUM(total_ask_lot) FROM latest_snap), 0) AS latest_ask_lot
    FROM public.orderbook_snapshots s
    LEFT JOIN public.orderbook_levels l ON l.snapshot_id = s.id
    ${whereSql}
  `;

  const depthSql = `
    WITH latest_snap AS (
      SELECT DISTINCT ON (s.ticker)
             s.id, s.ticker, s.last_price, s.prev_close, s.total_bid_lot, s.total_ask_lot
      FROM public.orderbook_snapshots s
      ${whereSql}
      ORDER BY s.ticker, s.captured_at DESC
    )
    SELECT
      COUNT(DISTINCT ls.ticker)::INT AS snap_ticker_count,
      MAX(ls.ticker) AS snap_ticker,
      MAX(ls.last_price) AS last_price,
      MAX(ls.prev_close) AS prev_close,
      COALESCE(MAX(ls.total_bid_lot), 0) AS total_bid_lot,
      COALESCE(MAX(ls.total_ask_lot), 0) AS total_offer_lot,
      COALESCE(SUM(l.price * l.lot * 100) FILTER (WHERE l.side = 'B'), 0) AS total_bid_val,
      COALESCE(SUM(l.price * l.lot * 100) FILTER (WHERE l.side = 'O'), 0) AS total_offer_val,
      MAX(l.price) FILTER (WHERE l.side = 'B' AND l.level = 1) AS best_bid,
      MIN(l.price) FILTER (WHERE l.side = 'O' AND l.level = 1) AS best_offer
    FROM latest_snap ls
    LEFT JOIN public.orderbook_levels l ON l.snapshot_id = ls.id
  `;

  const [rowsRes, summaryRes, depthRes] = await Promise.all([
    pool.query(rowsSql, params),
    pool.query(summarySql, params),
    pool.query(depthSql, params),
  ]);

  return {
    rows: rowsRes.rows,
    summary: summaryRes.rows[0] || {
      total_rows: 0,
      unique_tickers: 0,
      min_time: null,
      max_time: null,
      latest_bid_lot: 0,
      latest_ask_lot: 0,
    },
    depth: depthRes.rows[0] || null,
  };
}

async function getBroksum({ ticker, date }) {
  const params = [];
  const where = [];

  if (ticker && ticker.trim()) {
    params.push(ticker.trim().toUpperCase());
    where.push(`b.ticker = $${params.length}`);
  }
  if (date && date.trim()) {
    params.push(date.trim());
    where.push(`b.trade_date = $${params.length}::DATE`);
  }

  const whereSql = where.length ? 'WHERE ' + where.join(' AND ') : '';

  const rowsSql = `
    SELECT b.id,
           b.ticker,
           TO_CHAR(b.trade_date, 'YYYY-MM-DD') AS trade_date,
           b.broker_code,
           COALESCE(d.broker_name, '') AS broker_name,
           COALESCE(
             NULLIF(TRIM(b.broker_type), ''),
             CASE UPPER(COALESCE(d.broker_type, ''))
               WHEN 'FOREIGN' THEN 'Asing'
               WHEN 'STATE_OWNED' THEN 'Pemerintah'
               WHEN 'DOMESTIC' THEN 'Lokal'
               ELSE NULL
             END,
             'Tidak Diketahui'
           ) AS broker_type,
           COALESCE(NULLIF(TRIM(b.market_board), ''), 'REGULER') AS market_board,
           b.buy_lot,
           b.buy_val,
           b.buy_avg,
           b.sell_lot,
           b.sell_val,
           b.sell_avg,
           b.net_lot,
           b.net_val,
           b.freq,
           TO_CHAR(b.captured_at AT TIME ZONE 'Asia/Jakarta', 'DD/MM/YYYY HH24:MI:SS') AS captured_at,
           TO_CHAR(b.captured_at AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS') AS captured_at_sort
    FROM public.broksum b
    LEFT JOIN dwh.dim_broker d ON d.broker_code = b.broker_code
    ${whereSql}
    ORDER BY b.trade_date DESC, b.ticker ASC, ABS(b.net_val) DESC, b.broker_code ASC
    LIMIT 300
  `;

  const summarySql = `
    SELECT
      COUNT(*)::INT AS total_rows,
      COUNT(DISTINCT b.ticker)::INT AS unique_tickers,
      COUNT(DISTINCT b.broker_code)::INT AS unique_brokers,
      TO_CHAR(MIN(b.trade_date), 'YYYY-MM-DD') AS min_date,
      TO_CHAR(MAX(b.trade_date), 'YYYY-MM-DD') AS max_date,
      TO_CHAR(MAX(b.captured_at) AT TIME ZONE 'Asia/Jakarta', 'DD/MM/YYYY HH24:MI:SS') AS last_captured_at
    FROM public.broksum b
    ${whereSql}
  `;

  const [rowsRes, summaryRes] = await Promise.all([
    pool.query(rowsSql, params),
    pool.query(summarySql, params),
  ]);

  return {
    rows: rowsRes.rows,
    summary: summaryRes.rows[0] || {
      total_rows: 0,
      unique_tickers: 0,
      unique_brokers: 0,
      min_date: null,
      max_date: null,
      last_captured_at: null,
    },
  };
}

async function getCaptureLogs() {
  const { rows } = await pool.query(`
    SELECT capture_id,
           COALESCE(job_type, capture_type) AS jenis,
           ticker,
           TO_CHAR(trade_date, 'YYYY-MM-DD') AS trade_date,
           started_at AS waktu_mulai,
           finished_at AS waktu_selesai,
           status,
           row_count AS jumlah_baris,
           duration_ms,
           error_message AS pesan_error,
           triggered_by AS pemicu
    FROM staging.capture_log
    ORDER BY COALESCE(finished_at, started_at) DESC
    LIMIT 200
  `);
  return rows;
}

async function getActiveCaptureJob() {
  const { rows } = await pool.query(`
    SELECT job_id, job_type, ticker, force_run, status, total_tickers, processed,
           success_count, skipped_count, failed_count, error_message, triggered_by,
           created_at, started_at, finished_at
    FROM staging.job_queue
    WHERE status IN ('PENDING', 'RUNNING')
    ORDER BY created_at DESC
    LIMIT 1
  `);
  return rows[0] || null;
}

async function getRecentJobs(limit = 5) {
  const { rows } = await pool.query(`
    SELECT job_id, job_type, ticker, force_run, status, total_tickers, processed,
           success_count, skipped_count, failed_count, error_message, triggered_by,
           created_at, started_at, finished_at
    FROM staging.job_queue
    ORDER BY created_at DESC
    LIMIT $1
  `, [limit]);
  return rows;
}

async function enqueueBroksumJob({ ticker = null, forceRun = false, triggeredBy = 'WEB_MANUAL' }) {
  const active = await getActiveCaptureJob();
  if (active) {
    return {
      success: false,
      message: `Pekerjaan capture #${active.job_id} (${active.job_type}) masih berjalan (${active.processed || 0}/${active.total_tickers || 0}). Harap tunggu hingga selesai.`,
      jobId: active.job_id,
    };
  }

  const cleanTicker = ticker && ticker.trim() ? ticker.trim().toUpperCase() : null;
  const { rows } = await pool.query(`
    INSERT INTO staging.job_queue (job_type, ticker, force_run, triggered_by, status)
    VALUES ('BROKSUM_DAILY', $1, $2, $3, 'PENDING')
    RETURNING job_id, job_type, ticker, force_run, status, created_at
  `, [cleanTicker, Boolean(forceRun), triggeredBy]);

  return {
    success: true,
    message: `Permintaan capture EOD Broksum #${rows[0].job_id} berhasil masuk antrean worker.`,
    job: rows[0],
  };
}

module.exports = {
  getDashboardStats,
  getOrderbook,
  getBroksum,
  getCaptureLogs,
  getActiveCaptureJob,
  getRecentJobs,
  enqueueBroksumJob,
};
