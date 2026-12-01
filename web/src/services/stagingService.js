const pool = require('../config/db');

async function getDashboardStats() {
  const [lastCapture, pendingOb, pendingBs, errors7d] = await Promise.all([
    pool.query(`
      SELECT capture_id, 
             capture_type AS jenis, 
             ticker, 
             started_at AS waktu_mulai, 
             finished_at AS waktu_selesai, 
             status, 
             row_count AS jumlah_baris
      FROM staging.capture_log
      ORDER BY started_at DESC
      LIMIT 1
    `),
    pool.query(`SELECT COUNT(*)::INT AS total FROM staging.orderbook_raw WHERE is_processed = FALSE`),
    pool.query(`SELECT COUNT(*)::INT AS total FROM staging.broksum_raw WHERE is_processed = FALSE`),
    pool.query(`
      SELECT COUNT(*)::INT AS total
      FROM staging.capture_log
      WHERE status IN ('FAILED', 'GAGAL') AND started_at >= NOW() - INTERVAL '7 days'
    `),
  ]);

  return {
    lastCapture: lastCapture.rows[0] || null,
    pendingOrderbook: pendingOb.rows[0].total,
    pendingBroksum: pendingBs.rows[0].total,
    errors7d: errors7d.rows[0].total,
  };
}

async function getOrderbook({ ticker, date }) {
  const params = [];
  const where = [];

  if (ticker && ticker.trim()) {
    params.push(ticker.trim().toUpperCase());
    where.push(`r.ticker = $${params.length}`);
  }
  if (date && date.trim()) {
    params.push(date.trim());
    where.push(`r.captured_at::DATE = $${params.length}::DATE`);
  }

  const whereSql = where.length ? 'WHERE ' + where.join(' AND ') : '';

  const rowsSql = `
    SELECT r.id,
           r.ticker,
           TO_CHAR(r.captured_at, 'DD/MM/YYYY HH24:MI:SS') AS captured_at,
           TO_CHAR(r.captured_at, 'YYYY-MM-DD HH24:MI:SS') AS captured_at_sort,
           r.side,
           r.level,
           COALESCE(staging.parse_numeric(r.price_raw), 0)::DOUBLE PRECISION AS price,
           COALESCE(staging.parse_numeric(r.lot_raw), 0)::DOUBLE PRECISION AS volume_shares,
           (COALESCE(staging.parse_numeric(r.lot_raw), 0) / 100.0)::DOUBLE PRECISION AS lot,
           (COALESCE(staging.parse_numeric(r.price_raw), 0) * COALESCE(staging.parse_numeric(r.lot_raw), 0))::DOUBLE PRECISION AS est_value,
           COALESCE(staging.parse_numeric(r.freq_raw), 0)::DOUBLE PRECISION AS freq,
           r.is_processed AS processed
    FROM staging.orderbook_raw r
    ${whereSql}
    ORDER BY r.captured_at DESC, r.ticker ASC, r.side ASC, r.level ASC
    LIMIT 300
  `;

  const summarySql = `
    SELECT
      COUNT(*)::INT AS total_rows,
      COUNT(DISTINCT r.ticker)::INT AS unique_tickers,
      TO_CHAR(MIN(r.captured_at), 'DD/MM/YYYY HH24:MI') AS min_time,
      TO_CHAR(MAX(r.captured_at), 'DD/MM/YYYY HH24:MI') AS max_time,
      COUNT(*) FILTER (WHERE r.is_processed = TRUE)::INT AS processed_count,
      COUNT(*) FILTER (WHERE r.is_processed = FALSE)::INT AS unprocessed_count
    FROM staging.orderbook_raw r
    ${whereSql}
  `;

  const depthSql = `
    WITH latest_snap AS (
      SELECT ticker, MAX(captured_at) AS max_captured_at
      FROM staging.orderbook_raw r
      ${whereSql}
      GROUP BY ticker
    )
    SELECT
      COUNT(DISTINCT r.ticker)::INT AS snap_ticker_count,
      MAX(r.ticker) AS snap_ticker,
      COALESCE(SUM(staging.parse_numeric(r.lot_raw) / 100.0) FILTER (WHERE r.side = 'B'), 0)::DOUBLE PRECISION AS total_bid_lot,
      COALESCE(SUM(staging.parse_numeric(r.lot_raw) / 100.0) FILTER (WHERE r.side = 'O'), 0)::DOUBLE PRECISION AS total_offer_lot,
      COALESCE(SUM(staging.parse_numeric(r.price_raw) * staging.parse_numeric(r.lot_raw)) FILTER (WHERE r.side = 'B'), 0)::DOUBLE PRECISION AS total_bid_val,
      COALESCE(SUM(staging.parse_numeric(r.price_raw) * staging.parse_numeric(r.lot_raw)) FILTER (WHERE r.side = 'O'), 0)::DOUBLE PRECISION AS total_offer_val,
      MAX(staging.parse_numeric(r.price_raw)) FILTER (WHERE r.side = 'B' AND r.level = 1)::DOUBLE PRECISION AS best_bid,
      MIN(staging.parse_numeric(r.price_raw)) FILTER (WHERE r.side = 'O' AND r.level = 1)::DOUBLE PRECISION AS best_offer
    FROM staging.orderbook_raw r
    JOIN latest_snap ls
      ON ls.ticker = r.ticker
     AND ls.max_captured_at = r.captured_at
    ${whereSql}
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
      processed_count: 0,
      unprocessed_count: 0,
    },
    depth: depthRes.rows[0] || null,
  };
}

async function getBroksum({ ticker, date }) {
  const params = [];
  const where = [];

  if (ticker && ticker.trim()) {
    params.push(ticker.trim().toUpperCase());
    where.push(`r.ticker = $${params.length}`);
  }
  if (date && date.trim()) {
    params.push(date.trim());
    where.push(`r.trade_date = $${params.length}::DATE`);
  }

  const whereSql = where.length ? 'WHERE ' + where.join(' AND ') : '';

  const rowsSql = `
    SELECT r.id,
           r.ticker,
           TO_CHAR(r.trade_date, 'YYYY-MM-DD') AS trade_date,
           r.broker_code,
           COALESCE(b.broker_name, '') AS broker_name,
           CASE UPPER(COALESCE(NULLIF(TRIM(r.broker_type_raw), ''), b.broker_type, ''))
             WHEN 'ASING' THEN 'Asing'
             WHEN 'FOREIGN' THEN 'Asing'
             WHEN 'PEMERINTAH' THEN 'Pemerintah'
             WHEN 'STATE_OWNED' THEN 'Pemerintah'
             WHEN 'LOKAL' THEN 'Lokal'
             WHEN 'DOMESTIC' THEN 'Lokal'
             ELSE 'Tidak Diketahui'
           END AS broker_type,
           COALESCE(NULLIF(TRIM(r.market_board), ''), 'REGULER') AS market_board,
           COALESCE(staging.parse_numeric(r.buy_lot_raw), 0)::DOUBLE PRECISION AS buy_lot,
           COALESCE(staging.parse_numeric(r.buy_val_raw), 0)::DOUBLE PRECISION AS buy_val,
           COALESCE(staging.parse_numeric(r.buy_avg_raw), 0)::DOUBLE PRECISION AS buy_avg,
           COALESCE(staging.parse_numeric(r.sell_lot_raw), 0)::DOUBLE PRECISION AS sell_lot,
           COALESCE(staging.parse_numeric(r.sell_val_raw), 0)::DOUBLE PRECISION AS sell_val,
           COALESCE(staging.parse_numeric(r.sell_avg_raw), 0)::DOUBLE PRECISION AS sell_avg,
           (COALESCE(staging.parse_numeric(r.buy_lot_raw), 0) - COALESCE(staging.parse_numeric(r.sell_lot_raw), 0))::DOUBLE PRECISION AS net_lot,
           (COALESCE(staging.parse_numeric(r.buy_val_raw), 0) - COALESCE(staging.parse_numeric(r.sell_val_raw), 0))::DOUBLE PRECISION AS net_val,
           TO_CHAR(COALESCE(c.finished_at, c.started_at, r.updated_at + INTERVAL '7 hours'), 'DD/MM/YYYY HH24:MI:SS') AS captured_at,
           TO_CHAR(COALESCE(c.finished_at, c.started_at, r.updated_at + INTERVAL '7 hours'), 'YYYY-MM-DD HH24:MI:SS') AS captured_at_sort,
           r.is_processed AS processed
    FROM staging.broksum_raw r
    LEFT JOIN dwh.dim_broker b ON b.broker_code = r.broker_code
    LEFT JOIN staging.capture_log c ON c.capture_id = r.capture_id
    ${whereSql}
    ORDER BY r.trade_date DESC, r.ticker ASC, ABS(COALESCE(staging.parse_numeric(r.buy_val_raw), 0) - COALESCE(staging.parse_numeric(r.sell_val_raw), 0)) DESC, r.broker_code ASC
    LIMIT 300
  `;

  const summarySql = `
    SELECT
      COUNT(*)::INT AS total_rows,
      COUNT(DISTINCT r.ticker)::INT AS unique_tickers,
      TO_CHAR(MIN(r.trade_date), 'YYYY-MM-DD') AS min_date,
      TO_CHAR(MAX(r.trade_date), 'YYYY-MM-DD') AS max_date,
      COUNT(*) FILTER (WHERE r.is_processed = TRUE)::INT AS processed_count,
      COUNT(*) FILTER (WHERE r.is_processed = FALSE)::INT AS unprocessed_count
    FROM staging.broksum_raw r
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
      min_date: null,
      max_date: null,
      processed_count: 0,
      unprocessed_count: 0,
    },
  };
}

async function getCaptureLogs() {
  const { rows } = await pool.query(`
    SELECT capture_id, 
           capture_type AS jenis, 
           ticker, 
           started_at AS waktu_mulai, 
           finished_at AS waktu_selesai, 
           status, 
           row_count AS jumlah_baris, 
           error_message AS pesan_error, 
           triggered_by AS pemicu
    FROM staging.capture_log
    ORDER BY started_at DESC
    LIMIT 200
  `);
  return rows;
}

async function getDwhSummary() {
  const [broksum, orderbook] = await Promise.all([
    pool.query(`
      SELECT t.calendar_date AS tanggal, s.ticker, b.broker_code,
             f.buy_lot, f.buy_value, f.sell_lot, f.sell_value, f.net_lot, f.net_value
      FROM dwh.fact_broker_summary f
      JOIN dwh.dim_date t ON t.date_key = f.date_key
      JOIN dwh.dim_stock s ON s.stock_key = f.stock_key
      JOIN dwh.dim_broker b ON b.broker_key = f.broker_key
      ORDER BY t.calendar_date DESC, s.ticker ASC, f.net_value DESC
      LIMIT 200
    `),
    pool.query(`
      SELECT t.calendar_date AS tanggal, s.ticker, v.total_bid_lot, v.total_offer_lot, v.spread
      FROM dwh.v_orderbook_summary v
      JOIN dwh.dim_date t ON t.date_key = v.date_key
      JOIN dwh.dim_stock s ON s.stock_key = v.stock_key
      ORDER BY t.calendar_date DESC, s.ticker ASC
      LIMIT 100
    `),
  ]);

  return {
    factBroksum: broksum.rows,
    orderbookRingkas: orderbook.rows,
  };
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
  getDwhSummary,
  getActiveCaptureJob,
  getRecentJobs,
  enqueueBroksumJob,
};
