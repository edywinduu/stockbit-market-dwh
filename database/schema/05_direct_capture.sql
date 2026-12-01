-- 05_direct_capture.sql
-- Direct Capture schema migration (idempotent, preserves legacy data).

-- A. Master emiten: dukungan auto-deactivate
ALTER TABLE staging.ref_ticker
  ADD COLUMN IF NOT EXISTS deactivated_at     TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS deactivated_reason VARCHAR(30);

-- B. Capture log: status lebih panjang + metrik durasi
ALTER TABLE staging.capture_log ALTER COLUMN status TYPE VARCHAR(20);
ALTER TABLE staging.capture_log ALTER COLUMN triggered_by TYPE VARCHAR(20);
ALTER TABLE staging.capture_log ADD COLUMN IF NOT EXISTS duration_ms INT;

-- C. Broker Summary final
CREATE TABLE IF NOT EXISTS public.broksum (
    id            BIGSERIAL PRIMARY KEY,
    trade_date    DATE NOT NULL,
    ticker        VARCHAR(10) NOT NULL,
    broker_code   VARCHAR(10) NOT NULL,
    broker_type   VARCHAR(20),                 -- 'Lokal' | 'Asing' | 'Pemerintah'
    market_board  VARCHAR(20) NOT NULL DEFAULT 'REGULER',
    buy_lot       BIGINT NOT NULL DEFAULT 0,
    buy_val       BIGINT NOT NULL DEFAULT 0,
    buy_avg       NUMERIC(14,2) NOT NULL DEFAULT 0,
    sell_lot      BIGINT NOT NULL DEFAULT 0,
    sell_val      BIGINT NOT NULL DEFAULT 0,
    sell_avg      NUMERIC(14,2) NOT NULL DEFAULT 0,
    net_lot       BIGINT NOT NULL DEFAULT 0,
    net_val       BIGINT NOT NULL DEFAULT 0,
    freq          INT NOT NULL DEFAULT 0,
    captured_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (trade_date, ticker, broker_code, market_board)
);
CREATE INDEX IF NOT EXISTS idx_broksum_date_ticker ON public.broksum (trade_date DESC, ticker);

-- D. Order Book snapshot + levels (lot sudah /100)
CREATE TABLE IF NOT EXISTS public.orderbook_snapshots (
    id            BIGSERIAL PRIMARY KEY,
    ticker        VARCHAR(10) NOT NULL,
    captured_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_price    INT,
    prev_close    INT,
    total_bid_lot BIGINT,
    total_ask_lot BIGINT,
    UNIQUE (ticker, captured_at)
);
CREATE INDEX IF NOT EXISTS idx_ob_snap_ticker_time ON public.orderbook_snapshots (ticker, captured_at DESC);

CREATE TABLE IF NOT EXISTS public.orderbook_levels (
    id           BIGSERIAL PRIMARY KEY,
    snapshot_id  BIGINT NOT NULL REFERENCES public.orderbook_snapshots(id) ON DELETE CASCADE,
    side         CHAR(1) NOT NULL CHECK (side IN ('B','O')),
    level        SMALLINT NOT NULL CHECK (level BETWEEN 1 AND 10),
    price        INT NOT NULL,
    lot          BIGINT NOT NULL,
    freq         INT NOT NULL DEFAULT 0,
    UNIQUE (snapshot_id, side, level)
);

-- E. Migrasi data lama satu kali (idempoten, aman dijalankan berulang)
DO $$
BEGIN
  IF to_regclass('staging.broksum_raw') IS NOT NULL THEN
    INSERT INTO public.broksum (
      trade_date, ticker, broker_code, broker_type, market_board,
      buy_lot, buy_val, buy_avg, sell_lot, sell_val, sell_avg,
      net_lot, net_val, freq, captured_at
    )
    SELECT
      r.trade_date,
      r.ticker,
      r.broker_code,
      CASE UPPER(COALESCE(NULLIF(TRIM(r.broker_type_raw), ''), b.broker_type, ''))
        WHEN 'ASING' THEN 'Asing'
        WHEN 'FOREIGN' THEN 'Asing'
        WHEN 'PEMERINTAH' THEN 'Pemerintah'
        WHEN 'STATE_OWNED' THEN 'Pemerintah'
        WHEN 'LOKAL' THEN 'Lokal'
        WHEN 'DOMESTIC' THEN 'Lokal'
        ELSE NULL
      END AS broker_type,
      COALESCE(NULLIF(TRIM(r.market_board), ''), 'REGULER') AS market_board,
      COALESCE(staging.parse_numeric(r.buy_lot_raw), 0)::BIGINT AS buy_lot,
      COALESCE(staging.parse_numeric(r.buy_val_raw), 0)::BIGINT AS buy_val,
      ROUND(COALESCE(staging.parse_numeric(r.buy_avg_raw), 0), 2)::NUMERIC(14,2) AS buy_avg,
      COALESCE(staging.parse_numeric(r.sell_lot_raw), 0)::BIGINT AS sell_lot,
      COALESCE(staging.parse_numeric(r.sell_val_raw), 0)::BIGINT AS sell_val,
      ROUND(COALESCE(staging.parse_numeric(r.sell_avg_raw), 0), 2)::NUMERIC(14,2) AS sell_avg,
      (COALESCE(staging.parse_numeric(r.buy_lot_raw), 0) - COALESCE(staging.parse_numeric(r.sell_lot_raw), 0))::BIGINT AS net_lot,
      (COALESCE(staging.parse_numeric(r.buy_val_raw), 0) - COALESCE(staging.parse_numeric(r.sell_val_raw), 0))::BIGINT AS net_val,
      0 AS freq,
      COALESCE(
        c.finished_at AT TIME ZONE 'Asia/Jakarta',
        c.started_at AT TIME ZONE 'Asia/Jakarta',
        r.updated_at AT TIME ZONE 'UTC',
        NOW()
      ) AS captured_at
    FROM staging.broksum_raw r
    LEFT JOIN dwh.dim_broker b ON b.broker_code = r.broker_code
    LEFT JOIN staging.capture_log c ON c.capture_id = r.capture_id
    ON CONFLICT (trade_date, ticker, broker_code, market_board) DO NOTHING;
  END IF;

  IF to_regclass('staging.orderbook_raw') IS NOT NULL THEN
    INSERT INTO public.orderbook_snapshots (
      ticker, captured_at, last_price, prev_close, total_bid_lot, total_ask_lot
    )
    SELECT
      r.ticker,
      (r.captured_at AT TIME ZONE 'Asia/Jakarta') AS captured_at,
      NULL AS last_price,
      NULL AS prev_close,
      COALESCE(SUM((COALESCE(staging.parse_numeric(r.lot_raw), 0) / 100)::BIGINT) FILTER (WHERE r.side = 'B'), 0) AS total_bid_lot,
      COALESCE(SUM((COALESCE(staging.parse_numeric(r.lot_raw), 0) / 100)::BIGINT) FILTER (WHERE r.side = 'O'), 0) AS total_ask_lot
    FROM staging.orderbook_raw r
    GROUP BY r.ticker, r.captured_at
    ON CONFLICT (ticker, captured_at) DO NOTHING;

    INSERT INTO public.orderbook_levels (
      snapshot_id, side, level, price, lot, freq
    )
    SELECT
      s.id,
      r.side,
      r.level,
      COALESCE(staging.parse_numeric(r.price_raw), 0)::INT AS price,
      (COALESCE(staging.parse_numeric(r.lot_raw), 0) / 100)::BIGINT AS lot,
      COALESCE(staging.parse_numeric(r.freq_raw), 0)::INT AS freq
    FROM staging.orderbook_raw r
    JOIN public.orderbook_snapshots s
      ON s.ticker = r.ticker
     AND s.captured_at = (r.captured_at AT TIME ZONE 'Asia/Jakarta')
    WHERE r.side IN ('B', 'O') AND r.level BETWEEN 1 AND 10
    ON CONFLICT (snapshot_id, side, level) DO NOTHING;
  END IF;
END $$;
