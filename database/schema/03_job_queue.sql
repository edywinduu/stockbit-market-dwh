CREATE SCHEMA IF NOT EXISTS staging;

-- Table to manage asynchronous job executions requested via Web UI or CLI
CREATE TABLE IF NOT EXISTS staging.job_queue (
  job_id         BIGSERIAL PRIMARY KEY,
  job_type       VARCHAR(50) NOT NULL,          -- 'BROKSUM_DAILY', 'BROKSUM_BACKFILL', 'ORDERBOOK'
  ticker         VARCHAR(10),                   -- NULL for all tickers, or specific ticker (e.g. 'BBCA')
  force_run      BOOLEAN DEFAULT FALSE,
  target_date    DATE,
  params         JSONB DEFAULT '{}'::jsonb,
  status         VARCHAR(20) DEFAULT 'PENDING', -- 'PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED'
  total_tickers  INT DEFAULT 0,
  processed      INT DEFAULT 0,
  success_count  INT DEFAULT 0,
  skipped_count  INT DEFAULT 0,
  failed_count   INT DEFAULT 0,
  error_message  TEXT,
  triggered_by   VARCHAR(50) DEFAULT 'WEB_MANUAL',
  created_at     TIMESTAMP DEFAULT NOW(),
  started_at     TIMESTAMP,
  finished_at    TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_job_queue_status_created
  ON staging.job_queue (status, created_at);
