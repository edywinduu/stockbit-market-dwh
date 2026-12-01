INSERT INTO dwh.dim_broker (broker_code, broker_type)
SELECT
  broker_code,
  MAX(
    CASE UPPER(TRIM(COALESCE(broker_type_raw, '')))
      WHEN 'ASING' THEN 'FOREIGN'
      WHEN 'FOREIGN' THEN 'FOREIGN'
      WHEN 'PEMERINTAH' THEN 'STATE_OWNED'
      WHEN 'STATE_OWNED' THEN 'STATE_OWNED'
      WHEN 'LOKAL' THEN 'DOMESTIC'
      WHEN 'DOMESTIC' THEN 'DOMESTIC'
      ELSE NULL
    END
  ) AS broker_type
FROM staging.broksum_raw
WHERE is_processed = FALSE
GROUP BY broker_code
ON CONFLICT (broker_code) DO UPDATE
  SET broker_type = COALESCE(dwh.dim_broker.broker_type, EXCLUDED.broker_type);
