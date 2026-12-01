-- 99_drop_legacy.sql
-- Skrip pembersihan manual tabel legacy Staging & DWH setelah migrasi ke Direct Capture terverifikasi.
-- PERHATIAN: File ini TIDAK di-mount di docker-compose.yml dan bersifat destruktif.
-- Catatan: dwh.dim_broker tetap DIPERTAHANKAN sebagai tabel referensi nama & tipe broker.

DROP VIEW IF EXISTS dwh.v_orderbook_summary;
DROP TABLE IF EXISTS dwh.fact_broker_summary;
DROP TABLE IF EXISTS dwh.fact_orderbook;
DROP TABLE IF EXISTS dwh.dim_date;
DROP TABLE IF EXISTS dwh.dim_stock;

DROP TABLE IF EXISTS public.fact_broksum;
DROP TABLE IF EXISTS staging.broksum_raw;
DROP TABLE IF EXISTS staging.orderbook_raw;
DROP TABLE IF EXISTS staging.etl_log;
