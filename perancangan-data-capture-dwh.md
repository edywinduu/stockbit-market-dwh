# Perancangan Direct Capture Broker Summary & Order Book (`UAS_SAHAM`)

**Mata kuliah:** Data Warehouse  
**Arsitektur:** Direct Capture (*Staging ETL-less*) + Async Worker Pool (`asyncio`, `httpx` HTTP/2, `asyncpg`)  
**Keluaran:** Pipeline *resumable* berkecepatan tinggi dengan pengendalian *rate limit*, circuit breaker HTTP terpusat, penjadwalan aman-kuota, serta Web Monitoring Dashboard.

---

## 1. Gambaran Arsitektur Baru

Sistem menghilangkan tahap perantara *Staging Raw → SQL ETL* untuk data transaksi pasar. Data JSON dari API Stockbit dibersihkan dan divalidasi tipenya langsung di Python (*typed parsing*), lalu di-*upsert* secara atomik bersama checkpoint log dalam satu transaksi ke tabel final di schema `public`.

```text
[Host Machine (.venv Python 3.12 + Playwright)]
   └─ capture/sync_session.py → ekstrak sb_social_access_token → UPSERT staging.cfg_auth

[Master Ticker Sync (capture/sync_tickers.py)]
   └─ Remote IDX CSV / database/data/idx_tickers.csv → UPSERT staging.ref_ticker
      (Mempertahankan is_active=FALSE hasil auto-deactivate 404, kecuali --reactivate)

[Container Scheduler / Queue Worker / CLI]
   ├─ capture/scheduler.py (SCHEDULER_ENABLED=false, ORDERBOOK_SCHEDULER_ENABLED=false default)
   ├─ capture/queue_worker.py (thread listener staging.job_queue dari tombol dashboard web)
   └─ capture/main.py (CLI broksum daily/backfill & orderbook watchlist/all)
         │
         ▼
[Async Worker Pool (capture/worker_pool.py)]
   ├─ N Coroutine Workers (default 5) ──► AsyncTokenBucket (~6.0 RPS + jitter 30–100 ms)
   ├─ SharedCooldown (22s soft-throttle streak / 429) & AuthGate (401 single-leader pause)
   ├─ StockbitClient (httpx HTTP/2 connection pooling) / MockClient (--mock)
   └─ 1 BatchWriter Task (flush per BATCH_SIZE=10 dalam 1 transaksi asyncpg)
         ├─► public.broksum (UNIQUE trade_date, ticker, broker_code, market_board)
         ├─► public.orderbook_snapshots & public.orderbook_levels
         ├─► staging.capture_log (checkpoint status SUCCESS|ZERO|NOT_FOUND|PAYWALLED|FAILED + duration_ms)
         └─► staging.ref_ticker (auto-deactivate is_active=FALSE untuk HTTP 404 valid)
         │
         ▼
[Web Dashboard Node.js / Express (:3000)]
   └─ marketService.js membaca langsung public.broksum, public.orderbook_*, staging.capture_log, staging.ref_ticker
```

---

## 2. Desain Ketahanan & Kontrol Konkurensi

| Komponen | Mekanisme & Aturan |
|---|---|
| **Token-Bucket + Jitter** | `AsyncTokenBucket(rate=6.0, capacity=6.0)` dikombinasikan dengan jeda acak `30–100 ms` pasca-acquire agar laju request stabil tanpa pola robotik kaku. |
| **HTTP 401 (AuthGate)** | Saat token kedaluwarsa, tepat 1 worker menjadi *leader* yang mem-pause seluruh worker lain dan mem-polling `staging.cfg_auth` tiap `15s` (maks `900s`). Unit di-requeue tanpa log `FAILED`. |
| **HTTP 402 (Paywall Circuit Breaker)** | Segera menandai status `PAYWALLED`, menyetel `stop_event`, mengosongkan antrean, dan men-flush seluruh buffer yang sudah berhasil agar tidak ada data hilang. |
| **HTTP 404 (Auto-Deactivate + Pengaman)** | Emiten 404 ditandai `NOT_FOUND` dan dinonaktifkan di `staging.ref_ticker` (`is_active=FALSE, deactivated_reason='HTTP_404'`). Jika `>20%` dari minimal 20 request berstatus 404, run langsung dihentikan tanpa menonaktifkan batch (mencegah kesalahan sistemik). |
| **HTTP 429 / 5xx / Timeout** | Backoff eksponensial `BACKOFF_BASE_SEC * 2^attempt + jitter` hingga `MAX_RETRIES=3` dengan menghormati header `Retry-After`. Khusus 429 juga memicu `SharedCooldown`. |
| **Soft-Throttle (`200` Kosong)** | Respons kosong pertama me-requeue ticker ke ekor antrean. `SharedCooldown(22s)` hanya dipicu bila terjadi `>=3` respons kosong berturut-turut lintas worker. Tetap kosong setelah 2 percobaan dicatat sebagai `ZERO`. |
| **Transaksi Atomik Data + Log** | `BatchWriter` menulis data final dan status checkpoint `staging.capture_log` dalam 1 transaksi `asyncpg`, memastikan tidak pernah ada status `SUCCESS` tanpa baris data. |

---

## 3. Skema Database Final (`database/schema/05_direct_capture.sql`)

1. **`public.broksum`**: `(trade_date, ticker, broker_code, broker_type, market_board, buy_lot, buy_val, buy_avg, sell_lot, sell_val, sell_avg, net_lot, net_val, freq, captured_at)` dengan kunci unik `(trade_date, ticker, broker_code, market_board)`. Menggunakan `TRANSACTION_TYPE_GROSS` dengan perhitungan net (`buy - sell`) dan rata-rata `NUMERIC(14,2)` langsung di Python.
2. **`public.orderbook_snapshots` & `public.orderbook_levels`**: menyimpan `last_price`, `prev_close`, `total_bid_lot`, `total_ask_lot`, serta hingga 10 level bid/offer dengan `lot = volume // 100` (1 lot = 100 lembar saham).
3. **`staging.capture_log`**: checkpoint resumable `(job_type, ticker, trade_date)` dengan kosakata status `RUNNING | SUCCESS | ZERO | NOT_FOUND | PAYWALLED | FAILED | SKIPPED` dan metrik `duration_ms`. Resume otomatis melewati `SUCCESS`, `ZERO`, dan `NOT_FOUND` kecuali `--force`.
4. **`staging.ref_ticker`**: ditambah kolom `deactivated_at` dan `deactivated_reason`.
5. **Retensi & Cleanup Manual**: tabel legacy (`staging.broksum_raw`, `staging.orderbook_raw`, `staging.etl_log`, `dwh.fact_*`, `public.fact_broksum`) tetap dipertahankan selama transisi; penghapusan manual tersedia di [99_drop_legacy.sql](file:///d:/Project/pangkalan%20Data/UAS_SAHAM/database/schema/99_drop_legacy.sql), sementara `dwh.dim_broker` dipertahankan sebagai tabel referensi sekuritas.

---

## 4. Pengamanan Jam Bursa & Kuota Demo

- **Market-Hours Guard (`capture/market_hours.py`):** Order Book hanya aktif pada sesi bursa WIB (Senin–Kamis `09:00–12:00` & `13:30–16:00`; Jumat `09:00–11:30` & `14:00–16:00`) di luar akhir pekan dan `staging.ref_holiday ∪ MARKET_HOLIDAYS`. Di luar jam sesi, runner otomatis menghitung `seconds_until_next_session()` dan tidur hingga pembukaan sesi berikutnya (kecuali diberi `--ignore-market-hours` atau `--once`).
- **Scope Watchlist Default:** `orderbook` menargetkan `ORDERBOOK_WATCHLIST` (fallback `staging.cfg_stock`). Mode seluruh bursa mewajibkan flag eksplisit `--scope all` dengan peringatan estimasi total request.
- **Mock Testing (`--mock`):** `MockClient` membaca fixture JSON di `capture/fixtures/` dengan skenario `ok`, `empty`, `401`, `402`, `404`, `429`, dan `mixed` untuk menguji seluruh jalur kode secara offline.

---

## 5. Prosedur Hari Demo

1. `.\.venv\Scripts\python -m capture.sync_session` di host untuk menyegarkan token di `staging.cfg_auth`.
2. `docker compose exec capture python -m capture.sync_tickers` (tanpa `--reactivate`).
3. Dry run: `docker compose exec capture python -m capture.main broksum --mode daily --mock --limit 20`.
4. Full run nyata: `docker compose exec capture python -m capture.main broksum --mode daily` (periksa estimasi request yang tercetak).
5. *(Opsional)* `docker compose exec capture python -m capture.main orderbook --scope watchlist` selama jam perdagangan BEI.
6. Verifikasi melalui dashboard `http://localhost:3000`: kartu metrik hari ini, Emiten Nonaktif (404), tabel Broksum & Order Book terformat rapi, serta Log Capture lengkap dengan `Durasi (ms)`.
