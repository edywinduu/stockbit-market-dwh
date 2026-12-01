# Stockbit Market Data Direct Capture & Analytics (`UAS_SAHAM`)

Sistem pipeline data asinkron untuk menarik data **Broker Summary (Broksum)** dan **Order Book** emiten Bursa Efek Indonesia (BEI, ~951 ticker aktif) langsung (*Direct Capture* tanpa tahap ETL terpisah) ke tabel final PostgreSQL dengan **Async Worker Pool**, **Token-Bucket Rate Limiter**, **Resumable Checkpointing**, dan **Dashboard Web**.

---

## Fitur Utama

- **Direct Capture Tanpa ETL:** Data JSON dari Stockbit divalidasi dan dinormalisasi tipenya langsung di Python (`int`, `Decimal`, `TIMESTAMPTZ`), lalu di-*upsert* atomik ke `public.broksum`, `public.orderbook_snapshots`, dan `public.orderbook_levels`.
- **Async Worker Pool & HTTP/2 (`httpx` + `asyncpg`):** Menjalankan *N* worker konkuren (default `5`) dengan `AsyncTokenBucket` (`~6.0 RPS` + jitter `30–100 ms`), `SharedCooldown`, `AuthGate`, serta `BatchWriter` transaksional (flush per 10 ticker bersama checkpoint `staging.capture_log`).
- **Penanganan Status HTTP Terpusat & Circuit Breaker:**
  - `401 Unauthorized`: single-leader pause polling `staging.cfg_auth` (tanpa kehilangan progres).
  - `402 Payment Required`: circuit breaker menghentikan run dengan bersih dan tetap men-flush buffer.
  - `404 Not Found`: auto-deactivate di `staging.ref_ticker` (`is_active=FALSE`) dengan pengaman circuit breaker sistemik (`> 20%`).
  - `429 / 5xx / Timeout`: exponential backoff (maks `3` retry) + menghormati `Retry-After` + shared cooldown.
  - `200 Kosong` (*Soft-Throttle*): requeue pertama ke ekor antrean; `>= 3` kosong berturut-turut memicu cooldown `22s`, tetap kosong ditandai status `ZERO`.
- **Market-Hours Guard Order Book:** Penjadwalan Order Book otomatis menghormati jam perdagangan BEI (WIB Senin–Kamis `09:00–12:00` & `13:30–16:00`, Jumat `09:00–11:30` & `14:00–16:00`) serta libur bursa (`staging.ref_holiday`).
- **Pengaman Kuota Demo (`--mock` & Scheduler Gate):** `SCHEDULER_ENABLED=false` dan `ORDERBOOK_SCHEDULER_ENABLED=false` secara default agar tidak menguras kuota API. Tersedia `MockClient` (`--mock --mock-scenario ok|empty|401|402|404|429|mixed`) untuk pengujian penuh tanpa menyentuh server Stockbit.
- **Persistent Session Sync di Host:** Skrip Playwright (`capture/sync_session.py`) mengelola profil persisten (`~/.stockbit_session`) di host Windows dan menyinkronkan *Access Token* JWT aktif ke `staging.cfg_auth`.

---

## Tech Stack

- **Capture Engine (Container):** Python 3.11 (`httpx[http2]`, `asyncpg`, `psycopg2-binary`, `schedule`, `python-dotenv`, `pytest`, `pytest-asyncio`)
- **Host Session Sync:** Python 3.12 native (`.venv`) + Playwright (`launch_persistent_context`)
- **Database:** PostgreSQL 16 (`public.broksum`, `public.orderbook_snapshots`, `public.orderbook_levels`, serta `staging.*` & `dwh.dim_broker`)
- **Web Dashboard:** Node.js, Express.js, EJS, DataTables (parser `BIGINT`/`NUMERIC` langsung ke JS `Number`)
- **Infrastructure:** Docker & Docker Compose

---

## Cara Menjalankan Proyek

### Prasyarat

- **Docker** & **Docker Compose**
- **Git**
- **Python 3.12 native Windows** (`py -3.12`) untuk menjalankan `capture/sync_session.py` di host.

### Instalasi & Migrasi

1. Clone repositori dan masuk ke direktori proyek:
   ```bash
   git clone <url-repositori-anda>
   cd UAS_SAHAM
   ```

2. Buat atau sesuaikan `.env` mengacu ke `.env.example` (pastikan `SCHEDULER_ENABLED=false` dan `ORDERBOOK_SCHEDULER_ENABLED=false` selama pengembangan/pra-demo).

3. Buat virtual environment `.venv` di host untuk Playwright session sync:
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\python -m pip install --upgrade pip
   .\.venv\Scripts\python -m pip install requests==2.31.0 psycopg2-binary==2.9.9 python-dotenv==1.0.1 playwright
   .\.venv\Scripts\playwright install chromium
   ```

4. Build dan jalankan seluruh container:
   ```powershell
   docker compose up -d --build
   ```

5. **Jika memakai volume PostgreSQL yang sudah ada sebelumnya** (`pgdata` lama), jalankan migrasi idempoten satu kali:
   ```powershell
   Get-Content database/schema/05_direct_capture.sql | docker compose exec -T db psql -U postgres -d dwh_saham
   ```

6. Akses Dashboard Web di **[http://localhost:3000](http://localhost:3000)**.

---

## Penggunaan CLI & Opsi

```powershell
# Sinkronisasi token sesi browser di host (tambahkan --interactive untuk login pertama/OTP)
.\.venv\Scripts\python -m capture.sync_session --interactive

# Sinkronisasi master ticker BEI (tetap menjaga is_active=FALSE hasil auto-deactivate 404; pakai --reactivate jika perlu reset)
docker compose exec capture python -m capture.sync_tickers

# Uji pipeline Broksum tanpa menembak API (MockClient)
docker compose exec capture python -m capture.main broksum --mode daily --mock --mock-scenario mixed --limit 20

# Capture Broksum harian nyata (mencetak estimasi request & durasi sebelum mulai)
docker compose exec capture python -m capture.main broksum --mode daily --limit 5

# Backfill historis Broksum (resumable, skip SUCCESS/ZERO/NOT_FOUND kecuali --force)
docker compose exec capture python -m capture.main broksum --mode backfill --days 5

# Order Book (default watchlist, menghormati jam bursa WIB)
docker compose exec capture python -m capture.main orderbook --mock --once --ignore-market-hours --limit 5
docker compose exec capture python -m capture.main orderbook --scope watchlist

# Menjalankan Unit Test
docker compose exec -T capture pytest -v capture/tests
```

> **Catatan Field `freq` Broksum:** Parser memeriksa kandidat field `freq`, `bfreq`/`sfreq`, dan `netbs_freq` di payload JSON Stockbit. Jika endpoint tidak menyertakan field frekuensi transaksi broker, nilai disimpan sebagai `0` secara aman.

---

## Prosedur Hari Demo

1. Jalankan di host untuk menyegarkan *Access Token* Stockbit:
   ```powershell
   .\.venv\Scripts\python -m capture.sync_session
   ```
2. Sinkronkan daftar emiten aktif (tanpa `--reactivate` agar emiten nonaktif 404 tetap terlindungi):
   ```powershell
   docker compose exec capture python -m capture.sync_tickers
   ```
3. Jalankan *dry run* dengan mode `--mock`:
   ```powershell
   docker compose exec capture python -m capture.main broksum --mode daily --mock --limit 20
   ```
4. Jalankan capture Broksum nyata (sistem mencetak estimasi jumlah request dan durasi sebelum menembak):
   ```powershell
   docker compose exec capture python -m capture.main broksum --mode daily
   ```
5. *(Opsional saat jam bursa)* Jalankan Order Book watchlist:
   ```powershell
   docker compose exec capture python -m capture.main orderbook --scope watchlist --once
   ```
6. Buka dashboard web (`http://localhost:3000`) dan tunjukkan halaman **Dashboard Capture** (kartu Emiten Nonaktif 404 & trigger manual), **Broker Summary** (gross/net, tipe broker, papan, freq), **Order Book** (snapshot, depth, spread), serta **Log Capture** (durasi ms & status lengkap).

---

## Struktur Direktori Utama

```text
UAS_SAHAM/
├── .env.example                     # Template seluruh variabel environment (worker pool, rate limit, scheduler gate)
├── docker-compose.yml               # Service db (Postgres 16), capture (Python async), dan web (Node.js)
├── capture/
│   ├── config.py                    # Konfigurasi terpusat & helper koneksi sync
│   ├── rate_limiter.py              # AsyncTokenBucket + jitter, SharedCooldown, AuthGate (401)
│   ├── client.py                    # StockbitClient (HTTP/2 pooling), MockClient, & classify_response
│   ├── db_async.py                  # Pool asyncpg, batch upsert transaksional, checkpoint, auto-deactivate 404
│   ├── worker_pool.py               # Antrean asyncio N-worker & BatchWriter task
│   ├── broksum_job.py               # Parser gross->final & runner Broksum resumable
│   ├── orderbook_job.py             # Parser snapshot/levels & runner Order Book
│   ├── market_hours.py              # Penjaga jam sesi bursa BEI (WIB) & hari libur
│   ├── main.py                      # CLI terpadu & wrapper sinkron untuk scheduler/queue_worker
│   ├── queue_worker.py              # Listener antrean tombol manual web (staging.job_queue)
│   ├── scheduler.py                 # Daemon penjadwalan dengan env gate SCHEDULER_ENABLED=false
│   ├── sync_tickers.py              # Sinkronisasi staging.ref_ticker (--reactivate opsional)
│   ├── sync_session.py              # Playwright persistent session sync di host
│   ├── fixtures/                    # Sampel JSON untuk --mock
│   └── tests/                       # Unit tests pytest & pytest-asyncio
├── database/
│   ├── schema/05_direct_capture.sql # Migrasi idempoten Direct Capture & data lama
│   └── schema/99_drop_legacy.sql    # Skrip pembersihan manual tabel legacy (tidak di-mount)
└── web/
    └── src/
        ├── config/db.js             # Pool pg dengan parser native BIGINT/NUMERIC -> Number
        ├── routes/index.js          # Route Dashboard, Broksum, Order Book, Log, & Queue API
        ├── services/marketService.js# Query langsung ke public.broksum & public.orderbook_*
        └── views/                   # EJS views (dashboard, broksum, orderbook, log, layout)
```

---

## Tim Pengembang / Kontributor

| Nama | NIM | Kelas |
| :--- | :--- | :--- |
| I Kadek Edy Windu Saputra | 2505551017 | Pangkalan Data (D) |
