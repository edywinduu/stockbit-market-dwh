# Perancangan Data Capture Broker Summary (Broksum) → Data Warehouse

**Mata kuliah:** Data Warehouse  
**Tugas:** Data Capture dari sumber eksternal (Broker Summary seluruh emiten aktif BEI) secara terjadwal harian maupun *historical backfill*, disimpan mentah di lapisan *Staging*, lalu ditransformasi ke *Data Warehouse*.  
**Keluaran:** Pipeline capture dua mode (*Backfill* & *Daily EOD*) yang idempoten dan *resumable*, serta mini aplikasi web untuk memantau data mentah, memicu ETL, dan memverifikasi hasil DWH.

---

## 1. Gambaran Umum

Sistem dirancang dengan arsitektur dua lapis (**Staging Schema** dan **Data Warehouse**) yang dipadukan dengan pola **Persistent Session & Token Synchronization** di host serta **Modular Direct HTTP Ingestion** di container. Fokus pipeline aktif saat ini adalah **Broker Summary (`broksum`)** untuk seluruh ~951+ emiten aktif BEI, sementara rutinitas *Order Book* tetap tersimpan di kode namun diparkir dari jadwal aktif.

```
[Host Machine (.venv Python 3.12 + Playwright)]
   └─ capture/sync_session.py (--interactive sekali / headless harian)
         │  intercept Access Token Bearer JWT valid (bukan refresh token) dari exodus.stockbit.com
         ▼
[PostgreSQL: staging.cfg_auth]   ← menyimpan auth_header aktif provider 'stockbit'

[Master Ticker Sync (capture/sync_tickers.py)]
   └─ Remote IDX CSV / database/data/idx_tickers.csv → UPSERT ke staging.ref_ticker (~951 ticker)

[Scheduler Container (python -m capture.scheduler)]
   └─ Senin–Jumat 16:15 WIB → Job Daily EOD Broksum (capture/main.py --mode daily)
   └─ (Manual CLI)          → Job Historical Backfill (capture/main.py --mode backfill --days <X>)
         │
         ▼
[Modular Worker: capture/broksum_worker.py]
   ├─ Cek checkpoint (job_type, ticker, trade_date) di staging.capture_log → SKIP jika SUCCESS
   ├─ Direct HTTP GET ke exodus.stockbit.com/marketdetectors/{ticker}?from=...&to=...
   ├─ Rate-limit jitter (0.5s–1.5s), exponential backoff 429/5xx (5s→15s→30s), re-fetch 401
   └─ Idempotent UPSERT ke staging.broksum_raw & staging.capture_log
         │
         ▼
[Web App Node.js / Express]      ← pemantauan staging, audit log, tombol "Kirim ke DWH"
         │
         ▼
[Pipeline ETL SQL (database/etl/*.sql)]
   └─ Sync dim_date (2026–2027), dim_stock, dim_broker → Upsert dwh.fact_broker_summary & public.fact_broksum
```

**Prinsip Utama:**
1. **Raw in Staging:** Data mentah disimpan apa adanya sebagai teks (`VARCHAR`) di `staging.broksum_raw` tanpa transformasi numerik agar otentik dan dapat diaudit ulang.
2. **Persistent Session Sync (Host) + Direct HTTP (Container):** Login interaktif (yang dapat memicu CAPTCHA/2FA/OTP) ditangani di host via Playwright `launch_persistent_context` (`~/.stockbit_session`) dan disinkronkan ke `staging.cfg_auth` (dengan filter validasi JWT agar hanya *Access Token* non-expired yang disimpan). Container worker tetap ringan tanpa browser automation.
3. **Resumable Checkpointing & Idempotency:** Setiap pasangan `(job_type, ticker, trade_date)` dicatat di `staging.capture_log`. Jika eksekusi terhenti di tengah ~951 emiten, run berikutnya otomatis melewati unit yang sudah `SUCCESS` kecuali `--force` diaktifkan. Seluruh target (`staging.broksum_raw`, `dwh.fact_broker_summary`, dan `public.fact_broksum`) memakai `ON CONFLICT DO UPDATE`.
4. **Worker-Ready Modularity:** Unit kerja tunggal diisolasi dalam fungsi stateless `fetch_and_store_broksum(ticker, trade_date, auth_header, ...)` agar siap dibungkus ke `ThreadPoolExecutor`, `asyncio`, atau Celery pada fase optimasi konkurensi berikutnya.

---

## 2. Keputusan Stack

| Bagian | Teknologi | Alasan Pemilihan |
|---|---|---|
| **Data Capture (Container)** | Python 3.11 (`requests`) | Direct HTTP request ke endpoint JSON internal Stockbit, ringan dan cepat untuk ~951+ ticker. |
| **Session Sync (Host)** | Python 3.12 (`.venv` native) + Playwright | Menangani login/2FA/OTP sekali (`--interactive`) pada profil `~/.stockbit_session` dan menyinkronkan *Access Token* ke `staging.cfg_auth` tanpa bentrok MSYS2. |
| **Database** | PostgreSQL 16 (`staging`, `dwh`, `public`) | Mendukung multi-schema, indeks unik checkpointing, helper PL/pgSQL `parse_numeric()`, dan upsert `ON CONFLICT`. |
| **ETL Engine** | Skrip SQL Prosedural (`database/etl/*.sql`) | Transformasi transaksional (`BEGIN ... COMMIT`), transparan, dan performa tinggi di dalam database. |
| **Web Dashboard** | Node.js + Express.js + EJS + DataTables | Antarmuka pemantau data staging, log capture, dan pemicu ETL satu klik. |
| **Scheduler** | Python `schedule` (`python -m capture.scheduler`) | Menjadwalkan Daily EOD Broksum Senin–Jumat pukul 16:15 WIB (`Asia/Jakarta`). |
| **Orchestration** | Docker & Docker Compose | Mengisolasi service `db`, `capture`, dan `web` dalam jaringan `dwh_network`. |

---

## 3. Data yang Di-capture & Master Ticker

### A. Broker Summary / Broksum (`staging.broksum_raw`)
- **Karakteristik:** Ringkasan akumulasi dan distribusi per broker untuk setiap emiten pada tanggal bursa eksplisit (`from=YYYY-MM-DD&to=YYYY-MM-DD`).
- **Atribut:** `capture_id`, `ticker`, `trade_date`, `broker_code`, `buy_lot_raw`, `buy_val_raw`, `buy_avg_raw`, `sell_lot_raw`, `sell_val_raw`, `sell_avg_raw`, `is_processed`, `updated_at`.
- **Keunikan Idempoten:** `UNIQUE (ticker, trade_date, broker_code)` karena satu `(trade_date, ticker)` menghasilkan banyak baris broker.
- **Tujuan Analisis:** Analisis *Bandarmologi* (akumulasi/distribusi broker asing vs lokal, net lot, dan net value).

### B. Master Ticker (`staging.ref_ticker`)
- Daftar saham tidak di-hardcode. Seluruh emiten aktif (~951 ticker BEI) disimpan di `staging.ref_ticker (ticker, company_name, is_active, updated_at)` dan disinkronkan melalui `python -m capture.sync_tickers` dari sumber remote CSV dengan cache/fallback lokal di `database/data/idx_tickers.csv`.

### C. Order Book (Diparkir / Unscheduled)
- Kode `capture_orderbook()` di `capture/main.py` dan `job_orderbook()` di `capture/scheduler.py` tetap dipertahankan secara utuh, namun dinonaktifkan dari jadwal aktif agar pipeline fokus pada Broksum.

---

## 4. Sumber Data, Autentikasi & Ketahanan Request

- **Endpoint Broksum:** `https://exodus.stockbit.com/marketdetectors/{ticker}`
  - Parameter wajib: `from=YYYY-MM-DD`, `to=YYYY-MM-DD`, `transaction_type=TRANSACTION_TYPE_NET`, `market_board=MARKET_BOARD_REGULER`, `investor_type=INVESTOR_TYPE_ALL`, `limit=25`.
- **Autentikasi Persistent Session (`capture/sync_session.py`):**
  - Hanya menerima *Access Token* aktif (`typ != "refresh"` dan `exp` masih berlaku), menghindari token refresh atau token kedaluwarsa dari cache browser.
  - Worker `capture/broksum_worker.py` membaca `auth_header` dari `staging.cfg_auth` (fallback ke `STOCKBIT_TOKEN` di `.env`).
- **Rate-Limit & Error Handling (`capture/broksum_worker.py`):**
  - **Jitter Throttling:** Jeda acak `0.5s–1.5s` antar request API aktif (tidak diterapkan saat checkpoint di-*skip*).
  - **Exponential Backoff:** Menangani HTTP `429 Too Many Requests` (menghormati header `Retry-After` jika ada), HTTP `5xx`, dan error jaringan dengan jeda bertingkat `5s → 15s → 30s` (maksimal 3 kali retry).
  - **Auto Re-Fetch on 401:** Jika terjadi `401 Unauthorized`, worker membaca ulang `staging.cfg_auth` satu kali untuk mengambil token terbaru sebelum menandai unit sebagai `FAILED`.

---

## 5. Desain Dua Job & Jadwal Capture

### Job 1 — Historical Backfill
- **Perintah CLI:**
  ```bash
  python -m capture.main broksum --mode backfill --days <X>
  # Opsi tambahan: --start-date YYYY-MM-DD --end-date YYYY-MM-DD --ticker <CODE> --force
  ```
- **Cara Kerja:** Menghasilkan daftar hari bursa valid mundur `<X>` hari kerja (atau dalam rentang tanggal) dengan mengecualikan Sabtu, Minggu, dan tanggal di `staging.ref_holiday`, lalu memproses seluruh ticker aktif di `staging.ref_ticker` dengan checkpointing resumable.

### Job 2 — Daily EOD
- **Perintah CLI:** `python -m capture.main broksum --mode daily [--ticker <CODE>] [--force]`
- **Jadwal Otomatis (`capture/scheduler.py`):** Senin – Jumat pukul **16:15 WIB** (`Asia/Jakarta`).
- **Cara Kerja:** Memvalidasi bahwa hari ini (WIB) adalah hari bursa (bukan akhir pekan dan tidak ada di `staging.ref_holiday`). Jika hari libur/akhir pekan dan `--force` tidak diberikan, job mencatat `[SKIP]` dan keluar dengan bersih.

| Job | Waktu (WIB) | Frekuensi | Status |
|---|---|---|---|
| **Host Session Sync** | Sebelum 16:15 *(opsional Task Scheduler host)* | Senin – Jumat | Opsional / Otomatisasi Host |
| **Daily EOD Broksum** | 16:15 | Senin – Jumat | **Aktif Terjadwal** |
| **Historical Backfill Broksum** | On-demand via CLI | Sesuai kebutuhan | **Aktif Manual CLI** |
| **Order Book** | — | — | **Diparkir (Unscheduled)** |

---

## 6. Struktur Direktori Proyek

```text
UAS_SAHAM/
├── .env                         # Konfigurasi database & fallback STOCKBIT_TOKEN
├── .env.example                 # Template konfigurasi environment
├── .gitignore                   # Mengabaikan .env, .venv/, node_modules/, __pycache__/
├── .venv/                       # Virtual environment Python 3.12 native (Playwright host)
├── docker-compose.yml           # Definisi service db, capture, dan web
├── README.md                    # Dokumentasi panduan operasional proyek
│
├── database/                    # Skema Database, Data Seed, & Pipeline ETL
│   ├── data/
│   │   └── idx_tickers.csv      # Cache/fallback lokal daftar ~951 emiten BEI
│   ├── schema/
│   │   ├── 01_cfg_auth.sql      # DDL persisten staging.cfg_auth (initdb 04)
│   │   └── 02_broksum_pipeline.sql # DDL ref_ticker, checkpoint capture_log, & public.fact_broksum (initdb 05)
│   ├── 01_staging.sql           # DDL schema staging lengkap & staging.parse_numeric()
│   ├── 02_dwh.sql               # DDL schema dwh (Star Schema) & view v_orderbook_summary
│   ├── 03_seed.sql              # Seed awal saham, kalender 2026-2027, libur bursa, & broker
│   └── etl/                     # Pipeline SQL transformasi data
│       ├── 05_sync_dim_date.sql # Auto-extend dwh.dim_date & sinkronisasi is_trading_day
│       ├── 10_load_dim_saham.sql# Load dwh.dim_stock dari staging.ref_ticker
│       ├── 11_load_dim_broker.sql
│       ├── 20_load_fact_broksum.sql # Idempotent upsert ke dwh.fact_broker_summary & public.fact_broksum
│       └── 21_load_fact_orderbook.sql
│
├── capture/                     # Data Ingestion Engine & Session Sync
│   ├── Dockerfile               # Image ringan capture (Python 3.11 + requests/psycopg2/schedule)
│   ├── requirements.txt         # Dependensi runtime container (+ catatan playwright untuk host)
│   ├── broksum_worker.py        # Stateless single-unit Broksum fetcher (worker-ready)
│   ├── main.py                  # Two-job CLI (backfill & daily EOD; orderbook diparkir)
│   ├── scheduler.py             # Penjadwal Daily EOD Broksum Senin-Jumat 16:15 WIB
│   ├── sync_tickers.py          # Sinkronisasi master ticker BEI ke staging.ref_ticker
│   ├── sync_session.py          # Host Playwright persistent context sync ke staging.cfg_auth
│   ├── db.py                    # Helper koneksi & query PostgreSQL
│   └── utils/
│       ├── calendar.py          # Helper pengecekan hari kerja bursa
│       └── logger.py            # Logger audit capture
│
├── web/                         # Mini Web App (Node.js + Express + EJS)
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       ├── app.js               # Entrypoint Express server
│       ├── config/db.js         # PostgreSQL connection pool
│       ├── routes/index.js      # Endpoint routing halaman & trigger ETL
│       ├── services/
│       │   ├── stagingService.js# Service baca data mentah staging & DWH
│       │   └── etlService.js    # Runner transaksi eksekusi file database/etl/*.sql
│       └── views/               # Tampilan EJS (dashboard, orderbook, broksum, log, dwh)
│
└── scripts/                     # Script pembantu CLI
    ├── sync_auth.py             # Wrapper host untuk capture.sync_session
    ├── run_broksum.sh           # Memanggil python -m capture.main broksum --mode daily --trigger SCHEDULER
    └── run_orderbook.sh         # Diparkir
```

---

## 7. Skema Staging (`database/01_staging.sql` & `database/schema/`)

```sql
CREATE SCHEMA IF NOT EXISTS staging;

-- 1. Master seluruh ticker aktif BEI (~951+ emiten)
CREATE TABLE IF NOT EXISTS staging.ref_ticker (
  ticker        VARCHAR(10) PRIMARY KEY,
  company_name  TEXT,
  is_active     BOOLEAN DEFAULT TRUE,
  updated_at    TIMESTAMP DEFAULT NOW()
);

-- 1b. Tabel penyimpanan token autentikasi persisten
CREATE TABLE IF NOT EXISTS staging.cfg_auth (
  provider      VARCHAR(50) PRIMARY KEY,
  auth_header   TEXT NOT NULL,
  updated_at    TIMESTAMP DEFAULT NOW()
);

-- 2. Tabel referensi hari libur bursa
CREATE TABLE staging.ref_holiday (
  holiday_date  DATE PRIMARY KEY,
  description   VARCHAR(100)
);

-- 3. Log audit & checkpoint resumable per (job_type, ticker, trade_date)
CREATE TABLE staging.capture_log (
  capture_id    BIGSERIAL PRIMARY KEY,
  capture_type  VARCHAR(20) NOT NULL,           -- broksum | orderbook
  job_type      VARCHAR(20),                    -- broksum | orderbook
  ticker        VARCHAR(10),
  trade_date    DATE,
  started_at    TIMESTAMP NOT NULL,
  finished_at   TIMESTAMP,
  status        VARCHAR(10) NOT NULL,           -- RUNNING | SUCCESS | FAILED | SKIPPED
  row_count     INT DEFAULT 0,
  error_message TEXT,
  triggered_by  VARCHAR(10) DEFAULT 'SCHEDULER',-- SCHEDULER | MANUAL
  updated_at    TIMESTAMP DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_capture_log_checkpoint
  ON staging.capture_log (job_type, ticker, trade_date);

-- 4. Log audit pipeline ETL
CREATE TABLE staging.etl_log (
  etl_id        BIGSERIAL PRIMARY KEY,
  executed_at   TIMESTAMP NOT NULL DEFAULT NOW(),
  status        VARCHAR(10) NOT NULL,           -- SUCCESS | FAILED
  description   TEXT
);

-- 5. Tabel data mentah broker summary
CREATE TABLE staging.broksum_raw (
  id            BIGSERIAL PRIMARY KEY,
  capture_id    BIGINT REFERENCES staging.capture_log(capture_id),
  ticker        VARCHAR(10) NOT NULL,
  trade_date    DATE NOT NULL,
  broker_code   VARCHAR(5) NOT NULL,
  buy_lot_raw   VARCHAR(30), buy_val_raw   VARCHAR(30), buy_avg_raw   VARCHAR(30),
  sell_lot_raw  VARCHAR(30), sell_val_raw  VARCHAR(30), sell_avg_raw  VARCHAR(30),
  is_processed  BOOLEAN DEFAULT FALSE,
  updated_at    TIMESTAMP DEFAULT NOW(),
  UNIQUE (ticker, trade_date, broker_code)
);
```

---

## 8. Skema Data Warehouse (`database/02_dwh.sql` & `public.fact_broksum`)

Selain model **Star Schema** di schema `dwh`, pipeline juga menyediakan tabel fakta denormalisasi **`public.fact_broksum`** untuk kebutuhan kueri analitik langsung dan upsert idempoten:

```sql
-- Star Schema DWH (database/02_dwh.sql)
CREATE SCHEMA IF NOT EXISTS dwh;

CREATE TABLE dwh.dim_date (
  date_key        INT PRIMARY KEY,                 -- YYYYMMDD
  calendar_date   DATE UNIQUE NOT NULL,
  day_name        VARCHAR(10),
  month_number    SMALLINT,
  month_name      VARCHAR(15),
  quarter         SMALLINT,
  year            SMALLINT,
  is_trading_day  BOOLEAN
);

CREATE TABLE dwh.dim_stock (
  stock_key       SERIAL PRIMARY KEY,
  ticker          VARCHAR(10) UNIQUE NOT NULL,
  name            VARCHAR(100),
  sector          VARCHAR(60)
);

CREATE TABLE dwh.dim_broker (
  broker_key      SERIAL PRIMARY KEY,
  broker_code     VARCHAR(5) UNIQUE NOT NULL,
  broker_name     VARCHAR(100),
  broker_type     VARCHAR(20)                      -- FOREIGN | DOMESTIC | STATE_OWNED | UNKNOWN
);

CREATE TABLE dwh.fact_broker_summary (
  date_key        INT REFERENCES dwh.dim_date(date_key),
  stock_key       INT REFERENCES dwh.dim_stock(stock_key),
  broker_key      INT REFERENCES dwh.dim_broker(broker_key),
  buy_lot         BIGINT,
  buy_value       NUMERIC(20,2),
  buy_avg_price   NUMERIC(14,2),
  sell_lot        BIGINT,
  sell_value      NUMERIC(20,2),
  sell_avg_price  NUMERIC(14,2),
  net_lot         BIGINT,
  net_value       NUMERIC(20,2),
  PRIMARY KEY (date_key, stock_key, broker_key)
);

-- Tabel Fakta Denormalisasi Idempoten (database/schema/02_broksum_pipeline.sql)
CREATE TABLE IF NOT EXISTS public.fact_broksum (
  id              BIGSERIAL PRIMARY KEY,
  trade_date      DATE NOT NULL,
  ticker          VARCHAR(10) NOT NULL,
  broker_code     VARCHAR(5) NOT NULL,
  buy_lot         BIGINT,
  buy_value       NUMERIC(20,2),
  buy_avg_price   NUMERIC(14,2),
  sell_lot        BIGINT,
  sell_value      NUMERIC(20,2),
  sell_avg_price  NUMERIC(14,2),
  net_lot         BIGINT,
  net_value       NUMERIC(20,2),
  updated_at      TIMESTAMP DEFAULT NOW(),
  CONSTRAINT uq_public_fact_broksum UNIQUE (trade_date, ticker, broker_code)
);
```

*(Tabel `dwh.fact_orderbook` dan view `dwh.v_orderbook_summary` tetap tersedia di `02_dwh.sql`.)*

---

## 9. Pipeline ETL (`database/etl/`)

Pipeline ETL dieksekusi secara transaksional (`BEGIN ... COMMIT`) oleh modul `web/src/services/etlService.js` sesuai urutan alfabetis file:

1. **`05_sync_dim_date.sql`:** Otomatis memperpanjang kalender `dwh.dim_date` (minimal hingga 2027-12-31 atau tahun terbaru di `staging.ref_holiday`) dan menyinkronkan `is_trading_day` terhadap akhir pekan dan `staging.ref_holiday`.
2. **`10_load_dim_saham.sql`:** Memuat seluruh emiten aktif dari `staging.ref_ticker` (digabung dengan info sektor dari `staging.cfg_stock`) ke `dwh.dim_stock`.
3. **`11_load_dim_broker.sql`:** Mendeteksi dan mendaftarkan kode broker baru yang muncul di `staging.broksum_raw` ke `dwh.dim_broker`.
4. **`20_load_fact_broksum.sql`:** Membersihkan string angka via `staging.parse_numeric()`, menghitung `net_lot` dan `net_value`, melakukan upsert idempoten ke **`dwh.fact_broker_summary`** (`ON CONFLICT (date_key, stock_key, broker_key) DO UPDATE`) dan **`public.fact_broksum`** (`ON CONFLICT (trade_date, ticker, broker_code) DO UPDATE`), lalu menandai `is_processed = TRUE`.
5. **`21_load_fact_orderbook.sql`:** Tetap tersedia untuk memproses baris `orderbook_raw` apabila rutinitas orderbook dijalankan manual.

Hasil akhir seluruh batch otomatis dicatat ke dalam tabel `staging.etl_log`.

---

## 10. Desain Aplikasi Web Pemantau (Node.js)

Aplikasi web berfungsi sebagai konsol visual pemantauan dan kontrol:

- **Dashboard (`GET /`):** Kartu status capture terakhir, metrik baris staging yang belum diproses (*pending*), jumlah error 7 hari terakhir, dan tombol pemicu ETL manual (**"Kirim ke DWH"**).
- **Order Book Viewer (`GET /orderbook`):** Penampil data snapshot staging dengan filter kode ticker dan tanggal kalender.
- **Broker Summary Viewer (`GET /broksum`):** Penampil detail transaksi broker mentah dengan fitur filtering dan penanda status pemrosesan.
- **Log Monitor (`GET /log`):** Tabel audit penarikan data yang menampilkan waktu mulai, waktu selesai, status (`SUCCESS`/`FAILED`/`SKIPPED`), jumlah baris, dan pesan error jika ada.
- **Data Warehouse Viewer (`GET /dwh`):** Tampilan verifikasi data bersih yang telah dimuat ke `fact_broker_summary` dan `v_orderbook_summary`.
- **ETL Trigger (`POST /etl/run`):** Menjalankan seluruh file SQL ETL secara terurut dalam satu transaksi dan mencatat ke `staging.etl_log`.

---

## 11. Pengujian dan Validasi

| Skenario Pengujian | Metode Verifikasi | Ekspektasi Hasil |
|---|---|---|
| **Master Ticker Sync** | `docker compose exec capture python -m capture.sync_tickers` | ~951 emiten aktif BEI terisi di `staging.ref_ticker` dan ter-cache di `database/data/idx_tickers.csv`. |
| **Login Interaktif & Sync Token** | `.\.venv\Scripts\python -m capture.sync_session --interactive` | Browser menyimpan sesi di `~/.stockbit_session` dan *Access Token* aktif tersimpan di `staging.cfg_auth`. |
| **Historical Backfill & Checkpoint** | `docker compose exec capture python -m capture.main broksum --mode backfill --days 5` | Menarik 5 hari bursa valid (skip akhir pekan & `ref_holiday`), melewati `(ticker, trade_date)` yang sudah `SUCCESS`, menimpa jika `--force`. |
| **Daily EOD & Filter Libur** | `docker compose exec capture python -m capture.main broksum --mode daily` | Pada akhir pekan/hari libur mencatat `[SKIP]` dan keluar bersih; pada hari bursa menarik seluruh ticker di `ref_ticker`. |
| **Ketahanan Rate-Limit & Auth** | Simulasi `429` + `401` pada `fetch_and_store_broksum` | `429` memicu exponential backoff (`5s→15s→30s`), `401` memicu re-fetch token dari `staging.cfg_auth` satu kali. |
| **Idempotensi ETL** | Klik *Kirim ke DWH* atau jalankan `20_load_fact_broksum.sql` | Data termuat tanpa duplikasi ke `dwh.fact_broker_summary` dan `public.fact_broksum`, flag `is_processed = TRUE`. |

---

## 12. Deliverable Akhir Proyek

1. **Dokumen Perancangan Arsitektur (File ini):** Spesifikasi teknis menyeluruh, arsitektur hybrid ingestion, kamus data, dan alur ETL.
2. **Database DDL & ETL Scripts:** `database/schema/01_cfg_auth.sql`, `02_broksum_pipeline.sql`, `01_staging.sql`, `02_dwh.sql`, `03_seed.sql`, `database/data/idx_tickers.csv`, dan skrip `database/etl/*.sql`.
3. **Modular Ingestion & Session Sync Engine:** `broksum_worker.py`, `main.py`, `scheduler.py`, `sync_tickers.py`, dan Playwright `sync_session.py`.
4. **Web Monitoring Application:** Aplikasi web Express.js untuk inspeksi staging dan trigger ETL.
5. **Konfigurasi Lingkungan:** `docker-compose.yml`, `Dockerfile`, `.venv` host setup, dan `README.md`.
