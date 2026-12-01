# Stockbit Broksum Data Capture & Data Warehouse (`UAS_SAHAM`)

Sistem pipeline data otomatis untuk menarik data **Broker Summary (Broksum)** di seluruh emiten aktif Bursa Efek Indonesia (BEI, ~951 ticker) ke lapisan *Staging*, memprosesnya melalui ETL menjadi *Data Warehouse* (`dwh` Star Schema dan `public.fact_broksum`), serta memantaunya lewat dashboard web. Proyek ini menggabungkan **Persistent Session & Token Synchronization** di host dengan **Direct HTTP Ingestion** yang tangguh (checkpointing, exponential backoff, jitter throttling, dan idempotent upsert) di container.

---

## Fitur Utama

- **Full-IDX Master Ticker Sync (`~951+` Emiten):** Sinkronisasi daftar seluruh emiten aktif BEI ke tabel `staging.ref_ticker` melalui `python -m capture.sync_tickers` (remote CSV dengan cache/fallback lokal `database/data/idx_tickers.csv`).
- **Two-Job Broksum Pipeline (Backfill & Daily EOD):** Mendukung penarikan historis terstruktur (`--mode backfill --days <X>` atau rentang `--start-date`/`--end-date`) dan penarikan harian otomatis setiap hari kerja bursa pukul **16:15 WIB** (`--mode daily`), otomatis melewati akhir pekan dan hari libur di `staging.ref_holiday` *(rutinitas Order Book diparkir/tidak dijadwalkan)*.
- **Resilient, Checkpointed & Worker-Ready Fetcher:** Unit fetcher stateless (`capture/broksum_worker.py`) dilengkapi checkpoint resumable pada `staging.capture_log`, jitter acak (`0.5s–1.5s`), exponential backoff (`5s → 15s → 30s`) untuk HTTP `429`/`5xx`, re-fetch token `401`, serta upsert idempoten `ON CONFLICT DO UPDATE`.
- **Persistent Session & Token Synchronization:** Skrip Playwright di host (`capture/sync_session.py`) memakai profil persisten (`~/.stockbit_session`) untuk login/OTP/2FA sekali lewat GUI (`--interactive`) dan menyinkronkan *Access Token* JWT aktif ke `staging.cfg_auth`.
- **SQL ETL & Web Monitoring Dashboard:** Pipeline SQL (`05_sync_dim_date` s/d `20_load_fact_broksum`) yang dipicu lewat dashboard Express.js untuk mengisi `dwh.dim_*`, `dwh.fact_broker_summary`, dan `public.fact_broksum`.

---

## Tech Stack

- **Data Capture & Scheduler (Container):** Python 3.11 (`requests`, `psycopg2-binary`, `schedule`, `python-dotenv`, `zoneinfo`)
- **Host Session Sync:** Python 3.12 (`.venv` Windows native, terisolasi dari MSYS2) + Playwright (`launch_persistent_context`)
- **Database & DWH:** PostgreSQL 16 (schema `staging`, `dwh`, dan `public.fact_broksum`)
- **Web Dashboard:** Node.js, Express.js, EJS, DataTables
- **Infrastructure:** Docker & Docker Compose

---

## Cara Menjalankan Proyek

### Prasyarat (Prerequisites)

- **Docker** & **Docker Compose** (pastikan Docker Desktop berjalan)
- **Git**
- **Python 3.12 native Windows** (melalui `py -3.12`) untuk menjalankan host session sync di `.venv` tanpa bentrok dengan MSYS2.

### Instalasi

1. Clone repositori dan masuk ke direktori proyek:
   ```bash
   git clone <url-repositori-anda>
   cd UAS_SAHAM
   ```

2. Buat atau sesuaikan file `.env` di root proyek (mengacu pada `.env.example`):
   ```env
   DB_HOST=db
   DB_PORT=5432
   DB_NAME=dwh_saham
   DB_USER=postgres
   DB_PASS=postgres

   # Fallback token opsional jika staging.cfg_auth belum terisi
   STOCKBIT_TOKEN=
   ```

3. Buat virtual environment `.venv` dengan Python 3.12 native dan instal dependensi host:
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\python -m pip install --upgrade pip
   .\.venv\Scripts\python -m pip install requests==2.31.0 psycopg2-binary==2.9.9 python-dotenv==1.0.1 schedule==1.2.1 playwright
   .\.venv\Scripts\playwright install chromium
   ```

### Menjalankan Aplikasi

1. Build dan nyalakan seluruh container (`db`, `capture`, dan `web`):
   ```bash
   docker compose up -d --build
   ```

2. Sinkronkan daftar seluruh ticker aktif BEI ke `staging.ref_ticker`:
   ```bash
   docker compose exec capture python -m capture.sync_tickers
   ```

3. Lakukan login interaktif sekali di host (mendukung 2FA/OTP/CAPTCHA) agar sesi browser tersimpan dan *Access Token* tersinkronisasi ke `staging.cfg_auth`:
   ```powershell
   .\.venv\Scripts\python -m capture.sync_session --interactive
   ```

4. Akses Web Dashboard di browser melalui:
   ```text
   http://localhost:3000
   ```

---

## Penggunaan & Struktur Direktori

### Cara Penggunaan (CLI)

```powershell
# 1. Sinkronisasi ulang token JWT secara headless di host menggunakan sesi tersimpan
.\.venv\Scripts\python -m capture.sync_session

# 2. Sinkronkan daftar master emiten BEI (remote dengan fallback CSV lokal)
docker compose exec capture python -m capture.sync_tickers

# 3. Job 1 — Historical Backfill Broksum (misal 5 hari bursa terakhir, resumable)
docker compose exec capture python -m capture.main broksum --mode backfill --days 5
# Atau rentang tanggal tertentu / satu ticker uji / paksa timpa checkpoint (--force):
docker compose exec capture python -m capture.main broksum --mode backfill --start-date 2026-11-16 --end-date 2026-11-20 --ticker BBCA --force

# 4. Job 2 — Daily EOD Broksum (dijalankan otomatis tiap Senin-Jumat 16:15 WIB)
docker compose exec capture python -m capture.main broksum --mode daily
```

### Struktur Direktori

```text
UAS_SAHAM/
├── .venv/                         # Virtual environment Python 3.12 native di host (diabaikan git)
├── capture/                       # Worker Python, scheduler, & session sync
│   ├── broksum_worker.py          # Stateless single-unit Broksum fetcher (backoff, jitter, checkpoint)
│   ├── main.py                    # Two-job CLI (backfill & daily EOD; orderbook diparkir)
│   ├── scheduler.py               # Penjadwal Daily EOD Broksum (Senin-Jumat 16:15 WIB)
│   ├── sync_tickers.py            # Sinkronisasi master ticker BEI ke staging.ref_ticker
│   ├── sync_session.py            # Playwright persistent session sync (--interactive / headless)
│   └── db.py                      # Helper koneksi & query PostgreSQL
├── database/                      # Skrip inisialisasi DDL, seed, data, & pipeline ETL
│   ├── data/
│   │   └── idx_tickers.csv        # Cache/fallback lokal daftar emiten BEI
│   ├── schema/
│   │   ├── 01_cfg_auth.sql        # DDL persisten untuk staging.cfg_auth
│   │   └── 02_broksum_pipeline.sql# DDL ref_ticker, checkpoint capture_log, & public.fact_broksum
│   ├── 01_staging.sql             # Skema staging lengkap
│   ├── 02_dwh.sql                 # Skema Star Schema DWH & view v_orderbook_summary
│   ├── 03_seed.sql                # Data awal saham, kalender 2026-2027, libur bursa, & broker
│   └── etl/                       # Pipeline SQL transformasi Staging -> DWH & public.fact_broksum
├── web/                           # Aplikasi Web Dashboard (Node.js + Express + EJS)
├── scripts/                       # Skrip pembantu eksekusi worker & wrapper sync_auth.py
└── docker-compose.yml             # Orkestrasi container db, capture, & web
```

---

## Tim Pengembang / Kontributor

| Nama | NIM | Kelas |
| :--- | :--- | :--- |
| I Kadek Edy Windu Saputra | 2505551017 | Pangkalan Data (D) |
